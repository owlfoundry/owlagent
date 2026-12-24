//! An explicit, fixed-recipe reverse relay. Relay inputs are compared to code-owned recipes;
//! no URL, credential, or request data from a cassette can select an upstream destination.
use std::{
    fs::OpenOptions, io::Write as _, net::SocketAddr, path::Path, sync::Arc, time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use owlagent_core::Content;
use owlagent_model::{
    CancellationToken, Model, Support,
    adapters::{
        StaticApiKey,
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
        openai::{OpenAiResponses, ResponsesOptions, ResponsesTransport},
    },
};
use reqwest::{
    Client, StatusCode, Upgraded,
    header::{HeaderMap, HeaderValue},
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error, Message,
        error::ProtocolError,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};

use super::{
    common::{
        Admission, history, options, request_with,
        wire::{end_chunked, read_request, start_chunked, upgrade, upgrade_tokens, write_chunk},
    },
    openai::{chat, profile, user},
    replay::{limits, policy},
    schema::{
        Cassette, Direction, Headers, Ids, Interaction, KEY, Opcode, Request, Response, Result,
        Source, Step, parse_json,
    },
    scrub::{MAX_BYTES, MAX_FRAME, Protocol, SENTINEL, Scrub},
};

const PROMPT: &str = "Reply with the word OK.";
const RECORD_WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
enum Recipe {
    Chat,
    Responses,
    Google,
}

impl Recipe {
    fn select(name: &str) -> Result<Self> {
        match name {
            "openai_chat/text" => Ok(Self::Chat),
            "openai_responses/ws_text" => Ok(Self::Responses),
            "google/gla_text" => Ok(Self::Google),
            _ => Err("select one allowlisted cassette recording recipe".into()),
        }
    }

    fn protocol(self) -> Protocol {
        match self {
            Self::Chat => Protocol::Chat,
            Self::Responses => Protocol::Responses,
            Self::Google => Protocol::Google,
        }
    }

    fn model(self) -> &'static str {
        match self {
            Self::Chat | Self::Responses => "gpt-4o-mini",
            Self::Google => "gemini-2.5-flash",
        }
    }

    fn path(self) -> &'static str {
        match self {
            Self::Chat => "/v1/chat/completions",
            Self::Responses => "/v1/responses",
            Self::Google => "/v1beta/models/gemini-2.5-flash:streamGenerateContent",
        }
    }

    fn is_ws(self) -> bool {
        matches!(self, Self::Responses)
    }

    fn target(self, upstream: Upstream) -> String {
        let host = match upstream {
            // WSS uses the HTTPS equivalent for reqwest's HTTP/1.1 upgrade, as in adapters/ws.rs.
            Upstream::Provider => match self {
                Self::Chat | Self::Responses => String::from("https://api.openai.com"),
                Self::Google => String::from("https://generativelanguage.googleapis.com"),
            },
            Upstream::Loopback(addr) => format!("http://{addr}"),
        };
        format!("{host}{}", self.path())
    }

    fn auth(self) -> (&'static str, &'static str) {
        match self {
            Self::Google => ("x-goog-api-key", "key"),
            Self::Chat | Self::Responses => ("authorization", "Bearer"),
        }
    }

    fn request(self) -> Request {
        let (header, scheme) = self.auth();
        let mut headers = vec![
            (
                "accept".into(),
                if self.is_ws() {
                    "*/*"
                } else {
                    "text/event-stream"
                }
                .into(),
            ),
            (header.into(), scheme.into()),
        ];
        if !self.is_ws() {
            headers.push(("content-type".into(), "application/json".into()));
        }
        let (query, body) = match self {
            Self::Chat => (
                vec![],
                json!({"model":self.model(),"messages":[{"role":"user","content":[{"type":"text","text":PROMPT}]}],"n":1,"stream":true,"stream_options":{"include_usage":true}}),
            ),
            Self::Responses => (vec![], Value::Null),
            Self::Google => (
                vec![("alt".into(), "sse".into())],
                json!({"contents":[{"role":"user","parts":[{"text":PROMPT}]}],"generationConfig":{"maxOutputTokens":32}}),
            ),
        };
        Request {
            method: if self.is_ws() { "GET" } else { "POST" }.into(),
            path: self.path().into(),
            query,
            headers,
            body,
        }
    }

    fn ws_create(self) -> Value {
        json!({"type":"response.create","model":self.model(),"input":[{"role":"user","content":[{"type":"input_text","text":PROMPT}]}]})
    }
}

#[derive(Clone, Copy)]
enum Upstream {
    Provider,
    Loopback(SocketAddr),
}

async fn drive(recipe: Recipe, addr: SocketAddr) -> Result<()> {
    let policy = policy(addr);
    let host = format!("http://{addr}");
    let url = format!("{host}{}", recipe.path());
    let mut opts = options();
    let model: Box<dyn Model> = match recipe {
        Recipe::Chat => Box::new(chat(&url, &policy, recipe.model())),
        Recipe::Responses => {
            let mut profile = profile("openai", "responses", recipe.model(), "developer");
            profile.capabilities.reasoning_replay = Support::No;
            opts.settings.transport = Some(owlagent_model::Transport::WebSocket);
            Box::new(
                OpenAiResponses::bind(
                    profile,
                    &url,
                    ResponsesOptions {
                        websocket_url: Some(format!("ws://{addr}{}", recipe.path())),
                        transport: ResponsesTransport::PreferWsAllowHttp,
                        ..ResponsesOptions::default()
                    },
                    &policy,
                    limits(),
                    Arc::new(StaticApiKey::new(KEY).unwrap().with_account("fixture")),
                )
                .map_err(|_| "recording adapter binding failed")?,
            )
        }
        Recipe::Google => {
            let mut profile = profile("google", "google-gla", recipe.model(), "system");
            profile.capabilities.output_limit = Some(32);
            Box::new(
                GoogleGenerateContent::bind(
                    profile,
                    GoogleDeployment::GenerativeLanguage,
                    Some(&host),
                    GenerateContentOptions::default(),
                    &policy,
                    limits(),
                    Arc::new(
                        StaticApiKey::header("x-goog-api-key", KEY)
                            .unwrap()
                            .with_account("fixture"),
                    ),
                )
                .map_err(|_| "recording adapter binding failed")?,
            )
        }
    };
    let mut h = history();
    h.messages
        .push(user("recording", vec![Content::Text(PROMPT.into())]));
    let stream = model
        .stream(
            request_with(model.profile(), 1, &h, opts),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .map_err(|_| "recording adapter could not establish the stream")?;
    if !matches!(
        stream.collect().await.disposition,
        owlagent_model::StreamDisposition::Completed(_)
    ) {
        return Err("recording adapter did not complete".into());
    }
    Ok(())
}

async fn capture(
    recipe: Recipe,
    upstream: Upstream,
    secret: &str,
    destination: &Path,
) -> Result<()> {
    if secret.len() < 8 || !secret.bytes().all(|b| b.is_ascii_graphic()) || secret == KEY {
        return Err("missing or invalid upstream recording credential".into());
    }
    let mut credential = HeaderValue::from_str(&match recipe.auth().1 {
        "Bearer" => format!("Bearer {secret}"),
        _ => secret.into(),
    })
    .map_err(|_| "invalid upstream auth header")?;
    credential.set_sensitive(true);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|_| "cannot bind recording relay")?;
    let addr = listener
        .local_addr()
        .map_err(|_| "cannot read relay address")?;
    // Drive and serve concurrently without leaving a background task on a failed recording.
    let (driven, interaction) = timeout(RECORD_WAIT, async {
        tokio::join!(
            drive(recipe, addr),
            relay(&listener, recipe, upstream, credential)
        )
    })
    .await
    .map_err(|_| "recording deadline exceeded")?;
    let interaction = interaction?;
    driven?;
    if let Ok(Ok(_)) = timeout(Duration::ZERO, listener.accept()).await {
        return Err("unexpected extra recording connection".into());
    }
    let cassette = Cassette {
        version: 1,
        source: match upstream {
            Upstream::Provider => Source::Recorded,
            Upstream::Loopback(_) => Source::Synthetic,
        },
        derived_from: None,
        fault_note: None,
        interactions: vec![interaction],
    };
    cassette.validate()?;
    let serialized = serde_json::to_string_pretty(&cassette)
        .map_err(|_| "cannot serialize sanitized cassette")?;
    let escaped = serde_json::to_string(secret).map_err(|_| "invalid recording credential")?;
    if [secret, &escaped[1..escaped.len() - 1], SENTINEL]
        .into_iter()
        .any(|needle| serialized.contains(needle))
    {
        return Err("residual secret or sentinel in sanitized recording".into());
    }
    if destination.extension().is_none_or(|ext| ext != "json") {
        return Err("recording destination must be a new .json file".into());
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(|_| "cannot create new cassette file")?;
    file.write_all((serialized + "\n").as_bytes())
        .map_err(|_| "cannot write sanitized cassette".into())
}

async fn relay(
    listener: &TcpListener,
    recipe: Recipe,
    upstream: Upstream,
    credential: HeaderValue,
) -> Result<Interaction> {
    let (mut socket, _) = listener
        .accept()
        .await
        .map_err(|_| "recording accept failed")?;
    let wire = read_request(&mut socket)
        .await
        .map_err(|_| "invalid relay request")?;
    let expected = recipe.request();
    let request = Request::from_wire(&wire)?;
    expected.check(&request, &mut Ids::default())?;
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .http1_only()
        .build()
        .map_err(|_| "cannot construct recording client")?;
    let target = recipe.target(upstream);
    let response = if recipe.is_ws() {
        let mut downstream = upgrade(socket, &wire, &[])
            .await
            .map_err(|_| "relay downstream upgrade failed")?;
        let Some(Ok(Message::Text(text))) = downstream.next().await else {
            return Err("relay expected one client create frame".into());
        };
        if text.len() > MAX_FRAME || parse_json(&text)? != recipe.ws_create() {
            return Err("relay create frame differs from the fixed recipe".into());
        }
        // Validate the actual create frame before the upstream connection and credential send.
        let mut upstream = upstream_ws(&client, &target, recipe.auth().0, credential).await?;
        upstream
            .send(Message::Text(recipe.ws_create().to_string().into()))
            .await
            .map_err(|_| "upstream WS create failed")?;
        relay_ws(recipe, upstream, downstream).await?
    } else {
        let upstream = client
            .post(target)
            .query(&expected.query)
            .header(recipe.auth().0, credential)
            .header("accept", "text/event-stream")
            .header("content-type", "application/json")
            .body(expected.body.to_string())
            .send()
            .await
            .map_err(|_| "upstream HTTP request failed")?;
        relay_http(recipe, upstream, socket).await?
    };
    Ok(Interaction {
        request: expected,
        response,
    })
}

async fn relay_http(
    recipe: Recipe,
    mut upstream: reqwest::Response,
    mut socket: TcpStream,
) -> Result<Response> {
    if upstream.status() != StatusCode::OK {
        return Err("upstream returned a recording error status".into());
    }
    // Canonicalize the token instead of persisting arbitrary MIME parameters or upstream headers.
    let content_type = upstream
        .headers()
        .get("content-type")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.split(';').next());
    if content_type != Some("text/event-stream") {
        return Err("expected upstream SSE".into());
    }
    let headers: Headers = vec![("content-type".into(), "text/event-stream".into())];
    start_chunked(&mut socket, 200, &headers)
        .await
        .map_err(|_| "relay response head failed")?;
    let mut bytes = Vec::new();
    while let Some(chunk) = upstream
        .chunk()
        .await
        .map_err(|_| "upstream SSE body failed")?
    {
        if bytes.len() + chunk.len() > MAX_BYTES {
            return Err("upstream SSE body too large".into());
        }
        bytes.extend_from_slice(&chunk);
        // The adapter may close early after a terminal event. Still consume and validate the
        // complete upstream body before a recording can be approved.
        if let Err(error) = write_chunk(&mut socket, &chunk).await
            && !crate::is_peer_disconnect(&error)
        {
            return Err("relay response chunk failed".into());
        }
    }
    let http = Scrub::default().http(&bytes, recipe.model(), recipe.protocol())?;
    let _ = end_chunked(&mut socket).await;
    Ok(Response {
        status: 200,
        headers,
        http: Some(http),
        ws: None,
    })
}

async fn upstream_ws(
    client: &Client,
    target: &str,
    auth: &str,
    credential: HeaderValue,
) -> Result<WebSocketStream<Upgraded>> {
    let key = generate_key();
    let response = client
        .get(target)
        .header(auth, credential)
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", &key)
        .send()
        .await
        .map_err(|_| "upstream WS handshake failed")?;
    let headers = response.headers();
    let accept = derive_accept_key(key.as_bytes());
    let mut accepts = headers.get_all("sec-websocket-accept").iter();
    if response.status() != StatusCode::SWITCHING_PROTOCOLS
        || !has_token(headers, "connection", "upgrade")
        || !has_token(headers, "upgrade", "websocket")
        || accepts
            .next()
            .is_none_or(|h| h.as_bytes() != accept.as_bytes())
        || accepts.next().is_some()
        || headers.contains_key("sec-websocket-extensions")
        || headers.contains_key("sec-websocket-protocol")
    {
        return Err("upstream WS upgrade rejected".into());
    }
    let io = response
        .upgrade()
        .await
        .map_err(|_| "upstream WS upgrade failed")?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME));
    Ok(WebSocketStream::from_raw_socket(io, Role::Client, Some(config)).await)
}

fn has_token(headers: &HeaderMap, name: &str, token: &str) -> bool {
    upgrade_tokens(
        headers
            .get_all(name)
            .iter()
            .map(|value| value.to_str().ok()),
        token,
    )
}

async fn relay_ws(
    recipe: Recipe,
    mut upstream: WebSocketStream<Upgraded>,
    mut downstream: WebSocketStream<TcpStream>,
) -> Result<Response> {
    let mut scrub = Scrub::default();
    let mut frames = vec![Step {
        dir: Direction::Client,
        opcode: Opcode::Text,
        payload: recipe.ws_create(),
    }];
    let mut bytes = 0;
    loop {
        let input = tokio::select! {
            input = upstream.next() => input,
            _ = downstream.next() => return Err("unexpected downstream traffic during recorded generation".into()),
        };
        match input {
            Some(Ok(Message::Text(text))) => {
                bytes += text.len();
                if bytes > MAX_BYTES || frames.len() > 4096 {
                    return Err("upstream WS transcript exceeds recording limits".into());
                }
                let payload = scrub.frame(&text, recipe.model(), recipe.protocol())?;
                let done = payload["type"] == "response.completed";
                downstream
                    .send(Message::Text(text))
                    .await
                    .map_err(|_| "relay WS frame failed")?;
                frames.push(Step {
                    dir: Direction::Server,
                    opcode: Opcode::Text,
                    payload,
                });
                if done {
                    break;
                }
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => upstream
                .flush()
                .await
                .map_err(|_| "upstream WS control frame failed")?,
            _ => return Err("upstream WS ended before a complete recording".into()),
        }
    }
    let (upstream_end, downstream_end) =
        tokio::join!(finish_upstream(&mut upstream), downstream.next());
    upstream_end?;
    let opcode = match downstream_end {
        Some(Ok(Message::Close(None))) => Opcode::Close,
        None | Some(Err(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake))) => {
            Opcode::Loss
        }
        Some(Err(Error::Io(ref error))) if crate::is_peer_disconnect(error) => Opcode::Loss,
        _ => return Err("unexpected downstream WS traffic after recorded generation".into()),
    };
    frames.push(Step {
        dir: Direction::Client,
        opcode,
        payload: Value::Null,
    });
    Ok(Response {
        status: 101,
        headers: vec![],
        http: None,
        ws: Some(frames),
    })
}

// Responses WS is reusable, so stop the finite probe with a close handshake rather
// than waiting for the remote server to close. Still inspect any queued tail frames.
async fn finish_upstream(upstream: &mut WebSocketStream<Upgraded>) -> Result<()> {
    if let Err(error) = upstream.close(None).await
        && !matches!(error, Error::ConnectionClosed | Error::AlreadyClosed)
        && !matches!(error, Error::Io(ref e) if crate::is_peer_disconnect(e))
    {
        return Err("upstream WS close failed".into());
    }
    loop {
        match upstream.next().await {
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
            None
            | Some(
                Ok(Message::Close(_))
                | Err(
                    Error::ConnectionClosed
                    | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                ),
            ) => return Ok(()),
            Some(Err(Error::Io(ref e))) if crate::is_peer_disconnect(e) => return Ok(()),
            _ => return Err("unexpected upstream WS traffic after recording terminal".into()),
        }
    }
}

#[tokio::test]
#[ignore = "opt-in live provider recording, never run by CI"]
async fn record_one() {
    assert!(
        std::env::var_os("CI").is_none(),
        "provider recording is disabled in CI"
    );
    assert_eq!(
        std::env::var("OWLAGENT_RECORD_CASSETTES").ok().as_deref(),
        Some("1"),
        "provider recording requires explicit opt-in"
    );
    let case =
        Recipe::select(&std::env::var("OWLAGENT_RECORD_CASE").expect("missing recording selector"))
            .unwrap();
    let Ok(credential) = std::env::var("OWLAGENT_RECORD_API_KEY") else {
        panic!("missing or invalid OWLAGENT_RECORD_API_KEY");
    };
    let destination = std::env::var_os("OWLAGENT_RECORD_OUTPUT").expect("missing recording output");
    capture(
        case,
        Upstream::Provider,
        &credential,
        Path::new(&destination),
    )
    .await
    .unwrap();
}

#[cfg(test)]
mod tests;
