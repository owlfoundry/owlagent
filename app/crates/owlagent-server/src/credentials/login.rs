//! Login attempts live in this process only. A single task arbitrates the
//! callback listener, a pasted redirect and expiry before consuming the flow.
use super::{CHATGPT, CODEX, COPILOT, CredentialRegistry, GOOGLE, GROK, invalid};
use crate::{
    http::{ApiResult, Shared, fail, require},
    threads::new_id,
};
use anyhow::{Context, Result};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode as Code,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent::model::oauth::{
    CredentialSet, DeviceChallenge, OAuthClient,
    chatgpt::{OpenAiChatGptCredentials, PendingChatGptAuth},
    codex::{CodexDeviceAuthorizationFlow, CodexLoginResult, OpenAiCodexOAuthFlow},
    copilot::GitHubCopilotDeviceFlow,
    google_ai_plan::{GoogleAiPlanOAuthFlow, Registration},
    grok::{GrokDeviceAuthorizationFlow, GrokOAuthFlow},
};
use owlagent_protocol::{Callback, Login};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{sync::oneshot, time::Instant};

pub(super) struct Session {
    expires: Instant,
    callback: Option<oneshot::Sender<String>>,
    state: Value,
}
enum Flow {
    Codex(OpenAiCodexOAuthFlow),
    Chat(PendingChatGptAuth),
    Grok(GrokOAuthFlow),
    Google(GoogleAiPlanOAuthFlow, String),
    DeviceCodex(CodexDeviceAuthorizationFlow),
    Copilot(GitHubCopilotDeviceFlow),
    DeviceGrok(GrokDeviceAuthorizationFlow),
}
struct SignedIn {
    credentials: CredentialSet,
    id_token: Option<String>,
    registration: Option<String>,
}
impl SignedIn {
    fn new(credentials: CredentialSet) -> Self {
        Self {
            credentials,
            id_token: None,
            registration: None,
        }
    }
    fn codex(login: CodexLoginResult) -> Result<Self> {
        Ok(Self {
            credentials: login
                .credentials
                .into_set("daemon".into(), 1)
                .map_err(|_| invalid())?,
            id_token: Some(login.id_token),
            registration: None,
        })
    }
}
fn challenge(d: &DeviceChallenge) -> Value {
    json!({"user_code":d.user_code,"verification_uri":d.verification_uri,"verification_uri_complete":d.verification_uri_complete})
}
const GROK_CLIENT: &str = "b1a00492-073a-47ea-816f-4c329264a828";
const SCOPES: &[&str] = &[
    "openid",
    "profile",
    "email",
    "offline_access",
    "api:access",
    "grok-cli:access",
];
impl Flow {
    async fn begin(c: &CredentialRegistry, p: &str, l: &Login) -> Result<Self> {
        let client = c.client.clone();
        let id = || l.client_id.as_deref().ok_or_else(invalid);
        if l.flow == "device_code" {
            return match p {
                CODEX => Ok(Self::DeviceCodex(
                    CodexDeviceAuthorizationFlow::start(client).await?,
                )),
                COPILOT => Ok(Self::Copilot(
                    GitHubCopilotDeviceFlow::start(client, "Ov23ctDVkRmgkPke0Mmm").await?,
                )),
                GROK => Ok(Self::DeviceGrok(
                    GrokDeviceAuthorizationFlow::start(
                        client,
                        "https://auth.x.ai",
                        l.client_id.as_deref().unwrap_or(GROK_CLIENT),
                        SCOPES,
                    )
                    .await?,
                )),
                _ => Err(invalid()),
            };
        }
        require(
            matches!(l.flow.as_str(), "loopback" | "paste"),
            Code::BAD_REQUEST,
        )?;
        let port = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await?
            .local_addr()?
            .port();
        match p {
            CODEX => Ok(Self::Codex(OpenAiCodexOAuthFlow::new(client)?)),
            CHATGPT => {
                let f = c.files.lock().unwrap();
                let previous = f
                    .index
                    .chatgpt_client
                    .as_ref()
                    .map(|id| OpenAiChatGptCredentials {
                        client_id: id.clone(),
                        access_token: String::new(),
                        refresh_token: String::new(),
                        id_token: None,
                        scope: String::new(),
                    });
                Ok(Self::Chat(PendingChatGptAuth::new(
                    &f.index.installation,
                    "OwlAgent",
                    port,
                    previous.as_ref(),
                )?))
            }
            GROK => Ok(Self::Grok(
                GrokOAuthFlow::new(
                    client,
                    "https://auth.x.ai",
                    l.client_id.as_deref().unwrap_or(GROK_CLIENT),
                    &format!("http://127.0.0.1:{port}/auth/callback"),
                    SCOPES,
                )
                .await?,
            )),
            GOOGLE => {
                let secret = c.key(l.client_secret_ref.as_deref().ok_or_else(invalid)?)?;
                Ok(Self::Google(
                    GoogleAiPlanOAuthFlow::new(
                        client,
                        Registration {
                            client_id: id()?.into(),
                            client_secret: secret.clone(),
                        },
                        port,
                        true,
                    )?,
                    secret,
                ))
            }
            _ => Err(invalid()),
        }
    }
    fn public(&self) -> Value {
        let url = match self {
            Self::Codex(f) => f.authorization_url(),
            Self::Chat(f) => f.authorization_url(),
            Self::Grok(f) => f.authorization_url(),
            Self::Google(f, _) => f.authorization_url(),
            Self::DeviceCodex(f) => return challenge(&f.challenge),
            Self::DeviceGrok(f) => return challenge(&f.challenge),
            Self::Copilot(f) => return challenge(&f.challenge),
        };
        json!({"authorization_url":url.as_str()})
    }
    async fn receive(&self) -> Result<String> {
        Ok(match self {
            Self::Codex(f) => f.receive_callback().await?,
            Self::Chat(f) => f.receive_callback().await?,
            Self::Grok(f) => f.receive_callback().await?,
            Self::Google(f, _) => f.receive_callback().await?,
            _ => return Err(invalid()),
        })
    }
    async fn complete(
        self,
        client: &OAuthClient,
        paste: oneshot::Receiver<String>,
        listen: bool,
    ) -> Result<SignedIn> {
        match self {
            Self::DeviceCodex(f) => return SignedIn::codex(f.wait_for_login().await?),
            Self::Copilot(f) => {
                return Ok(SignedIn::new(
                    f.wait_for_authorization()
                        .await?
                        .into_set(1)
                        .map_err(|_| invalid())?,
                ));
            }
            Self::DeviceGrok(f) => {
                return Ok(SignedIn::new(
                    f.wait_for_credentials()
                        .await?
                        .into_set("daemon".into(), 1)
                        .map_err(|_| invalid())?,
                ));
            }
            _ => (),
        }
        let url = tokio::select! {res=paste=>res?,res=self.receive(),if listen=>res?};
        match self {
            Self::Codex(mut f) => SignedIn::codex(f.exchange_login_from_callback(&url).await?),
            Self::Chat(mut f) => {
                let grant = f.exchange_from_callback(client, &url).await?;
                // The SDK already verified this identity, nonce and client.
                let payload = grant
                    .id_token
                    .as_deref()
                    .and_then(|s| s.split('.').nth(1))
                    .context("identity")?;
                let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload)?)?;
                Ok(SignedIn::new(
                    grant
                        .into_set(
                            "daemon".into(),
                            claims["sub"].as_str().context("subject")?.into(),
                            1,
                        )
                        .map_err(|_| invalid())?,
                ))
            }
            Self::Grok(f) => Ok(SignedIn::new(
                f.exchange_from_callback(&url)
                    .await?
                    .into_set("daemon".into(), 1)
                    .map_err(|_| invalid())?,
            )),
            Self::Google(mut f, secret) => Ok(SignedIn {
                credentials: f
                    .exchange_from_callback(&url)
                    .await?
                    .into_set("daemon".into(), 1)
                    .map_err(|_| invalid())?,
                id_token: None,
                registration: Some(secret),
            }),
            _ => Err(invalid()),
        }
    }
}
pub(crate) struct Ticket {
    pub id: String,
    pub expires: Instant,
    pub paste: oneshot::Receiver<String>,
}

pub(crate) fn begin_session(c: &CredentialRegistry, accepts_paste: bool) -> Result<Ticket> {
    begin_session_for(c, accepts_paste, Duration::from_mins(15))
}

pub(crate) fn begin_session_for(
    c: &CredentialRegistry,
    accepts_paste: bool,
    ttl: Duration,
) -> Result<Ticket> {
    let id = new_id("login");
    let (tx, paste) = oneshot::channel();
    let expires = Instant::now() + ttl;
    let mut sessions = c.sessions.lock().unwrap();
    sessions.retain(|_, s| s.expires > Instant::now());
    require(sessions.len() < 64, Code::TOO_MANY_REQUESTS)?;
    sessions.insert(
        id.clone(),
        Session {
            expires,
            callback: accepts_paste.then_some(tx),
            state: json!({"status":"pending"}),
        },
    );
    Ok(Ticket { id, expires, paste })
}

pub(crate) fn finish_session(c: &CredentialRegistry, id: &str, state: Value) {
    if let Some(s) = c.sessions.lock().unwrap().get_mut(id) {
        s.callback = None;
        s.state = state;
    }
}

pub async fn start(
    State(app): State<Shared>,
    Path(provider): Path<String>,
    Json(l): Json<Login>,
) -> ApiResult<Json<Value>> {
    let c = &app.credentials;
    let provider = owlagent_protocol::SubscriptionKind::from_name(&provider).ok_or_else(invalid)?;
    let flow = Flow::begin(c, provider.storage_kind(), &l)
        .await
        .map_err(|_| invalid())?;
    let mut result = flow.public();
    let Ticket { id, expires, paste } = begin_session(c, l.flow != "device_code")?;
    result["session_id"] = json!(id);
    result["expires_in"] = json!(900);
    let state = app.clone();
    app.tasks.spawn(async move {
        let c = &state.credentials;
        let complete = flow.complete(&c.client, paste, l.flow == "loopback");
        let grant = tokio::select! {
            () = state.stop.cancelled() => return,
            result = tokio::time::timeout_at(expires, complete) => result,
        };
        let result = if let Ok(Ok(g)) = grant {
            let s = state.clone();
            tokio::task::spawn_blocking(move || {
                s.credentials
                    .install(
                        provider,
                        &g.credentials,
                        g.id_token,
                        g.registration,
                        owlagent_protocol::AccountOrigin::Native,
                    )
                    .map(|meta| meta.account_id)
            })
            .await
            .ok()
            .and_then(Result::ok)
        } else {
            None
        };
        finish_session(
            c,
            &id,
            if let Some(account) = result {
                json!({"status":"complete","account_id":account})
            } else {
                json!({"status":"failed"})
            },
        );
        state.hub.invalidate("account", &id);
    });
    Ok(Json(result))
}
pub async fn callback(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(q): Json<Callback>,
) -> ApiResult<Code> {
    let tx = app
        .credentials
        .sessions
        .lock()
        .unwrap()
        .get_mut(&id)
        .filter(|s| s.expires > Instant::now())
        .and_then(|s| s.callback.take())
        .ok_or_else(|| fail(Code::CONFLICT))?;
    tx.send(q.url).map_err(|_| fail(Code::CONFLICT))?;
    Ok(Code::ACCEPTED)
}
pub async fn status(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let sessions = app.credentials.sessions.lock().unwrap();
    let s = sessions
        .get(&id)
        .filter(|s| s.expires > Instant::now())
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    Ok(Json(s.state.clone()))
}
