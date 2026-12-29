//! The SDK follows validated redirects; this transport performs only one hop.
use crate::{config::WebSearchConfig, http::Shared};
use axum::body::Bytes;
use futures_util::{StreamExt, stream};
use owlagent::{
    BoxFuture, SearchHit, WebProvider, WebRequest,
    core::{ErrorKind, PrivateNetworkAccess, SafeFailure},
    harness::{
        capability::media::{MediaUrlFetcher, MediaUrlHop},
        web::{ScrapeRoute, WebHop},
    },
    model::adapters::{GuardedResolver, check_literal},
};
use reqwest::{Client, Response, Url, header};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

pub struct ServerWebProvider(Option<Search>);

struct Search {
    endpoint: Url,
    transport: SearchTransport,
}

enum SearchTransport {
    Tavily(String),
    Brave(String),
    Exa(String),
    Searxng,
}

impl ServerWebProvider {
    pub fn bind(
        app: &Shared,
        config: Option<&WebSearchConfig>,
    ) -> anyhow::Result<Arc<dyn WebProvider>> {
        let search = match config {
            None => None,
            Some(WebSearchConfig::Tavily { auth }) => Some(Search {
                endpoint: Url::parse("https://api.tavily.com/search")?,
                transport: SearchTransport::Tavily(app.credentials.secret(auth)?),
            }),
            Some(WebSearchConfig::Brave { auth }) => Some(Search {
                endpoint: Url::parse("https://api.search.brave.com/res/v1/web/search")?,
                transport: SearchTransport::Brave(app.credentials.secret(auth)?),
            }),
            Some(WebSearchConfig::Exa { auth }) => Some(Search {
                endpoint: Url::parse("https://api.exa.ai/search")?,
                transport: SearchTransport::Exa(app.credentials.secret(auth)?),
            }),
            Some(WebSearchConfig::Searxng { endpoint }) => Some(Search {
                endpoint: endpoint.clone(),
                transport: SearchTransport::Searxng,
            }),
        };
        Ok(Arc::new(Self(search)))
    }
}

impl WebProvider for ServerWebProvider {
    fn source(&self) -> &str {
        match self.0.as_ref().map(|s| &s.transport) {
            Some(SearchTransport::Tavily(_)) => "tavily",
            Some(SearchTransport::Brave(_)) => "brave",
            Some(SearchTransport::Exa(_)) => "exa",
            Some(SearchTransport::Searxng) => "searxng",
            None => "local_web",
        }
    }

    fn search_endpoint(&self) -> Option<&str> {
        self.0.as_ref().map(|s| s.endpoint.as_str())
    }

    fn scrape_route(&self) -> Option<ScrapeRoute<'_>> {
        Some(ScrapeRoute::HostChecked)
    }

    fn allows(&self, endpoint: &Url) -> bool {
        http_url(endpoint)
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        policy: &'a WebRequest<'_>,
    ) -> BoxFuture<'a, Result<Vec<SearchHit>, SafeFailure>> {
        Box::pin(async move {
            let search = self.0.as_ref().ok_or_else(failure)?;
            let client = client(
                &search.endpoint,
                policy.private_network_access,
                policy.deadline,
            )?;
            let url = search.endpoint.clone();
            let (request, container, snippet) = match &search.transport {
                SearchTransport::Tavily(key) => (
                    client
                        .post(url)
                        .bearer_auth(key)
                        .json(&json!({"query":query,"max_results":8})),
                    "/results",
                    "content",
                ),
                SearchTransport::Brave(key) => (
                    client
                        .get(url)
                        .header("x-subscription-token", key)
                        .header("api-version", "2023-10-11")
                        .query(&[("q", query), ("count", "8"), ("result_filter", "web")]),
                    "/web/results",
                    "description",
                ),
                SearchTransport::Exa(key) => (
                    client.post(url).header("x-api-key", key).json(
                        &json!({"query":query,"numResults":8,"contents":{"highlights":true}}),
                    ),
                    "/results",
                    "highlights",
                ),
                SearchTransport::Searxng => (
                    client.get(url).query(&[("q", query), ("format", "json")]),
                    "/results",
                    "content",
                ),
            };
            let response = send(
                request.header(header::ACCEPT, "application/json"),
                &policy.cancel,
            )
            .await?;
            if !response.status().is_success() {
                return Err(failure());
            }
            let body = bounded_body(response, policy.max_bytes, &policy.cancel).await?;
            let value: Value = serde_json::from_slice(&body).map_err(|_| failure())?;
            let results = value.pointer(container).and_then(Value::as_array);
            if results.is_none() && !matches!(search.transport, SearchTransport::Brave(_)) {
                return Err(failure());
            }
            Ok(results
                .into_iter()
                .flatten()
                .filter_map(|item| {
                    let url = Url::parse(item.get("url")?.as_str()?).ok()?;
                    if !http_url(&url) || url.as_str().len() > 4096 {
                        return None;
                    }
                    let text = item
                        .get(snippet)
                        .and_then(|field| {
                            field
                                .as_str()
                                .or_else(|| field.as_array()?.first()?.as_str())
                        })
                        .unwrap_or_default();
                    Some(SearchHit {
                        url: url.into(),
                        title: item
                            .get("title")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .chars()
                            .take(256)
                            .collect(),
                        snippet: text.chars().take(1536).collect(),
                    })
                })
                .take(8)
                .collect())
        })
    }

    fn scrape_hop<'a>(
        &'a self,
        destination: &'a Url,
        policy: &'a WebRequest<'_>,
    ) -> BoxFuture<'a, Result<WebHop, SafeFailure>> {
        Box::pin(async move {
            let client = client(destination, policy.private_network_access, policy.deadline)?;
            let response = send(
                client
                    .get(destination.clone())
                    .header(header::ACCEPT, "text/html, text/plain"),
                &policy.cancel,
            )
            .await?;
            if let Some(location) = redirect(&response)? {
                return Ok(WebHop::Redirect(location));
            }
            let mime = media_type(&response)?;
            if !matches!(mime.as_str(), "text/html" | "text/plain") {
                return Err(failure());
            }
            let bytes = bounded_body(response, policy.max_bytes, &policy.cancel).await?;
            let text = if mime == "text/html" {
                html_text(&bytes, policy.max_bytes / 2)?
            } else {
                String::from_utf8(bytes).map_err(|_| failure())?
            };
            Ok(WebHop::Body(Box::pin(stream::once(async {
                Ok(Bytes::from(text))
            }))))
        })
    }
}

pub struct DirectMediaFetcher;

impl MediaUrlFetcher for DirectMediaFetcher {
    fn allows(&self, url: &Url, access: PrivateNetworkAccess) -> bool {
        http_url(url) && check_literal(url, access).is_ok()
    }

    fn fetch<'a>(
        &'a self,
        url: &'a Url,
        access: PrivateNetworkAccess,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<MediaUrlHop, SafeFailure>> {
        Box::pin(async move {
            let client = client(url, access, Instant::now() + Duration::from_secs(30))?;
            let response = send(client.get(url.clone()), &cancel).await?;
            if let Some(location) = redirect(&response)? {
                return Ok(MediaUrlHop::Redirect(location));
            }
            Ok(MediaUrlHop::Body {
                media_type: media_type(&response)?,
                chunks: Box::pin(
                    response
                        .bytes_stream()
                        .map(|chunk| chunk.map_err(|_| failure())),
                ),
            })
        })
    }
}

pub fn http_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
}

fn client(
    url: &Url,
    access: PrivateNetworkAccess,
    deadline: Instant,
) -> Result<Client, SafeFailure> {
    if !http_url(url) || check_literal(url, access).is_err() {
        return Err(failure());
    }
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(GuardedResolver(access)))
        .timeout(deadline.saturating_duration_since(Instant::now()))
        .build()
        .map_err(|_| failure())
}

async fn send(
    request: reqwest::RequestBuilder,
    cancel: &CancellationToken,
) -> Result<Response, SafeFailure> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(failure()),
        reply = request.send() => reply.map_err(|_| failure()),
    }
}

fn redirect(response: &Response) -> Result<Option<String>, SafeFailure> {
    if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
        return response
            .headers()
            .get(header::LOCATION)
            .and_then(|location| location.to_str().ok())
            .map(|location| Some(location.to_owned()))
            .ok_or_else(failure);
    }
    if response.status().is_success() {
        Ok(None)
    } else {
        Err(failure())
    }
}

fn media_type(response: &Response) -> Result<String, SafeFailure> {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(|mime| mime.trim().to_ascii_lowercase())
        .filter(|mime| !mime.is_empty())
        .ok_or_else(failure)
}

async fn bounded_body(
    response: Response,
    max: usize,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, SafeFailure> {
    if response
        .content_length()
        .is_some_and(|size| size > max as u64)
    {
        return Err(failure());
    }
    let mut stream = response.bytes_stream();
    let mut result = Vec::new();
    loop {
        let next = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(failure()),
            next = stream.next() => next,
        };
        let Some(chunk) = next else { return Ok(result) };
        let chunk = chunk.map_err(|_| failure())?;
        if chunk.len() > max - result.len() {
            return Err(failure());
        }
        result.extend_from_slice(&chunk);
    }
}

fn html_text(bytes: &[u8], max: usize) -> Result<String, SafeFailure> {
    use html5gum::{DefaultEmitter, State, Token, Tokenizer, naive_next_state};
    let mut emitter = DefaultEmitter::default();
    emitter.naively_switch_states(true);
    let mut result = String::new();
    let mut hidden = None;
    let mut space = false;
    let block = |name: &[u8]| {
        matches!(
            name,
            b"address"
                | b"article"
                | b"aside"
                | b"blockquote"
                | b"br"
                | b"dd"
                | b"div"
                | b"dl"
                | b"dt"
                | b"h1"
                | b"h2"
                | b"h3"
                | b"h4"
                | b"h5"
                | b"h6"
                | b"li"
                | b"main"
                | b"p"
                | b"pre"
                | b"section"
                | b"td"
                | b"th"
                | b"title"
                | b"tr"
        )
    };
    // This tokenizer projects text; it never builds a browser DOM or loads resources.
    for token in Tokenizer::new_with_emitter(bytes, emitter) {
        match token.map_err(|_| failure())? {
            Token::StartTag(tag)
                if matches!(
                    naive_next_state(tag.name.as_ref()),
                    Some(State::ScriptData | State::RawText)
                ) =>
            {
                hidden = Some(tag.name);
                space = !result.is_empty();
            }
            Token::EndTag(tag) if hidden.as_ref() == Some(&tag.name) => hidden = None,
            Token::StartTag(tag) if block(tag.name.as_ref()) => space = !result.is_empty(),
            Token::EndTag(tag) if block(tag.name.as_ref()) => space = !result.is_empty(),
            Token::String(text) if hidden.is_none() => {
                for c in String::from_utf8_lossy(text.value.as_ref()).chars() {
                    if c.is_whitespace() {
                        space = !result.is_empty();
                    } else {
                        if result.len() + c.len_utf8() + usize::from(space) > max {
                            return Ok(result);
                        }
                        if std::mem::take(&mut space) {
                            result.push(' ');
                        }
                        result.push(c);
                    }
                }
            }
            _ => {}
        }
    }
    Ok(result)
}

fn failure() -> SafeFailure {
    SafeFailure::new(
        ErrorKind::CapabilityOrLifecycle,
        "web_transport_unavailable",
        "The web request was denied or could not return usable bounded content.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::get};

    #[tokio::test]
    async fn media_hop_checks_literal_access_and_never_follows_automatically() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route(
                        "/redirect",
                        get(|| async { axum::response::Redirect::temporary("/image") }),
                    )
                    .route(
                        "/image",
                        get(|| async { ([(header::CONTENT_TYPE, "image/png")], "fixture") }),
                    ),
            )
            .await
            .unwrap();
        });
        let url = Url::parse(&format!("{origin}/redirect")).unwrap();
        let cancel = CancellationToken::new();
        assert!(
            DirectMediaFetcher
                .fetch(&url, PrivateNetworkAccess::Deny, cancel.clone())
                .await
                .is_err()
        );
        assert!(
            matches!(DirectMediaFetcher.fetch(&url, PrivateNetworkAccess::AllowLocal, cancel.clone()).await.unwrap(), MediaUrlHop::Redirect(path) if path == "/image")
        );
        let MediaUrlHop::Body {
            media_type,
            mut chunks,
        } = DirectMediaFetcher
            .fetch(
                &url.join("/image").unwrap(),
                PrivateNetworkAccess::AllowLocal,
                cancel,
            )
            .await
            .unwrap()
        else {
            panic!("expected image")
        };
        assert_eq!(media_type, "image/png");
        assert_eq!(chunks.next().await.unwrap().unwrap(), "fixture");
        server.abort();
    }

    #[test]
    fn html_extraction_drops_markup_and_raw_text_and_limits_output() {
        let html = b"<main>Heading<script>script text</script><style>css</style><p>Readable <b>passage</b> &amp; more.</main>";
        let text = html_text(html, 1024).unwrap();
        assert_eq!(text, "Heading Readable passage & more.");
        assert!(!text.contains("script") && !text.contains("css") && !text.contains('<'));
        assert_eq!(html_text(html, 4).unwrap(), "Head");
    }
}

#[cfg(test)]
#[test]
fn extracts_large_html_at_a_utf8_boundary() {
    const CAP: usize = 512 * 1024;
    let html = format!("<p>{}éé</p><script>hidden()</script>", "x".repeat(CAP - 3));
    let text = html_text(html.as_bytes(), CAP).unwrap();
    assert_eq!(text.len(), CAP - 1);
    assert!(text.ends_with('é'));
    assert_eq!(html_text(b"<p>hello</p> <p>world</p>", 6).unwrap(), "hello");
}
