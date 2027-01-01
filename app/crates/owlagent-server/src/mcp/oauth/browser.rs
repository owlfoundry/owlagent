//! Same-listener callback for an OAuth login initiated by the Owner `WebUI`.
use super::{CallbackBinding, random};
use crate::http::{Shared, callback_origin_allowed};
use anyhow::{Result, ensure};
use axum::{
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode as Code, Uri, header},
    response::{Html, IntoResponse, Response},
};
use std::{collections::HashMap, sync::Mutex, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{sync::oneshot, time::Instant};
use url::{Position, Url, form_urlencoded};

pub(crate) const WEB_CALLBACK: &str = "/oauth/mcp/callback";
pub(super) const TTL: Duration = Duration::from_mins(10);

#[derive(Default)]
pub(super) struct Attempts(Mutex<HashMap<String, Attempt>>);
struct Attempt {
    binding: CallbackBinding,
    nonce: String,
    expires: Instant,
    response: oneshot::Sender<Result<String>>,
}

pub(super) fn redirect(app: &Shared, headers: &HeaderMap) -> Result<Url, Code> {
    if !app.auth.owner_webui(headers)
        || headers
            .get("x-owlagent-csrf")
            .is_none_or(|value| value != "1")
    {
        return Err(Code::FORBIDDEN);
    }
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .ok_or(Code::FORBIDDEN)?;
    let url = Url::parse(origin).map_err(|_| Code::FORBIDDEN)?;
    if url.origin().ascii_serialization() != origin || !matches_origin(app, headers, &url) {
        return Err(Code::FORBIDDEN);
    }
    url.join(WEB_CALLBACK).map_err(|_| Code::FORBIDDEN)
}

fn matches_origin(app: &Shared, headers: &HeaderMap, url: &Url) -> bool {
    callback_origin_allowed(app, url)
        && headers
            .get(header::HOST)
            .and_then(|host| host.to_str().ok())
            .is_some_and(|host| {
                host.eq_ignore_ascii_case(&url[Position::BeforeHost..Position::AfterPort])
            })
        && headers
            .get(header::ORIGIN)
            .is_none_or(|value| value == url.origin().ascii_serialization().as_str())
}

fn cookie(name: &str, value: &str, age: u64, secure: bool) -> HeaderValue {
    let secure = if secure { "; Secure" } else { "" };
    HeaderValue::from_str(&format!(
        "{name}={value}; Path={WEB_CALLBACK}; Max-Age={age}; HttpOnly; SameSite=Lax{secure}"
    ))
    .expect("generated state and nonce are base64url")
}

impl Attempts {
    pub(super) fn insert(
        &self,
        binding: CallbackBinding,
        expires: Instant,
    ) -> Result<(HeaderValue, oneshot::Receiver<Result<String>>)> {
        let nonce = random()?;
        let name = format!("owl_mcp_{}", binding.state);
        let cookie = cookie(
            &name,
            &nonce,
            TTL.as_secs(),
            binding.redirect.scheme() == "https",
        );
        let (response, receive) = oneshot::channel();
        let mut attempts = self.0.lock().unwrap();
        attempts.retain(|_, attempt| attempt.expires > Instant::now());
        ensure!(attempts.len() < 64, Code::TOO_MANY_REQUESTS);
        attempts.insert(
            binding.state.clone(),
            Attempt {
                binding,
                nonce,
                expires,
                response,
            },
        );
        Ok((cookie, receive))
    }

    pub(super) fn remove(&self, state: &str) {
        self.0.lock().unwrap().remove(state);
    }

    fn complete(&self, app: &Shared, headers: &HeaderMap, query: &str) -> Option<HeaderValue> {
        if query.len() > 8192 {
            return None;
        }
        let state = form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "state")?
            .1;
        let name = format!("owl_mcp_{state}");
        let value = headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|header| header.to_str().ok())
            .flat_map(|field| field.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find_map(|(key, value)| (key == name).then_some(value))?;
        let mut attempts = self.0.lock().unwrap();
        let attempt = attempts.get(state.as_ref())?;
        if attempt.expires <= Instant::now()
            || !bool::from(attempt.nonce.as_bytes().ct_eq(value.as_bytes()))
            || !matches_origin(app, headers, &attempt.binding.redirect)
        {
            return None;
        }
        let full = format!("{}?{query}", attempt.binding.redirect);
        let response = attempt.binding.response(&full).ok()?;
        let attempt = attempts.remove(state.as_ref())?;
        let _ = attempt.response.send(response.into_code());
        Some(cookie(
            &name,
            "",
            0,
            attempt.binding.redirect.scheme() == "https",
        ))
    }
}

pub(crate) async fn callback(State(app): State<Shared>, headers: HeaderMap, uri: Uri) -> Response {
    if let Some(clear) = uri
        .query()
        .and_then(|query| app.mcp.oauth.browser.complete(&app, &headers, query))
    {
        (
            Code::OK,
            [(header::SET_COOKIE, clear)],
            Html("Authorization response received. Return to OwlAgent."),
        )
            .into_response()
    } else {
        (
            Code::BAD_REQUEST,
            Html("Invalid or expired authorization response. Start again in OwlAgent."),
        )
            .into_response()
    }
}
