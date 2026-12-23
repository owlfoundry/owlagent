use reqwest::{
    Response, StatusCode,
    header::{AUTHORIZATION, HeaderMap, WWW_AUTHENTICATE},
};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::{
    DispatchError, DispatchFailure,
    oauth::{OAuthError, RecoveryTicket},
};

use super::super::http::{after_send, read_error};
use super::{Decoder, Frame, events::Events, rejection, replay::ReplayAttempt};

/// One bounded OAuth API rejection. It never becomes a stream frame or public error body.
pub(super) struct Unauthorized {
    body: Option<Value>,
    invalid_token: bool,
    replayable_body: bool,
    ticket: RecoveryTicket,
}

impl Unauthorized {
    pub(super) async fn read(
        response: Response,
        limit: usize,
        attempt: &ReplayAttempt,
        replayable_body: bool,
        ticket: RecoveryTicket,
        sent_headers: &HeaderMap,
    ) -> Result<Box<Self>, DispatchError> {
        let challenged = invalid_token_challenge(response.headers());
        let bytes = read_error(response, limit, &attempt.io)
            .await
            .map_err(after_send)?;
        let mut body: Option<Value> = serde_json::from_slice(&bytes).ok();
        let invalid_token = challenged
            && (bytes.is_empty()
                || body
                    .as_ref()
                    .is_some_and(|value| authentication_envelope(value, &bytes)));
        if invalid_token {
            body = None;
        } else if let Some(body) = &mut body {
            for token in attempt.presented_tokens(sent_headers.get(AUTHORIZATION)) {
                redact_echo(body, token);
            }
        }
        Ok(Box::new(Self {
            body,
            invalid_token,
            replayable_body,
            ticket,
        }))
    }

    pub(super) fn into_error(
        self,
        decoder: &mut Decoder,
        attempt: &ReplayAttempt,
    ) -> DispatchError {
        if self.invalid_token {
            self.ticket.note_rejection();
            let mut error = DispatchError {
                failure: Box::new(OAuthError::Reauthenticate.into()),
                disposition: DispatchFailure::NeverStarted,
            };
            if self.replayable_body && attempt.can_recover() {
                attempt.record(self.ticket);
                error.disposition = DispatchFailure::ReplayableNeverStarted;
            }
            return error;
        }
        let mut error = rejection::error(Some(StatusCode::UNAUTHORIZED), None, None);
        if let Some(Value::Object(mut body)) = self.body {
            preserve_observation_fields(&mut body, matches!(decoder, Decoder::Chat(_)));
            body.insert("type".into(), Value::String("error".into()));
            let mut events = Events::new();
            decoder.decode(Frame::Json(Value::Object(body)), &mut events);
            if let Some(observed) = super::observation(&events) {
                error.disposition = DispatchFailure::UncertainObserved(Box::new(observed));
            }
        }
        error
    }
}

fn preserve_observation_fields(body: &mut Map<String, Value>, chat: bool) {
    if body.get("id").is_none_or(Value::is_null)
        && let Some(id) = body.remove("response_id")
    {
        body.insert("id".into(), id);
    }
    let Some(Value::Object(mut nested)) = body.remove("response") else {
        return;
    };
    // Responses decodes a nested response; Chat decodes the outer envelope.
    // A gateway can report usage beside a nested ID, or vice versa.
    let (target, source) = if chat {
        (&mut *body, &mut nested)
    } else {
        (&mut nested, &mut *body)
    };
    for field in ["id", "usage", "model", "service_tier", "output"] {
        if target.get(field).is_none_or(Value::is_null)
            && let Some(value) = source.remove(field)
        {
            target.insert(field.into(), value);
        }
    }
    if !chat {
        body.insert("response".into(), Value::Object(nested));
    }
}

/// Accept one unambiguous Bearer challenge naming `invalid_token`.
fn invalid_token_challenge(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(WWW_AUTHENTICATE).iter();
    let Some((scheme, mut params)) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
    else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("Bearer") || values.next().is_some() {
        return false;
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut invalid_token = false;
    loop {
        let Some((key, value)) = params.split_once('=') else {
            return false;
        };
        let key = key.trim().to_ascii_lowercase();
        if !http_token(&key) || !seen.insert(key.clone()) {
            return false;
        }
        let Some((value, rest)) = auth_param(value.trim_start()) else {
            return false;
        };
        if key == "error" {
            invalid_token = value == "invalid_token";
        }
        let rest = rest.trim_start();
        if rest.is_empty() {
            return invalid_token;
        }
        let Some(next) = rest.strip_prefix(',') else {
            return false;
        };
        params = next;
    }
}

fn http_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn auth_param(input: &str) -> Option<(String, &str)> {
    if let Some(quoted) = input.strip_prefix('"') {
        let mut escaped = false;
        let mut value = String::new();
        for (i, ch) in quoted.char_indices() {
            match ch {
                '\\' if !escaped => {
                    escaped = true;
                    continue;
                }
                '"' if !escaped => return Some((value, &quoted[i + 1..])),
                ch if ch.is_ascii_control() && ch != '\t' => return None,
                ch => value.push(ch),
            }
            escaped = false;
        }
        None
    } else {
        let (value, rest) = input.split_at(input.find(',').unwrap_or(input.len()));
        let value = value.trim_end();
        http_token(value).then(|| (value.to_owned(), rest))
    }
}

#[derive(Deserialize)]
struct AuthenticationEnvelope {
    error: AuthenticationRejection,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AuthenticationRejection {
    Code(String),
    Details(AuthenticationDetails),
}

#[derive(Deserialize)]
struct AuthenticationDetails {
    code: Option<String>,
    #[serde(rename = "type")]
    _kind: Option<String>,
    #[serde(rename = "message")]
    _message: Option<String>,
    #[serde(rename = "param")]
    _param: Option<String>,
    #[serde(rename = "error_description")]
    _description: Option<String>,
    #[serde(rename = "error_uri")]
    _uri: Option<String>,
}

fn authentication_envelope(value: &Value, bytes: &[u8]) -> bool {
    // Explicit zero usage is still evidence, not an authentication-only rejection.
    if rejection::consumption_fields(value)
        || rejection::consumption_fields(&value["error"])
        || !rejection::unique_object(bytes)
    {
        return false;
    }
    let Ok(envelope) = serde_json::from_slice::<AuthenticationEnvelope>(bytes) else {
        return false;
    };
    match envelope.error {
        AuthenticationRejection::Code(code) => code == "invalid_token",
        AuthenticationRejection::Details(details) => details.code.as_deref().is_none_or(|code| {
            matches!(code, "invalid_token" | "invalid_api_key" | "token_expired")
        }),
    }
}

fn redact_echo(value: &mut Value, token: &str) {
    match value {
        Value::String(text) if text.contains(token) => *value = Value::Null,
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| redact_echo(value, token)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|value| redact_echo(value, token)),
        _ => (),
    }
}
