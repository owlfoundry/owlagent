use std::collections::BTreeSet;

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

/// Require agreement among every Bearer challenge, without interpreting other schemes.
fn invalid_token_challenge(headers: &HeaderMap) -> bool {
    let Ok(values) = headers
        .get_all(WWW_AUTHENTICATE)
        .iter()
        .map(|value| value.to_str())
        .collect::<Result<Vec<_>, _>>()
    else {
        return false;
    };
    // Repeated list fields are equivalent to one comma-separated value (RFC 9110).
    let values = values.join(",");
    let mut found = false;
    let mut quoted = false;
    let mut escaped = false;
    let mut members = values
        .split(|ch| {
            if escaped {
                escaped = false;
            } else if quoted && ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                quoted = !quoted;
            } else if ch == ',' && !quoted {
                return true;
            }
            false
        })
        .map(str::trim)
        .filter(|member| !member.is_empty())
        .peekable();
    while let Some(member) = members.next() {
        let scheme_end = member
            .bytes()
            .position(|byte| !token_char(byte))
            .unwrap_or(member.len());
        let (scheme, rest) = member.split_at(scheme_end);
        let bearer = scheme.eq_ignore_ascii_case("Bearer");
        let mut seen = BTreeSet::new();
        let mut invalid_token = false;
        if bearer
            && (!rest.starts_with(' ')
                || !bearer_param(rest.trim_start_matches(' '), &mut seen, &mut invalid_token))
        {
            return false;
        }
        // A token followed by '=' is another auth-param, not a new scheme.
        while let Some(param) = members.next_if(|member| {
            member
                .split_once('=')
                .is_some_and(|(key, _)| http_token(key.trim_end()))
        }) {
            if bearer && !bearer_param(param, &mut seen, &mut invalid_token) {
                return false;
            }
        }
        if bearer {
            if !invalid_token {
                return false;
            }
            found = true;
        }
    }
    found && !quoted
}

fn bearer_param(param: &str, seen: &mut BTreeSet<String>, invalid_token: &mut bool) -> bool {
    let Some((key, value)) = param.split_once('=') else {
        return false;
    };
    let key = key.trim_end().to_ascii_lowercase();
    if !http_token(&key) || !seen.insert(key.clone()) {
        return false;
    }
    let Some((value, rest)) = auth_param(value.trim_start()) else {
        return false;
    };
    if key == "error" {
        *invalid_token = value == "invalid_token";
    }
    rest.trim().is_empty()
}

fn http_token(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(token_char)
}

fn token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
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
        http_token(input).then(|| (input.to_owned(), ""))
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
    // Serde also accepts positional arrays for structs; these are not OAuth error objects.
    if !matches!(
        value.get("error"),
        Some(Value::String(_) | Value::Object(_))
    ) || !rejection::non_consumption_envelope(bytes)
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
