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

use super::super::{
    endpoint::IoScope,
    http::{after_send, read_error},
};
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
        io: &IoScope,
        replayable_body: bool,
        ticket: RecoveryTicket,
        sent_headers: &HeaderMap,
    ) -> Result<Box<Self>, DispatchError> {
        let challenged = invalid_token_challenge(response.headers());
        let bytes = read_error(response, limit, io).await.map_err(after_send)?;
        let invalid_token = challenged && (bytes.is_empty() || authentication_envelope(&bytes));
        let mut body = (!invalid_token)
            .then(|| serde_json::from_slice(&bytes).ok())
            .flatten();
        if let Some(body) = &mut body
            && let Some(token) = sent_headers
                .get(AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("Bearer "))
        {
            redact_echo(body, token);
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

/// RFC 6750 §3: accept one unambiguous Bearer challenge naming `invalid_token`.
/// Unsupported or ambiguous challenge syntax leaves dispatch unresolved.
fn invalid_token_challenge(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(WWW_AUTHENTICATE).iter();
    let Some((scheme, params)) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
    else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("Bearer") || values.next().is_some() {
        return false;
    }
    let mut found = false;
    for param in params.split(',') {
        let Some((key, value)) = param.trim().split_once('=') else {
            return false;
        };
        let Some(value) = value
            .strip_prefix('"')
            .and_then(|value| value.strip_suffix('"'))
        else {
            return false;
        };
        if value.contains(['"', '\\']) {
            return false;
        }
        match key {
            "error" if !found && value == "invalid_token" => found = true,
            "realm" | "error_description" | "error_uri" | "scope" => (),
            _ => return false,
        }
    }
    found
}

// Typed decoding rejects duplicate and unrecognized fields. In particular, even
// explicit zero usage prevents an authentication-only proof.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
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

fn authentication_envelope(bytes: &[u8]) -> bool {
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
