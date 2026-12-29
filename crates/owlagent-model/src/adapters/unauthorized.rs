use std::collections::BTreeSet;

use reqwest::header::{HeaderMap, WWW_AUTHENTICATE};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    DispatchDisposition, DispatchError, PrimaryFailureCause,
    oauth::{OAuthError, RecoveryTicket},
};

use super::{
    google::VERTEX_DIALECT,
    http::{HttpRejection, account_refusal_envelope, extract_http_cause, non_consumption_envelope},
    replay::ReplayAttempt,
};

/// One bounded OAuth API rejection. It never becomes a stream frame or public error body.
pub(super) struct Unauthorized {
    body: Option<Value>,
    cause: PrimaryFailureCause,
    invalid_token: bool,
    account_refused: bool,
    replayable_body: bool,
    ticket: RecoveryTicket,
}

impl Unauthorized {
    pub(super) async fn read(
        response: HttpRejection,
        attempt: &ReplayAttempt,
        replayable_body: bool,
        ticket: RecoveryTicket,
        dialect: &str,
    ) -> Result<Box<Self>, DispatchError> {
        let challenged = invalid_token_challenge(response.headers());
        let status = response.status();
        let streaming = response.is_sse();
        let (body, (cause, invalid_token, account_refused)) = response
            .read(attempt, |body, bytes| {
                let cause = extract_http_cause(status, body);
                let invalid_token = challenged
                    && cause.is_account_refusal()
                    && (bytes.is_empty()
                        || body
                            .is_some_and(|value| authentication_envelope(value, bytes, dialect)));
                (
                    cause,
                    invalid_token,
                    !streaming && account_refusal_envelope(dialect, cause, body, bytes),
                )
            })
            .await?;
        Ok(Box::new(Self {
            body: if invalid_token { None } else { body },
            cause,
            invalid_token,
            account_refused,
            replayable_body,
            ticket,
        }))
    }

    pub(super) fn into_error(
        self,
        attempt: &ReplayAttempt,
        rejected: impl FnOnce(Option<Value>, PrimaryFailureCause) -> DispatchError,
    ) -> DispatchError {
        if self.invalid_token {
            self.ticket.note_rejection();
            let mut error = DispatchError {
                cause: Some(self.cause),
                failure: Box::new(OAuthError::Reauthenticate.into()),
                disposition: DispatchDisposition::NeverStarted,
            };
            if self.replayable_body && attempt.can_recover() {
                attempt.record(self.ticket);
                error.disposition = DispatchDisposition::ReplayableNeverStarted;
            }
            return error;
        }
        let mut error = rejected(self.body, self.cause);
        if self.account_refused && matches!(error.disposition, DispatchDisposition::Uncertain) {
            error.disposition = DispatchDisposition::NeverStarted;
        }
        error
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
    code: Option<Value>,
    status: Option<String>,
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

fn authentication_envelope(value: &Value, bytes: &[u8], dialect: &str) -> bool {
    // Serde also accepts positional arrays for structs; these are not OAuth error objects.
    if !matches!(
        value.get("error"),
        Some(Value::String(_) | Value::Object(_))
    ) || !non_consumption_envelope(bytes)
    {
        return false;
    }
    let Ok(envelope) = serde_json::from_slice::<AuthenticationEnvelope>(bytes) else {
        return false;
    };
    match envelope.error {
        AuthenticationRejection::Code(code) => code == "invalid_token",
        AuthenticationRejection::Details(details) => match details.code {
            None => true,
            Some(Value::String(code)) => matches!(
                code.as_str(),
                "invalid_token" | "invalid_api_key" | "token_expired"
            ),
            Some(Value::Number(code)) if dialect == VERTEX_DIALECT => {
                code.as_u64() == Some(401) && details.status.as_deref() == Some("UNAUTHENTICATED")
            }
            _ => false,
        },
    }
}
