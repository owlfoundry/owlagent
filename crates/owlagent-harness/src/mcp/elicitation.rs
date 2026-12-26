use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use owlagent_core::BoxFuture;
use owlagent_core::{OperationId, SafeFailure};
use owlagent_model::CancellationToken;
use serde_json::{Map, Value, json};
use time::OffsetDateTime;

use crate::{
    json_size,
    schema::{SchemaValidator, fingerprint},
};

use super::{McpIdentity, McpUse, Server, bounded_id, denied, unavailable};

#[derive(Clone)]
pub struct InteractionScope {
    pub binding: McpIdentity,
    pub operation: OperationId,
    /// The exact task handle, or the original request's logical interaction round.
    pub task: Option<String>,
    pub round: Option<u32>,
    pub deadline: OffsetDateTime,
    pub lease: Arc<crate::tools::ExecutionLease>,
}

pub struct Elicitation {
    pub key: String,
    pub message: String,
    pub kind: PromptKind,
}

pub enum PromptKind {
    Form {
        schema: Value,
    },
    Url {
        full_url: String,
        display_host: String,
    },
}

pub enum AnswerKind {
    Accept(Option<Value>),
    Decline,
    Cancel,
    Expired,
}

pub struct Answer {
    pub key: String,
    pub response: AnswerKind,
}

pub trait InteractionHost: Send + Sync {
    /// Approve only bounded, non-sensitive forms for this server/account and use. The Host
    /// presents these prompts as untrusted server content, never as Harness instructions.
    fn allows_prompt(&self, scope: &InteractionScope, prompt: &Elicitation) -> bool;
    /// Full replacement of the exact interaction group. An empty replacement closes it.
    /// Task interactions remain scoped even when the originating Run is no longer active.
    /// Fence writes by the current lease; an abandoned replacement cannot overwrite a newer one.
    fn replace<'a>(
        &'a self,
        scope: &'a InteractionScope,
        prompts: &'a [Elicitation],
    ) -> BoxFuture<'a, Result<(), SafeFailure>>;
    /// Wait for at least one answer or expiry for the requested keys. The Host enforces
    /// respondent identity, scope and expiry. Retain authorization evidence for each answer
    /// until the Harness retires its key, even if the UI already marks the answer submitted.
    fn answers<'a>(
        &'a self,
        scope: &'a InteractionScope,
        keys: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Vec<Answer>, SafeFailure>>;
    fn answer_is_current(&self, scope: &InteractionScope, answer: &Answer) -> bool;
}

pub(super) struct Offered {
    pub prompts: Vec<Elicitation>,
    validators: BTreeMap<String, Option<SchemaValidator>>,
}

impl Offered {
    pub fn new(
        server: &Server,
        host: &dyn InteractionHost,
        scope: &InteractionScope,
        requests: &Map<String, Value>,
    ) -> Result<Self, SafeFailure> {
        if requests.len() > 16 {
            return Err(denied());
        }
        let mut prompts = Vec::new();
        let mut validators = BTreeMap::new();
        for (key, request) in requests {
            if !bounded_id(key) || request["method"] != "elicitation/create" {
                return Err(denied());
            }
            let params = &request["params"];
            let message = params["message"]
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= 4096)
                .ok_or_else(denied)?;
            let (kind, validator) = match params["mode"].as_str() {
                Some("url") => {
                    let raw = params["url"]
                        .as_str()
                        .filter(|s| s.len() <= 4096)
                        .ok_or_else(denied)?;
                    let url = crate::egress::checked_url(raw, server.allowed_hosts.as_ref())
                        .map_err(|_| denied())?;
                    if url.scheme() != "https" || !server.allows(McpUse::ElicitationUrl(&url)) {
                        return Err(denied());
                    }
                    (
                        PromptKind::Url {
                            full_url: raw.into(),
                            display_host: url.host_str().ok_or_else(denied)?.into(),
                        },
                        None,
                    )
                }
                None | Some("form") if params.get("mode").is_none() || params["mode"] == "form" => {
                    let schema = &params["requestedSchema"];
                    if !supported_form(schema) {
                        return Err(denied());
                    }
                    let validator = server
                        .host
                        .schema_compiler()
                        .and_then(|compiler| compiler.compile(&fingerprint(schema), schema))
                        .ok_or_else(denied)?;
                    (
                        PromptKind::Form {
                            schema: schema.clone(),
                        },
                        Some(validator),
                    )
                }
                _ => return Err(denied()),
            };
            let prompt = Elicitation {
                key: key.clone(),
                message: message.into(),
                kind,
            };
            if !host.allows_prompt(scope, &prompt) {
                return Err(denied());
            }
            validators.insert(key.clone(), validator);
            prompts.push(prompt);
        }
        Ok(Self {
            prompts,
            validators,
        })
    }

    pub fn answer(
        &self,
        host: &dyn InteractionHost,
        scope: &InteractionScope,
        item: &Answer,
    ) -> Option<Value> {
        if !scope.lease.is_current()
            || OffsetDateTime::now_utc() >= scope.deadline
            || !host.answer_is_current(scope, item)
        {
            return None;
        }
        let validator = self.validators.get(&item.key)?;
        match (&item.response, validator) {
            (AnswerKind::Accept(Some(value)), Some(validate))
                if value.is_object()
                    && json_size::compact_bytes(value, 8192).is_some()
                    && validate(value) =>
            {
                Some(json!({"action":"accept", "content":value}))
            }
            (AnswerKind::Accept(None), None) => Some(json!({"action":"accept"})),
            (AnswerKind::Decline, _) => Some(json!({"action":"decline"})),
            (AnswerKind::Cancel, _) => Some(json!({"action":"cancel"})),
            _ => None,
        }
    }
}

fn supported_form(schema: &Value) -> bool {
    if schema["type"] != "object" || json_size::compact_bytes(schema, 8192).is_none() {
        return false;
    }
    let root = [
        "type",
        "title",
        "description",
        "properties",
        "required",
        "additionalProperties",
    ];
    let fields = [
        "type",
        "title",
        "description",
        "default",
        "enum",
        "minimum",
        "maximum",
        "minLength",
        "maxLength",
    ];
    schema
        .as_object()
        .is_some_and(|map| map.keys().all(|key| root.contains(&key.as_str())))
        && !matches!(schema.get("additionalProperties"), Some(value) if value != false)
        && schema["properties"].as_object().is_some_and(|properties| {
            properties.len() <= 16
                && properties.values().all(|field| {
                    matches!(
                        field["type"].as_str(),
                        Some("string" | "integer" | "number" | "boolean")
                    ) && field
                        .as_object()
                        .is_some_and(|map| map.keys().all(|key| fields.contains(&key.as_str())))
                })
        })
}

pub(super) struct DirectAnswers {
    scope: InteractionScope,
    offered: Offered,
    answers: BTreeMap<String, Answer>,
}

impl DirectAnswers {
    pub fn revalidate(
        &self,
        host: &dyn InteractionHost,
    ) -> Result<Map<String, Value>, SafeFailure> {
        self.answers
            .iter()
            .map(|(key, answer)| {
                self.offered
                    .answer(host, &self.scope, answer)
                    .map(|value| (key.clone(), value))
                    .ok_or_else(denied)
            })
            .collect()
    }

    pub async fn close(self, host: &dyn InteractionHost) {
        clear(host, &self.scope).await;
    }
}

pub(super) async fn direct(
    server: &Server,
    scope: InteractionScope,
    result: &Value,
    until: Instant,
    cancel: &CancellationToken,
) -> Result<DirectAnswers, SafeFailure> {
    let host = server.host.interactions().ok_or_else(denied)?;
    let inputs = result["inputRequests"]
        .as_object()
        .filter(|requests| !requests.is_empty())
        .ok_or_else(denied)?;
    let offered = Offered::new(server, host, &scope, inputs)?;
    let collect = async {
        host.replace(&scope, &offered.prompts)
            .await
            .map_err(|_| unavailable())?;
        let mut answers = BTreeMap::new();
        while answers.len() < inputs.len() {
            let pending: Vec<_> = inputs
                .keys()
                .filter(|key| !answers.contains_key(*key))
                .map(String::as_str)
                .collect();
            let batch = host
                .answers(&scope, &pending)
                .await
                .map_err(|_| unavailable())?;
            if batch.is_empty() || batch.len() > pending.len() {
                return Err(denied());
            }
            for answer in batch {
                if !pending.contains(&answer.key.as_str()) {
                    return Err(denied());
                }
                if matches!(answer.response, AnswerKind::Expired) {
                    return Err(expired());
                }
                offered.answer(host, &scope, &answer).ok_or_else(denied)?;
                if answers.insert(answer.key.clone(), answer).is_some() {
                    return Err(denied());
                }
            }
        }
        Ok(answers)
    };
    match tokio::select! {
        biased;
        () = cancel.cancelled() => Err(cancelled()),
        result = tokio::time::timeout_at(until.into(), collect) => result.map_err(|_| expired()).and_then(std::convert::identity),
    } {
        Ok(answers) => Ok(DirectAnswers {
            scope,
            offered,
            answers,
        }),
        Err(error) => {
            clear(host, &scope).await;
            Err(error)
        }
    }
}

pub(super) async fn clear(host: &dyn InteractionHost, scope: &InteractionScope) {
    if scope.lease.is_current() {
        let _ = tokio::time::timeout(Duration::from_secs(2), host.replace(scope, &[])).await;
    }
}

fn expired() -> SafeFailure {
    crate::failure(
        owlagent_core::ErrorKind::ToolOrExecution,
        "mcp_input_expired",
        "The authorized MCP interaction expired.",
    )
}
fn cancelled() -> SafeFailure {
    crate::failure(
        owlagent_core::ErrorKind::ToolOrExecution,
        "mcp_input_cancelled",
        "The authorized MCP interaction was cancelled.",
    )
}
