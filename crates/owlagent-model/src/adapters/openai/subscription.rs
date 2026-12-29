use super::ModelAffinity;
use crate::{DispatchRequest, PreparedModelRequest, projection::projection_failure};
use owlagent_core::{RunId, SafeFailure, ThreadId};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use std::{collections::HashMap, sync::Mutex};

type Turns = Mutex<HashMap<(RunId, ThreadId), HeaderValue>>;
pub(in crate::adapters) enum Plan {
    ChatGpt,
    Codex(Turns),
}
impl Plan {
    pub(super) fn lower(
        &self,
        request: &PreparedModelRequest,
        body: &mut Value,
    ) -> Result<(), SafeFailure> {
        body["store"] = Value::Bool(false);
        if let Some(fields) = body.as_object_mut() {
            fields.remove("max_output_tokens");
        }
        if matches!(self, Self::Codex(_)) {
            let settings = request.settings();
            if let Some(tier) = settings
                .openai_service_tier
                .as_ref()
                .or(settings.service_tier.as_ref())
                .filter(|s| !s.is_empty() && s.as_str() != "auto")
            {
                if !tier
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
                {
                    return Err(projection_failure("invalid_service_tier"));
                }
                body["service_tier"] = tier.as_str().into();
            }
            if body.get("instructions").is_none() {
                body["instructions"] = "".into();
            }
        }
        Ok(())
    }
    pub(in crate::adapters) fn headers(
        &self,
        request: &DispatchRequest,
        body: &Value,
        headers: &mut HeaderMap,
    ) -> Result<(), SafeFailure> {
        let Self::Codex(turns) = self else {
            return Ok(());
        };
        let invalid = || projection_failure("invalid_codex_headers");
        let thread = &request.prepared.history().scope.thread_id;
        let affinity = HeaderValue::from_str(&ModelAffinity::from_thread(thread).to_string())
            .map_err(|_| invalid())?;
        for name in ["session-id", "thread-id", "x-client-request-id"] {
            headers.insert(name, affinity.clone());
        }
        let model = &request.prepared.profile().route.model_id;
        if model.contains(';') {
            return Err(invalid());
        }
        let mut hint = format!("model={model}");
        if let Some(tier) = body["service_tier"].as_str() {
            hint.push_str(";tier=");
            hint.push_str(tier);
        }
        headers.insert(
            "x-codex-routing-hint",
            HeaderValue::from_str(&hint).map_err(|_| invalid())?,
        );
        if let Some(value) = turns
            .lock()
            .expect("turn state")
            .get(&(request.binding.run.clone(), thread.clone()))
        {
            headers.insert("x-codex-turn-state", value.clone());
        }
        Ok(())
    }
    pub(in crate::adapters) fn observe(&self, request: &DispatchRequest, headers: &HeaderMap) {
        if let Self::Codex(turns) = self
            && let Some(value) = headers.get("x-codex-turn-state").filter(|v| !v.is_empty())
        {
            let mut value = value.clone();
            value.set_sensitive(true);
            let thread = &request.prepared.history().scope.thread_id;
            turns
                .lock()
                .expect("turn state")
                .entry((request.binding.run.clone(), thread.clone()))
                .or_insert(value);
        }
    }
}
