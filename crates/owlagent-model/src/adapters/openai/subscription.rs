use super::ModelAffinity;
use crate::{DispatchRequest, PreparedModelRequest, projection::projection_failure};
use owlagent_core::{RunId, SafeFailure, ThreadId};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

const MAX_TURN_STATES: usize = 512;
type TurnKey = (RunId, ThreadId);

#[derive(Default)]
pub(in crate::adapters) struct Turns {
    headers: HashMap<TurnKey, HeaderValue>,
    order: VecDeque<TurnKey>,
}

impl Turns {
    fn remember(&mut self, key: TurnKey, value: HeaderValue) {
        if self.headers.contains_key(&key) {
            return;
        }
        if self.headers.len() == MAX_TURN_STATES
            && let Some(oldest) = self.order.pop_front()
        {
            self.headers.remove(&oldest);
        }
        self.order.push_back(key.clone());
        self.headers.insert(key, value);
    }
}
pub(in crate::adapters) enum Plan {
    ChatGpt,
    Codex(Mutex<Turns>),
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
            .headers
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
                .remember((request.binding.run.clone(), thread.clone()), value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_turn_state_preserves_first_value_and_evicts_oldest() {
        let key = |n: usize| (RunId::new(n.to_string()), ThreadId::new("thread"));
        let mut turns = Turns::default();
        for n in 0..MAX_TURN_STATES {
            turns.remember(key(n), HeaderValue::from_static("first"));
        }
        turns.remember(key(0), HeaderValue::from_static("duplicate"));
        assert_eq!(turns.headers[&key(0)], "first");
        turns.remember(key(MAX_TURN_STATES), HeaderValue::from_static("new"));
        assert_eq!(turns.headers.len(), MAX_TURN_STATES);
        assert_eq!(turns.order.len(), MAX_TURN_STATES);
        assert!(!turns.headers.contains_key(&key(0)));
        assert_eq!(turns.headers[&key(1)], "first");
    }
}
