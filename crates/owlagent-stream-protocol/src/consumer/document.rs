use std::collections::BTreeSet;

use serde_json::{Map, Value, json};

use crate::wire::{
    BaseEvent, Event, Message, Metadata, PatchOperation, ReasoningEncryptedValueSubtype,
    TextMessageRole, WireWarning,
};

use super::{
    Consumed, Entity, Family, Form, Grammar, Key, Owner, Reply, ReplyEvidence, Shape, StreamError,
    TOOL_OUTCOME_KEY, ToolOutcome, invalid,
};

impl Grammar {
    #[allow(
        clippy::too_many_lines,
        reason = "Keep the entity transition table together."
    )]
    pub(super) fn entity(
        &mut self,
        event: &Event,
        form: Form,
        output: &mut Consumed,
    ) -> Result<bool, StreamError> {
        let owner = event.owner().map(str::to_owned);
        let mut details = Shape {
            role: None,
            name: None,
            parent: None,
        };
        let (family, id, update) = match event {
            Event::TextMessageStart {
                message_id,
                role,
                name,
                ..
            } => {
                details.role = Some(text_role(role.unwrap_or_default()).into());
                details.name.clone_from(name);
                (Family::Message, message_id, Change::Open)
            }
            Event::ReasoningMessageStart { message_id, .. } => {
                details.role = Some("reasoning".into());
                (Family::Message, message_id, Change::Open)
            }
            Event::ReasoningStart { message_id, .. } => (Family::Span, message_id, Change::Open),
            Event::ToolCallStart {
                tool_call_id,
                tool_call_name,
                parent_message_id,
                ..
            } => {
                if let Some(parent) = parent_message_id {
                    self.require_owner(Family::Message, parent, owner.as_deref())?;
                    if self
                        .entities
                        .get(&(Family::Message, parent.clone()))
                        .is_none_or(|parent| parent.shape.role.as_deref() != Some("assistant"))
                    {
                        return Err(invalid("tool parent is not an assistant message"));
                    }
                }
                details.name = Some(tool_call_name.clone());
                details.parent.clone_from(parent_message_id);
                (Family::Tool, tool_call_id, Change::Open)
            }
            Event::TextMessageContent {
                message_id, delta, ..
            } => (Family::Message, message_id, Change::Append(delta, false)),
            Event::ReasoningMessageContent {
                message_id, delta, ..
            } => (Family::Message, message_id, Change::Append(delta, true)),
            Event::ToolCallArgs {
                tool_call_id,
                delta,
                ..
            } => (Family::Tool, tool_call_id, Change::Append(delta, false)),
            Event::TextMessageEnd { message_id, .. } => {
                (Family::Message, message_id, Change::Close(false))
            }
            Event::ReasoningMessageEnd { message_id, .. } => {
                (Family::Message, message_id, Change::Close(true))
            }
            Event::ToolCallEnd { tool_call_id, .. } => {
                (Family::Tool, tool_call_id, Change::Close(false))
            }
            Event::ReasoningEnd { message_id, .. } => {
                (Family::Span, message_id, Change::Close(false))
            }
            Event::ToolCallResult {
                message_id,
                tool_call_id,
                content,
                ..
            } => {
                let key = (Family::Message, message_id.clone());
                if self.entities.get(&key).is_some() {
                    return Err(invalid("duplicate tool message ID"));
                }
                let tool = self
                    .entities
                    .get(&(Family::Tool, tool_call_id.clone()))
                    .ok_or(invalid("orphan tool result"))?;
                if tool.open || self.replies.get(tool_call_id).is_some() {
                    return Err(invalid("incomplete or answered tool call"));
                }
                self.record_reply(
                    tool_call_id,
                    message_id,
                    &owner,
                    event.base().metadata.as_ref(),
                    None,
                )?;
                let mut message = new_message(message_id, "tool", &owner);
                if !self.display {
                    message["content"] = serde_json::to_value(content)?;
                    merge_metadata(&mut message, event.base());
                }
                message["toolCallId"] = tool_call_id.clone().into();
                details.role = Some("tool".into());
                self.order.push(message_id.clone());
                self.entities.insert(
                    key,
                    Entity {
                        owner,
                        shape: details,
                        form: None,
                        open: false,
                        first_open: None,
                        document: message,
                    },
                );
                return Ok(true);
            }
            Event::ReasoningEncryptedValue {
                subtype,
                entity_id,
                encrypted_value,
                ..
            } => {
                let family = match subtype {
                    ReasoningEncryptedValueSubtype::Message => Family::Message,
                    ReasoningEncryptedValueSubtype::ToolCall => Family::Tool,
                };
                if let Some(entity) = self.entities.get_mut(&(family, entity_id.clone())) {
                    if owner
                        .as_ref()
                        .is_some_and(|id| entity.owner.as_ref() != Some(id))
                    {
                        return Err(invalid("encrypted artifact has conflicting owner"));
                    }
                    if !self.display {
                        entity.document["encryptedValue"] = encrypted_value.clone().into();
                        if family == Family::Tool {
                            self.sync_tool(entity_id, false)?;
                        }
                    }
                } else {
                    output
                        .warnings
                        .push(WireWarning::UnknownEncryptedTarget(entity_id.clone()));
                }
                return Ok(true);
            }
            _ => return Ok(false),
        };
        let key = (family, id.clone());
        if matches!(update, Change::Open) {
            self.open_entity(key.clone(), owner, details, form, event.base())?;
        } else {
            let entity = self
                .entities
                .get_mut(&key)
                .ok_or(invalid("continuation without opener"))?;
            if !entity.open
                || entity.form != Some(form)
                || owner
                    .as_ref()
                    .is_some_and(|id| entity.owner.as_ref() != Some(id))
            {
                return Err(invalid(
                    "continuation uses a closed item, different form or conflicting owner",
                ));
            }
            let reasoning = match update {
                Change::Append(_, r) | Change::Close(r) => r,
                Change::Open => false,
            };
            if family == Family::Message
                && reasoning != (entity.shape.role.as_deref() == Some("reasoning"))
            {
                return Err(invalid("continuation uses the wrong message family"));
            }
            match update {
                Change::Append(delta, _) if !self.display => {
                    let slot = if family == Family::Tool {
                        "arguments"
                    } else {
                        "content"
                    };
                    let target = if family == Family::Tool {
                        &mut entity.document["function"][slot]
                    } else {
                        &mut entity.document[slot]
                    };
                    let mut text = std::mem::take(target);
                    match &mut text {
                        Value::String(content) => content.push_str(delta),
                        Value::Array(parts) => parts.push(json!({"type":"text", "text":delta})),
                        _ => text = Value::String(delta.clone()),
                    }
                    *target = text;
                }
                Change::Close(_) => entity.open = false,
                Change::Open | Change::Append(..) => (),
            }
            if !self.display {
                merge_metadata(&mut entity.document, event.base());
            }
        }
        if family == Family::Tool {
            let opening = matches!(update, Change::Open);
            if opening && self.pending.get(id).is_none() && self.replies.get(id).is_none() {
                let next = self
                    .next_call
                    .checked_add(1)
                    .ok_or(invalid("tool call counter exhausted"))?;
                if self.display {
                    let call = self
                        .entities
                        .get_mut(&key)
                        .ok_or(invalid("missing opened call"))?;
                    call.first_open = Some(self.next_call);
                }
                self.pending.insert(id.clone(), self.next_call);
                self.next_call = next;
            }
            if !self.display {
                self.sync_tool(id, opening)?;
            }
        }
        Ok(true)
    }

    fn open_entity(
        &mut self,
        key: Key,
        owner: Owner,
        shape: Shape,
        form: Form,
        base: &BaseEvent,
    ) -> Result<(), StreamError> {
        if let Some(entity) = self.entities.get_mut(&key) {
            if entity.open
                || entity.owner != owner
                || entity.shape != shape
                || entity.form.is_some_and(|prior| prior != form)
            {
                return Err(invalid("reopen changed the identity, owner or form"));
            }
            entity.form = Some(form);
            entity.open = true;
            if !self.display {
                merge_metadata(&mut entity.document, base);
            }
        } else {
            let (family, id) = &key;
            let mut document = if let Some(role) = shape.role.as_deref() {
                self.order.push(id.clone());
                let mut message = new_message(id, role, &owner);
                message["content"] = "".into();
                if let Some(name) = &shape.name {
                    message["name"] = name.clone().into();
                }
                message
            } else if *family == Family::Tool {
                json!({ "id": id, "type": "function", "function": { "name": shape.name, "arguments": "" } })
            } else {
                json!({})
            };
            if !self.display {
                merge_metadata(&mut document, base);
            }
            self.entities.insert(
                key,
                Entity {
                    owner,
                    shape,
                    form: Some(form),
                    open: true,
                    first_open: None,
                    document,
                },
            );
        }
        Ok(())
    }

    fn sync_tool(&mut self, id: &str, opening: bool) -> Result<(), StreamError> {
        let tool = self
            .entities
            .get(&(Family::Tool, id.into()))
            .ok_or(invalid("missing tool index"))?;
        let Some(parent) = tool.shape.parent.clone() else {
            return Ok(());
        };
        let document = tool.document.clone();
        if let Some(parent) = self.entities.get_mut(&(Family::Message, parent)) {
            if opening && parent.document.get("toolCalls").is_none() {
                parent.document["toolCalls"] = json!([]);
            }
            if let Some(calls) = parent.document["toolCalls"].as_array_mut() {
                if let Some(call) = calls
                    .iter_mut()
                    .find(|call| call["id"].as_str() == Some(id))
                {
                    *call = document;
                } else if opening {
                    calls.push(document);
                }
            }
        }
        Ok(())
    }

    fn record_reply(
        &mut self,
        call: &str,
        message: &str,
        owner: &Owner,
        metadata: Option<&Metadata>,
        error: Option<&str>,
    ) -> Result<(), StreamError> {
        let call = call.to_owned();
        let prior = self.replies.get(&call);
        if prior.is_some_and(|prior| prior.message != message || &prior.owner != owner) {
            return Err(invalid("conflicting tool reply"));
        }
        let tool = self.entities.get(&(Family::Tool, call.clone()));
        if tool.is_some_and(|tool| tool.open) {
            return Err(invalid("tool reply has an open call"));
        }
        let evidence = self.reply_evidence(&call, metadata, error)?;
        let reply = Reply {
            message: message.into(),
            owner: owner.clone(),
            failed: evidence.failed,
            outcome: evidence.outcome,
            projected: self.display && tool.is_some(),
        };
        self.pending.remove(&call);
        self.replies.insert(call, reply);
        Ok(())
    }

    pub(super) fn documents(
        &mut self,
        event: &Event,
        output: &mut Consumed,
    ) -> Result<bool, StreamError> {
        match event {
            Event::StateSnapshot { snapshot, .. } => self.replace_state(snapshot.clone()),
            Event::StateDelta { delta, .. } => {
                if let Some(state) = patch(&self.state, delta)? {
                    self.replace_state(state);
                } else {
                    output.warnings.push(WireWarning::StateNeedsSnapshot);
                }
            }
            Event::MessagesSnapshot { messages, .. } => self.snapshot(messages)?,
            Event::ActivitySnapshot {
                message_id,
                activity_type,
                content,
                replace,
                ..
            } => {
                let key = (Family::Message, message_id.clone());
                if let Some(entity) = self.entities.get_mut(&key) {
                    if entity.shape.role.as_deref() != Some("activity") {
                        return Err(invalid("activity ID collides with a message"));
                    }
                    if *replace != Some(false) {
                        entity.owner = event.owner().map(str::to_owned);
                        if let Some(owner) = &entity.owner {
                            entity.document["subagentRunId"] = owner.clone().into();
                        } else if let Some(object) = entity.document.as_object_mut() {
                            object.remove("subagentRunId");
                        }
                        entity.document["content"] = Value::Object(content.clone());
                        entity.document["activityType"] = activity_type.clone().into();
                    }
                    merge_metadata(&mut entity.document, event.base());
                } else {
                    let owner = event.owner().map(str::to_owned);
                    let mut document = new_message(message_id, "activity", &owner);
                    document["content"] = Value::Object(content.clone());
                    document["activityType"] = activity_type.clone().into();
                    merge_metadata(&mut document, event.base());
                    self.order.push(message_id.clone());
                    self.entities.insert(
                        key,
                        Entity {
                            owner,
                            shape: Shape {
                                role: Some("activity".into()),
                                name: None,
                                parent: None,
                            },
                            form: None,
                            open: false,
                            first_open: None,
                            document,
                        },
                    );
                }
            }
            Event::ActivityDelta {
                message_id,
                activity_type,
                patch: operations,
                ..
            } => {
                let entry = self
                    .entities
                    .get_mut(&(Family::Message, message_id.clone()))
                    .filter(|e| e.shape.role.as_deref() == Some("activity"));
                if let Some(entry) = entry {
                    if event
                        .owner()
                        .is_some_and(|owner| entry.owner.as_deref() != Some(owner))
                    {
                        return Err(invalid("activity delta owner changed"));
                    }
                    if let Some(updated) =
                        patch(&entry.document["content"], operations)?.filter(Value::is_object)
                    {
                        entry.document["content"] = updated;
                        entry.document["activityType"] = activity_type.clone().into();
                        merge_metadata(&mut entry.document, event.base());
                        return Ok(true);
                    }
                }
                output
                    .warnings
                    .push(WireWarning::ActivityNeedsSnapshot(message_id.clone()));
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    pub(super) fn replace_state(&mut self, next: Value) {
        let old = std::mem::replace(&mut self.state, next.into());
        self.state_before.get_or_insert(old);
    }

    fn snapshot(&mut self, messages: &[Message]) -> Result<(), StreamError> {
        let has_activity = messages
            .iter()
            .any(|m| matches!(m, Message::Activity { .. }));
        let has_reasoning = messages
            .iter()
            .any(|m| matches!(m, Message::Reasoning { .. }));
        let mut ids = BTreeSet::new();
        for message in messages {
            let mut document = serde_json::to_value(message)?;
            let id = document["id"]
                .as_str()
                .ok_or(invalid("missing snapshot ID"))?
                .to_owned();
            if !ids.insert(id.clone()) {
                return Err(invalid("duplicate snapshot ID"));
            }
            let role = match message {
                Message::Developer { .. } => "developer",
                Message::System { .. } => "system",
                Message::Assistant { .. } => "assistant",
                Message::User { .. } => "user",
                Message::Tool { .. } => "tool",
                Message::Activity { .. } => "activity",
                Message::Reasoning { .. } => "reasoning",
            };
            let owner = document["subagentRunId"].as_str().map(str::to_owned);
            let shape = Shape {
                role: Some(role.into()),
                name: document["name"].as_str().map(str::to_owned),
                parent: None,
            };
            if self.display && role != "activity" {
                document
                    .as_object_mut()
                    .expect("typed message object")
                    .retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "id" | "role" | "name" | "subagentRunId" | "toolCallId"
                        )
                    });
            }
            let key = (Family::Message, id.clone());
            if let Some(prior) = self.entities.get_mut(&key) {
                if prior.open && (prior.owner != owner || prior.shape != shape) {
                    return Err(invalid("snapshot changed open message identity"));
                }
                if prior.shape.role.as_deref() == Some("tool")
                    && (role != "tool" || prior.document["toolCallId"] != document["toolCallId"])
                {
                    return Err(invalid("snapshot changed tool reply identity"));
                }
                prior.document = document;
                prior.owner = owner;
                prior.shape = shape;
            } else {
                self.order.push(id);
                self.entities.insert(
                    key,
                    Entity {
                        owner,
                        shape,
                        form: None,
                        open: false,
                        first_open: None,
                        document,
                    },
                );
            }
        }
        self.prune_snapshot_messages(&ids, has_activity, has_reasoning)?;
        self.index_snapshot_tools(messages)?;
        if !self.display {
            self.project_snapshot_outcomes(messages);
        }
        Ok(())
    }

    fn project_snapshot_outcomes(&mut self, messages: &[Message]) {
        for message in messages {
            if let Message::Tool {
                id, tool_call_id, ..
            } = message
                && let Some(outcome) = self
                    .replies
                    .get(tool_call_id)
                    .and_then(|reply| reply.outcome)
            {
                let entity = self
                    .entities
                    .get_mut(&(Family::Message, id.clone()))
                    .expect("accepted snapshot message");
                entity.document["metadata"][TOOL_OUTCOME_KEY] = outcome.as_str().into();
            }
        }
    }

    fn prune_snapshot_messages(
        &mut self,
        ids: &BTreeSet<String>,
        has_activity: bool,
        has_reasoning: bool,
    ) -> Result<(), StreamError> {
        let removed = self
            .order
            .iter()
            .filter(|id| !ids.contains(*id))
            .filter_map(|id| {
                let key = (Family::Message, id.clone());
                let entity = self.entities.get(&key)?;
                match entity.shape.role.as_deref() {
                    Some("activity") if !has_activity => None,
                    Some("reasoning") if !has_reasoning => None,
                    _ => Some((key, entity.open)),
                }
            })
            .collect::<Vec<_>>();
        if removed.iter().any(|(_, open)| *open) {
            return Err(invalid("snapshot removed open message"));
        }
        if !removed.is_empty() {
            self.order_before_snapshot
                .get_or_insert_with(|| self.order.clone());
            let removed = removed
                .into_iter()
                .map(|(key, _)| {
                    let _ = self.entities.remove(&key);
                    key.1
                })
                .collect::<BTreeSet<_>>();
            self.order.retain(|id| !removed.contains(id));
        }
        Ok(())
    }

    fn index_snapshot_tools(&mut self, messages: &[Message]) -> Result<(), StreamError> {
        let mut ids = BTreeSet::new();
        for message in messages {
            if let Message::Assistant {
                id,
                subagent_run_id,
                tool_calls: Some(calls),
                ..
            } = message
            {
                for call in calls {
                    if !ids.insert(&call.id) {
                        return Err(invalid("duplicate snapshot tool call ID"));
                    }
                    let key = (Family::Tool, call.id.clone());
                    let shape = Shape {
                        role: None,
                        name: Some(call.function.name.clone()),
                        parent: Some(id.clone()),
                    };
                    let document = if self.display {
                        Value::Null
                    } else {
                        serde_json::to_value(call)?
                    };
                    if let Some(prior) = self.entities.get_mut(&key) {
                        if prior.owner != *subagent_run_id
                            || prior.shape.name != shape.name
                            || prior
                                .shape
                                .parent
                                .as_ref()
                                .is_some_and(|parent| parent != id)
                            || (prior.open && prior.shape != shape)
                        {
                            return Err(invalid("snapshot changed tool call identity"));
                        }
                        prior.shape = shape;
                        prior.document = document;
                    } else {
                        self.entities.insert(
                            key,
                            Entity {
                                owner: subagent_run_id.clone(),
                                shape,
                                form: None,
                                open: false,
                                first_open: None,
                                document,
                            },
                        );
                    }
                }
            }
        }
        self.index_replies(messages)?;
        if self.display {
            for id in &ids {
                if let Some(reply) = self.replies.get_mut(id) {
                    reply.projected = true;
                }
            }
        }
        let removed: Vec<_> = self
            .entities
            .iter()
            .filter(|((family, id), call)| {
                *family == Family::Tool && call.shape.parent.is_some() && !ids.contains(id)
            })
            .map(|(key, call)| (key.clone(), call.open))
            .collect();
        for (key, open) in removed {
            if open || self.pending.get(&key.1).is_some() {
                return Err(invalid("snapshot removed an open or pending call"));
            }
            // A display tombstone does not keep a snapshot-only call in the live grammar.
            // Answered calls keep their settled display identity and reply facts.
            if !self.display || self.replies.get(&key.1).is_none() {
                self.entities.remove(&key);
            }
        }
        Ok(())
    }

    pub(super) fn index_replies(&mut self, messages: &[Message]) -> Result<(), StreamError> {
        for message in messages {
            if let Message::Tool {
                id,
                subagent_run_id,
                tool_call_id,
                error,
                metadata,
                ..
            } = message
            {
                self.record_reply(
                    tool_call_id,
                    id,
                    subagent_run_id,
                    metadata.as_ref(),
                    error.as_deref(),
                )?;
            }
        }
        Ok(())
    }

    // Preflight and acceptance share the same merge with the previously accepted fact.
    pub(crate) fn reply_evidence(
        &self,
        call: &str,
        metadata: Option<&Metadata>,
        error: Option<&str>,
    ) -> Result<ReplyEvidence, StreamError> {
        let prior = self
            .tool_reply(call)
            .map_or_else(ReplyEvidence::default, |(_, fact)| fact);
        let outcome = match metadata.and_then(|metadata| metadata.get(TOOL_OUTCOME_KEY)) {
            None => None,
            Some(value) => match value.as_str() {
                Some("denied") => Some(ToolOutcome::Denied),
                Some("skipped") => Some(ToolOutcome::Skipped),
                _ => return Err(invalid("invalid tool outcome")),
            },
        };
        if outcome.is_some() && prior.outcome.is_some() && outcome != prior.outcome {
            return Err(invalid("conflicting tool outcome"));
        }
        Ok(ReplyEvidence {
            failed: prior.failed
                || error.is_some()
                || metadata.is_some_and(|metadata| {
                    metadata.get("owlagent.system_failure") == Some(&Value::Bool(true))
                }),
            outcome: outcome.or(prior.outcome),
        })
    }
}

enum Change<'a> {
    Open,
    Append(&'a String, bool),
    Close(bool),
}

fn new_message(id: &str, role: &str, owner: &Owner) -> Value {
    let mut document = json!({ "id": id, "role": role });
    if let Some(owner) = owner {
        document["subagentRunId"] = owner.clone().into();
    }
    document
}

fn merge_metadata(document: &mut Value, base: &BaseEvent) {
    if let Some(metadata) = &base.metadata {
        let field = &mut document["metadata"];
        if !field.is_object() {
            *field = Value::Object(Map::new());
        }
        if let Some(current) = field.as_object_mut() {
            current.extend(metadata.clone());
        }
    }
}

const fn text_role(role: TextMessageRole) -> &'static str {
    match role {
        TextMessageRole::Developer => "developer",
        TextMessageRole::System => "system",
        TextMessageRole::Assistant => "assistant",
        TextMessageRole::User => "user",
    }
}

fn patch(document: &Value, operations: &[PatchOperation]) -> Result<Option<Value>, StreamError> {
    let operations: json_patch::Patch = serde_json::from_value(serde_json::to_value(operations)?)?;
    let mut next = document.clone();
    Ok(json_patch::patch(&mut next, &operations)
        .ok()
        .map(|()| next))
}
