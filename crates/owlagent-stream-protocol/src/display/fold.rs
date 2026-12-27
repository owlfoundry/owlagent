mod messages;

use std::collections::{BTreeMap, HashSet};

use serde_json::Value;

use crate::{
    consumer::{DisplayFinish, ReplyEvidence, RunPhase, TOOL_OUTCOME_KEY, ToolOutcome},
    correlation::ScopedCall,
    wire::{
        Event, MessageContent, Metadata, ReasoningEncryptedValueSubtype, SubagentFinishedOutcome,
        TextMessageRole,
    },
};

use super::{
    DisplayError, DisplayFold, FIELD_CHARS, FrameCorrelation, Item, ItemChange, ItemFields, ItemId,
    ItemKind, ItemPatch, ItemShape, ItemStatus, ItemValue, OBSERVATION_BYTES, Owner, RequestScope,
    citations, compact_json,
};

#[derive(Default)]
pub(super) struct Plan {
    pub patch: ItemPatch,
    pub prior_tool: Option<(String, String, Owner)>,
    binding: Option<(ScopedCall, ItemId)>,
    tail: Option<(RequestScope, ItemId)>,
    settle_root: bool,
    pub omit_evidence: bool,
    creations: u64,
    clear_hidden_tails: bool,
    step_scope: Option<RequestScope>,
    settle_child: Option<String>,
    // Exclude closed text/args from active work without treating TOOL_CALL_END as a reply.
}

struct Frame<'a> {
    fold: &'a DisplayFold,
    event: &'a Event,
    position: u64,
    correlation: &'a FrameCorrelation,
}

impl DisplayFold {
    pub(super) fn plan(
        &self,
        position: u64,
        event: &Event,
        correlation: &FrameCorrelation,
    ) -> Result<Plan, DisplayError> {
        let frame = Frame {
            fold: self,
            event,
            position,
            correlation,
        };
        let mut plan = Plan::default();
        frame.bind_call(&mut plan)?;
        frame.project(&mut plan)?;
        Ok(plan)
    }

    pub(super) fn commit_plan(&mut self, plan: &Plan) {
        self.invalidate_pages(&plan.patch);
        self.items.commit(&plan.patch);
        for change in &plan.patch.changes {
            let id = match change {
                ItemChange::Create { item } => &item.id,
                ItemChange::Update { id, fields, .. } if fields.status.is_some() => id,
                ItemChange::Update { .. } => continue,
            };
            let item = self.items.get(id).expect("validated item");
            Self::index_active(&mut self.active, item);
        }
        if let Some((key, item)) = &plan.binding {
            self.calls.insert(key.clone(), item.clone());
            self.calls.commit();
            self.inverse_calls.insert(item.clone(), key.clone());
        }
        if let Some((scope, tail)) = &plan.tail {
            self.tails.insert(scope.clone(), tail.clone());
        }
        // An overlapping step can still revise this owner's request tail.
        if let Some(scope) = &plan.step_scope
            && !self.grammar.has_open_step(scope.0.as_deref())
        {
            self.tails.remove(scope);
        }
        if plan.clear_hidden_tails {
            self.tails
                .retain(|_, id| self.items.get(id).is_some_and(Item::is_visible));
        }
        if plan.settle_root {
            self.tails.clear();
        } else if let Some(owner) = &plan.settle_child {
            self.tails
                .retain(|(item_owner, _), _| item_owner.as_ref() != Some(owner));
        }
    }

    pub(super) fn index_active(active: &mut super::ActiveItems, item: &Item) {
        if item.status == ItemStatus::InProgress {
            active
                .entry(item.owner.clone())
                .or_default()
                .entry(item.request.clone())
                .or_default()
                .insert(item.ordinal);
        } else if let Some(owner) = active.get_mut(&item.owner) {
            if let Some(request) = owner.get_mut(&item.request) {
                request.remove(&item.ordinal);
                if request.is_empty() {
                    owner.remove(&item.request);
                }
            }
            if owner.is_empty() {
                active.remove(&item.owner);
            }
        }
    }
}

impl Frame<'_> {
    fn bind_call(&self, plan: &mut Plan) -> Result<(), DisplayError> {
        let wire_id = match self.event {
            Event::ToolCallStart { tool_call_id, .. }
            | Event::ToolCallArgs { tool_call_id, .. }
            | Event::ToolCallEnd { tool_call_id, .. }
            | Event::ToolCallResult { tool_call_id, .. } => Some(tool_call_id.as_str()),
            Event::Custom { name, value, .. } if name == "owlagent.tool_images" => {
                value["tool_call_id"].as_str()
            }
            _ => None,
        };
        if let Some(name) = &self.correlation.prior_call_name
            && (name.is_empty()
                || self.event.owner().is_some()
                || self.correlation.call.is_none()
                || !matches!(self.event, Event::ToolCallResult { .. })
                || wire_id.is_some_and(|id| {
                    self.fold
                        .items
                        .get(&ItemId::new(ItemKind::ToolCall, id))
                        .is_some()
                }))
        {
            return Err(DisplayError::Journal("invalid predecessor call seed"));
        }
        let Some(call) = &self.correlation.call else {
            return Ok(());
        };
        let id = ItemId::new(ItemKind::ToolCall, &call.tool_call_id);
        if wire_id != Some(call.tool_call_id.as_str())
            || call.thread != self.fold.identity.thread
            || call.source.run.as_str().is_empty()
            || call.source.call.response_id.as_str().is_empty()
            || self
                .fold
                .calls
                .get(&call.source)
                .is_some_and(|prior| prior != &id)
            || self
                .fold
                .inverse_calls
                .get(&id)
                .is_some_and(|prior| prior != &call.source)
        {
            return Err(DisplayError::Journal(
                "conflicting canonical call association",
            ));
        }
        if self.fold.items.get(&id).is_none() {
            if let Some(name) = &self.correlation.prior_call_name {
                if call.source.run == self.fold.identity.run {
                    return Err(DisplayError::Journal(
                        "predecessor association names current Run",
                    ));
                }
                plan.prior_tool = Some((call.tool_call_id.clone(), name.clone(), None));
            } else if !matches!(self.event, Event::ToolCallStart { .. }) {
                return Err(DisplayError::Journal("association has no projected call"));
            }
        }
        plan.binding = Some((call.source.clone(), id));
        Ok(())
    }

    // Keep the mapping from visible event kinds to display transitions in one place.
    #[expect(clippy::too_many_lines, reason = "display transition table")]
    fn project(&self, plan: &mut Plan) -> Result<(), DisplayError> {
        use ItemKind::{Observation, ReasoningMessage, TextMessage, ToolCall};
        use ItemStatus::{Completed, InProgress};
        match self.event {
            Event::TextMessageStart {
                message_id,
                role,
                name,
                ..
            } => self.open(
                plan,
                TextMessage,
                message_id,
                ItemShape {
                    role: Some(text_role(role.unwrap_or_default()).into()),
                    name: name.clone(),
                    parent_message_id: None,
                },
                "content",
            )?,
            Event::ReasoningMessageStart { message_id, .. } => self.open(
                plan,
                ReasoningMessage,
                message_id,
                ItemShape {
                    role: Some("reasoning".into()),
                    ..ItemShape::default()
                },
                "content",
            )?,
            Event::ToolCallStart {
                tool_call_id,
                tool_call_name,
                parent_message_id,
                ..
            } => self.open(
                plan,
                ToolCall,
                tool_call_id,
                ItemShape {
                    name: Some(tool_call_name.clone()),
                    parent_message_id: parent_message_id.clone(),
                    role: None,
                },
                "args",
            )?,
            Event::TextMessageContent {
                message_id, delta, ..
            } => self.delta(plan, TextMessage, message_id, "content", delta)?,
            Event::ReasoningMessageContent {
                message_id, delta, ..
            } => self.delta(plan, ReasoningMessage, message_id, "content", delta)?,
            Event::ToolCallArgs {
                tool_call_id,
                delta,
                ..
            } => self.delta(plan, ToolCall, tool_call_id, "args", delta)?,
            Event::TextMessageEnd { message_id, .. } => {
                let item = self.existing(TextMessage, message_id)?;
                let mut set = self.metadata(plan);
                if let Some(memory) = self
                    .event
                    .base()
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get("memory_sources"))
                    .filter(|value| value.is_array())
                {
                    set.insert(
                        "memory_sources".into(),
                        self.json("memory_sources", memory, FIELD_CHARS * 4),
                    );
                }
                if let Some(marker) = self
                    .event
                    .base()
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get("marker"))
                    .and_then(Value::as_str)
                {
                    set.insert("marker".into(), self.text("marker", marker));
                    if item.data.get("marker") != set.get("marker") {
                        self.keep_citations_except(item, "marker", &mut set);
                    }
                }
                self.update(plan, item, Some(Completed), set, BTreeMap::new());
                plan.tail = Some(((item.owner.clone(), item.request.clone()), item.id.clone()));
            }
            Event::ReasoningMessageEnd { message_id, .. } => {
                let set = self.metadata(plan);
                self.update(
                    plan,
                    self.existing(ReasoningMessage, message_id)?,
                    Some(Completed),
                    set,
                    BTreeMap::new(),
                );
            }
            Event::ToolCallEnd { tool_call_id, .. } => {
                let mut set = self.metadata(plan);
                set.insert("args_complete".into(), ItemValue::Json(true.into()));
                self.update(
                    plan,
                    self.existing(ToolCall, tool_call_id)?,
                    None,
                    set,
                    BTreeMap::new(),
                );
            }
            Event::ToolCallResult {
                tool_call_id,
                message_id,
                content,
                ..
            } => self.reply(plan, tool_call_id, message_id, content)?,
            Event::ReasoningEncryptedValue {
                subtype,
                entity_id,
                encrypted_value,
                ..
            } => {
                let kinds = if *subtype == ReasoningEncryptedValueSubtype::Message {
                    &[TextMessage, ReasoningMessage][..]
                } else {
                    &[ToolCall]
                };
                if let Some(item) = kinds
                    .iter()
                    .find_map(|kind| self.fold.items.get(&ItemId::new(*kind, entity_id)))
                    .filter(|item| item.id.kind != ToolCall || item.is_visible())
                {
                    self.require_attribution(item)?;
                    let value = self.text("encrypted_value", encrypted_value);
                    self.update(
                        plan,
                        item,
                        None,
                        BTreeMap::from([("encrypted_value".into(), value)]),
                        BTreeMap::new(),
                    );
                }
            }
            Event::Custom { name, value, .. } if name == "owlagent.text_citations" => {
                self.cite(plan, value);
            }
            Event::Custom { name, value, .. } if name == "owlagent.tool_images" => {
                let id = value["tool_call_id"]
                    .as_str()
                    .ok_or(DisplayError::Journal("invalid tool image association"))?;
                let item = self.existing(ToolCall, id)?;
                self.update(
                    plan,
                    item,
                    None,
                    BTreeMap::from([(
                        "tool_images".into(),
                        self.json("tool_images", value, FIELD_CHARS * 4),
                    )]),
                    BTreeMap::new(),
                );
            }
            Event::Custom { name, value, .. } if name == "owlagent.realtime.transcript" => {
                let Some(id) = value["message_id"].as_str() else {
                    return Ok(());
                };
                let Some(text) = value["text"].as_str() else {
                    return Ok(());
                };
                let status = if value["final"] == true {
                    Completed
                } else {
                    InProgress
                };
                let mut set = BTreeMap::from([
                    ("content".into(), self.text("content", text)),
                    ("transcript".into(), ItemValue::Json(true.into())),
                ]);
                if let Some(item) = self.fold.items.get(&ItemId::new(TextMessage, id)) {
                    self.require_attribution(item)?;
                    self.keep_citations_except(item, "content", &mut set);
                    self.update(plan, item, Some(status), set, BTreeMap::new());
                } else {
                    self.create(
                        plan,
                        ItemId::new(TextMessage, id),
                        ItemShape {
                            role: Some("assistant".into()),
                            ..ItemShape::default()
                        },
                        status,
                        set,
                    );
                }
            }
            Event::Custom { .. } | Event::Raw { .. } => {
                let payload = self.reference("event").unwrap_or_else(|| {
                    compact_json(self.event, OBSERVATION_BYTES)
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .map_or(ItemValue::Omitted, ItemValue::Json)
                });
                self.create(
                    plan,
                    ItemId::new(Observation, &self.position.to_string()),
                    ItemShape::default(),
                    Completed,
                    BTreeMap::from([("event".into(), payload)]),
                );
            }
            Event::MessagesSnapshot { messages, .. } => self.replace_messages(plan, messages)?,
            Event::StepFinished { .. } => {
                plan.step_scope = Some((
                    self.event.owner().map(str::to_owned),
                    self.correlation.request.clone(),
                ));
            }
            Event::RunFinished { outcome, .. } => {
                let finish = DisplayFinish::from_outcome(outcome.as_ref());
                self.settle(plan, None, |item| {
                    let call = (item.id.kind == ToolCall).then_some(item.id.id.as_str());
                    finish.waits(
                        call,
                        call.is_some_and(|id| self.fold.grammar.pending_call(id)),
                        &item.owner,
                        item.request.as_ref(),
                    )
                });
            }
            Event::RunError { .. } if self.fold.grammar.phase() != RunPhase::Finished => {
                self.settle(plan, None, |_| false);
            }
            Event::SubagentFinished {
                subagent_run_id,
                outcome,
                ..
            } => {
                // The root interrupt carries the actual tool-call link. Keep unresolved calls
                // for a suspended child active until that event supplies the link.
                if matches!(outcome, Some(SubagentFinishedOutcome::Suspended { .. })) {
                    plan.settle_child = Some(subagent_run_id.clone());
                } else {
                    self.settle(plan, Some(subagent_run_id), |_| false);
                }
            }
            Event::SubagentError {
                subagent_run_id, ..
            } => self.settle(plan, Some(subagent_run_id), |_| false),
            _ => (),
        }
        Ok(())
    }

    fn reply(
        &self,
        plan: &mut Plan,
        id: &str,
        message_id: &str,
        content: &MessageContent,
    ) -> Result<(), DisplayError> {
        let metadata = self.event.base().metadata.as_ref();
        let evidence = self.fold.grammar.reply_evidence(id, metadata, None)?;
        let mut set = self.metadata(plan);
        self.result_fields(&mut set, message_id, content);
        let status = reply_fields(&mut set, evidence);
        if let Some((_, name, _)) = &plan.prior_tool {
            set.insert("args_complete".into(), ItemValue::Json(true.into()));
            set.insert("args".into(), ItemValue::Omitted);
            self.create(
                plan,
                ItemId::new(ItemKind::ToolCall, id),
                ItemShape {
                    name: Some(name.clone()),
                    ..ItemShape::default()
                },
                status,
                set,
            );
        } else {
            self.update(
                plan,
                self.fold
                    .items
                    .get(&ItemId::new(ItemKind::ToolCall, id))
                    .filter(|item| item.is_visible())
                    .filter(|item| {
                        self.correlation
                            .request
                            .as_ref()
                            .is_none_or(|request| item.request.as_ref() == Some(request))
                    })
                    .ok_or(DisplayError::Journal(
                        "reply has no corresponding visible call",
                    ))?,
                Some(status),
                set,
                BTreeMap::new(),
            );
        }
        Ok(())
    }

    fn result_fields(
        &self,
        set: &mut BTreeMap<String, ItemValue>,
        message_id: &str,
        content: &MessageContent,
    ) {
        let value = match content {
            MessageContent::Text(text) => self.text("result", text),
            MessageContent::Parts(parts) => self.reference("result").unwrap_or_else(|| {
                compact_json(parts, FIELD_CHARS * 4)
                    .and_then(|encoded| serde_json::from_str(&encoded).ok())
                    .map_or(ItemValue::Omitted, |json| {
                        self.json("result", &json, FIELD_CHARS * 4)
                    })
            }),
        };
        set.insert("result".into(), value);
        set.insert(
            "result_message_id".into(),
            ItemValue::Inline(message_id.into()),
        );
    }

    fn cite(&self, plan: &mut Plan, value: &Value) {
        let (Some(id), Some(incoming)) =
            (value["message_id"].as_str(), value["citations"].as_array())
        else {
            return;
        };
        let Some(item) = self.fold.items.get(&ItemId::new(ItemKind::TextMessage, id)) else {
            return;
        };
        // A supplement is not allowed to attach to a differently attributed message.
        if self.require_attribution(item).is_err() {
            return;
        }
        let merged = citations::merge(
            item.data.get("citations"),
            incoming,
            value["replace"] == true,
            |field| {
                self.fold
                    .items
                    .inline_chars(&item.id, citations::field_name(field))
            },
        );
        if item.data.get("citations") != Some(&ItemValue::Json(merged.clone())) {
            self.update(
                plan,
                item,
                None,
                BTreeMap::from([("citations".into(), ItemValue::Json(merged))]),
                BTreeMap::new(),
            );
        }
    }

    fn open(
        &self,
        plan: &mut Plan,
        kind: ItemKind,
        id: &str,
        shape: ItemShape,
        field: &str,
    ) -> Result<(), DisplayError> {
        let key = ItemId::new(kind, id);
        let mut set = self.metadata(plan);
        if kind == ItemKind::ToolCall {
            if self.fold.grammar.tool_reply(id).is_some() {
                return Err(DisplayError::Journal("cannot reopen an answered call"));
            }
            set.insert("args_complete".into(), ItemValue::Json(false.into()));
        }
        if let Some(item) = self.fold.items.get(&key) {
            self.require_attribution(item)?;
            if item.shape != shape
                || (kind == ItemKind::ToolCall && item.data.contains_key("result"))
            {
                return Err(DisplayError::Journal(
                    "reopen changed its shape or answered call",
                ));
            }
            if !item.is_visible() {
                set.insert("visible".into(), ItemValue::Json(Value::Bool(true)));
                set.insert(field.into(), ItemValue::Inline(String::new()));
            }
            self.update(
                plan,
                item,
                Some(ItemStatus::InProgress),
                set,
                BTreeMap::new(),
            );
        } else {
            set.insert(field.into(), self.text(field, ""));
            self.create(plan, key, shape, ItemStatus::InProgress, set);
        }
        Ok(())
    }

    fn delta(
        &self,
        plan: &mut Plan,
        kind: ItemKind,
        id: &str,
        field: &str,
        delta: &str,
    ) -> Result<(), DisplayError> {
        let item = self.existing(kind, id)?;
        if item.status != ItemStatus::InProgress
            || item.data.get("transcript") == Some(&ItemValue::Json(true.into()))
            || (kind == ItemKind::ToolCall
                && item.data.get("args_complete") != Some(&ItemValue::Json(false.into())))
        {
            return Err(DisplayError::Journal("delta without an open explicit item"));
        }
        let mut set = self.metadata(plan);
        let mut append = BTreeMap::new();
        let replacement = self.reference(field).or_else(|| {
            self.fold
                .items
                .inline_chars(&item.id, field)
                .filter(|chars| chars.saturating_add(delta.chars().count()) > FIELD_CHARS)
                .map(|_| ItemValue::Omitted)
        });
        if let Some(replacement) = replacement {
            set.insert(field.into(), replacement);
            self.keep_citations_except(item, field, &mut set);
        } else if !delta.is_empty() {
            if self.fold.items.inline_chars(&item.id, field).is_some() {
                append.insert(field.into(), delta.into());
            } else {
                plan.omit_evidence = true;
            }
        }
        self.update(plan, item, None, set, append);
        Ok(())
    }

    fn keep_citations_except(
        &self,
        item: &Item,
        field: &str,
        set: &mut BTreeMap<String, ItemValue>,
    ) {
        if item.data.contains_key("citations") {
            let kept = citations::merge(item.data.get("citations"), &[], false, |part| {
                let key = citations::field_name(part);
                (key != field)
                    .then(|| self.fold.items.inline_chars(&item.id, key))
                    .flatten()
            });
            set.insert("citations".into(), ItemValue::Json(kept));
        }
    }

    fn settle(&self, plan: &mut Plan, owner: Option<&str>, waiting: impl Fn(&Item) -> bool) {
        let groups = if let Some(owner) = owner {
            plan.settle_child = Some(owner.to_owned());
            Box::new(self.fold.active.get(&Some(owner.to_owned())).into_iter())
                as Box<dyn Iterator<Item = &_>>
        } else {
            plan.settle_root = true;
            Box::new(self.fold.active.values())
        };
        let ordinals: BTreeMap<_, _> = groups
            .flat_map(|requests| requests.values().flatten())
            .map(|ordinal| {
                (
                    *ordinal,
                    &self.fold.items.items()
                        [usize::try_from(*ordinal - 1).expect("indexed ordinal")],
                )
            })
            .collect();
        for item in ordinals.into_values() {
            let status = if waiting(item) {
                ItemStatus::Waiting
            } else {
                ItemStatus::Interrupted
            };
            self.update(plan, item, Some(status), BTreeMap::new(), BTreeMap::new());
        }
    }

    fn existing(&self, kind: ItemKind, id: &str) -> Result<&Item, DisplayError> {
        let item = self
            .fold
            .items
            .get(&ItemId::new(kind, id))
            .filter(|item| kind != ItemKind::ToolCall || item.is_visible())
            .ok_or(DisplayError::Journal("item has no visible opener"))?;
        self.require_attribution(item)?;
        Ok(item)
    }

    fn require_attribution(&self, item: &Item) -> Result<(), DisplayError> {
        if self
            .event
            .owner()
            .is_some_and(|id| item.owner.as_deref() != Some(id))
            || self
                .correlation
                .request
                .as_ref()
                .is_some_and(|request| item.request.as_ref() != Some(request))
        {
            return Err(DisplayError::Journal("conflicting item owner or request"));
        }
        Ok(())
    }

    fn create(
        &self,
        plan: &mut Plan,
        id: ItemId,
        shape: ItemShape,
        status: ItemStatus,
        data: BTreeMap<String, ItemValue>,
    ) {
        plan.creations += 1;
        plan.patch.changes.push(ItemChange::Create {
            item: Item {
                id,
                ordinal: self.fold.items.items().len() as u64 + plan.creations,
                created_position: self.position,
                position: self.position,
                created_at: self.event.base().timestamp,
                updated_at: self.event.base().timestamp,
                owner: self.event.owner().map(str::to_owned),
                request: self.correlation.request.clone(),
                shape,
                status,
                data,
            },
        });
    }

    fn update(
        &self,
        plan: &mut Plan,
        item: &Item,
        status: Option<ItemStatus>,
        set: BTreeMap<String, ItemValue>,
        append: BTreeMap<String, String>,
    ) {
        plan.patch.changes.push(ItemChange::Update {
            id: item.id.clone(),
            fields: ItemFields {
                position: Some(self.position),
                updated_at: self.event.base().timestamp,
                status,
                bind_parent_message_id: None,
            },
            set,
            append,
            unset: Vec::new(),
        });
    }

    fn reference(&self, field: &str) -> Option<ItemValue> {
        self.correlation
            .content_refs
            .get(field)
            .cloned()
            .map(ItemValue::Reference)
    }

    fn text(&self, field: &str, value: &str) -> ItemValue {
        self.reference(field).unwrap_or_else(|| {
            if value.chars().take(FIELD_CHARS + 1).count() <= FIELD_CHARS {
                ItemValue::Inline(value.into())
            } else {
                ItemValue::Omitted
            }
        })
    }

    fn json(&self, field: &str, value: &Value, byte_cap: usize) -> ItemValue {
        self.reference(field).unwrap_or_else(|| {
            if compact_json(value, byte_cap)
                .is_some_and(|encoded| encoded.chars().count() <= FIELD_CHARS)
            {
                ItemValue::Json(value.clone())
            } else {
                ItemValue::Omitted
            }
        })
    }

    fn metadata(&self, plan: &mut Plan) -> BTreeMap<String, ItemValue> {
        let metadata = self.event.base().metadata.as_ref();
        // Replay evidence must not retain fields that this projection filters out.
        plan.omit_evidence |= metadata
            .is_some_and(|metadata| metadata.keys().any(|key| !metadata_key_is_projected(key)));
        self.project_metadata(metadata)
    }

    fn project_metadata(&self, metadata: Option<&Metadata>) -> BTreeMap<String, ItemValue> {
        metadata
            .into_iter()
            .flat_map(|metadata| metadata.iter())
            .filter(|(key, _)| metadata_key_is_projected(key))
            .map(|(key, value)| {
                let key = format!("metadata.{key}");
                let value = self.json(&key, value, FIELD_CHARS * 4);
                (key, value)
            })
            .collect()
    }
}

fn metadata_key_is_projected(key: &str) -> bool {
    key.len() <= 119 && !matches!(key, "memory_sources" | "marker" | TOOL_OUTCOME_KEY)
}

pub(super) const fn reply_status(evidence: ReplyEvidence) -> ItemStatus {
    match evidence.outcome {
        Some(ToolOutcome::Denied) => ItemStatus::Failed,
        None if evidence.failed => ItemStatus::Failed,
        Some(ToolOutcome::Skipped) | None => ItemStatus::Completed,
    }
}

pub(super) fn outcome_value(outcome: ToolOutcome) -> ItemValue {
    ItemValue::Inline(outcome.as_str().into())
}

fn reply_fields(set: &mut BTreeMap<String, ItemValue>, evidence: ReplyEvidence) -> ItemStatus {
    if let Some(outcome) = evidence.outcome {
        set.insert("result_outcome".into(), outcome_value(outcome));
    }
    reply_status(evidence)
}

const fn text_role(role: TextMessageRole) -> &'static str {
    match role {
        TextMessageRole::Developer => "developer",
        TextMessageRole::System => "system",
        TextMessageRole::Assistant => "assistant",
        TextMessageRole::User => "user",
    }
}
