use super::reply_fields;
use super::{
    BTreeMap, DisplayError, Frame, HashSet, Item, ItemChange, ItemId, ItemKind, ItemShape,
    ItemStatus, ItemValue, Plan, Value,
};
use crate::wire::{Message, ToolCall};

impl Frame<'_> {
    pub(super) fn replace_messages(
        &self,
        plan: &mut Plan,
        messages: &[Message],
    ) -> Result<(), DisplayError> {
        // Snapshot bodies are represented only by display items, not by replay evidence or
        // by another copy of the text in the grammar's identity/document index.
        plan.omit_evidence = true;
        let mut present = HashSet::new();
        let has_reasoning = messages
            .iter()
            .any(|message| matches!(message, Message::Reasoning { .. }));
        let mut replies: BTreeMap<_, _> = messages
            .iter()
            .filter_map(|message| match message {
                Message::Tool { tool_call_id, .. } => Some((tool_call_id.as_str(), message)),
                _ => None,
            })
            .collect();
        for message in messages
            .iter()
            .filter(|message| !matches!(message, Message::Tool { .. } | Message::Activity { .. }))
        {
            present.insert(self.replace_message(plan, message)?);
            if let Message::Assistant {
                id,
                subagent_run_id,
                tool_calls: Some(calls),
                ..
            } = message
            {
                for call in calls {
                    present.insert(ItemId::new(ItemKind::ToolCall, &call.id));
                    self.replace_call(
                        plan,
                        id,
                        subagent_run_id,
                        call,
                        replies.remove(call.id.as_str()),
                    )?;
                }
            }
        }
        for (id, reply) in replies {
            let key = ItemId::new(ItemKind::ToolCall, id);
            if let Some(item) = self.fold.items.get(&key).filter(|item| item.is_visible()) {
                present.insert(key);
                let mut set = BTreeMap::new();
                let status = self.snapshot_reply(&mut set, id, reply)?;
                self.replace_fields(plan, item, Some(status), set, |key| {
                    key.starts_with("metadata.") || reply_supplement(key)
                });
            }
        }
        if !self.correlation.content_refs.is_empty() && plan.patch.changes.len() > 1 {
            return Err(DisplayError::Content(
                "ambiguous reference in multi-item message snapshot",
            ));
        }
        for item in self
            .fold
            .items
            .items()
            .iter()
            .filter(|item| item.is_visible() && !present.contains(&item.id))
        {
            self.hide_absent(plan, item, has_reasoning);
        }
        plan.clear_hidden_tails = true;
        Ok(())
    }
    fn hide_absent(&self, plan: &mut Plan, item: &Item, has_reasoning: bool) {
        let mut set = BTreeMap::from([("visible".into(), ItemValue::Json(Value::Bool(false)))]);
        let status = match item.id.kind {
            ItemKind::TextMessage | ItemKind::ReasoningMessage
                if item.id.kind == ItemKind::TextMessage || has_reasoning =>
            {
                set.insert("content".into(), ItemValue::Omitted);
                ItemStatus::Completed
            }
            ItemKind::ToolCall
                if self
                    .fold
                    .grammar
                    .entity_shape(true, &item.id.id)
                    .is_some_and(|shape| !shape.explicit && shape.parent.is_some())
                    && self.fold.grammar.tool_reply(&item.id.id).is_none() =>
            {
                set.insert("args".into(), ItemValue::Omitted);
                set.insert("args_complete".into(), ItemValue::Json(Value::Bool(true)));
                ItemStatus::Interrupted
            }
            _ => return,
        };
        self.replace_fields(plan, item, Some(status), set, |_| true);
    }

    fn replace_call(
        &self,
        plan: &mut Plan,
        parent: &str,
        owner: &super::Owner,
        call: &ToolCall,
        reply: Option<&Message>,
    ) -> Result<(), DisplayError> {
        let key = ItemId::new(ItemKind::ToolCall, &call.id);
        let mut set = self.project_metadata(call.metadata.as_ref());
        set.insert("args".into(), self.text("args", &call.function.arguments));
        if let Some(value) = &call.encrypted_value {
            set.insert(
                "encrypted_value".into(),
                self.text("encrypted_value", value),
            );
        }
        let mut status = reply
            .map(|reply| self.snapshot_reply(&mut set, &call.id, reply))
            .transpose()?;
        let item = self.fold.items.get(&key);
        if item.is_none_or(|item| !item.is_visible()) {
            set.insert("args_complete".into(), ItemValue::Json(Value::Bool(true)));
            status = Some(status.unwrap_or_else(|| {
                if let Some((message_id, evidence)) = self.fold.grammar.tool_reply(&call.id) {
                    set.insert("result".into(), ItemValue::Omitted);
                    set.insert(
                        "result_message_id".into(),
                        ItemValue::Inline(message_id.into()),
                    );
                    reply_fields(&mut set, evidence)
                } else if self.fold.grammar.owner_is_closed(owner) {
                    ItemStatus::Interrupted
                } else {
                    ItemStatus::InProgress
                }
            }));
            if item.is_some() {
                set.insert("visible".into(), ItemValue::Json(Value::Bool(true)));
            }
        }
        let shape = ItemShape {
            name: Some(call.function.name.clone()),
            parent_message_id: Some(parent.into()),
            role: None,
        };
        if let Some(item) = item {
            if item.owner != *owner
                || item.shape.name != shape.name
                || item
                    .shape
                    .parent_message_id
                    .as_deref()
                    .is_some_and(|prior| prior != parent)
            {
                return Err(DisplayError::Journal(
                    "message snapshot changed a tool identity",
                ));
            }
            self.replace_fields(plan, item, status, set, |key| {
                key == "encrypted_value"
                    || key.starts_with("metadata.")
                    || reply.is_some() && reply_supplement(key)
            });
            if item.shape.parent_message_id.is_none()
                && let Some(ItemChange::Update { fields, .. }) = plan.patch.changes.last_mut()
            {
                fields.bind_parent_message_id = shape.parent_message_id;
            }
        } else {
            self.create(
                plan,
                key,
                shape,
                status.expect("new snapshot call status"),
                set,
            );
            if let Some(ItemChange::Create { item }) = plan.patch.changes.last_mut() {
                item.owner.clone_from(owner);
            }
        }
        Ok(())
    }

    fn snapshot_reply(
        &self,
        set: &mut BTreeMap<String, ItemValue>,
        call: &str,
        reply: &Message,
    ) -> Result<ItemStatus, DisplayError> {
        let Message::Tool {
            id,
            content,
            error,
            encrypted_value,
            metadata,
            ..
        } = reply
        else {
            unreachable!("snapshot reply must be a tool message");
        };
        set.extend(self.project_metadata(metadata.as_ref()));
        self.result_fields(set, id, content);
        if let Some(error) = error {
            set.insert("result_error".into(), self.text("result_error", error));
        }
        if let Some(value) = encrypted_value {
            set.insert(
                "result_encrypted_value".into(),
                self.text("result_encrypted_value", value),
            );
        }
        let evidence =
            self.fold
                .grammar
                .reply_evidence(call, metadata.as_ref(), error.as_deref())?;
        Ok(reply_fields(set, evidence))
    }

    fn replace_message(&self, plan: &mut Plan, message: &Message) -> Result<ItemId, DisplayError> {
        let value = serde_json::to_value(message).map_err(crate::consumer::StreamError::from)?;
        let role = value["role"].as_str().expect("typed message role");
        let id = value["id"].as_str().expect("typed message ID");
        let kind = if role == "reasoning" {
            ItemKind::ReasoningMessage
        } else {
            ItemKind::TextMessage
        };
        let key = ItemId::new(kind, id);
        let owner = value["subagentRunId"].as_str().map(str::to_owned);
        let shape = ItemShape {
            role: Some(role.into()),
            name: value["name"].as_str().map(str::to_owned),
            parent_message_id: None,
        };
        let mut set = BTreeMap::new();
        let content = &value["content"];
        if content.is_array() {
            set.insert(
                "content_parts".into(),
                self.json("content_parts", content, super::FIELD_CHARS * 4),
            );
        }
        set.insert(
            "content".into(),
            self.text("content", content.as_str().unwrap_or_default()),
        );
        if let Some(encrypted) = value["encryptedValue"].as_str() {
            set.insert(
                "encrypted_value".into(),
                self.text("encrypted_value", encrypted),
            );
        }
        if let Some(metadata) = value["metadata"].as_object() {
            set.extend(
                metadata
                    .iter()
                    .filter(|(key, _)| key.len() <= 119)
                    .map(|(key, value)| {
                        let field = format!("metadata.{key}");
                        let data = self.json(&field, value, super::FIELD_CHARS * 4);
                        (field, data)
                    }),
            );
        }
        if let Some(item) = self.fold.items.get(&key) {
            if owner != item.owner || shape != item.shape {
                return Err(DisplayError::Journal(
                    "message snapshot changed a display identity",
                ));
            }
            // A standalone transcript has no grammar opener. Its snapshot replacement is
            // closed, unlike a snapshot updating a still-open explicit message.
            let status = (item.status == ItemStatus::InProgress
                && !self
                    .fold
                    .grammar
                    .entity_shape(false, id)
                    .is_some_and(|shape| shape.open))
            .then_some(ItemStatus::Completed);
            self.replace_fields(plan, item, status, set, |_| true);
        } else {
            self.create(plan, key.clone(), shape, ItemStatus::Completed, set);
            if let Some(ItemChange::Create { item }) = plan.patch.changes.last_mut() {
                item.owner = owner;
            }
        }
        Ok(key)
    }

    fn replace_fields(
        &self,
        plan: &mut Plan,
        item: &Item,
        status: Option<ItemStatus>,
        set: BTreeMap<String, ItemValue>,
        replace: impl Fn(&str) -> bool,
    ) {
        let unset = item
            .data
            .keys()
            .filter(|key| replace(key) && !set.contains_key(*key))
            .cloned()
            .collect();
        self.update(plan, item, status, set, BTreeMap::new());
        if let Some(ItemChange::Update { unset: removed, .. }) = plan.patch.changes.last_mut() {
            *removed = unset;
        }
    }
}

fn reply_supplement(key: &str) -> bool {
    matches!(key, "result_error" | "result_encrypted_value")
}
