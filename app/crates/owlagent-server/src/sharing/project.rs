//! One allowlisted projector for persisted pages, tail, live refresh and reconnect.
use owlagent::stream_protocol::display::{Item, ItemKind, ItemStatus, ItemValue};
use owlagent_protocol::{
    Thread,
    sharing::{GuestItem, GuestThread, ShareGrant, ShareScope},
};
use serde_json::Value;

pub(crate) fn thread(thread: Thread, grant: &ShareGrant) -> GuestThread {
    let project = grant.scope == ShareScope::Project;
    let shared_coordinator =
        thread.coordinator_thread_id.as_deref() == Some(grant.target_id.as_str());
    GuestThread {
        thread_id: thread.thread_id,
        title: thread.title,
        project_id: project.then_some(thread.project_id).flatten(),
        coordinator_thread_id: (project || shared_coordinator)
            .then_some(thread.coordinator_thread_id)
            .flatten(),
        kind: thread.kind,
        role: thread.role,
        archived: thread.archived,
        created_at: thread.created_at,
        touched_at: thread.touched_at,
        agent_id: Some(thread.config.agent_id),
        model_id: thread.config.default_model_id,
        last_primary_input_tokens: thread.last_primary_input_tokens,
        context_limit: thread.context_limit,
        pending_prompt: thread.pending_prompt,
    }
}

fn private_text(s: &str) -> bool {
    [
        "ask_user_question_async",
        "tool_execution_result",
        "tool_execution_wait",
        "tool_execution.completion",
    ]
    .iter()
    .any(|value| s.contains(value))
}

fn private_value(value: &Value) -> bool {
    match value {
        Value::String(text) => private_text(text),
        Value::Array(values) => values.iter().any(private_value),
        Value::Object(values) => values
            .iter()
            .any(|(key, value)| private_text(key) || private_value(value)),
        _ => false,
    }
}

fn private_metadata(item: &Item, key: &str, value: &ItemValue) -> bool {
    if key == crate::display::ATTACHMENTS_FIELD {
        return item.id.kind != ItemKind::TextMessage
            || item.shape.role.as_deref() != Some("user")
            || item.owner.is_some();
    }
    let lower = key.to_ascii_lowercase();
    if lower.contains("acp") {
        return !(key == "metadata.owlagent.acp"
            && item.id.kind == ItemKind::TextMessage
            && item.owner.is_none()
            && matches!(value, ItemValue::Json(v)
                if v.pointer("/session/kind").and_then(Value::as_str) == Some("root")
                    && !private_value(v)));
    }
    lower.starts_with("metadata.")
        && (private_text(key)
            || match value {
                ItemValue::Inline(text) => private_text(text),
                ItemValue::Json(value) => private_value(value),
                ItemValue::Reference(_) | ItemValue::Omitted => true,
            })
}

pub(crate) fn item(item: &Item) -> Option<GuestItem> {
    if !item.is_visible()
        || item
            .data
            .iter()
            .any(|(key, value)| private_metadata(item, key, value))
    {
        return None;
    }
    let status = match item.status {
        ItemStatus::InProgress => "in_progress",
        ItemStatus::Completed => "completed",
        ItemStatus::Failed => "failed",
        ItemStatus::Waiting => "waiting",
        ItemStatus::Interrupted => "interrupted",
    }
    .to_owned();
    match item.id.kind {
        ItemKind::TextMessage => {
            let role = item.shape.role.as_deref()?;
            if !matches!(role, "user" | "assistant") {
                return None;
            }
            let attachments = match item.data.get(crate::display::ATTACHMENTS_FIELD) {
                Some(ItemValue::Json(value)) if role == "user" => {
                    serde_json::from_value(value.clone()).ok()?
                }
                _ => Vec::new(),
            };
            let text = match item.data.get("content") {
                Some(ItemValue::Inline(text)) => text.clone(),
                _ if !attachments.is_empty() => String::new(),
                _ => return None,
            };
            Some(GuestItem::Message {
                ordinal: item.ordinal,
                role: role.to_owned(),
                text,
                attachments,
                status,
            })
        }
        ItemKind::ToolCall => {
            let name = item.shape.name.as_deref()?;
            if item.data.get("args_complete") != Some(&ItemValue::Json(Value::Bool(true)))
                || !matches!(
                    name,
                    "file_read"
                        | "file_list"
                        | "file_search"
                        | "file_stat"
                        | "file_patch"
                        | "web_search"
                        | "web_fetch"
                )
                || item.data.iter().any(|(key, value)| match value {
                    ItemValue::Inline(text) => private_text(text),
                    ItemValue::Json(value) => private_value(value),
                    // The DTO emits neither payload nor reference. A deferred call
                    // has complete arguments by contract but no argument body here.
                    ItemValue::Omitted => !matches!(key.as_str(), "args" | "result"),
                    ItemValue::Reference(_) => key != "result",
                })
            {
                return None;
            }
            Some(GuestItem::Tool {
                ordinal: item.ordinal,
                tool: name.to_owned(),
                status,
            })
        }
        ItemKind::Observation | ItemKind::ReasoningMessage => None,
    }
}
