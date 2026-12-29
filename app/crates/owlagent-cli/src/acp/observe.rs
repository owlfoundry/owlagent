use super::{Error, Rpc, Wire};
use owlagent_client::Client;
use owlagent_protocol::Position;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct Projection {
    roles: HashMap<String, String>,
    thoughts: HashSet<String>,
    calls: HashMap<String, String>,
    watermark: u64,
    pub interrupt_tools: HashMap<String, String>,
}

impl Projection {
    pub async fn event(
        &mut self,
        wire: &Wire,
        thread: &str,
        position: &Position,
        event: &Value,
    ) -> Rpc<()> {
        if let Position::Durable(position) = position {
            if *position <= self.watermark {
                return Ok(());
            }
            if *position != self.watermark + 1 {
                return Err(Error::output_lost());
            }
            self.watermark = *position;
        }
        if !event["subagentRunId"].is_null() {
            return Ok(());
        }
        let message = event["messageId"].as_str().unwrap_or_default();
        let tool = event["toolCallId"].as_str().unwrap_or_default();
        let delta = event["delta"].as_str().unwrap_or_default();
        match event["type"].as_str() {
            Some("RUN_FINISHED") => {
                if let Some(interrupts) = event["outcome"]["interrupts"].as_array() {
                    for interrupt in interrupts {
                        if let (Some(id), Some(tool)) =
                            (interrupt["id"].as_str(), interrupt["toolCallId"].as_str())
                        {
                            self.interrupt_tools.insert(id.to_owned(), tool.to_owned());
                        }
                    }
                }
                Ok(())
            }
            Some("TEXT_MESSAGE_START" | "TEXT_MESSAGE_CHUNK") => {
                if let Some(role) = event["role"].as_str() {
                    self.roles.insert(message.to_owned(), role.to_owned());
                } else {
                    self.roles
                        .entry(message.to_owned())
                        .or_insert_with(|| "assistant".to_owned());
                }
                self.text(wire, thread, message, delta).await
            }
            Some("TEXT_MESSAGE_CONTENT") => self.text(wire, thread, message, delta).await,
            Some("TEXT_MESSAGE_END") => {
                self.roles.remove(message);
                Ok(())
            }
            Some("REASONING_MESSAGE_START") => {
                self.thoughts.insert(message.to_owned());
                Ok(())
            }
            Some("REASONING_MESSAGE_CONTENT" | "REASONING_MESSAGE_CHUNK")
                if self.thoughts.contains(message) =>
            {
                wire.stream_update(thread, chunk("agent_thought_chunk", message, delta))
                    .await
            }
            Some("REASONING_MESSAGE_END") => {
                self.thoughts.remove(message);
                Ok(())
            }
            Some("TOOL_CALL_START" | "TOOL_CALL_CHUNK") if !tool.is_empty() => {
                if let Some(name) = event["toolCallName"].as_str() {
                    self.calls.entry(tool.to_owned()).or_default();
                    wire.stream_update(thread, tool_start(tool, name)).await?;
                }
                self.arguments(tool, delta);
                Ok(())
            }
            Some("TOOL_CALL_ARGS") => {
                self.arguments(tool, delta);
                Ok(())
            }
            Some("TOOL_CALL_END") => {
                if let Some(args) = self.calls.get(tool) {
                    let args = serde_json::from_str(args).unwrap_or(Value::Null);
                    wire.stream_update(thread, json!({"sessionUpdate":"tool_call_update","toolCallId":tool,"status":"in_progress","rawInput":args})).await?;
                }
                Ok(())
            }
            Some("TOOL_CALL_RESULT") => {
                if self.calls.remove(tool).is_none() {
                    wire.stream_update(thread, tool_start(tool, "Tool")).await?;
                }
                wire.stream_update(thread, json!({"sessionUpdate":"tool_call_update", "toolCallId":tool,"status":"completed","rawOutput":event["content"]})).await
            }
            _ => Ok(()),
        }
    }

    async fn text(&self, wire: &Wire, thread: &str, message: &str, text: &str) -> Rpc<()> {
        if text.is_empty() {
            return Ok(());
        }
        let kind = match self.roles.get(message).map(String::as_str) {
            Some("user") => "user_message_chunk",
            Some("assistant") => "agent_message_chunk",
            _ => return Ok(()),
        };
        wire.stream_update(thread, chunk(kind, message, text)).await
    }

    fn arguments(&mut self, tool: &str, delta: &str) {
        if let Some(buffer) = self.calls.get_mut(tool) {
            let count = (16 * 1024usize)
                .saturating_sub(buffer.len())
                .min(delta.len());
            buffer.push_str(&delta[..delta.floor_char_boundary(count)]);
        }
    }
}

pub(super) fn chunk(kind: &str, id: &str, text: &str) -> Value {
    json!({"sessionUpdate":kind,"messageId":id,"content":{"type":"text","text":text}})
}

fn tool_start(id: &str, title: &str) -> Value {
    json!({"sessionUpdate":"tool_call","toolCallId":id,"title":title,"status":"pending","kind":"other"})
}

pub(super) async fn replay(client: &Client, wire: &Wire, id: &str) -> Rpc<()> {
    let initial = client.thread(id).await?;
    let mut runs = vec![];
    let mut before = None;
    let mut size = 0;
    loop {
        let window = client.display_replay(id, before).await?;
        if window.history_revision != initial.history_revision {
            return Err(Error::output_lost());
        }
        if window.runs.is_empty() {
            break;
        }
        if window.before == before {
            return Err(Error::output_lost());
        }
        before = window.before;
        for run in window.runs {
            let mut updates = vec![];
            for item in &run.items {
                replay_item(item, &mut updates);
            }
            size += updates
                .iter()
                .map(|value| value.to_string().len())
                .sum::<usize>();
            if size > 32 * 1024 * 1024 || runs.len() >= 4096 {
                return Err(Error(-32603, "Session replay exceeds the display limit"));
            }
            runs.push(updates);
        }
        if before.is_none() {
            break;
        }
    }
    let current = client.thread(id).await?;
    if current.history_revision != initial.history_revision
        || current.writer_epoch != initial.writer_epoch
        || current.archived
        || current.role != owlagent_protocol::ThreadRole::Ordinary
    {
        return Err(Error::output_lost());
    }
    for updates in runs.into_iter().rev() {
        for update in updates {
            wire.stream_update(id, update).await?;
        }
    }
    Ok(())
}

fn replay_item(item: &Value, updates: &mut Vec<Value>) {
    if !item["owner"].is_null() || item["data"]["visible"]["value"] == false {
        return;
    }
    let id = item["id"]["id"].as_str().unwrap_or_default();
    let text = item["data"]["content"]["value"]
        .as_str()
        .unwrap_or_default();
    match item["id"]["kind"].as_str() {
        Some("text_message") if !text.is_empty() => match item["shape"]["role"].as_str() {
            Some("user") => updates.push(chunk("user_message_chunk", id, text)),
            Some("assistant") => updates.push(chunk("agent_message_chunk", id, text)),
            _ => (),
        },
        Some("reasoning_message") if !text.is_empty() => {
            updates.push(chunk("agent_thought_chunk", id, text));
        }
        Some("tool_call") => {
            updates.push(tool_start(
                id,
                item["shape"]["name"].as_str().unwrap_or("Tool"),
            ));
            let status = match item["status"].as_str() {
                Some("completed") => "completed",
                Some("failed" | "interrupted") => "failed",
                Some("in_progress") => "in_progress",
                _ => "pending",
            };
            updates.push(json!({"sessionUpdate":"tool_call_update", "toolCallId":id,"status":status,
                "rawInput":item["data"]["args"]["value"],"rawOutput":item["data"]["result"]["value"]}));
        }
        _ => (),
    }
}
