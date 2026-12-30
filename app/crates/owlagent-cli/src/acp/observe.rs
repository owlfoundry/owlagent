use super::{Error, Rpc, Wire};
use owlagent_client::Client;
use owlagent_protocol::Position;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct Projection {
    roles: HashMap<String, String>,
    thoughts: HashSet<String>,
    calls: Calls,
    watermark: u64,
    pub interrupt_tools: HashMap<String, String>,
}

impl Projection {
    pub fn next_run(&mut self) {
        self.watermark = 0;
        self.roles.clear();
        self.thoughts.clear();
        self.interrupt_tools.clear();
    }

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
                wire.update(thread, chunk("agent_thought_chunk", message, delta))
                    .await
            }
            Some("REASONING_MESSAGE_END") => {
                self.thoughts.remove(message);
                Ok(())
            }
            Some("TOOL_CALL_START" | "TOOL_CALL_CHUNK") if !tool.is_empty() => {
                if let Some(name) = event["toolCallName"].as_str()
                    && let Some(start) = self.calls.start(tool, name)
                {
                    wire.update(thread, start).await?;
                }
                self.arguments(tool, delta);
                Ok(())
            }
            Some("TOOL_CALL_ARGS") => {
                self.arguments(tool, delta);
                Ok(())
            }
            Some("TOOL_CALL_END") => {
                if let Some(args) = self.calls.arguments.get(tool) {
                    let args = serde_json::from_str(args).unwrap_or(Value::Null);
                    wire.update(thread, json!({"sessionUpdate":"tool_call_update","toolCallId":tool,"status":"in_progress","rawInput":args})).await?;
                }
                Ok(())
            }
            Some("TOOL_CALL_RESULT") if !tool.is_empty() => {
                if let Some(start) = self.calls.start(tool, "Tool") {
                    wire.update(thread, start).await?;
                }
                self.calls.arguments.remove(tool);
                let failed = event["metadata"]["owlagent.system_failure"] == true
                    || !event["metadata"]["owlagent.tool_outcome"].is_null();
                let status = if failed { "failed" } else { "completed" };
                wire.update(thread, json!({"sessionUpdate":"tool_call_update", "toolCallId":tool,"status":status,"rawOutput":event["content"]})).await
            }
            Some("CUSTOM") => {
                let mut updates = vec![];
                self.calls.peer(event, &mut updates);
                for update in updates {
                    wire.update(thread, update).await?;
                }
                Ok(())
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
        wire.update(thread, chunk(kind, message, text)).await
    }

    fn arguments(&mut self, tool: &str, delta: &str) {
        if let Some(buffer) = self.calls.arguments.get_mut(tool) {
            let count = (16 * 1024usize)
                .saturating_sub(buffer.len())
                .min(delta.len());
            buffer.push_str(&delta[..delta.floor_char_boundary(count)]);
        }
    }
}

#[derive(Default)]
struct Calls {
    seen: HashSet<String>,
    arguments: HashMap<String, String>,
}

impl Calls {
    fn start(&mut self, id: &str, title: &str) -> Option<Value> {
        self.seen.insert(id.to_owned()).then(|| {
            self.arguments.insert(id.to_owned(), String::new());
            tool_start(id, title)
        })
    }

    fn peer(&mut self, event: &Value, updates: &mut Vec<Value>) {
        let payload = &event["value"];
        match event["name"].as_str() {
            Some("owlagent.acp.plan") if payload["entries"].is_array() => {
                updates.push(json!({"sessionUpdate":"plan","entries":payload["entries"]}));
            }
            Some("owlagent.acp.tool") => {
                let Some(id) = payload["toolCallId"].as_str().filter(|id| !id.is_empty()) else {
                    return;
                };
                let title = payload["title"]
                    .as_str()
                    .or_else(|| payload["name"].as_str())
                    .unwrap_or("Tool");
                let first = self.seen.insert(id.to_owned());
                let mut update = if first {
                    tool_start(id, title)
                } else {
                    json!({"sessionUpdate":"tool_call_update","toolCallId":id})
                };
                if !first && payload.get("title").is_some_and(Value::is_string) {
                    update["title"] = json!(title);
                }
                for field in ["kind", "status"] {
                    if let Some(value) = payload.get(field).filter(|v| v.is_string()) {
                        update[field] = value.clone();
                    }
                }
                updates.push(update);
            }
            _ => (),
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
    'pages: loop {
        let window = client.display_replay(id, before).await?;
        if window.history_revision != initial.history_revision {
            return Err(Error::output_lost());
        }
        if window.runs.is_empty() {
            break;
        }
        if window.cursor() == before {
            return Err(Error::output_lost());
        }
        before = window.cursor();
        for run in window.runs {
            if run.history_revision < initial.history_revision {
                break 'pages;
            }
            if run.history_revision != initial.history_revision {
                return Err(Error::output_lost());
            }
            size += run
                .items
                .iter()
                .map(|item| item.to_string().len())
                .sum::<usize>();
            if size > 32 * 1024 * 1024 || runs.len() >= 4096 {
                return Err(Error(-32603, "Session replay exceeds the display limit"));
            }
            runs.push(run.items);
        }
        if before.is_none() {
            break;
        }
    }
    let current = client.thread(id).await?;
    if current.history_revision != initial.history_revision
        || current.writer_epoch != initial.writer_epoch
        || current.archived
        || current.kind != owlagent_protocol::ThreadKind::Root
        || current.role != owlagent_protocol::ThreadRole::Ordinary
    {
        return Err(Error::output_lost());
    }
    let mut calls = Calls::default();
    for items in runs.into_iter().rev() {
        let mut updates = vec![];
        for item in &items {
            replay_item(item, &mut calls, &mut updates);
        }
        for update in updates {
            wire.update(id, update).await?;
        }
    }
    Ok(())
}

fn replay_item(item: &Value, calls: &mut Calls, updates: &mut Vec<Value>) {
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
            if calls.seen.insert(id.to_owned()) {
                updates.push(tool_start(
                    id,
                    item["shape"]["name"].as_str().unwrap_or("Tool"),
                ));
            }
            let status = match item["status"].as_str() {
                Some("completed") => "completed",
                Some("failed" | "interrupted") => "failed",
                Some("in_progress") => "in_progress",
                _ => "pending",
            };
            let mut update =
                json!({"sessionUpdate":"tool_call_update", "toolCallId":id,"status":status});
            if let Some(args) = item["data"]["args"].get("value") {
                update["rawInput"] = args.as_str().map_or_else(
                    || args.clone(),
                    |s| serde_json::from_str(s).unwrap_or(Value::Null),
                );
            }
            if let Some(result) = item["data"]["result"].get("value") {
                update["rawOutput"] = result.clone();
            }
            updates.push(update);
        }
        Some("observation") => calls.peer(&item["data"]["event"]["value"], updates),
        _ => (),
    }
}

#[test]
fn acp_tool_and_plan_replay_preserve_the_update_and_tool_identity() {
    let observation = |name, value| json!({"id":{"kind":"observation"},"data":{"event":{"value":{"type":"CUSTOM","name":name,"value":value}}}});
    let mut calls = Calls::default();
    let mut updates = Vec::new();
    replay_item(
        &observation(
            "owlagent.acp.tool",
            json!({"toolCallId":"peer-1","title":"Read file","status":"pending"}),
        ),
        &mut calls,
        &mut updates,
    );
    replay_item(
        &observation(
            "owlagent.acp.tool",
            json!({"toolCallId":"peer-1","status":"failed"}),
        ),
        &mut calls,
        &mut updates,
    );
    replay_item(
        &observation(
            "owlagent.acp.plan",
            json!({"entries":[{"content":"Read file","priority":"high","status":"completed"}]}),
        ),
        &mut calls,
        &mut updates,
    );
    assert_eq!(updates[0]["sessionUpdate"], "tool_call");
    assert_eq!(updates[0]["title"], "Read file");
    assert_eq!(
        updates[1],
        json!({"sessionUpdate":"tool_call_update","toolCallId":"peer-1","status":"failed"})
    );
    assert_eq!(updates[2]["sessionUpdate"], "plan");
    assert_eq!(updates[2]["entries"][0]["content"], "Read file");

    let mut updates = Vec::new();
    let native = json!({"id":{"kind":"tool_call","id":"native-1"},"shape":{"name":"search"},"status":"pending","data":{"args":{"value":"{\"query\":\"owls\"}"}}});
    replay_item(&native, &mut calls, &mut updates);
    let mut completed = native.clone();
    completed["status"] = json!("completed");
    completed["data"] = json!({"result":{"value":"found"}});
    replay_item(&completed, &mut calls, &mut updates);
    assert_eq!(updates.len(), 3);
    assert_eq!(updates[1]["rawInput"], json!({"query":"owls"}));
    assert_eq!(updates[2]["sessionUpdate"], "tool_call_update");
    assert!(updates[2].get("rawInput").is_none());
}
