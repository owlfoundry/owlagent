//! Prompt-scoped host tools for ACP, with an authenticated loopback MCP carrier.
use crate::{acp_approval::AcpApprovalBroker, db::Db, http::Shared};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use owlagent::{
    BoxFuture,
    core::PrivateNetworkAccess,
    harness::{
        run::RunLimits,
        subagents::acp::{
            CallbackError, CallbackScope, PromptBridge,
            bridge::{Bridge, DispatchTool, ToolCall, ToolDispatcher, ToolSpec},
        },
        web::WebAccess,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const SERVER: &str = "owlagent-host";
const MAX_WRITE_IDS: usize = 16_384;

#[derive(Clone, Copy)]
#[allow(clippy::struct_excessive_bools)] // Independent prompt-scoped tool capabilities.
pub struct Surface {
    pub file_memory: bool,
    pub questions: bool,
    pub browser_handback: bool,
    pub web: bool,
    pub network: PrivateNetworkAccess,
    pub collaboration: Option<crate::collaboration::Surface>,
}

impl Surface {
    pub fn specs(self) -> Vec<ToolSpec> {
        let mut tools = Vec::new();
        let mut add = |name: &str, description: &str, fields: &[(&str, usize)]| {
            let props = fields
                .iter()
                .map(|(key, max)| {
                    (
                        (*key).to_owned(),
                        json!({"type":"string","minLength":1,"maxLength":max}),
                    )
                })
                .collect::<serde_json::Map<_, _>>();
            let required = fields.iter().map(|(key, _)| key).collect::<Vec<_>>();
            tools.push(ToolSpec { name: name.into(), identity: format!("acp/host/{name}"), description: description.into(), input_schema: json!({"type":"object","properties":props,"required":required,"additionalProperties":false}) });
        };
        if self.file_memory {
            add(
                "memory_file_list",
                "List the files in an authorized memory mount.",
                &[("mount", 32)],
            );
            add(
                "memory_file_read",
                "Read a bounded file from an authorized memory mount.",
                &[("mount", 32), ("path", 512)],
            );
        }
        if self.questions {
            add(
                "ask_user_question",
                "Ask the owner a yes/no question. Returns yes, no, or cancelled.",
                &[("question", 240)],
            );
        }
        if self.browser_handback {
            add(
                "browser_notify_on_handback",
                "Register this Thread for a follow-up when the owner returns control of its selected browser.",
                &[("browser", 64)],
            );
        }
        if self.web {
            add(
                "web_scrape",
                "Read a public web URL as bounded untrusted text.",
                &[("url", 4096)],
            );
        }
        if self.file_memory {
            tools.extend(crate::acp_memory::specs());
        }
        if let Some(surface) = self.collaboration {
            tools.extend(crate::collaboration::specs(surface, false));
        }
        tools
    }
}

pub struct Dispatcher {
    pub app: Shared,
    pub db: Db,
    pub thread: String,
    pub writer: String,
    pub epoch: u64,
    pub run_cancel: CancellationToken,
    pub memory: Option<Arc<crate::acp_memory::Session>>,
    pub peer: String,
    pub broker: Arc<AcpApprovalBroker>,
    pub web: Option<Arc<dyn owlagent::WebProvider>>,
    pub network: PrivateNetworkAccess,
    pub bot_reports: bool,
    pub browser_keys: Vec<String>,
}

impl Dispatcher {
    pub(crate) fn memory_fence(&self) -> crate::acp_memory::Fence {
        crate::acp_memory::Fence {
            app: self.app.clone(),
            thread: self.thread.clone(),
            writer: self.writer.clone(),
            epoch: self.epoch,
            peer: self.peer.clone(),
            cancelled: self.run_cancel.clone(),
            revocation: None,
        }
    }

    async fn allowed(&self, tool: &DispatchTool) -> Result<(), CallbackError> {
        let thread = self.thread.clone();
        let writer = self.writer.clone();
        let epoch = self.epoch;
        let active: bool = self.db.read(move |db| Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM runs r JOIN threads t USING(thread_id) WHERE r.run_id=?1 AND r.thread_id=?2 AND r.writer_epoch=?3 AND t.writer_epoch=?3 AND r.ended_at IS NULL AND r.status IN ('running','waiting_approval'))",
            rusqlite::params![writer, thread, epoch], |row| row.get(0),
        )?)).await.map_err(|_| CallbackError::Denied)?;
        if !active || self.run_cancel.is_cancelled() || !tool.admit() {
            return Err(CallbackError::Denied);
        }
        Ok(())
    }
}

impl ToolDispatcher for Dispatcher {
    fn dispatch(&self, tool: DispatchTool) -> BoxFuture<'_, Result<Value, CallbackError>> {
        Box::pin(async move {
            if !jsonschema::is_valid(&tool.target.input_schema, &tool.arguments) {
                return Err(CallbackError::InvalidParameters);
            }
            self.allowed(&tool).await?;
            let string = |key: &str| {
                tool.arguments[key]
                    .as_str()
                    .ok_or(CallbackError::InvalidParameters)
            };
            let result = match tool.target.identity.as_str() {
                "acp/host/memory_file_list" | "acp/host/memory_file_read" => {
                    let name = string("mount")?;
                    let memory = self.memory.as_ref().ok_or(CallbackError::Denied)?;
                    let path = if tool.target.identity.ends_with("_list") {
                        None
                    } else {
                        Some(string("path")?)
                    };
                    memory.read_compat(name, path).await?
                }
                "acp/host/ask_user_question" => {
                    let answer = self
                        .broker
                        .question(string("question")?, tool.revocation())
                        .await
                        .map_err(|_| CallbackError::Denied)?;
                    json!({"answer":answer.as_deref().unwrap_or("cancelled")})
                }
                "acp/host/browser_notify_on_handback" => {
                    let browser = string("browser")?;
                    if !self.browser_keys.iter().any(|key| key == browser) {
                        return Err(CallbackError::Denied);
                    }
                    crate::browser::observe_handback(&self.app, &self.thread, browser)
                        .map_err(|_| CallbackError::Denied)?
                }
                "acp/host/web_scrape" => {
                    let provider = self.web.as_ref().ok_or(CallbackError::Denied)?;
                    let limits = RunLimits {
                        private_network_access: Some(self.network),
                        ..Default::default()
                    };
                    let page = WebAccess::new(provider.as_ref(), &limits)
                        .scrape(string("url")?, self.run_cancel.clone())
                        .await
                        .map_err(|_| CallbackError::Denied)?;
                    let text =
                        std::str::from_utf8(&page.data).map_err(|_| CallbackError::Denied)?;
                    json!({"source":page.source,"untrusted":true,"data":text.chars().take(8000).collect::<String>()})
                }
                identity if identity.starts_with("acp/host/memory_file_") => {
                    let memory = self.memory.as_ref().ok_or(CallbackError::Denied)?;
                    let name = identity
                        .strip_prefix("acp/host/")
                        .ok_or(CallbackError::Denied)?;
                    memory.call(name, &tool, self.memory_fence()).await?
                }
                identity => {
                    let name = identity
                        .strip_prefix("acp/host/")
                        .ok_or(CallbackError::Denied)?;
                    let source = crate::thread_bus::Source {
                        thread: self.thread.clone(),
                        run: self.writer.clone(),
                    };
                    let stable_id = tool.anchored_tool_id.clone().unwrap_or_else(|| {
                        crate::checkpoint::hash(tool.arguments.to_string().as_bytes())
                    });
                    crate::collaboration::dispatch(
                        &self.app,
                        source,
                        name,
                        tool.arguments.clone(),
                        stable_id,
                        self.bot_reports,
                    )
                    .await
                    .map_err(|_| CallbackError::Denied)?
                }
            };
            self.allowed(&tool).await?;
            Ok(
                json!({"content":[{"type":"text","text":result.to_string()}],"structuredContent":{"data":result}}),
            )
        })
    }
}

pub fn prompt_bridge(
    surface: Surface,
    dispatcher: Arc<Dispatcher>,
    carrier: Option<&HttpBridge>,
) -> Result<PromptBridge, owlagent::harness::subagents::acp::bridge::BridgeError> {
    let prepared = surface.specs();
    let bridge = if let Some(carrier) = carrier {
        carrier.state.bridge.clone()
    } else {
        Arc::new(Bridge::new(prepared.clone())?)
    };
    Ok(PromptBridge {
        bridge,
        prepared,
        dispatcher,
    })
}

struct HttpState {
    bridge: Arc<Bridge>,
    token: String,
    host: String,
    write_scopes: Mutex<HashMap<String, Uuid>>,
}

impl HttpState {
    fn anchor_write(
        &self,
        scope: &CallbackScope,
        id: &Value,
        call: &mut ToolCall,
    ) -> Result<(), CallbackError> {
        if !matches!(
            call.name.as_str(),
            "memory_file_create"
                | "memory_file_edit"
                | "memory_file_append"
                | "memory_file_move"
                | "memory_file_delete"
        ) || !call.metadata["owlagent"]["toolCallId"].is_null()
        {
            return Ok(());
        }
        if !(call.metadata.is_object() || call.metadata.is_null())
            || !(call.metadata["owlagent"].is_object() || call.metadata["owlagent"].is_null())
        {
            return Err(CallbackError::InvalidParameters);
        }
        // IDs in this carrier's MCP session identify requests across prompts. Keep
        // the original scope so an HTTP retry can never adopt a later prompt's authority.
        // Bound the insert-only map; eviction would allow old writes to replay.
        let key = crate::checkpoint::hash(id.to_string().as_bytes());
        let mut scopes = self.write_scopes.lock().unwrap();
        match scopes.get(&key) {
            Some(original) if *original == scope.scope_id => (),
            Some(_) => return Err(CallbackError::Denied),
            None if scopes.len() >= MAX_WRITE_IDS => return Err(CallbackError::Denied),
            None => {
                scopes.insert(key, scope.scope_id);
            }
        }
        let key = json!(["mcp-tools/call", scope.scope_id, id]);
        let hash = crate::checkpoint::hash(key.to_string().as_bytes());
        call.metadata["owlagent"]["toolCallId"] = json!(format!("rpc_{hash}"));
        Ok(())
    }
}

pub struct HttpBridge {
    state: Arc<HttpState>,
    addr: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl HttpBridge {
    pub async fn listen(app: &Shared, surface: Surface) -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let token = format!(
            "Bearer {}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        );
        let state = Arc::new(HttpState {
            bridge: Arc::new(Bridge::new(surface.specs())?),
            token,
            host: addr.to_string(),
            write_scopes: Mutex::default(),
        });
        let router = Router::new()
            .route("/mcp", post(rpc))
            .layer(DefaultBodyLimit::max(128 * 1024))
            .with_state(state.clone());
        let stop = app.stop.clone();
        let task = app.tasks.spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await;
        });
        Ok(Self { state, addr, task })
    }

    pub fn entry(&self) -> Value {
        json!({"name":SERVER,"type":"http","url":format!("http://{}/mcp", self.addr),"headers":[{"name":"Authorization","value":self.state.token}]})
    }
}

impl Drop for HttpBridge {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Deserialize)]
struct Rpc {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

async fn rpc(
    State(state): State<Arc<HttpState>>,
    headers: HeaderMap,
    Json(input): Json<Rpc>,
) -> Response {
    if headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        != Some(state.host.as_str())
        || headers.contains_key(header::ORIGIN)
        || !headers
            .get(header::AUTHORIZATION)
            .is_some_and(|value| bool::from(value.as_bytes().ct_eq(state.token.as_bytes())))
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if input.jsonrpc != "2.0" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(id) = input.id else {
        return if input.method == "notifications/initialized" {
            StatusCode::ACCEPTED
        } else {
            StatusCode::BAD_REQUEST
        }
        .into_response();
    };
    if !id.is_number() && !id.is_string() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let scope = state.bridge.active_scope();
    let result = match input.method.as_str() {
        "initialize" => {
            let protocol = input.params["protocolVersion"]
                .as_str()
                .unwrap_or("2025-11-25");
            Ok(
                json!({"protocolVersion":protocol,"capabilities":{"tools":{}},"serverInfo":{"name":SERVER,"version":env!("CARGO_PKG_VERSION")}}),
            )
        }
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({"tools":state.bridge.list(scope.as_ref())})),
        "tools/call" => match (scope, serde_json::from_value::<ToolCall>(input.params)) {
            (Some(scope), Ok(mut call)) => match state.anchor_write(&scope, &id, &mut call) {
                Ok(()) => state.bridge.call(&scope, call).await,
                Err(error) => Err(error),
            },
            (None, _) => Err(CallbackError::Denied),
            _ => Err(CallbackError::InvalidParameters),
        },
        _ => Err(CallbackError::Unsupported),
    };
    Json(match result {
        Ok(data) => json!({"jsonrpc":"2.0","id":id,"result":data}),
        Err(error) => {
            let (code, message) = match error {
                CallbackError::InvalidParameters => (-32602, "Invalid tool call"),
                CallbackError::Unsupported => (-32601, "Unsupported method"),
                CallbackError::Denied => (-32001, "No current host tool admission"),
                CallbackError::Unknown => (-32002, "Tool outcome is unknown"),
            };
            json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
        }
    })
    .into_response()
}

#[tokio::test]
async fn http_discovery_lists_sdk_memory_tools_before_a_prompt() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (server, app) = crate::tests::Server::inspected(dir.path()).await;
    let bridge = HttpBridge::listen(
        &app,
        Surface {
            file_memory: true,
            questions: false,
            browser_handback: false,
            web: false,
            network: PrivateNetworkAccess::default(),
            collaboration: None,
        },
    )
    .await?;
    let entry = bridge.entry();
    let found: Value = reqwest::Client::builder()
        .no_proxy()
        .build()?
        .post(entry["url"].as_str().unwrap())
        .header(
            "Authorization",
            entry["headers"][0]["value"].as_str().unwrap(),
        )
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let tools = found["result"]["tools"].as_array().unwrap();
    for suffix in ["view", "grep", "create", "edit", "append", "move", "delete"] {
        assert!(
            tools
                .iter()
                .any(|tool| tool["name"] == format!("memory_file_{suffix}")),
            "{suffix}"
        );
    }
    drop(bridge);
    drop(app);
    server.stop().await;
    Ok(())
}
