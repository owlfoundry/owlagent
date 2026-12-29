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
        capability::file_memory::FileMemoryMounts,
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
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const SERVER: &str = "owlagent-host";

#[derive(Clone, Copy)]
pub struct Surface {
    pub file_memory: bool,
    pub questions: bool,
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
        if self.web {
            add(
                "web_scrape",
                "Read a public web URL as bounded untrusted text.",
                &[("url", 4096)],
            );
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
    pub memory: Option<FileMemoryMounts>,
    pub broker: Arc<AcpApprovalBroker>,
    pub web: Option<Arc<dyn owlagent::WebProvider>>,
    pub network: PrivateNetworkAccess,
}

impl Dispatcher {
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
                    let mount = self
                        .memory
                        .as_ref()
                        .and_then(|mounts| mounts.0.iter().find(|mount| mount.name == name))
                        .ok_or(CallbackError::Denied)?;
                    if tool.target.identity.ends_with("_list") {
                        let mut files = mount
                            .store
                            .list()
                            .await
                            .map_err(|_| CallbackError::Denied)?;
                        files.truncate(32);
                        json!(files)
                    } else {
                        let view = mount
                            .store
                            .read(string("path")?, 8192)
                            .await
                            .map_err(|_| CallbackError::Denied)?;
                        json!(view)
                    }
                }
                "acp/host/ask_user_question" => {
                    let answer = self
                        .broker
                        .question(string("question")?, || tool.admit())
                        .await
                        .map_err(|_| CallbackError::Denied)?;
                    json!({"answer":answer.as_deref().unwrap_or("cancelled")})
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
) -> Result<PromptBridge, owlagent::harness::subagents::acp::bridge::BridgeError> {
    let prepared = surface.specs();
    Ok(PromptBridge {
        bridge: Arc::new(Bridge::new(prepared.clone())?),
        prepared,
        dispatcher,
    })
}

struct HttpState {
    bridge: Bridge,
    scope: Mutex<Option<CallbackScope>>,
    token: String,
    host: String,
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
            bridge: Bridge::new(surface.specs())?,
            scope: Mutex::new(None),
            token,
            host: addr.to_string(),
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

    pub fn activate(
        &self,
        session: &str,
        surface: Surface,
        dispatcher: Arc<Dispatcher>,
    ) -> anyhow::Result<HttpPrompt> {
        let scope = CallbackScope {
            incarnation: Uuid::new_v4(),
            session_id: session.into(),
            prompt_request: 0,
            scope_id: Uuid::new_v4(),
        };
        self.state
            .bridge
            .activate(scope.clone(), surface.specs(), dispatcher)?;
        *self.state.scope.lock().unwrap() = Some(scope.clone());
        Ok(HttpPrompt {
            state: self.state.clone(),
            scope,
        })
    }
}

impl Drop for HttpBridge {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub struct HttpPrompt {
    state: Arc<HttpState>,
    scope: CallbackScope,
}

impl Drop for HttpPrompt {
    fn drop(&mut self) {
        self.state.bridge.revoke(&self.scope);
        let mut active = self.state.scope.lock().unwrap();
        if active.as_ref() == Some(&self.scope) {
            *active = None;
        }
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
    let scope = state.scope.lock().unwrap().clone();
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
            (Some(scope), Ok(call)) => state.bridge.call(&scope, call).await,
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
