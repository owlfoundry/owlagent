//! Prompt-scoped host tools for ACP, with an authenticated loopback MCP carrier.
use crate::{
    acp_approval::AcpApprovalBroker,
    db::Db,
    executions_hosted::{CONTROLS, control_schema},
    http::Shared,
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use owlagent::{
    BoxFuture, RunIdentity,
    core::PrivateNetworkAccess,
    harness::{
        run::RunLimits,
        subagents::acp::{
            CallbackError, CallbackScope, PromptBridge,
            bridge::{Bridge, DispatchOutcome, DispatchTool, ToolCall, ToolDispatcher, ToolSpec},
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
    pub schedule_tools: bool,
    pub questions: bool,
    pub browser_handback: bool,
    pub web: bool,
    pub codeact: bool,
    pub execution: Option<crate::config::ToolExecutionSettings>,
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
        if self.schedule_tools {
            tools.extend(crate::schedules::tool_specs());
        }
        if self.codeact {
            for (name, description, properties) in [
                (
                    "run_code",
                    "Evaluate restricted CodeAct source with Thread-scoped store, load, and forget.",
                    json!({"code":{"type":"string","maxLength":131_072}}),
                ),
                (
                    "run_program",
                    "Evaluate restricted CodeAct program source in a fresh interpreter with explicit inputs.",
                    json!({"code":{"type":"string","maxLength":131_072},"inputs":{"type":"object"}}),
                ),
            ] {
                tools.push(spec(name,description,json!({"type":"object","properties":properties,"required":["code"],"additionalProperties":false})));
            }
        }
        if self
            .execution
            .and_then(crate::config::ToolExecutionSettings::auto_wait)
            .is_some()
        {
            for (name, description) in CONTROLS {
                tools.push(spec(name, description, control_schema(name)));
            }
        }
        tools
    }
}

fn spec(name: &str, description: &str, input_schema: Value) -> ToolSpec {
    ToolSpec {
        name: name.into(),
        identity: format!("acp/host/{name}"),
        description: description.into(),
        input_schema,
    }
}

pub(crate) fn reply(data: Value) -> Value {
    // Leave headroom under the bridge's 64 KiB JSON limit, including string escaping.
    const PROJECTION_LIMIT: usize = 60 * 1024;
    let text = data.to_string();
    if text.len() <= PROJECTION_LIMIT / 3 {
        let mut output =
            json!({"content":[{"type":"text","text":text}],"structuredContent":{"data":null}});
        output["structuredContent"]["data"] = data;
        if output.to_string().len() <= PROJECTION_LIMIT {
            return output;
        }
    }
    let output = json!({"content":[{"type":"text","text":text}]});
    if output.to_string().len() <= PROJECTION_LIMIT {
        return output;
    }
    let preview = &text[..text.floor_char_boundary(8 * 1024)];
    let clipped = json!({"truncated":true,"original_bytes":text.len(),"preview":preview});
    json!({"content":[{"type":"text","text":clipped.to_string()}]})
}

async fn web_scrape(
    provider: Arc<dyn owlagent::WebProvider>,
    network: PrivateNetworkAccess,
    url: String,
    cancel: CancellationToken,
) -> Result<Value, CallbackError> {
    let limits = RunLimits {
        private_network_access: Some(network),
        ..Default::default()
    };
    let page = WebAccess::new(provider.as_ref(), &limits)
        .scrape(&url, cancel)
        .await
        .map_err(|_| CallbackError::Denied)?;
    let text = std::str::from_utf8(&page.data).map_err(|_| CallbackError::Denied)?;
    Ok(
        json!({"source":page.source,"untrusted":true,"data":text.chars().take(8000).collect::<String>()}),
    )
}

pub struct Dispatcher {
    pub app: Shared,
    pub db: Db,
    pub thread: String,
    pub writer: String,
    pub epoch: u64,
    pub identity: RunIdentity,
    pub tool_activities: tokio::sync::mpsc::Sender<Value>,
    pub execution: Option<crate::config::ToolExecutionSettings>,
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
    fn dispatch_with_ack(
        &self,
        tool: DispatchTool,
    ) -> BoxFuture<'_, Result<DispatchOutcome, CallbackError>> {
        Box::pin(async move {
            let name = tool.target.name.clone();
            if !matches!(name.as_str(), "web_scrape" | "run_code" | "run_program")
                && !CONTROLS.iter().any(|(key, _)| *key == name)
            {
                return self.dispatch(tool).await.map(Into::into);
            }
            if !jsonschema::is_valid(&tool.target.input_schema, &tool.arguments) {
                return Err(CallbackError::InvalidParameters);
            }
            self.allowed(&tool).await?;
            let wait = self
                .execution
                .and_then(crate::config::ToolExecutionSettings::auto_wait);
            if CONTROLS.iter().any(|(key, _)| *key == name) {
                if wait.is_none() {
                    return Err(CallbackError::Denied);
                }
                let (data, acknowledge) = crate::executions_hosted::control(
                    &self.app,
                    &self.identity,
                    &name,
                    &tool.arguments,
                )
                .await?;
                self.allowed(&tool).await?;
                return Ok(if acknowledge {
                    crate::executions_hosted::with_result_ack(
                        &self.app,
                        tool.arguments["execution_id"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                        data,
                    )
                } else {
                    reply(data).into()
                });
            }
            let args = tool.arguments.clone();
            let invocation: Box<
                dyn FnOnce(CancellationToken) -> BoxFuture<'static, Result<Value, CallbackError>>
                    + Send,
            > = if name == "web_scrape" {
                let provider = self.web.clone().ok_or(CallbackError::Denied)?;
                let network = self.network;
                let url = args["url"]
                    .as_str()
                    .ok_or(CallbackError::InvalidParameters)?
                    .to_owned();
                Box::new(move |cancel| Box::pin(web_scrape(provider, network, url, cancel)))
            } else {
                self.execution.ok_or(CallbackError::Denied)?;
                let runtime = crate::codeact::ScopedRuntime {
                    runtime: self.app.workers.clone(),
                    db: self.db.clone(),
                    scope: self.identity.history.clone(),
                };
                let source = args["code"]
                    .as_str()
                    .ok_or(CallbackError::InvalidParameters)?
                    .to_owned();
                let input = args["inputs"].clone();
                let program = name == "run_program";
                Box::new(move |cancel| {
                    Box::pin(async move {
                        runtime
                            .evaluate_acp(source, input, program, cancel)
                            .await
                            .map_err(|_| CallbackError::Denied)
                    })
                })
            };
            let mut outcome = crate::executions_hosted::invoke(
                &self.app,
                self.identity.clone(),
                name,
                tool.revocation(),
                wait,
                invocation,
            )
            .await?;
            if outcome.on_written.is_some()
                && let Some(receipt) =
                    owlagent::stream_protocol::extract_host_tool_receipt(&outcome.value)
                && let Ok(value) = serde_json::to_value(receipt)
            {
                let written = outcome.on_written.take();
                let activities = self.tool_activities.clone();
                outcome.on_written = Some(Box::new(move || {
                    if let Some(written) = written {
                        written();
                    }
                    let _ = activities.try_send(value);
                }));
            }
            Ok(outcome)
        })
    }

    fn dispatch(&self, tool: DispatchTool) -> BoxFuture<'_, Result<Value, CallbackError>> {
        let generation = self.broker.interaction();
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
                        .question(string("question")?, tool.revocation(), generation)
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
                identity if identity.starts_with("acp/host/memory_file_") => {
                    let memory = self.memory.as_ref().ok_or(CallbackError::Denied)?;
                    let name = identity
                        .strip_prefix("acp/host/")
                        .ok_or(CallbackError::Denied)?;
                    memory.call(name, &tool, self.memory_fence()).await?
                }
                "acp/host/manage_schedules" | "acp/host/inspect_schedule_runs" => {
                    let name = tool.target.name.as_str();
                    let caller = crate::schedules::Caller {
                        thread: self.thread.clone(),
                        run: self.writer.clone(),
                    };
                    match crate::schedules::tool_call(
                        &self.app,
                        caller,
                        name,
                        tool.arguments.clone(),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            let api = crate::http::ApiError::from(error);
                            json!({"ok":false,"code":api.1.unwrap_or("schedule_operation_rejected")})
                        }
                    }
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
            Ok(reply(result))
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

type WriteCommit = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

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
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    _ = connections.join_next(), if !connections.is_empty() => (),
                    socket = listener.accept(), if connections.len() < 128 => {
                        let Ok((socket,_)) = socket else { break; };
                        let slot = WriteCommit::default();
                        let service = hyper_util::service::TowerToHyperService::new(router.clone().layer(Extension(slot.clone())));
                        connections.spawn(async move {
                            // One request per connection makes a successful Hyper write/flush
                            // the commit boundary; neither JSON-RPC IDs nor body polling can ACK it.
                            let result = hyper::server::conn::http1::Builder::new().keep_alive(false)
                                .serve_connection(hyper_util::rt::TokioIo::new(socket), service).await;
                            if result.is_ok() && let Some(commit) = slot.lock().unwrap().take() {
                                commit();
                            }
                        });
                    }
                }
            }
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
    Extension(slot): Extension<WriteCommit>,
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
                json!({"protocolVersion":protocol,"capabilities":{"tools":{}},"serverInfo":{"name":SERVER,"version":env!("CARGO_PKG_VERSION")}}).into(),
            )
        }
        "ping" => Ok(json!({}).into()),
        "tools/list" => Ok(json!({"tools":state.bridge.list(scope.as_ref())}).into()),
        "tools/call" => match (scope, serde_json::from_value::<ToolCall>(input.params)) {
            (Some(scope), Ok(mut call)) => match state.anchor_write(&scope, &id, &mut call) {
                Ok(()) => state.bridge.call_with_ack(&scope, call).await,
                Err(error) => Err(error),
            },
            (None, _) => Err(CallbackError::Denied),
            _ => Err(CallbackError::InvalidParameters),
        },
        _ => Err(CallbackError::Unsupported),
    };
    Json(match result {
        Ok(data) => {
            *slot.lock().unwrap() = data.on_written;
            json!({"jsonrpc":"2.0","id":id,"result":data.value})
        }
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
            schedule_tools: false,
            questions: false,
            browser_handback: false,
            web: false,
            codeact: false,
            execution: None,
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
