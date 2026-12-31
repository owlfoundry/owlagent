//! Stateless owner-only management MCP. All mutations enter the owner services.
mod catalog;
mod projects;
mod threads;

use crate::{
    automation_wait,
    http::{self, Shared},
};
use axum::{
    Json, Router,
    body::{self, Body, Bytes},
    extract::{DefaultBodyLimit, Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use tower::ServiceExt as _;

const VERSIONS: [&str; 4] = ["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"];
const TASKS: &str = "io.modelcontextprotocol/tasks";
const CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const MAX: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct Mcp {
    app: Shared,
    owner: Router,
}

pub(crate) fn routes(app: Shared) -> Router<Shared> {
    let state = Mcp {
        app: app.clone(),
        owner: http::owner_routes(&app).with_state(app.clone()),
    };
    Router::new()
        .route("/api/automation/mcp", post(post_rpc))
        .route("/api/v1/automation/mcp", post(post_rpc))
        .layer(DefaultBodyLimit::max(MAX))
        .route_layer(middleware::from_fn_with_state(app, owner_bearer))
        .with_state(state)
}

async fn owner_bearer(State(app): State<Shared>, request: Request, next: Next) -> Response {
    match http::Auth::management(&app, request.headers()).await {
        Ok(()) => next.run(request).await,
        Err(status) => status.into_response(),
    }
}

#[derive(Debug)]
struct RpcError(i32, &'static str, Option<Value>);

impl RpcError {
    const fn invalid(message: &'static str) -> Self {
        Self(-32602, message, None)
    }
    const fn internal() -> Self {
        Self(-32603, "Internal error", None)
    }
    fn value(self) -> Value {
        let mut error = json!({"code":self.0,"message":self.1});
        if let Some(data) = self.2 {
            error["data"] = data;
        }
        error
    }
}

type RpcResult = Result<Value, RpcError>;

async fn post_rpc(State(mcp): State<Mcp>, headers: HeaderMap, bytes: Bytes) -> Response {
    let Ok(message) = serde_json::from_slice::<Value>(&bytes) else {
        return Json(
            json!({"jsonrpc":"2.0","id":null,"error":RpcError(-32700,"Parse error",None).value()}),
        )
        .into_response();
    };
    let Some(method) = message["method"]
        .as_str()
        .filter(|name| !name.is_empty() && message["jsonrpc"] == "2.0")
    else {
        return Json(json!({"jsonrpc":"2.0","id":null,"error":RpcError(-32600,"Invalid request",None).value()})).into_response();
    };
    let Some(id) = message.get("id") else {
        return StatusCode::ACCEPTED.into_response();
    };
    if !(id.is_string() || id.is_i64() || id.is_u64()) {
        return Json(json!({"jsonrpc":"2.0","id":null,"error":RpcError(-32600,"Invalid request ID",None).value()})).into_response();
    }
    let offered = headers.get("mcp-protocol-version").map(|h| h.to_str().ok());
    if offered.is_some_and(|v| v.is_none_or(|v| !VERSIONS.contains(&v))) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let version = offered.flatten().unwrap_or(if method == "server/discover" {
        VERSIONS[0]
    } else {
        VERSIONS[2]
    });
    let params = message.get("params").cloned().unwrap_or_else(|| json!({}));
    let result = if params.is_object() {
        Box::pin(dispatch(&mcp, method, &params, version, &headers)).await
    } else {
        Err(RpcError::invalid("params must be an object"))
    };
    Json(match result {
        Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        Err(error) => json!({"jsonrpc":"2.0","id":id,"error":error.value()}),
    })
    .into_response()
}

fn capabilities(version: &str) -> Value {
    let mut caps = json!({"tools":{},"resources":{}});
    if version == VERSIONS[0] {
        caps["extensions"] = json!({TASKS:{}});
    }
    caps
}

#[expect(clippy::too_many_lines, reason = "stateless JSON-RPC method allowlist")]
async fn dispatch(
    mcp: &Mcp,
    method: &str,
    params: &Value,
    version: &str,
    headers: &HeaderMap,
) -> RpcResult {
    let info = || json!({"name":"owlagent","version":env!("CARGO_PKG_VERSION")});
    let tasks = version == VERSIONS[0]
        && params["_meta"][CLIENT_CAPABILITIES]["extensions"][TASKS].is_object();
    match method {
        "initialize" => {
            let requested = params["protocolVersion"]
                .as_str()
                .ok_or_else(|| RpcError::invalid("protocolVersion is required"))?;
            let version = VERSIONS
                .into_iter()
                .find(|v| *v == requested)
                .unwrap_or(VERSIONS[0]);
            Ok(
                json!({"protocolVersion": version, "serverInfo":info(), "capabilities":capabilities(version)}),
            )
        }
        "server/discover" if version == VERSIONS[0] => Ok(
            json!({"supportedVersions":VERSIONS,"serverInfo":info(),"capabilities":capabilities(version)}),
        ),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({"tools":catalog::descriptions()})),
        "tools/call" => {
            let name = params["name"]
                .as_str()
                .ok_or_else(|| RpcError::invalid("Tool name is required"))?;
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            catalog::validate(name, &args)?;
            let (outcome, run) = catalog::call(mcp, name, &args).await;
            if tasks
                && let Some(run) = run
                && let Ok(result) = register_task(mcp, run).await
            {
                return Ok(result);
            }
            Ok(tool_result(outcome))
        }
        "resources/list" => Ok(json!({"resources":catalog::resources(false)})),
        "resources/templates/list" => Ok(json!({"resourceTemplates":catalog::resources(true)})),
        "resources/read" => {
            let uri = params["uri"]
                .as_str()
                .ok_or_else(|| RpcError::invalid("Resource URI is required"))?;
            let data = catalog::resource(mcp, uri).await?;
            Ok(
                json!({"contents":[{"uri":uri,"mimeType":"application/json","text":data.to_string()}]}),
            )
        }
        "tasks/get" | "tasks/cancel" if version == VERSIONS[0] => {
            if !tasks {
                return Err(RpcError(
                    -32021,
                    "Missing required client capability",
                    Some(json!({"requiredCapabilities":{"extensions":{TASKS:{}}}})),
                ));
            }
            let id = params["taskId"]
                .as_str()
                .filter(|s| crate::threads::valid_id("run", s))
                .ok_or_else(|| RpcError::invalid("Invalid taskId"))?;
            if headers
                .get("mcp-name")
                .is_some_and(|name| name.to_str().ok() != Some(id))
            {
                return Err(RpcError::invalid("Mcp-Name must match taskId"));
            }
            let key = id.to_owned();
            let known = mcp
                .app
                .db
                .read(move |db| {
                    Ok(db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM automation_tasks WHERE run_id=?)",
                        [key],
                        |r| r.get::<_, bool>(0),
                    )?)
                })
                .await
                .map_err(|_| RpcError::internal())?;
            if !known {
                return Err(RpcError::invalid("Task not found"));
            }
            let mut snapshot = automation_wait::inspect(&mcp.app, id)
                .await
                .map_err(|_| RpcError::invalid("Task not found"))?;
            if method == "tasks/cancel" && snapshot.ended_at.is_none() {
                let _ = crate::runs::cancel(
                    State(mcp.app.clone()),
                    axum::extract::Path((snapshot.thread_id.clone(), id.to_owned())),
                    HeaderMap::new(),
                )
                .await
                .map_err(|error| {
                    if error.0 == StatusCode::NOT_FOUND {
                        RpcError::invalid("Task not found")
                    } else {
                        RpcError::internal()
                    }
                })?;
                snapshot = automation_wait::inspect(&mcp.app, id)
                    .await
                    .map_err(|_| RpcError::invalid("Task not found"))?;
            }
            let output = if snapshot.status == "completed" {
                crate::display::automation_output(&mcp.app, id)
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            Ok(task_result(&snapshot, false, output))
        }
        _ => Err(RpcError(-32601, "Method not found", None)),
    }
}

async fn register_task(mcp: &Mcp, run: String) -> RpcResult {
    let id = run.clone();
    mcp.app
        .db
        .write(move |tx| {
            tx.execute(
                "INSERT INTO automation_tasks(run_id) VALUES(?) ON CONFLICT DO NOTHING",
                [id],
            )?;
            Ok(())
        })
        .await
        .map_err(|_| RpcError::internal())?;
    let state = automation_wait::inspect(&mcp.app, &run)
        .await
        .map_err(|_| RpcError::internal())?;
    Ok(task_result(&state, true, None))
}

fn task_result(state: &automation_wait::Snapshot, seed: bool, output: Option<String>) -> Value {
    let mut task = json!({"resultType":if seed {"task"} else {"complete"}, "taskId":state.run_id,
        "status":"working", "createdAt":state.started_at,
        "lastUpdatedAt":state.ended_at.as_ref().unwrap_or(&state.started_at), "ttlMs":null});
    let blocked = state.ended_at.is_none()
        && (state.status == "waiting_approval" || !state.pending_interactions.is_empty());
    if blocked || state.status == "provider_suspended" {
        let message =
            "The Run needs human input. Open the Thread to respond, or use respond_to_run.";
        task["status"] = "completed".into();
        task["statusMessage"] = message.into();
        if !seed {
            task["result"] = tool_result(
                json!({"ok":true,"thread_id":state.thread_id,"status":"suspended","run":state,"message":message}),
            );
        }
    } else if state.ended_at.is_none() {
        task["pollIntervalMs"] = 1000.into();
        if state.human_input {
            task["statusMessage"] =
                "The Run is still working and has a pending question. Use wait_run to inspect it."
                    .into();
        }
    } else if state.status == "cancelled" {
        task["status"] = "cancelled".into();
    } else {
        task["status"] = "completed".into();
        if !seed {
            let mut payload = json!({"ok":state.status=="completed","thread_id":state.thread_id,"status":state.status});
            if state.human_input {
                payload["run"] = json!(state);
            }
            if state.status == "completed" {
                payload["output_omitted"] = output.is_none().into();
                if let Some(output) = output {
                    payload["output"] = output.into();
                }
            } else {
                payload["status"] = "failed".into();
                payload["message"] = "Run execution failed. Inspect the Thread for details.".into();
            }
            task["result"] = tool_result(payload);
        }
    }
    task
}

fn tool_result(data: Value) -> Value {
    let mut result =
        json!({"content":[{"type":"text","text":data.to_string()}],"isError":data["ok"]==false});
    result["structuredContent"] = data;
    result
}

fn success(value: Value) -> Value {
    if value.is_null() {
        return json!({"ok":true});
    }
    let mut result = json!({"ok":true});
    result["data"] = value;
    result
}

fn error(code: &str, message: &str) -> Value {
    json!({"ok":false,"error":{"code":code,"message":message}})
}

fn api_error(status: StatusCode) -> Value {
    let code = match status {
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::CONFLICT => "conflict",
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => "invalid_arguments",
        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
        StatusCode::TOO_MANY_REQUESTS => "capacity_exhausted",
        _ => "operation_failed",
    };
    error(
        code,
        status.canonical_reason().unwrap_or("Operation failed"),
    )
}

impl Mcp {
    /// Invoke the same typed extractors and service operations as the REST API.
    /// Paths and methods are selected by the catalog, never supplied by a caller.
    async fn rest(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &Value)],
        data: Option<Value>,
    ) -> Result<Value, StatusCode> {
        let mut uri = format!("/api/v1{path}");
        if !query.is_empty() {
            let mut encoded = url::form_urlencoded::Serializer::new(String::new());
            for (key, value) in query {
                match value {
                    Value::String(x) => {
                        encoded.append_pair(key, x);
                    }
                    Value::Number(_) | Value::Bool(_) => {
                        encoded.append_pair(key, &value.to_string());
                    }
                    _ => (),
                }
            }
            uri.push('?');
            uri.push_str(&encoded.finish());
        }
        let mut request = Request::builder().method(method).uri(uri);
        let body = if let Some(data) = data {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(data.to_string())
        } else {
            Body::empty()
        };
        let response = self
            .owner
            .clone()
            .oneshot(request.body(body).map_err(|_| StatusCode::BAD_REQUEST)?)
            .await
            .expect("owner Router is infallible");
        let code = response.status();
        if !code.is_success() {
            return Err(code);
        }
        let data = body::to_bytes(response.into_body(), MAX)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if data.is_empty() {
            Ok(Value::Null)
        } else {
            serde_json::from_slice(&data).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

fn segment(value: &Value, key: &str) -> Result<String, StatusCode> {
    value[key]
        .as_str()
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 160
                && !matches!(*s, "." | "..")
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
        })
        .map(str::to_owned)
        .ok_or(StatusCode::BAD_REQUEST)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_and_task_wire_shapes_match_the_negotiated_protocol() {
        assert!(capabilities(VERSIONS[0])["extensions"][TASKS].is_object());
        assert!(capabilities(VERSIONS[1]).get("extensions").is_none());
        let snapshot = automation_wait::Snapshot {
            run_id: "run_42".into(),
            thread_id: "t".into(),
            status: "running".into(),
            started_at: "now".into(),
            ended_at: None,
            human_input: false,
            failure: None,
            latest_cut_id: None,
            approval_revision: 0,
            pending_approvals: Vec::new(),
            pending_interactions: Vec::new(),
            pending_questions: Vec::new(),
        };
        assert_eq!(task_result(&snapshot, true, None)["resultType"], "task");
        let pending = task_result(&snapshot, false, None);
        assert_eq!(pending["resultType"], "complete");
        assert_eq!(pending["taskId"], "run_42");
        assert_eq!(pending["status"], "working");
        let mut questioning = snapshot;
        questioning.human_input = true;
        questioning
            .pending_questions
            .push(json!({"execution_id":"question"}));
        assert_eq!(task_result(&questioning, false, None)["status"], "working");
        questioning.status = "completed".into();
        questioning.ended_at = Some("later".into());
        let complete = task_result(&questioning, false, Some("reply".into()));
        let content = &complete["result"]["structuredContent"];
        assert_eq!(content["output"], "reply");
        assert_eq!(
            content["run"]["pending_questions"][0]["execution_id"],
            "question"
        );
    }
}
