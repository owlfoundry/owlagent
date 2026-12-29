//! Application wire contracts. No server, socket or executor dependencies.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::{OpenApi, ToSchema};

pub mod worker;
pub const VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
pub struct RuntimeFile {
    pub schema_version: u32,
    pub url: String,
    pub pid: u32,
    pub started_at: String,
    pub instance_id: String,
    pub protocol_version: u32,
    pub binary_version: String,
    pub bind_mode: BindMode,
    pub api_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BindMode {
    Local,
    Server,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct Status {
    pub instance_id: String,
    pub protocol_version: u32,
    pub binary_version: String,
    pub bind_mode: BindMode,
    pub active_runs: u32,
    pub config_generation: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct Session {
    pub api_key: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct Shutdown {
    pub expected_instance_id: String,
}

#[derive(Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct ConfigStatus {
    pub generation: Option<String>,
    pub diagnostics: Vec<String>,
}

#[derive(Serialize, Deserialize, ToSchema, Clone)]
pub struct Project {
    pub project_id: String,
    pub roots: Vec<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateThread {
    pub title: Option<String>,
    pub project_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Thread {
    pub thread_id: String,
    pub title: Option<String>,
    pub project_id: Option<String>,
    pub metadata_version: i64,
    pub config_version: i64,
    pub created_at: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct Run {
    pub run_id: String,
    pub thread_id: String,
    pub status: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct StartRun {
    pub parts: Vec<Value>,
    pub config_patch: Option<Value>,
    pub run_model_id: Option<String>,
    pub mode: Option<String>,
    pub consume_draft_revision: Option<u64>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Control {
    Auth {
        api_key: String,
    },
    Subscribe {
        channel: String,
        stream: String,
        thread_id: Option<String>,
        after: Option<String>,
    },
    Unsubscribe {
        channel: String,
    },
    Pong {
        ts: u64,
    },
    #[serde(rename = "draft.update")]
    DraftUpdate {
        scope_key: String,
        base_revision: u64,
        draft_text: String,
        attachment_ids: Vec<String>,
        client_id: String,
    },
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Position {
    Transient,
    Durable(u64),
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum Frame {
    #[serde(rename = "summary.open")]
    SummaryOpen {
        channel: String,
        resumed: bool,
        cursor: String,
    },
    #[serde(rename = "summary.invalidation")]
    Invalidation {
        channel: String,
        kind: String,
        id: String,
        notice: Option<String>,
        cursor: String,
    },
    #[serde(rename = "summary.reset")]
    SummaryReset { channel: String, reason: String },
    #[serde(rename = "focus.snapshot")]
    Snapshot {
        channel: String,
        thread: Thread,
        active_run: Option<Run>,
        pending_approvals: Vec<Value>,
        pending_interactions: Vec<Value>,
        display: Value,
        resume_cursor: String,
    },
    #[serde(rename = "focus.ready")]
    Ready {
        channel: String,
        resume_cursor: String,
    },
    #[serde(rename = "focus.frame")]
    Event {
        channel: String,
        run_id: String,
        position: Position,
        event: Value,
        patch: Option<Value>,
        resume_cursor: String,
    },
    #[serde(rename = "focus.approval_state")]
    ApprovalState {
        channel: String,
        run_id: String,
        approval_revision: u64,
        pending_approvals: Vec<Value>,
        pending_interactions: Vec<Value>,
    },
    #[serde(rename = "focus.reset")]
    Reset { channel: String, reason: String },
    #[serde(rename = "draft.changed")]
    DraftChanged {
        scope_key: String,
        revision: u64,
        draft_text: String,
        attachment_ids: Vec<String>,
        updated_by_client_id: String,
    },
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(tag = "type")]
pub enum BrowserAttach {
    #[serde(rename = "browser.hello")]
    Hello {
        browser_key: String,
        tab_access: String,
        supports_resize: bool,
        protocol: String,
    },
    #[serde(rename = "owlagent.control")]
    Control { action: BrowserAction },
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BrowserAction {
    Takeover,
    Handback,
}

// Document operations here so the client and snapshot never depend on Axum.
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/status", responses((status = 200, body = Status)))]
fn status() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/auth/session", request_body = Session, responses((status = 204), (status = 401), (status = 403)))]
fn session() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/auth/logout", responses((status = 204)))]
fn logout() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/daemon/shutdown", request_body = Shutdown, responses((status = 202), (status = 409)))]
fn shutdown() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/config/status", responses((status = 200, body = ConfigStatus)))]
fn config() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/projects", responses((status = 200, body = [Project])))]
fn projects() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads", responses((status = 200, body = [Thread])))]
fn threads() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads", request_body = CreateThread, responses((status = 201, body = Thread)))]
fn create() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}", params(("id" = String, Path)), responses((status = 200, body = Thread), (status = 404)))]
fn thread() {}
/// Reserved for Run supervision.
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/runs", responses((status = 200, body = [Run])))]
fn runs() {}
/// Reserved for Run admission.
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/runs", params(("id" = String, Path)), request_body = StartRun, responses((status = 202, body = Run)))]
fn start() {}
#[derive(OpenApi)]
#[openapi(
    info(title = "OwlAgent", version = "1"),
    paths(
        status, session, logout, shutdown, config, projects, threads, create, thread, runs, start
    ),
    components(schemas(Control, Frame, Position, BrowserAction, BrowserAttach, BindMode))
)]
struct Api;
#[must_use]
pub fn openapi() -> utoipa::openapi::OpenApi {
    Api::openapi()
}

#[test]
fn published_snapshot_matches_contract() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/openapi.json");
    let actual = serde_json::to_string_pretty(&openapi()).unwrap() + "\n";
    if std::env::var_os("UPDATE_OPENAPI").is_some() {
        std::fs::write(&path, &actual).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(path).unwrap().replace("\r\n", "\n"),
        actual
    );
}
