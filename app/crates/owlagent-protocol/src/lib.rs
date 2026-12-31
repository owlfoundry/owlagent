//! Application wire contracts. No server, socket or executor dependencies.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::{OpenApi, ToSchema};

mod acp;
pub mod automation;
mod automation_openapi;
mod collaboration;
mod content;
mod control_openapi;
pub use content::*;
mod copilot_sources;
pub use copilot_sources::*;
pub mod draft;
pub mod host;
mod mcp;
mod memory;
pub use memory::*;
mod model_controls;
mod quotas;
mod requests;
pub use quotas::*;
mod responses;
mod share_openapi;
pub mod sharing;
mod subagents;
pub use acp::*;
pub use collaboration::*;
pub use mcp::*;
pub use model_controls::*;
pub use requests::*;
pub use responses::*;
pub use subagents::*;
mod update;
pub mod worker;
pub use update::*;
mod usage;
pub use usage::*;
pub const VERSION: u32 = 5;
/// Reserve an exact Run ID before sending a state-changing request.
pub const RUN_RESERVATION_HEADER: &str = "x-owlagent-run-id";

#[derive(Clone, Serialize, Deserialize)]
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
    #[serde(default)]
    pub launch_mode: LaunchMode,
    #[serde(default)]
    pub supervisor: Option<Supervisor>,
    #[serde(default)]
    pub fixed_port: bool,
    #[serde(default)]
    pub install_id: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_instance_root: Option<String>,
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
    #[serde(default)]
    pub planned_restart: bool,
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

#[derive(Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateThread {
    /// Reserve a create-only Thread identity.
    pub thread_id: Option<String>,
    /// Move the matching pre-Thread draft incarnation into the new Thread.
    pub consume_draft_scope: Option<DraftTransfer>,
    pub title: Option<String>,
    pub project_id: Option<String>,
    pub workspace: Option<SessionWorkspace>,
}

/// A host-local workspace and its initial choices, committed with the Thread.
#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionWorkspace {
    pub roots: Vec<String>,
    pub agent_id: Option<String>,
    pub environment_profile_id: Option<String>,
    pub model_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent persisted flags on the wire"
)]
pub struct Thread {
    pub thread_id: String,
    pub title: Option<String>,
    pub project_id: Option<String>,
    pub metadata_version: i64,
    pub config_version: i64,
    pub created_at: String,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub starred: bool,
    #[serde(default)]
    pub pinned: bool,
    pub selected_cut_id: Option<String>,
    pub last_primary_input_tokens: Option<u64>,
    pub context_limit: Option<u64>,
    #[serde(default)]
    pub writer_epoch: u64,
    #[serde(default)]
    pub config: ThreadConfig,
    #[serde(default)]
    pub touched_at: String,
    pub latest_input_excerpt: Option<String>,
    pub latest_reply_excerpt: Option<String>,
    pub kind: ThreadKind,
    #[serde(default)]
    pub role: ThreadRole,
    pub coordinator_thread_id: Option<String>,
    #[serde(default = "auto_followup_default")]
    pub auto_followup: bool,
    #[serde(default)]
    pub history_revision: u64,
    #[serde(default)]
    pub pending_mailbox_count: u64,
    pub retryable_run_id: Option<String>,
    #[serde(default)]
    pub unread: bool,
    #[serde(default)]
    pub read_state_version: u64,
    #[serde(default)]
    pub completion_version: u64,
    pub goal: Option<GoalView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<GitBranchSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GitBranchSnapshot {
    pub branch: Option<String>,
    pub head_oid: Option<String>,
    pub dirty: bool,
    pub observed_at: String,
}

impl Thread {
    /// Total Run usage counts repeated context. Only the last Primary cut measures this window.
    #[must_use]
    pub fn context_percent(&self) -> Option<u64> {
        context_percent(self.last_primary_input_tokens, self.context_limit)
    }
}

#[must_use]
pub fn context_percent(tokens: Option<u64>, limit: Option<u64>) -> Option<u64> {
    tokens
        .zip(limit)
        .and_then(|(tokens, window)| tokens.saturating_mul(100).checked_div(window))
}

fn auto_followup_default() -> bool {
    true
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
pub struct Run {
    pub run_id: String,
    pub thread_id: String,
    pub status: String,
    pub approval_revision: u64,
    pub latest_cut_id: Option<String>,
    pub goal: Option<GoalView>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct CancelRun {
    pub successor: Option<Run>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    Normal,
    Goal,
}

#[derive(Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StartRun {
    #[serde(default)]
    pub parts: Vec<Value>,
    /// Exact completed predecessor for advancing a connection-owned Goal.
    pub goal_predecessor: Option<String>,
    pub config_patch: Option<ConfigPatch>,
    pub run_model_id: Option<String>,
    pub skill_mentions: Option<Vec<SkillMention>>,
    pub model_controls: Option<ModelControls>,
    pub mode: Option<RunMode>,
    pub max_iterations: Option<u32>,
    pub draft: Option<DraftCapture>,
    pub workspace_roots_override: Option<Vec<String>>,
    pub system_prompt_append: Option<String>,
    pub acp_ancestry: Option<Vec<String>>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<Value>,
        cursor: String,
    },
    #[serde(rename = "summary.reset")]
    SummaryReset { channel: String, reason: String },
    #[serde(rename = "focus.snapshot")]
    Snapshot {
        channel: String,
        thread: Box<Thread>,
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
        status: String,
        latest_cut_id: Option<String>,
        approval_revision: u64,
        pending_approvals: Vec<Value>,
        pending_interactions: Vec<Value>,
    },
    #[serde(rename = "focus.reset")]
    Reset { channel: String, reason: String },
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
#[utoipa::path(post, path = "/api/v1/auth/session", request_body = Session,
    params(("Origin" = String, Header, description = "Same or explicitly allowed origin"),
           ("X-OwlAgent-Csrf" = String, Header, description = "Set to 1")),
    responses((status = 204, headers(("Set-Cookie" = String, description = "owlagent_session; HttpOnly; SameSite=Lax; Path=/api; Secure on HTTPS"))),
              (status = 401), (status = 403), (status = 503)))]
fn session() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/auth/logout", responses((status = 204), (status = 401), (status = 403), (status = 503)))]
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
#[utoipa::path(get, path = "/api/v1/threads", params(("archived" = Option<bool>, Query), ("include_archived" = Option<bool>, Query), ("project_id" = Option<String>, Query), ("q" = Option<String>, Query), ("sort" = Option<String>, Query), ("before" = Option<String>, Query), ("limit" = Option<u32>, Query)), responses((status = 200, body = [Thread])))]
fn threads() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads", request_body = CreateThread, responses((status = 201, body = Thread), (status = 400), (status = 409, description = "Existing Thread ID or stale draft incarnation"), (status = 422)))]
fn create() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}", params(("id" = String, Path)), responses((status = 200, body = Thread), (status = 404)))]
fn thread() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/runs", params(("active" = Option<bool>, Query), ("run_id" = Option<String>, Query)), responses((status = 200, body = [Run])))]
fn runs() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/runs", params(("id" = String, Path), ("x-owlagent-run-id" = Option<String>, Header)), request_body = StartRun, responses((status = 202, body = Run), (status = 400), (status = 401), (status = 403), (status = 404), (status = 409), (status = 413), (status = 422)))]
fn start() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/config/sources/{path}",
    params(("path" = String, Path)),
    responses((status = 200, body = Source), (status = 404))
)]
fn source() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    put,
    path = "/api/v1/config/sources/{path}",
    params(("path" = String, Path)),
    request_body = PutSource,
    responses((status = 200, body = Source), (status = 409))
)]
fn put_source() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    delete,
    path = "/api/v1/config/sources/{path}",
    params(("path" = String, Path), ("expected_source_digest" = Option<String>, Query)),
    responses((status = 204), (status = 409))
)]
fn remove_source() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/selectors",
    params(("project_id" = Option<String>, Query), ("global" = Option<bool>, Query)),
    responses((status = 200, body = Selectors), (status = 404))
)]
fn selectors() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/projects/resolve-cwd",
    request_body = ResolveCwd,
    responses((status = 200, body = Option<Project>), (status = 409), (status = 422))
)]
fn resolve_cwd() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/projects/workspace", request_body = [String],
    responses((status = 200, body = [String]), (status = 422)))]
fn workspace() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/auth/model-status", params(("model" = String, Query)),
    responses((status = 200, body = ModelAuthStatus)))]
fn model_auth_status() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/lookup",
    request_body = Lookup,
    responses((status = 200, body = [Thread]), (status = 409))
)]
fn lookup() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    delete,
    path = "/api/v1/threads/{id}",
    params(("id" = String, Path), ("expected_metadata_version" = u64, Query),
        ("stop_active" = Option<bool>, Query), ("cascade_workers" = Option<bool>, Query)),
    responses((status = 204), (status = 409))
)]
fn remove_thread() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    patch,
    path = "/api/v1/threads/{id}/metadata",
    params(("id" = String, Path)),
    request_body = MetadataPatch,
    responses((status = 200, body = Thread), (status = 409))
)]
fn metadata() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    patch,
    path = "/api/v1/threads/{id}/config",
    params(("id" = String, Path), ("workspace_session" = Option<bool>, Query)),
    request_body = ConfigPatch,
    responses((status = 200, body = Thread), (status = 409))
)]
fn configure() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/fork",
    params(("id" = String, Path)),
    request_body = ForkThread,
    responses((status = 201, body = Thread), (status = 404), (status = 409), (status = 410), (status = 422), (status = 502))
)]
fn fork() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}/branch-points", params(("id" = String, Path)),
    responses((status = 200, body = BranchPoints), (status = 404)))]
fn branch_points() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/edit-message", params(("id" = String, Path)), request_body = EditMessage,
    responses((status = 202, body = Run), (status = 409), (status = 410), (status = 422)))]
fn edit_message() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/compact", params(("id" = String, Path)), request_body = CompactThread,
    responses((status = 202, body = Run), (status = 409), (status = 422)))]
fn compact() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}/context", params(("id" = String, Path)),
    responses((status = 200, body = ThreadContext), (status = 404)))]
fn thread_context() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/skills", params(("thread_id" = String, Query)),
    responses((status = 200, body = [SkillInfo]), (status = 404)))]
fn skills() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/workers", params(("id" = String, Path)), request_body = CreateWorker,
    responses((status = 201, body = Thread), (status = 404), (status = 409), (status = 422)))]
fn create_worker() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/clear-context",
    params(("id" = String, Path)),
    request_body = HeadFence,
    responses((status = 200, body = Thread), (status = 409))
)]
fn clear_context() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/display",
    params(("id" = String, Path), ("before" = Option<u64>, Query), ("limit" = Option<u32>, Query), ("view" = Option<String>, Query), ("history_revision" = Option<u64>, Query, description = "Required with before; use the revision returned with that cursor")),
    responses((status = 200, body = DisplayWindow), (status = 404), (status = 409))
)]
fn display() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/display/pages/{digest}",
    params(("id" = String, Path), ("digest" = String, Path)),
    responses((status = 200, body = DisplayPage), (status = 404))
)]
fn display_page() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/attachments",
    params(("id" = String, Path), ("filename" = Option<String>, Query), ("media_type" = Option<String>, Query)),
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    responses((status = 201, body = Attachment), (status = 400), (status = 404), (status = 413))
)]
fn upload() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/attachments/{att_id}",
    params(("id" = String, Path), ("att_id" = String, Path)),
    responses((status = 200, body = Vec<u8>, content_type = "application/octet-stream"), (status = 404))
)]
fn download() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/runs/{run_id}/steer",
    params(("id" = String, Path), ("run_id" = String, Path)),
    request_body = Steer,
    responses(
        (status = 200, description = "Durable acceptance or definite ACP rejection. Replaying the same submission returns its saved receipt.", body = SteeringReceipt),
        (status = 409, description = "Steering unavailable, conflicting submission, or an offer without a confirmed outcome. The daemon does not repeat an in-progress or unconfirmed offer.")
    )
)]
fn steer() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/runs/{run_id}/cancel",
    params(("id" = String, Path), ("run_id" = String, Path), ("x-owlagent-run-id" = Option<String>, Header)),
    responses((status = 202, body = CancelRun), (status = 409))
)]
fn cancel_run() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/runs/{run_id}/approvals",
    params(("id" = String, Path), ("run_id" = String, Path), ("x-owlagent-run-id" = Option<String>, Header)),
    request_body = Approval,
    responses((status = 200, body = Run), (status = 409))
)]
fn approve() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/executions",
    params(("id" = String, Path)),
    responses((status = 200, body = Value), (status = 404))
)]
fn executions() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/executions/{exec_id}/cancel",
    params(("id" = String, Path), ("exec_id" = String, Path)),
    responses((status = 200, body = Value), (status = 409))
)]
fn cancel_execution() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/executions/{exec_id}/respond",
    params(("id" = String, Path), ("exec_id" = String, Path)),
    request_body = Value,
    responses((status = 200, body = Value), (status = 409))
)]
fn respond() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/subagents",
    params(("id" = String, Path), ("cursor" = Option<String>, Query), ("limit" = Option<usize>, Query)),
    responses((status = 200, body = SubagentPage), (status = 404))
)]
fn subagents() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/subagents/import/preview", request_body = ImportSubagents,
    responses((status = 200, body = SubagentImportPreview),(status=403),(status=422)))]
fn preview_subagent_import() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/subagents/import/apply", request_body = ApplySubagentImport,
    responses((status = 200, body = SubagentImportPreview),(status=403),(status=409),(status=422)))]
fn apply_subagent_import() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/content-plugins",
    responses((status = 200, body = [ContentPlugin]),(status=403)))]
fn content_plugins() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/content-plugins/install", request_body = InstallContentPlugin,
    responses((status = 201, body = ContentPlugin),(status=403),(status=409),(status=422),(status=502),(status=504)))]
fn install_content_plugin() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/content-plugins/{id}", params(("id"=String,Path)),
    responses((status = 204),(status=403),(status=404),(status=409)))]
fn remove_content_plugin() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/work",
    params(("id" = String, Path)),
    responses((status = 200, body = Value), (status = 404))
)]
fn work() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/usage",
    params(("days" = Option<u16>, Query, description = "UTC calendar days: 7, 30 (default), or 90"),
        ("project_id" = Option<String>, Query)),
    responses((status = 200, body = UsageLedger), (status = 422))
)]
fn usage_ledger() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/usage/recent", responses((status = 200, body = [Value])))]
fn recent_usage() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/memory/scopes", responses((status = 200, body = [MemoryScope]), (status = 403)))]
fn memory_scopes() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/memory/{scope}/files", params(("scope" = String, Path), ("path" = Option<String>, Query)), responses((status = 200, body = [MemoryFile]), (status = 403)))]
fn memory_files() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/memory/{scope}/files", params(("scope" = String, Path)), request_body = MemoryWrite, responses((status = 200, body = MemoryFile), (status = 409)))]
fn memory_write() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/memory/{scope}/history", params(("scope" = String, Path), ("before" = Option<i64>, Query), ("limit" = Option<u32>, Query)), responses((status = 200, body = MemoryRevisionPage), (status = 403)))]
fn memory_history() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/memory/{scope}/revisions", params(("scope" = String, Path), ("path" = String, Query), ("before" = Option<i64>, Query), ("limit" = Option<u32>, Query)), responses((status = 200, body = MemoryRevisionPage), (status = 403)))]
fn memory_revisions() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/memory/{scope}/restore", params(("scope" = String, Path)), request_body = MemoryRestore, responses((status = 200, body = MemoryFile), (status = 409)))]
fn memory_restore() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/drafts",
    responses((status = 200, body = [DraftSummary]))
)]
fn drafts() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/drafts/new/{scope_key}",
    params(("scope_key" = String, Path)),
    responses((status = 200, body = NewDraftMetadata), (status = 404)))]
fn new_draft_metadata() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/drafts/{scope_key}",
    params(("scope_key" = String, Path), ("draft_id" = String, Query)),
    responses((status = 204), (status = 409)))]
fn discard_draft() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/ws/drafts/{scope_key}",
    params(("scope_key" = String, Path)), responses((status = 101)))]
fn draft_socket() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}/runs/{run}/steering/{submission}",
    params(("id" = String, Path), ("run" = String, Path), ("submission" = String, Path)),
    responses((status = 200, body = Value), (status = 404), (status = 409)))]
fn steering_receipt() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/envd",
    responses((status = 200, body = Value))
)]
fn envd() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/envd/start",
    responses((status = 200, body = Value), (status = 409))
)]
fn start_envd() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/envd/stop",
    responses((status = 204), (status = 409))
)]
fn stop_envd() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/envd/check",
    responses((status = 200, body = Value), (status = 409))
)]
fn check_envd() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/envd/reinstall", responses(
    (status = 200, body = EnvdInstallation), (status = 403), (status = 409), (status = 502)))]
fn reinstall_envd() {}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct EnvdInstallation {
    pub version: String,
    pub target: String,
}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/devices/ws",
    responses((status = 101), (status = 401), (status = 403))
)]
fn devices() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/realtime/ws",
    params(("goal_thread" = Option<String>, Query), ("x-owlagent-run-id" = Option<String>, Header)),
    responses((status = 101), (status = 400), (status = 401), (status = 403))
)]
fn realtime() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/browsers/attach",
    responses((status = 101), (status = 401), (status = 403))
)]
fn browser() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/browsers/{key}/takeover",
    params(("key" = String, Path)),
    responses((status = 204), (status = 409))
)]
fn takeover() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/browsers/{key}/handback",
    params(("key" = String, Path)),
    request_body = Option<BrowserHandback>,
    responses((status = 204), (status = 400), (status = 403), (status = 409))
)]
fn handback() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/computer/config",
    responses((status = 200, body = Value))
)]
fn computer() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/computer/clear",
    request_body = ComputerClear,
    responses((status = 200, body = Value), (status = 403), (status = 409))
)]
fn computer_clear() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/thread_computer/checkpoints",
    request_body = ComputerCheckpoint,
    responses((status = 200, body = Value), (status = 409))
)]
fn computer_checkpoint() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/auth/accounts",
    responses((status = 200, body = Accounts))
)]
fn accounts() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/auth/quotas", responses((status = 200, body = QuotaList)))]
fn quotas() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/auth/quotas/refresh", responses((status = 200, body = QuotaList)))]
fn refresh_quotas() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/auth/accounts/copilot/sources", responses((status = 200, body = CopilotSources)))]
fn copilot_sources() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/auth/accounts/copilot/selection", request_body = CopilotSelection, responses((status = 204), (status = 409)))]
fn copilot_select() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/auth/accounts/copilot/selection", responses((status = 204)))]
fn copilot_unbind() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/auth/accounts/copilot/sign-out-shared-file", request_body = CopilotSharedSignOut, responses((status = 204), (status = 409)))]
fn copilot_sign_out() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    patch,
    path = "/api/v1/auth/accounts/{account_id}",
    params(("account_id" = String, Path)),
    request_body = AccountPatch,
    responses((status = 200, body = Account), (status = 404))
)]
fn patch_account() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/auth/import/{provider}",
    params(("provider" = String, Path, description = "CLI to import: codex or grok")),
    responses((status = 200, body = Account), (status = 404), (status = 422))
)]
fn import_account() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/auth/login/{provider}",
    params(("provider" = String, Path)),
    request_body = Login,
    responses((status = 200, body = LoginChallenge), (status = 409))
)]
fn login() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/auth/login/sessions/{id}",
    params(("id" = String, Path)),
    responses((status = 200, body = LoginStatus), (status = 404))
)]
fn login_status() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/auth/login/sessions/{id}/callback",
    params(("id" = String, Path)),
    request_body = Callback,
    responses((status = 202), (status = 409))
)]
fn callback() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/auth/logout/{provider}/{account_id}",
    params(("provider" = String, Path), ("account_id" = String, Path)),
    responses((status = 204), (status = 409))
)]
fn sign_out() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/auth/keys/{key}",
    params(("key" = String, Path)),
    responses((status = 200, body = Value), (status = 404))
)]
fn key_status() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    put,
    path = "/api/v1/auth/keys/{key}",
    params(("key" = String, Path)),
    request_body = KeyInput,
    responses((status = 204), (status = 409))
)]
fn put_key() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    delete,
    path = "/api/v1/auth/keys/{key}",
    params(("key" = String, Path)),
    responses((status = 204), (status = 409))
)]
fn delete_key() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/models/controls",
    params(("thread_id" = String, Query), ("model_id" = Option<String>, Query)),
    responses((status = 200, body = ModelControlView), (status = 404), (status = 422)))]
fn controls() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/models/probe",
    request_body = ModelRequest,
    responses((status = 200, body = Value), (status = 409))
)]
fn probe() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/models/discover",
    request_body = ModelRequest,
    responses((status = 200, body = ModelDiscovery), (status = 400), (status = 404), (status = 502))
)]
fn discover() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/acp/presets", responses((status = 200, body = [AcpPresetStatus])))]
fn acp_presets() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/agents/{id}/acp/probe", params(("id" = String, Path)),
    responses((status = 200, body = AcpProbe), (status = 404), (status = 422)))]
fn acp_probe() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}/acp/options", params(("id" = String, Path)),
    responses((status = 200, body = AcpOptions), (status = 404), (status = 409), (status = 422), (status = 502)))]
fn acp_options() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/threads/{id}/acp/options", params(("id" = String, Path)), request_body = AcpOptionsUpdate,
    responses((status = 200, body = AcpOptions), (status = 404), (status = 409), (status = 422), (status = 502)))]
fn update_acp_options() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/acp/session", params(("id" = String, Path)), request_body = AcpSessionSetup,
    responses((status = 200, body = AcpOptions), (status = 404), (status = 409), (status = 422), (status = 502)))]
fn setup_acp_session() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/mcp", params(("project_id" = Option<String>, Query)),
    responses((status = 200, body = [McpServer]), (status = 404)))]
fn mcp_servers() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/projects/{id}/mcp", params(("id" = String, Path)),
    responses((status = 200, body = [McpServer]), (status = 404)))]
fn project_mcp_servers() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/mcp/{id}/probe", params(("id" = String, Path), ("project_id" = Option<String>, Query)),
    responses((status = 200, body = McpProbe), (status = 404), (status = 409)))]
fn probe_mcp() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/mcp/{id}/oauth/login", params(("id" = String, Path)), request_body = McpOAuthLogin,
    responses((status = 200, body = LoginChallenge), (status = 400), (status = 404), (status = 422), (status = 429), (status = 502), (status = 504)))]
fn login_mcp() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/mcp/{id}/oauth", params(("id" = String, Path)), responses((status = 204), (status = 400)))]
fn logout_mcp() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/projects/{id}/mcp/{server_id}/trust", params(("id" = String, Path), ("server_id" = String, Path)),
    request_body = McpTrustRequest, responses((status = 204), (status = 404), (status = 409)))]
fn trust_mcp() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/projects/{id}/mcp/{server_id}/trust", params(("id" = String, Path), ("server_id" = String, Path)),
    responses((status = 204), (status = 404)))]
fn revoke_mcp_trust() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/interactions/{interaction_id}/respond", params(("id" = String, Path), ("interaction_id" = String, Path), ("x-owlagent-run-id" = Option<String>, Header)),
    request_body = InteractionResponse, responses((status = 204), (status = 409), (status = 422)))]
fn respond_to_interaction() {}
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    patch,
    path = "/api/v1/threads/{id}",
    params(("id" = String, Path)),
    request_body = CoordinationPatch,
    responses((status = 200, body = Thread), (status = 409, description = "Stale metadata revision, running Thread, or owned Workers prevent the change"), (status = 422))
)]
fn coordinate() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/mailbox/drain",
    params(("id" = String, Path)),
    responses((status = 200, body = MailboxDelivery), (status = 404))
)]
fn mailbox_drain() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/runs/{run_id}/retry",
    params(("id" = String, Path), ("run_id" = String, Path)),
    responses((status = 202, body = Run), (status = 409))
)]
fn retry() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/inbox",
    params(("limit" = Option<u16>, Query), ("before" = Option<String>, Query), ("state" = Option<InboxState>, Query), ("section" = Option<InboxSection>, Query)),
    responses((status = 200, body = Inbox), (status = 404, description = "Cursor item not found"))
)]
fn inbox() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/inbox/{item_id}/read",
    params(("item_id" = String, Path)),
    responses((status = 204), (status = 404))
)]
fn inbox_read() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/inbox/read-all",
    request_body = Option<InboxBulk>,
    responses((status = 204))
)]
fn inbox_read_all() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/summary",
    responses((status = 200, body = Summary))
)]
fn summary() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/inbox/{item_id}",
    params(("item_id" = String, Path)),
    responses((status = 200, body = InboxItem), (status = 404))
)]
fn inbox_item() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/inbox/{item_id}/unread",
    params(("item_id" = String, Path)),
    responses((status = 204), (status = 404), (status = 409))
)]
fn inbox_unread() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/inbox/{item_id}/done",
    params(("item_id" = String, Path)),
    responses((status = 204), (status = 404))
)]
fn inbox_done() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/inbox/{item_id}/reopen",
    params(("item_id" = String, Path)),
    responses((status = 204), (status = 404))
)]
fn inbox_reopen() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/inbox/done-all",
    request_body = InboxBulk,
    responses((status = 204))
)]
fn inbox_done_all() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/read",
    params(("id" = String, Path)),
    request_body = ThreadReadFence,
    responses((status = 200, body = Thread), (status = 409))
)]
fn thread_read() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/unread",
    params(("id" = String, Path)),
    request_body = ThreadReadFence,
    responses((status = 200, body = Thread), (status = 409))
)]
fn thread_unread() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/inbox",
    params(("id" = String, Path)),
    request_body = PostInbox,
    responses((status = 201, body = InboxItem), (status = 400), (status = 404))
)]
fn inbox_publish() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    get,
    path = "/api/v1/threads/{id}/links",
    params(("id" = String, Path)),
    responses((status = 200, body = Vec<ThreadLink>), (status = 404))
)]
fn links() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/links",
    params(("id" = String, Path)),
    request_body = LinkResource,
    responses((status = 200, body = ThreadLink), (status = 400), (status = 404))
)]
fn link() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    delete,
    path = "/api/v1/threads/{id}/links",
    params(("id" = String, Path)),
    request_body = LinkResource,
    responses((status = 204), (status = 400), (status = 404))
)]
fn unlink() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/side",
    params(("id" = String, Path)),
    request_body = SidePrompt,
    responses((status = 200, content_type = "text/event-stream", body = SideEvent), (status = 409))
)]
fn side() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    post,
    path = "/api/v1/threads/{id}/side/cancel",
    params(("id" = String, Path)),
    request_body = Option<SideCancel>,
    responses((status = 204), (status = 400))
)]
fn side_cancel() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(
    delete,
    path = "/api/v1/threads/{id}/side",
    params(("id" = String, Path)),
    responses((status = 204))
)]
fn side_delete() {}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "OwlAgent",
        version = "1",
        description = "Use Bearer authorization for API clients. Browsers exchange the key for an owlagent_session cookie. Cookie-authenticated mutations require an allowed Origin and X-OwlAgent-Csrf: 1; cookie-authenticated WebSocket upgrades require an allowed Origin. Credentials are rejected in URL query parameters."
    ),
    paths(
        status,
        session,
        logout,
        shutdown,
        update::check_update,
        update::start_update,
        update::update_status,
        config,
        projects,
        threads,
        create,
        thread,
        runs,
        start,
        source,
        put_source,
        remove_source,
        selectors,
        resolve_cwd,
        workspace,
        model_auth_status,
        lookup,
        remove_thread,
        metadata,
        configure,
        fork,
        branch_points,
        edit_message,
        compact,
        thread_context,
        skills,
        create_worker,
        clear_context,
        display,
        display_page,
        upload,
        download,
        steer,
        cancel_run,
        approve,
        executions,
        cancel_execution,
        respond,
        subagents,
        preview_subagent_import,
        apply_subagent_import,
        content_plugins,
        install_content_plugin,
        remove_content_plugin,
        work,
        usage_ledger,
        recent_usage,
        memory_scopes,
        memory_files,
        memory_write,
        memory_history,
        memory_revisions,
        memory_restore,
        drafts,
        new_draft_metadata,
        discard_draft,
        draft_socket,
        steering_receipt,
        share_openapi::list_shares,
        share_openapi::create_share,
        share_openapi::edit_share,
        share_openapi::revoke_share,
        share_openapi::owner_presence,
        share_openapi::guest_exchange,
        share_openapi::guest_logout,
        share_openapi::guest_access,
        share_openapi::guest_threads,
        share_openapi::guest_create,
        share_openapi::guest_thread,
        share_openapi::guest_subagents,
        share_openapi::guest_display,
        share_openapi::guest_work,
        share_openapi::guest_attachment,
        share_openapi::guest_upload,
        share_openapi::guest_start,
        share_openapi::guest_run,
        share_openapi::guest_steer,
        share_openapi::guest_receipt,
        share_openapi::guest_draft,
        share_openapi::guest_presence,
        share_openapi::guest_stream,
        envd,
        start_envd,
        stop_envd,
        check_envd,
        reinstall_envd,
        host::list,
        host::content,
        host::write,
        host::offer_download,
        host::offer_upload,
        host::download,
        host::download_meta,
        host::upload,
        host::git_status,
        host::git_diff,
        host::git_mutate,
        host::pty_open,
        host::pty_close,
        host::pty_attach,
        devices,
        realtime,
        browser,
        takeover,
        handback,
        computer,
        computer_clear,
        computer_checkpoint,
        accounts,
        quotas,
        refresh_quotas,
        copilot_sources,
        copilot_select,
        copilot_unbind,
        copilot_sign_out,
        patch_account,
        import_account,
        login,
        login_status,
        callback,
        sign_out,
        key_status,
        put_key,
        delete_key,
        controls,
        probe,
        discover,
        acp_presets,
        acp_probe,
        acp_options,
        update_acp_options,
        setup_acp_session,
        mcp_servers,
        project_mcp_servers,
        probe_mcp,
        login_mcp,
        logout_mcp,
        trust_mcp,
        revoke_mcp_trust,
        respond_to_interaction,
        coordinate,
        mailbox_drain,
        retry,
        inbox,
        inbox_read,
        inbox_read_all,
        thread_unread,
        thread_read,
        inbox_done_all,
        inbox_reopen,
        inbox_done,
        inbox_unread,
        inbox_item,
        summary,
        inbox_publish,
        links,
        link,
        unlink,
        side,
        side_cancel,
        side_delete,
        control_openapi::sandbox_check,
        control_openapi::pairing_requests,
        control_openapi::device_pairing,
        control_openapi::approve_device,
        control_openapi::device_inventory,
        control_openapi::device_directory,
        control_openapi::revoke_device,
        control_openapi::environment_metrics,
        control_openapi::environment_history,
        control_openapi::browser_inventory,
        control_openapi::browser_viewer,
        control_openapi::computer_status,
        control_openapi::computer_targets,
        control_openapi::live_computer,
        control_openapi::themes,
        control_openapi::theme_stylesheet,
        control_openapi::plugins,
        control_openapi::plugin_asset,
        control_openapi::plugin_settings,
        control_openapi::update_plugin_settings,
        control_openapi::mcp_apps,
        control_openapi::mcp_app_open,
        control_openapi::mcp_app_rpc,
        control_openapi::mcp_app_decision,
        automation_openapi::mcp,
        automation_openapi::mcp_v1,
        automation_openapi::schedules,
        automation_openapi::create_schedule,
        automation_openapi::preview_schedule,
        automation_openapi::schedule,
        automation_openapi::update_schedule,
        automation_openapi::delete_schedule,
        automation_openapi::run_schedule,
        automation_openapi::occurrences,
        automation_openapi::occurrence,
        automation_openapi::read_occurrence,
        automation_openapi::bot,
        automation_openapi::bot_messages,
        automation_openapi::send_bot,
        automation_openapi::pause_bot,
        automation_openapi::resume_bot,
        automation_openapi::bot_heartbeat,
        automation_openapi::read_bot,
        automation_openapi::bot_notes,
        automation_openapi::bot_note,
        automation_openapi::write_bot_note,
        automation_openapi::clear_bot_note,
        automation_openapi::push_configuration,
        automation_openapi::push_subscribe,
        automation_openapi::push_unsubscribe,
        automation_openapi::push_activity,
        automation_openapi::push_test,
        automation_openapi::dictation,
        automation_openapi::guest_dictation,
    ),
    components(schemas(
        Control,
        Frame,
        Position,
        BrowserAction,
        BrowserAttach,
        host::PtyCommand,
        host::PtyEvent,
        BindMode,
        draft::DraftFrame,
        draft::EditorPresence
    ))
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
