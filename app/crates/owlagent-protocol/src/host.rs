//! Owner host sharing wire contracts.
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema, utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct HostPath {
    pub path: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema, utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct HostList {
    /// Omit to list configured workspace roots.
    pub path: Option<String>,
    pub offset: Option<usize>,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum HostEntryKind {
    File,
    Directory,
    Symlink,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HostEntry {
    pub path: String,
    pub kind: HostEntryKind,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HostDirectory {
    pub path: Option<String>,
    pub entries: Vec<HostEntry>,
    pub next_offset: Option<usize>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HostFile {
    pub text: String,
    pub revision: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct HostWrite {
    pub path: String,
    pub text: String,
    /// `null` requires an absent destination.
    pub expected_revision: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct HostUpload {
    pub path: String,
    /// `null` requires an absent destination.
    pub expected_revision: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HostRevision {
    pub revision: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TransferUrl {
    /// Relative URL; use the owner's ordinary host credentials.
    pub url: String,
    pub expires_in: u16,
}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/host/files", params(HostList), responses((status = 200, body = HostDirectory), (status = 403), (status = 404)))]
pub(crate) fn list() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/host/files/content", params(HostPath), responses((status = 200, body = HostFile), (status = 403), (status = 404), (status = 413), (status = 415)))]
pub(crate) fn content() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/host/files/content", request_body = HostWrite, responses((status = 200, body = HostRevision), (status = 403), (status = 409), (status = 413), (status = 415)))]
pub(crate) fn write() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/host/files/download", request_body = HostPath, responses((status = 200, body = TransferUrl), (status = 403), (status = 404)))]
pub(crate) fn offer_download() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/host/files/upload", request_body = HostUpload, responses((status = 200, body = TransferUrl), (status = 403), (status = 409)))]
pub(crate) fn offer_upload() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/transfer/{token}", params(("token" = String, Path), ("Range" = Option<String>, Header)), responses((status = 200, content_type = "application/octet-stream", body = String, description = "Verified file bytes (or approved inline media)"), (status = 206, content_type = "application/octet-stream", body = String), (status = 403), (status = 409), (status = 416)))]
pub(crate) fn transfer_download() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(head, path = "/api/v1/transfer/{token}", params(("token" = String, Path), ("Range" = Option<String>, Header)), responses((status = 200), (status = 206), (status = 403), (status = 416)))]
pub(crate) fn download_meta() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/transfer/{token}", params(("token" = String, Path)), request_body(content = String, content_type = "application/octet-stream"), responses((status = 200, body = HostRevision), (status = 403), (status = 409), (status = 413)))]
pub(crate) fn transfer_upload() {}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct GitStatusQuery {
    pub root: String,
    pub offset: Option<usize>,
    pub limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GitStatus {
    pub root: String,
    pub branch: Option<String>,
    pub head_oid: Option<String>,
    pub dirty: bool,
    pub revision: String,
    pub changes: Vec<GitChange>,
    pub next_offset: Option<usize>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GitChange {
    pub path: String,
    pub from: Option<String>,
    /// Porcelain v2 index and worktree status flags.
    pub flags: String,
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GitDiffAxis {
    Staged,
    Unstaged,
    Untracked,
    Committed,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct GitDiffQuery {
    pub root: String,
    pub axis: GitDiffAxis,
    pub path: Option<String>,
    pub base: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GitDiff {
    pub text: String,
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GitAction {
    Stage,
    Unstage,
    Discard,
    Commit,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct GitMutation {
    pub root: String,
    pub expected_revision: String,
    pub action: GitAction,
    #[serde(default)]
    pub paths: Vec<String>,
    pub confirm: Option<bool>,
    pub message: Option<String>,
}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/host/git/status", params(GitStatusQuery), responses((status = 200, body = GitStatus), (status = 403), (status = 409), (status = 413)))]
pub(crate) fn git_status() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/host/git/diff", params(GitDiffQuery), responses((status = 200, body = GitDiff), (status = 403), (status = 409), (status = 413)))]
pub(crate) fn git_diff() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/host/git/mutate", request_body = GitMutation, responses((status = 200, body = HostRevision), (status = 403), (status = 409), (status = 413)))]
pub(crate) fn git_mutate() {}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct PtyOpen {
    pub cwd: String,
    pub rows: u16,
    pub cols: u16,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PtyStarted {
    pub id: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PtySession {
    pub id: String,
    pub cwd: String,
    pub exit_code: Option<u32>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
pub struct PtyAttach {
    pub after_offset: Option<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PtyCommand {
    Control,
    Input {
        control_epoch: u64,
        text: String,
    },
    Resize {
        control_epoch: u64,
        rows: u16,
        cols: u16,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PtyEvent {
    State {
        output_start: u64,
        output_end: u64,
        control_epoch: u64,
        controlling: bool,
        exit_code: Option<u32>,
    },
    Output {
        start: u64,
        end: u64,
        data: String,
    },
    Gap,
    Error {
        code: String,
    },
}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/host/pty", request_body = PtyOpen, responses((status = 200, body = PtyStarted), (status = 403), (status = 503)))]
pub(crate) fn pty_open() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/host/pty", responses((status = 200, body = [PtySession]), (status = 403)))]
pub(crate) fn pty_list() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/host/pty/{id}", params(("id" = String, Path)), responses((status = 204), (status = 403), (status = 404)))]
pub(crate) fn pty_close() {}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/host/pty/{id}/ws", params(("id" = String, Path), PtyAttach), responses((status = 101), (status = 403), (status = 404)))]
pub(crate) fn pty_attach() {}
