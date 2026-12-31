use super::{
    Attachment,
    sharing::{
        CreateShare, EditShare, GuestAccess, GuestCreateThread, GuestDisplay, GuestRun,
        GuestStartRun, GuestSteer, GuestThread, ShareCreated, ShareExchange, ShareGrant,
        ShareScope,
    },
};

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/shares",
    params(("scope" = ShareScope, Query), ("target_id" = String, Query)),
    responses((status = 200, body = [ShareGrant]), (status = 403), (status = 404)))]
pub(crate) fn list_shares() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/shares",
    request_body = CreateShare,
    responses((status = 201, body = ShareCreated), (status = 400), (status = 403), (status = 404)))]
pub(crate) fn create_share() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(patch, path = "/api/v1/shares/{share_id}",
    params(("share_id" = String, Path)),
    request_body = EditShare,
    responses((status = 200, body = ShareGrant), (status = 403), (status = 404)))]
pub(crate) fn edit_share() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/shares/{share_id}",
    params(("share_id" = String, Path)),
    responses((status = 204), (status = 403), (status = 404)))]
pub(crate) fn revoke_share() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/ws/presence",
    responses((status = 101), (status = 403), (status = 404)))]
pub(crate) fn owner_presence() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/session",
    params(("share_id" = String, Path)),
    request_body = ShareExchange,
    responses((status = 204), (status = 400), (status = 401), (status = 403), (status = 404)))]
pub(crate) fn guest_exchange() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/logout",
    params(("share_id" = String, Path)),
    responses((status = 204), (status = 401), (status = 403)))]
pub(crate) fn guest_logout() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/access",
    params(("share_id" = String, Path)),
    responses((status = 200, body = GuestAccess), (status = 403), (status = 404)))]
pub(crate) fn guest_access() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads",
    params(("share_id" = String, Path), ("coordinator_thread_id" = Option<String>, Query), ("independent_only" = Option<bool>, Query), ("limit" = Option<usize>, Query)),
    responses((status = 200, body = [GuestThread]), (status = 400), (status = 401), (status = 403), (status = 404)))]
pub(crate) fn guest_threads() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/threads",
    params(("share_id" = String, Path)),
    request_body = GuestCreateThread,
    responses((status = 201, body = GuestThread), (status = 401), (status = 403), (status = 409), (status = 422)))]
pub(crate) fn guest_create() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}",
    params(("share_id" = String, Path), ("id" = String, Path)),
    responses((status = 200, body = GuestThread), (status = 403), (status = 404)))]
pub(crate) fn guest_thread() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}/subagents",
    params(("share_id" = String, Path), ("id" = String, Path), ("cursor" = Option<String>, Query), ("limit" = Option<usize>, Query)),
    responses((status = 200, body = super::GuestSubagentPage), (status = 403), (status = 404)))]
pub(crate) fn guest_subagents() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}/display",
    params(("share_id" = String, Path), ("id" = String, Path), ("before" = Option<u64>, Query), ("limit" = Option<usize>, Query), ("history_revision" = Option<u64>, Query, description = "Required with before; use the revision returned with that cursor")),
    responses((status = 200, body = GuestDisplay), (status = 403), (status = 404), (status = 409)))]
pub(crate) fn guest_display() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}/work",
    params(("share_id" = String, Path), ("id" = String, Path)),
    responses((status = 200, body = crate::GuestWorkingState), (status = 403), (status = 404)))]
pub(crate) fn guest_work() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}/attachments/{att}",
    params(("share_id" = String, Path), ("id" = String, Path), ("att" = String, Path)),
    responses((status = 200, body = Vec<u8>, content_type = "application/octet-stream"), (status = 403), (status = 404)))]
pub(crate) fn guest_attachment() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/threads/{id}/attachments",
    params(("share_id" = String, Path), ("id" = String, Path), ("filename" = Option<String>, Query), ("media_type" = Option<String>, Query)),
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    responses((status = 201, body = Attachment), (status = 400), (status = 403), (status = 404), (status = 409), (status = 413)))]
pub(crate) fn guest_upload() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/threads/{id}/runs",
    params(("share_id" = String, Path), ("id" = String, Path)),
    request_body = GuestStartRun,
    responses((status = 202, body = GuestRun), (status = 403), (status = 409), (status = 422)))]
pub(crate) fn guest_start() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}/runs/{run}",
    params(("share_id" = String, Path), ("id" = String, Path), ("run" = String, Path)),
    responses((status = 200, body = GuestRun), (status = 403), (status = 404)))]
pub(crate) fn guest_run() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/threads/{id}/runs/{run}/steer",
    params(("share_id" = String, Path), ("id" = String, Path), ("run" = String, Path)),
    request_body = GuestSteer,
    responses((status = 200, body = crate::GuestSteeringReceipt), (status = 403), (status = 409), (status = 422)))]
pub(crate) fn guest_steer() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/threads/{id}/runs/{run}/steering/{submission}",
    params(("share_id" = String, Path), ("id" = String, Path), ("run" = String, Path), ("submission" = String, Path)),
    responses((status = 200, body = crate::GuestSteeringReceipt), (status = 403), (status = 404), (status = 409)))]
pub(crate) fn guest_receipt() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/ws/drafts/{id}",
    params(("share_id" = String, Path), ("id" = String, Path)),
    responses((status = 101), (status = 403), (status = 404)))]
pub(crate) fn guest_draft() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/ws/presence/{id}",
    params(("share_id" = String, Path), ("id" = String, Path)),
    responses((status = 101), (status = 403), (status = 404)))]
pub(crate) fn guest_presence() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/guest/{share_id}/ws/threads/{id}",
    params(("share_id" = String, Path), ("id" = String, Path), ("after" = Option<u64>, Query)),
    responses((status = 101), (status = 403), (status = 404)))]
pub(crate) fn guest_stream() {}
