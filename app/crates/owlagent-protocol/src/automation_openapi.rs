//! HTTP descriptions for the automation surfaces.
use crate::automation::{
    BotInputReceipt, BotMessagePage, BotNote, BotSend, BotStatus, BotText, DictationChunkRequest,
    DictationChunkResponse, DictationFinalizeRequest, DictationRequest, DictationResponse,
    PushConfiguration, PushSubscriptionId, PushSubscriptionInput, Schedule, ScheduleInput,
    ScheduleListQuery, ScheduleOccurrence, SchedulePage, SchedulePreview, ScheduleRunPage,
    ScheduleRunQuery, ScheduleUpdate,
};

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/automation/mcp", request_body = serde_json::Value, responses((status = 200, body = serde_json::Value), (status = 202, description = "Notification accepted"), (status = 401), (status = 403), (status = 413)))]
pub(crate) fn mcp() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/automation/mcp", request_body = serde_json::Value, responses((status = 200, body = serde_json::Value), (status = 202, description = "Notification accepted"), (status = 401), (status = 403), (status = 413)))]
pub(crate) fn mcp_v1() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/schedules", params(ScheduleListQuery), responses((status = 200, body = SchedulePage), (status = 400), (status = 403)))]
pub(crate) fn schedules() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/schedules", request_body = ScheduleInput, responses((status = 201, body = Schedule), (status = 403)))]
pub(crate) fn create_schedule() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/schedules/preview", request_body = SchedulePreview, responses((status = 200, body = [i64]), (status = 403)))]
pub(crate) fn preview_schedule() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/schedules/{id}", params(("id" = String, Path)), responses((status = 200, body = Schedule), (status = 403)))]
pub(crate) fn schedule() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/schedules/{id}", params(("id" = String, Path)), request_body = ScheduleUpdate, responses((status = 200, body = Schedule), (status = 403)))]
pub(crate) fn update_schedule() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/schedules/{id}", params(("id" = String, Path)), responses((status = 204), (status = 403)))]
pub(crate) fn delete_schedule() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/schedules/{id}/run", params(("id" = String, Path)), responses((status = 202, body = ScheduleOccurrence), (status = 403)))]
pub(crate) fn run_schedule() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/schedules/{id}/occurrences", params(("id" = String, Path), ScheduleRunQuery), responses((status = 200, body = ScheduleRunPage), (status = 400), (status = 403)))]
pub(crate) fn occurrences() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/schedules/{id}/occurrences/{occ}", params(("id" = String, Path), ("occ" = String, Path)), responses((status = 200, body = ScheduleOccurrence), (status = 403)))]
pub(crate) fn occurrence() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/schedules/{id}/occurrences/{occ}/read", params(("id" = String, Path), ("occ" = String, Path)), responses((status = 200, body = ScheduleOccurrence), (status = 403)))]
pub(crate) fn read_occurrence() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/bot", responses((status = 200, body = BotStatus), (status = 403)))]
pub(crate) fn bot() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/bot/messages", params(("before" = Option<String>, Query), ("limit" = Option<usize>, Query)), responses((status = 200, body = BotMessagePage), (status = 403)))]
pub(crate) fn bot_messages() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/bot/messages", request_body = BotSend, responses((status = 202, body = BotInputReceipt), (status = 403)))]
pub(crate) fn send_bot() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/bot/pause", responses((status = 204), (status = 403)))]
pub(crate) fn pause_bot() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/bot/resume", responses((status = 204), (status = 403)))]
pub(crate) fn resume_bot() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/bot/heartbeat", responses((status = 202), (status = 403)))]
pub(crate) fn bot_heartbeat() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/bot/read", responses((status = 204), (status = 403)))]
pub(crate) fn read_bot() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/bot/notes", responses((status = 200, body = [BotNote]), (status = 403)))]
pub(crate) fn bot_notes() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/bot/notes/{id}", params(("id" = String, Path)), responses((status = 200, body = BotText), (status = 403)))]
pub(crate) fn bot_note() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/bot/notes/{id}", params(("id" = String, Path)), request_body = BotText, responses((status = 204), (status = 403)))]
pub(crate) fn write_bot_note() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/bot/notes/{id}", params(("id" = String, Path)), responses((status = 204), (status = 403)))]
pub(crate) fn clear_bot_note() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/push/configuration", responses((status = 200, body = PushConfiguration), (status = 403)))]
pub(crate) fn push_configuration() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/push/subscription", request_body = PushSubscriptionInput, responses((status = 200, body = PushSubscriptionId), (status = 403)))]
pub(crate) fn push_subscribe() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(delete, path = "/api/v1/push/subscriptions/{id}", params(("id" = String, Path)), responses((status = 204), (status = 403)))]
pub(crate) fn push_unsubscribe() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/push/subscriptions/{id}/activity", params(("id" = String, Path)), responses((status = 204), (status = 403)))]
pub(crate) fn push_activity() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/push/subscriptions/{id}/test", params(("id" = String, Path)), responses((status = 202), (status = 403)))]
pub(crate) fn push_test() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/dictation", request_body = DictationRequest, responses((status = 200, body = DictationResponse), (status = 403), (status = 413), (status = 503)))]
pub(crate) fn dictation() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/guest/{share_id}/dictation", params(("share_id" = String, Path)), request_body = DictationRequest, responses((status = 200, body = DictationResponse), (status = 403), (status = 413), (status = 503)))]
pub(crate) fn guest_dictation() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/dictation/chunk", request_body = DictationChunkRequest, responses((status = 200, body = DictationChunkResponse), (status = 400), (status = 401), (status = 403), (status = 413), (status = 429), (status = 502), (status = 503)))]
pub(crate) fn dictation_chunk() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/dictation/finalize", request_body = DictationFinalizeRequest, responses((status = 200, body = DictationResponse), (status = 400), (status = 401), (status = 403), (status = 413), (status = 429), (status = 503)))]
pub(crate) fn dictation_finalize() {}
