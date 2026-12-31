//! Owner control and `WebUI` extension operations.

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/envd/sandbox/check",
    request_body = Option<crate::SandboxCheck>,
    responses((status = 200, body = crate::SandboxReady), (status = 403), (status = 503)))]
pub(crate) fn sandbox_check() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/envd/pair",
    responses((status = 200, body = crate::PairingRequests), (status = 403)))]
pub(crate) fn pairing_requests() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/envd/pair",
    request_body = crate::DevicePair,
    responses((status = 200, body = crate::PairingState), (status = 401), (status = 403), (status = 409)))]
pub(crate) fn device_pairing() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/envd/pair/{id}/approve",
    params(("id" = String, Path)),
    request_body = crate::PairingChallenge,
    responses((status = 200, body = crate::DeviceApproved), (status = 403), (status = 404), (status = 409)))]
pub(crate) fn approve_device() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/devices",
    responses((status = 200, body = crate::DeviceInventory), (status = 403)))]
pub(crate) fn device_inventory() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/devices/{id}/ls",
    params(("id" = String, Path), ("path" = Option<String>, Query), ("offset" = Option<u64>, Query), ("limit" = Option<u64>, Query)),
    responses((status = 200, body = crate::DeviceDirectory), (status = 403), (status = 404), (status = 503)))]
pub(crate) fn device_directory() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/devices/{id}/revoke",
    params(("id" = String, Path)),
    responses((status = 204), (status = 403), (status = 404)))]
pub(crate) fn revoke_device() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/monitoring/environments",
    responses((status = 200, body = crate::EnvironmentInventory), (status = 403)))]
pub(crate) fn environment_metrics() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/monitoring/environments/{id}",
    params(("id" = String, Path)),
    responses((status = 200, body = crate::EnvironmentHistory), (status = 403), (status = 404)))]
pub(crate) fn environment_history() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/browsers",
    responses((status = 200, body = crate::BrowserInventory), (status = 403)))]
pub(crate) fn browser_inventory() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/browsers/{key}/viewer/ws",
    params(("key" = String, Path)),
    responses((status = 101), (status = 403), (status = 404)))]
pub(crate) fn browser_viewer() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/computer",
    responses((status = 200, body = crate::ComputerStatus), (status = 403)))]
pub(crate) fn computer_status() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/computer/devices/{id}/targets",
    params(("id" = String, Path)),
    responses((status = 200, body = crate::ComputerTargets), (status = 403), (status = 503), (status = 504)))]
pub(crate) fn computer_targets() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/computer/ws",
    responses((status = 101), (status = 403)))]
pub(crate) fn live_computer() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/themes",
    responses((status = 200, body = crate::ThemeList), (status = 403)))]
pub(crate) fn themes() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/themes/{id}",
    params(("id" = String, Path)),
    responses((status = 200, body = String, content_type = "text/css"), (status = 304), (status = 403), (status = 404)))]
pub(crate) fn theme_stylesheet() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/plugins",
    responses((status = 200, body = crate::PluginList), (status = 403)))]
pub(crate) fn plugins() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/plugins/{id}/assets",
    params(("id" = String, Path), ("path" = String, Query), ("v" = Option<String>, Query)),
    responses((status = 200), (status = 304), (status = 403), (status = 404)))]
pub(crate) fn plugin_asset() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/plugins/{id}/settings",
    params(("id" = String, Path)),
    responses((status = 200, body = crate::PluginSettings), (status = 403), (status = 404)))]
pub(crate) fn plugin_settings() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(put, path = "/api/v1/plugins/{id}/settings",
    params(("id" = String, Path)),
    request_body = crate::UpdatePluginSettings,
    responses((status = 200, body = crate::PluginRevision), (status = 403), (status = 404), (status = 409), (status = 422)))]
pub(crate) fn update_plugin_settings() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/threads/{id}/apps",
    params(("id" = String, Path)),
    responses((status = 200, body = crate::McpAppList), (status = 403)))]
pub(crate) fn mcp_apps() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/apps/{app_id}/open",
    params(("id" = String, Path), ("app_id" = String, Path)),
    responses((status = 200, body = crate::McpAppOpen), (status = 403), (status = 404)))]
pub(crate) fn mcp_app_open() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/apps/{app_id}/rpc",
    params(("id" = String, Path), ("app_id" = String, Path)),
    request_body = crate::McpAppRpc,
    responses((status = 200, body = crate::McpAppRpcResult), (status = 403), (status = 404), (status = 409)))]
pub(crate) fn mcp_app_rpc() {}

#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(post, path = "/api/v1/threads/{id}/apps/{app_id}/requests/{key}",
    params(("id" = String, Path), ("app_id" = String, Path), ("key" = String, Path)),
    request_body = crate::McpAppDecision,
    responses((status = 200, body = crate::McpAppRequestOutcome), (status = 403), (status = 404), (status = 409)))]
pub(crate) fn mcp_app_decision() {}
