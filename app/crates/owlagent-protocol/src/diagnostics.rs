//! Aggregate owner-only daemon measurements.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RuntimeDiagnostics {
    pub process: ProcessDiagnostics,
    pub components: ComponentDiagnostics,
    pub sqlite: SqliteDiagnostics,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProcessDiagnostics {
    pub pid: u32,
    pub uptime_seconds: u64,
    pub rss_bytes: Option<u64>,
    pub virtual_bytes: Option<u64>,
    pub swap_bytes: Option<u64>,
    pub os_threads: Option<u64>,
    pub fd_counts: Option<DescriptorCounts>,
    pub tcp_states: Option<BTreeMap<String, u64>>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DescriptorCounts {
    pub file: u64,
    pub socket: u64,
    pub pipe: u64,
    pub anon_inode: u64,
    pub other: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ComponentDiagnostics {
    pub realtime_focus_channels: usize,
    pub realtime_focus_subscribers: usize,
    pub realtime_summary_replay: usize,
    pub active_runs: u32,
    pub side_sessions: usize,
    pub side_acp_peers: usize,
    pub acp_idle_peers: usize,
    pub acp_retiring_peers: usize,
    pub envd_online_devices: usize,
    pub envd_direct_mounts: usize,
    pub browser_slots: usize,
    pub pty_active: usize,
    pub pty_exited: usize,
    pub display_cache_pages: usize,
    pub display_cache_bytes: usize,
    pub cas_active_leases: usize,
    pub mcp_cached_servers: usize,
    pub mcp_pending_interactions: usize,
    pub draft_rooms: usize,
    pub presence_participants: usize,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SqliteDiagnostics {
    pub db_bytes: Option<u64>,
    pub wal_bytes: Option<u64>,
    pub shm_bytes: Option<u64>,
    pub page_count: u64,
    pub freelist_count: u64,
}

#[cfg(feature = "openapi")]
#[expect(dead_code, reason = "OpenAPI operation declaration")]
#[utoipa::path(get, path = "/api/v1/diagnostics/runtime",
    responses((status = 200, body = RuntimeDiagnostics), (status = 401), (status = 403)))]
pub(super) fn runtime() {}
