//! Read-only counts. No paths, endpoints, or application identities cross the wire.
use crate::http::{ApiResult, Shared, require, valid_origin};
use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use owlagent_protocol::diagnostics::{
    ComponentDiagnostics, ProcessDiagnostics, RuntimeDiagnostics, SqliteDiagnostics,
};
use std::path::Path;

pub(crate) async fn runtime(
    State(app): State<Shared>,
    headers: HeaderMap,
) -> ApiResult<Json<RuntimeDiagnostics>> {
    require(valid_origin(&app, &headers), StatusCode::FORBIDDEN)?;
    let (process, sqlite) = tokio::try_join!(
        async {
            let started = app.started;
            tokio::task::spawn_blocking(move || process(started.elapsed().as_secs()))
                .await
                .map_err(anyhow::Error::from)
        },
        async {
            let (page_count, freelist_count) = app
                .db
                .read(|db| {
                    Ok((
                        db.query_row("PRAGMA page_count", [], |row| row.get(0))?,
                        db.query_row("PRAGMA freelist_count", [], |row| row.get(0))?,
                    ))
                })
                .await?;
            Ok(SqliteDiagnostics {
                db_bytes: size(&app.root.join("state.db")).await,
                wal_bytes: size(&app.root.join("state.db-wal")).await,
                shm_bytes: size(&app.root.join("state.db-shm")).await,
                page_count,
                freelist_count,
            })
        },
    )?;
    let (realtime_focus_channels, realtime_focus_subscribers, realtime_summary_replay) =
        app.hub.counts();
    let (side_sessions, side_acp_peers) = app.side.counts();
    let (acp_idle_peers, acp_retiring_peers) = app.acp.counts();
    let (envd_online_devices, envd_direct_mounts) = app.envd.counts().await;
    let (pty_active, pty_exited) = app.host.terminal_counts();
    let (display_cache_pages, display_cache_bytes) = app.display_cache.counts();
    let components = ComponentDiagnostics {
        realtime_focus_channels,
        realtime_focus_subscribers,
        realtime_summary_replay,
        active_runs: app.runs.count(),
        side_sessions,
        side_acp_peers,
        acp_idle_peers,
        acp_retiring_peers,
        envd_online_devices,
        envd_direct_mounts,
        browser_slots: app.browsers.count(),
        pty_active,
        pty_exited,
        display_cache_pages,
        display_cache_bytes,
        cas_active_leases: app.db.cas.lease_count(),
        mcp_cached_servers: app.mcp.cache_count(),
        mcp_pending_interactions: app.interactions.pending_count(),
        draft_rooms: app.hub.drafts.count(),
        presence_participants: app.hub.presence.count(),
    };
    Ok(Json(RuntimeDiagnostics {
        process,
        components,
        sqlite,
    }))
}

async fn size(path: &Path) -> Option<u64> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Some(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(0),
        Err(_) => None,
    }
}

fn process(uptime_seconds: u64) -> ProcessDiagnostics {
    let process = ProcessDiagnostics {
        pid: std::process::id(),
        uptime_seconds,
        ..Default::default()
    };
    #[cfg(target_os = "linux")]
    let process = {
        let mut process = process;
        linux::sample(Path::new("/proc/self"), &mut process);
        process
    };
    process
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{Path, ProcessDiagnostics};
    use owlagent_protocol::diagnostics::DescriptorCounts;
    use std::{
        collections::{BTreeMap, HashSet},
        fs, io,
    };

    pub(super) fn sample(own: &Path, process: &mut ProcessDiagnostics) {
        if let Ok(status) = fs::read_to_string(own.join("status")) {
            for line in status.lines() {
                let Some((key, value)) = line.split_once(':') else {
                    continue;
                };
                let value = value
                    .split_ascii_whitespace()
                    .next()
                    .and_then(|value| value.parse::<u64>().ok());
                match key {
                    "VmRSS" => process.rss_bytes = value.and_then(|value| value.checked_mul(1024)),
                    "VmSize" => {
                        process.virtual_bytes = value.and_then(|value| value.checked_mul(1024));
                    }
                    "VmSwap" => {
                        process.swap_bytes = value.and_then(|value| value.checked_mul(1024));
                    }
                    "Threads" => process.os_threads = value,
                    _ => (),
                }
            }
        }
        if let Ok((counts, inodes)) = descriptors(&own.join("fd")) {
            process.fd_counts = Some(counts);
            process.tcp_states = tcp_states(&own.join("net"), &inodes).ok();
        }
    }

    fn descriptors(dir: &Path) -> io::Result<(DescriptorCounts, HashSet<u64>)> {
        // Close the iterator before sampling links so the sampler does not count its own FD.
        let paths = fs::read_dir(dir)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<io::Result<Vec<_>>>()?;
        let mut count = DescriptorCounts::default();
        let mut inodes = HashSet::new();
        for path in paths {
            let target = match fs::read_link(path) {
                Ok(target) => target,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let target = target.as_os_str().as_encoded_bytes();
            if let Some(inode) = target
                .strip_prefix(b"socket:[")
                .and_then(|tail| tail.strip_suffix(b"]"))
            {
                count.socket += 1;
                if let Ok(inode) = std::str::from_utf8(inode).unwrap_or_default().parse() {
                    inodes.insert(inode);
                }
            } else if target.starts_with(b"pipe:[") {
                count.pipe += 1;
            } else if target.starts_with(b"anon_inode:") {
                count.anon_inode += 1;
            } else if target.starts_with(b"/") {
                count.file += 1;
            } else {
                count.other += 1;
            }
        }
        Ok((count, inodes))
    }

    fn tcp_states(dir: &Path, owns: &HashSet<u64>) -> io::Result<BTreeMap<String, u64>> {
        use io::BufRead;
        let mut result = BTreeMap::new();
        if owns.is_empty() {
            return Ok(result);
        }
        for table in ["tcp", "tcp6"] {
            let file = match fs::File::open(dir.join(table)) {
                Ok(file) => file,
                Err(error) if table == "tcp6" && error.kind() == io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => return Err(error),
            };
            for line in io::BufReader::new(file).lines().skip(1) {
                let line = line?;
                let mut fields = line.split_ascii_whitespace();
                let state = fields.nth(3);
                let inode = fields.nth(5).and_then(|value| value.parse::<u64>().ok());
                if !inode.is_some_and(|inode| owns.contains(&inode)) {
                    continue;
                }
                let state = match state {
                    Some("01") => "ESTABLISHED",
                    Some("02") => "SYN_SENT",
                    Some("03") => "SYN_RECV",
                    Some("04") => "FIN_WAIT1",
                    Some("05") => "FIN_WAIT2",
                    Some("06") => "TIME_WAIT",
                    Some("07") => "CLOSE",
                    Some("08") => "CLOSE_WAIT",
                    Some("09") => "LAST_ACK",
                    Some("0A") => "LISTEN",
                    Some("0B") => "CLOSING",
                    Some("0C") => "NEW_SYN_RECV",
                    _ => "OTHER",
                };
                *result.entry(state.to_owned()).or_default() += 1;
            }
        }
        Ok(result)
    }

    #[test]
    fn counts_only_owned_tcp_inodes() -> anyhow::Result<()> {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir()?;
        fs::create_dir(dir.path().join("fd"))?;
        fs::create_dir(dir.path().join("net"))?;
        symlink("socket:[12]", dir.path().join("fd/1"))?;
        symlink("pipe:[90]", dir.path().join("fd/2"))?;
        fs::write(dir.path().join("status"), "VmRSS:\t17 kB\nThreads:\t3\n")?;
        fs::write(
            dir.path().join("net/tcp"),
            "header\n0: local remote 0A q t r 0 0 12\n1: local remote 01 q t r 0 0 99\n",
        )?;
        let mut state = ProcessDiagnostics::default();
        sample(dir.path(), &mut state);
        assert_eq!(state.rss_bytes, Some(17 * 1024));
        assert_eq!(state.os_threads, Some(3));
        assert_eq!(state.fd_counts.unwrap().pipe, 1);
        assert_eq!(
            state.tcp_states.unwrap(),
            BTreeMap::from([("LISTEN".to_owned(), 1)])
        );
        Ok(())
    }
}
