//! Best-effort decorations for ordinary Threads; refresh never blocks a Thread read.
use super::{AuthorizedHostRoots, git};
use crate::{http::Shared, now, threads};
use anyhow::Result;
use futures_util::{StreamExt, stream};
use owlagent_protocol::{LinkState, LinkStatusSnapshot};
use reqwest::{Client, Url};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use std::{collections::HashMap, path::PathBuf, time::Duration};
use tokio::time::{MissedTickBehavior, interval};

const SOURCE: &str = "(SELECT target FROM thread_links WHERE thread_id=t.thread_id
    AND kind='worktree' ORDER BY created_at DESC,link_id DESC LIMIT 1)";

pub(crate) async fn drive(app: Shared) {
    tokio::select! {
        biased;
        () = app.stop.cancelled() => (),
        () = async { tokio::join!(git_loop(&app), link_loop(&app)); } => (),
    }
}

async fn git_loop(app: &Shared) {
    if !app.share_computer {
        return;
    }
    let mut timer = interval(Duration::from_secs(15));
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut after = String::new();
    loop {
        tokio::select! { () = app.stop.cancelled() => return, _ = timer.tick() => {} }
        if let Ok(next) = git_batch(app, &after).await {
            after = next;
        }
    }
}

async fn git_batch(app: &Shared, after: &str) -> Result<String> {
    struct Target {
        id: String,
        version: u64,
        attached: Option<String>,
    }
    let cursor = after.to_owned();
    let candidates = app.db.read(move |db| {
        let mut query = db.prepare_cached(&format!("SELECT t.thread_id, c.project_id, c.config_version,
            c.mounts_json, {SOURCE} FROM ordinary_visible_roots t JOIN thread_configs c USING(thread_id)
            WHERE t.archived=0 AND t.thread_id>? ORDER BY t.thread_id LIMIT 32"))?;
        Ok(query.query_map([cursor], |r| Ok((r.get::<_,String>(0)?, r.get::<_,Option<String>>(1)?,
            r.get::<_,u64>(2)?, threads::json_field::<Vec<String>>(r, 3, "[]")?, r.get::<_,Option<String>>(4)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }).await?;
    let next = candidates
        .last()
        .filter(|_| candidates.len() == 32)
        .map_or_default(|c| c.0.clone());
    if candidates.is_empty() {
        return Ok(next);
    }
    let roots = AuthorizedHostRoots::load(app).await?;
    let config = app.config.borrow().resolved.clone();
    let mut paths = HashMap::<Option<String>, Vec<Target>>::new();
    for (id, project, version, mounts, attached) in candidates {
        let path = attached
            .clone()
            .or_else(|| mounts.into_iter().next())
            .or_else(|| {
                config
                    .root
                    .projects
                    .get(project.as_ref()?)?
                    .roots
                    .first()
                    .cloned()
            });
        paths.entry(path).or_default().push(Target {
            id,
            version,
            attached,
        });
    }
    let roots = &roots;
    let mut groups = HashMap::<Option<PathBuf>, Vec<Target>>::new();
    let mut resolutions = stream::iter(paths)
        .map(|(path, targets)| async move {
            let root = match path {
                Some(path) => git::resolve_worktree(roots, &path).await.ok(),
                None => None,
            };
            (root, targets)
        })
        .buffer_unordered(4);
    while let Some((root, targets)) = resolutions.next().await {
        groups.entry(root).or_default().extend(targets);
    }
    stream::iter(groups)
        .map(|(root, targets)| async move {
            let snap = match root {
                Some(root) => git::branch_snapshot(&root)
                    .await
                    .ok()
                    .and_then(|value| serde_json::to_string(&value).ok()),
                None => None,
            };
            let changed = app
                .db
                .write(move |db| {
                    let mut changed = Vec::new();
                    for target in targets {
                        if store_git_snapshot(
                            db,
                            &target.id,
                            target.version,
                            target.attached.as_deref(),
                            snap.as_deref(),
                        )? > 0
                        {
                            changed.push(target.id);
                        }
                    }
                    Ok(changed)
                })
                .await
                .unwrap_or_default();
            for id in changed {
                app.hub.invalidate("thread", &id);
            }
        })
        .buffer_unordered(4)
        .for_each(|()| async {})
        .await;
    Ok(next)
}

fn store_git_snapshot(
    db: &rusqlite::Connection,
    thread: &str,
    version: u64,
    attached: Option<&str>,
    snapshot: Option<&str>,
) -> Result<usize> {
    // A refresh does not touch Thread activity or its optimistic edit version.
    Ok(db.execute(&format!("UPDATE threads AS t SET git_branch_snapshot_json=?1
                WHERE t.thread_id=?2 AND t.archived=0 AND {SOURCE} IS ?4
                AND EXISTS(SELECT 1 FROM thread_configs c WHERE c.thread_id=t.thread_id AND c.config_version=?3)
                AND (json_extract(git_branch_snapshot_json,'$.branch') IS NOT json_extract(?1,'$.branch')
                OR json_extract(git_branch_snapshot_json,'$.dirty') IS NOT json_extract(?1,'$.dirty')
                OR json_extract(git_branch_snapshot_json,'$.head_oid') IS NOT json_extract(?1,'$.head_oid'))"),
                params![snapshot, thread, version, attached])?)
}

fn provider_endpoint(target: &str) -> Option<Url> {
    let url = Url::parse(target).ok()?;
    if url.scheme() != "https"
        || url.port().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    let mut parts = url.path_segments()?.collect::<Vec<_>>();
    if parts.last() == Some(&"") {
        parts.pop();
    }
    let number = parts.pop()?;
    if !number.bytes().all(|b| b.is_ascii_digit()) || number.parse::<u64>().ok()? == 0 {
        return None;
    }
    let kind = parts.pop()?;
    let safe = |segment: &&str| {
        !segment.is_empty()
            && *segment != "."
            && *segment != ".."
            && segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    };
    match url.host_str()? {
        "github.com"
            if parts.len() == 2 && parts.iter().all(safe) && matches!(kind, "pull" | "issues") =>
        {
            let kind = if kind == "pull" { "pulls" } else { kind };
            Url::parse(&format!(
                "https://api.github.com/repos/{}/{}/{kind}/{number}",
                parts[0], parts[1]
            ))
            .ok()
        }
        "gitlab.com"
            if matches!(kind, "issues" | "merge_requests")
                && parts.pop() == Some("-")
                && parts.len() >= 2
                && parts.iter().all(safe) =>
        {
            let mut api = Url::parse("https://gitlab.com/api/v4/projects").ok()?;
            api.path_segments_mut()
                .ok()?
                .extend([parts.join("/").as_str(), kind, number]);
            Some(api)
        }
        _ => None,
    }
}

#[derive(Deserialize)]
struct ProviderStatus {
    state: String,
    #[serde(default)]
    merged: bool,
    #[serde(default)]
    draft: bool,
}

async fn fetch_status(client: &Client, url: Url) -> Option<LinkStatusSnapshot> {
    let mut response = client.get(url).send().await.ok()?.error_for_status().ok()?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if body.len() + chunk.len() > 1024 * 1024 {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    let reply: ProviderStatus = serde_json::from_slice(&body).ok()?;
    let state = match reply.state.as_str() {
        "closed" if reply.merged => LinkState::Merged,
        "closed" => LinkState::Closed,
        "merged" => LinkState::Merged,
        "open" | "opened" if reply.draft => LinkState::Draft,
        "open" | "opened" => LinkState::Open,
        _ => return None,
    };
    Some(LinkStatusSnapshot {
        state,
        observed_at: now().ok()?,
    })
}

async fn link_loop(app: &Shared) {
    let Ok(client) = Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(8))
        .user_agent("OwlAgent link snapshots")
        .build()
    else {
        return;
    };
    // Anonymous public lookups; at most 56 requests an hour by this daemon.
    let mut timer = interval(Duration::from_secs(65));
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! { () = app.stop.cancelled() => return, _ = timer.tick() => {} }
        let _ = link_tick(app, &client).await;
    }
}

async fn link_tick(app: &Shared, client: &Client) -> Result<()> {
    let candidate = app
        .db
        .read(|db| {
            Ok(db
                .query_row(
                    "SELECT l.link_id,l.thread_id,l.target FROM thread_links l
            JOIN ordinary_visible_roots t USING(thread_id) WHERE t.archived=0 AND l.kind='url'
            AND (l.target LIKE 'https://github.com/%' OR l.target LIKE 'https://gitlab.com/%')
            AND (l.status_updated_at IS NULL OR unixepoch(l.status_updated_at) <= unixepoch()-60)
            ORDER BY l.status_updated_at,l.link_id LIMIT 1",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    },
                )
                .optional()?)
        })
        .await?;
    if let Some((id, thread, target)) = candidate {
        let snapshot = match provider_endpoint(&target) {
            Some(url) => fetch_status(client, url)
                .await
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
            None => None,
        };
        let changed = snapshot.is_some();
        let updated = app.db.write(move |db| Ok(db.execute("UPDATE thread_links SET
            status_snapshot_json=coalesce(?1,status_snapshot_json),status_updated_at=?2 WHERE link_id=?3",
            params![snapshot, now()?, id])?)).await?;
        if changed && updated > 0 {
            app.hub.invalidate("thread", &thread);
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn provider_requests_are_canonical_and_cannot_choose_an_origin() {
    assert_eq!(
        provider_endpoint("https://github.com/org/repo/pull/42?secret=x")
            .unwrap()
            .as_str(),
        "https://api.github.com/repos/org/repo/pulls/42"
    );
    assert_eq!(
        provider_endpoint("https://gitlab.com/group/sub/repo/-/merge_requests/12")
            .unwrap()
            .as_str(),
        "https://gitlab.com/api/v4/projects/group%2Fsub%2Frepo/merge_requests/12"
    );
    for target in [
        "http://github.com/org/repo/pull/5",
        "https://github.com.evil.test/org/repo/pull/5",
        "https://a@github.com/org/repo/pull/5",
        "https://github.com/org/%252f/issues/42",
        "https://example.com/group/repo/-/issues/2",
    ] {
        assert!(provider_endpoint(target).is_none(), "{target}");
    }
}

#[tokio::test]
async fn git_refresh_joins_thread_config_and_rejects_a_stale_version() -> Result<()> {
    use crate::tests::{Server, data};
    use serde_json::json;

    let dir = tempfile::tempdir()?;
    let workspace = dir.path().join("repo");
    std::fs::create_dir(&workspace)?;
    for args in [
        &["init", "-b", "fixture-branch"][..],
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "Fixture",
        ],
    ] {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(&workspace)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    std::fs::write(
        dir.path().join("owlagent.yaml"),
        json!({"projects":{"fixture":{"roots":[workspace]}}}).to_string(),
    )?;
    let (server, app) = Server::inspected(dir.path()).await;
    let thread = data(server.post("threads", &json!({"project_id":"fixture"}))).await;
    git_batch(&app, "").await?;
    let id = thread["thread_id"].as_str().unwrap().to_owned();
    let version = thread["config_version"].as_u64().unwrap();
    app.db
        .write(move |db| {
            let version_before: u64 = db.query_row(
                "SELECT config_version FROM thread_configs WHERE thread_id=?1",
                [&id],
                |row| row.get(0),
            )?;
            assert_eq!(version_before, version);
            let snapshot: String = db.query_row(
                "SELECT git_branch_snapshot_json FROM threads WHERE thread_id=?1",
                [&id],
                |row| row.get(0),
            )?;
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&snapshot)?["branch"],
                "fixture-branch"
            );
            db.execute(
                "UPDATE thread_configs SET config_version=config_version+1 WHERE thread_id=?1",
                [&id],
            )?;
            assert_eq!(
                store_git_snapshot(db, &id, version, None, Some(r#"{"branch":"stale"}"#))?,
                0
            );
            let after: String = db.query_row(
                "SELECT git_branch_snapshot_json FROM threads WHERE thread_id=?1",
                [&id],
                |row| row.get(0),
            )?;
            assert_eq!(snapshot, after);
            Ok(())
        })
        .await?;
    drop(app);
    server.stop().await;
    Ok(())
}
