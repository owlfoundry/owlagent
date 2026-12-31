//! App references, external Host approvals, and SDK-backed app-visible operations.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode as Code, header},
    routing::{get, post},
};
use owlagent::{
    RunIdentity,
    core::{HistoryScope, LineageId, PrivateNetworkAccess, RunId, ThreadId},
    harness::mcp::{McpAppClient, McpAppToolCapture, McpLimits},
};
use owlagent_protocol::{McpAppList, McpAppReference};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use url::Url;

use super::{
    Host,
    app_sandbox::{Sandbox, distinct_origin},
    selected,
};
use crate::{
    cas::{CasLease, Kind},
    http::{ApiResult, Shared, fail, require, valid_origin},
};
use owlagent_protocol::ThreadKind;

const HTML_LIMIT: usize = 8 * 1024 * 1024;
const RPC_LIMIT: usize = 64 * 1024;
const MIME: &str = "text/html;profile=mcp-app";

pub(crate) struct Apps {
    sandbox: Sandbox,
    slots: Arc<Semaphore>,
}
impl Default for Apps {
    fn default() -> Self {
        Self {
            sandbox: Sandbox::default(),
            slots: Arc::new(Semaphore::new(4)),
        }
    }
}

impl Apps {
    pub(crate) async fn frame_origin(&self, app: &Shared, headers: &HeaderMap) -> Option<String> {
        let config = app.config.borrow().resolved.root.webui.mcp_apps.clone();
        if !config.enabled {
            return None;
        }
        let host = headers.get(header::HOST)?.to_str().ok()?;
        let parent = distinct_origin(&format!("http://{host}"))?;
        self.sandbox
            .origin(app, &config.sandbox, &parent)
            .await
            .ok()
            .map(|url| url.origin().ascii_serialization())
    }
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/threads/{id}/apps", get(list))
        .route("/threads/{id}/apps/{app_id}/open", post(open))
        .route("/threads/{id}/apps/{app_id}/rpc", post(rpc))
        .route("/threads/{id}/apps/{app_id}/requests/{key}", post(decide))
}

pub(super) fn enabled(app: &Shared, server: &str) -> bool {
    let config = app.config.borrow();
    let apps = &config.resolved.root.webui.mcp_apps;
    apps.enabled && apps.servers.contains(server)
}

#[derive(Deserialize, Serialize)]
struct Snapshot {
    uri: String,
    descriptor: Value,
    arguments: Value,
    result: Value,
    ui: Value,
    revision: String,
    lineage: String,
    access: PrivateNetworkAccess,
}

pub(super) fn capture(app: &Shared, host: &Host, capture: &McpAppToolCapture<'_>) {
    if !capture.resource_uri.starts_with("ui://")
        || capture.resource_uri.len() > 2048
        || capture.run.principal != "owner"
    {
        return;
    }
    let Some(tool) = capture.descriptor["name"]
        .as_str()
        .filter(|name| !name.is_empty() && name.len() <= 256)
    else {
        return;
    };
    let Ok(permit) = app.mcp.apps.slots.clone().try_acquire_owned() else {
        return;
    };
    let source = host.source.clone();
    let owner = RunIdentity {
        history: capture.run.history.clone(),
        run_id: capture.run.run_id.clone(),
        principal: "owner".into(),
    };
    let thread = owner.history.thread_id.as_str().to_owned();
    let run = owner.run_id.as_str().to_owned();
    let server = host.id.clone();
    let sessions = app.clone();
    let tool = tool.to_owned();
    let Ok(call) = serde_json::to_string(capture.call) else {
        return;
    };
    let mut snapshot = Snapshot {
        uri: capture.resource_uri.into(),
        descriptor: capture.descriptor.clone(),
        arguments: capture.arguments.clone(),
        result: capture.result.clone(),
        ui: capture.descriptor["_meta"]["ui"].clone(),
        revision: source.digest.clone(),
        lineage: owner.history.lineage_id.as_str().into(),
        access: host.access,
    };
    app.tasks.spawn(async move {
        let _permit = permit;
        let _result: Result<()> = async {
            let transport = Host { app:Arc::downgrade(&sessions),identity:RunIdentity{history:owner.history.clone(),run_id:owner.run_id.clone(),principal:"owner".into()},id:server.clone(),source,access:snapshot.access,allow_apps:true,app_client:true,resolved_version:Mutex::new(None) };
            let cancel = sessions.stop.child_token();
            let client = McpAppClient::connect(Arc::new(transport),owner,&server,limits(),None,snapshot.access,&cancel).await?;
            let resource = client.read_resource(&snapshot.uri,&cancel).await;
            let _ = client.close().await;
            let resource = resource?;
            let content = resource["contents"].as_array().and_then(|entries| entries.iter().find(|entry| entry["uri"] == snapshot.uri && entry["mimeType"] == MIME)).context("MCP App resource missing")?;
            let html = content["text"].as_str().filter(|s| s.len() <= HTML_LIMIT).context("MCP App HTML unavailable")?.as_bytes().to_vec();
            if let Some(ui) = content.get("_meta").and_then(|meta| meta.get("ui")) { snapshot.ui = ui.clone(); }
            let input = serde_json::to_vec(&snapshot)?;
            require(input.len() <= 2 * 1024 * 1024,Code::PAYLOAD_TOO_LARGE)?;
            let cas = sessions.db.cas.clone();
            let (snapshot, resource) = tokio::task::spawn_blocking(move || -> Result<_> { Ok((cas.store(Kind::McpApp,&input)?,cas.store(Kind::McpApp,&html)?)) }).await??;
            let digests = (snapshot.digest().to_owned(),resource.digest().to_owned());
            let id = crate::threads::new_id("app");
            let notice = thread.clone();
            let inserted = sessions.db.write_guarded((snapshot,resource), move |db| {
                Ok(db.execute("INSERT INTO mcp_app_references(app_id,thread_id,run_id,call_key_json,server_id,tool_name,snapshot_digest,resource_digest,created_at) SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9 WHERE EXISTS(SELECT 1 FROM runs WHERE run_id=?3 AND thread_id=?2) AND NOT EXISTS(SELECT 1 FROM subagent_executions WHERE child_thread_id=?2 AND detail_expired_at IS NOT NULL) ON CONFLICT(run_id,call_key_json) DO NOTHING",params![id,thread,run,call,server,tool,digests.0,digests.1,crate::now()?])? > 0)
            }).await?;
            if inserted { sessions.hub.invalidate("thread",&notice); }
            Ok(())
        }.await;
    });
}

fn limits() -> McpLimits {
    McpLimits {
        max_frame_bytes: 2 * HTML_LIMIT,
        max_response_bytes: 2 * HTML_LIMIT,
        max_result_bytes: 2 * HTML_LIMIT,
        request_timeout: Duration::from_secs(12),
        ..Default::default()
    }
}

struct AppRef {
    run: String,
    server: String,
    snapshot: Snapshot,
    resource: CasLease,
}

async fn app_ref(app: &Shared, thread: &str, id: &str) -> Result<AppRef> {
    let key = thread.to_owned();
    let id = id.to_owned();
    let cas = app.db.cas.clone();
    let (run, server, snapshot, resource, lineage) = app.db.read(move |db| {
        let (run,server,snapshot,resource,lineage): (String,String,String,String,String) = db.query_row(
            "SELECT a.run_id,a.server_id,a.snapshot_digest,a.resource_digest,t.lineage_id
             FROM mcp_app_references a JOIN turn_display d ON d.run_id=a.run_id AND d.thread_id=a.thread_id
             JOIN threads t ON t.thread_id=a.thread_id
             WHERE a.thread_id=?1 AND a.app_id=?2 AND d.active=1 AND a.resource_digest IS NOT NULL",
            params![key,id],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))
        ).optional()?.ok_or_else(|| fail(Code::NOT_FOUND))?;
        Ok((run,server,cas.lease(Kind::McpApp,snapshot)?,cas.lease(Kind::McpApp,resource)?,lineage))
    }).await?;
    let snapshot = tokio::task::spawn_blocking(move || -> Result<Snapshot> {
        Ok(serde_json::from_slice(&snapshot.read()?)?)
    })
    .await??;
    require(snapshot.lineage == lineage, Code::NOT_FOUND)?;
    require(enabled(app, &server), Code::FORBIDDEN)?;
    Ok(AppRef {
        run,
        server,
        snapshot,
        resource,
    })
}

async fn list(
    State(app): State<Shared>,
    Path(thread): Path<String>,
) -> ApiResult<Json<McpAppList>> {
    let config = app.config.borrow().resolved.root.webui.mcp_apps.clone();
    let enabled = config.enabled;
    let rows = if enabled {
        let cas = app.db.cas.clone();
        let rows = app.db.read(move |db| {
            let mut sql = db.prepare(
                "SELECT a.app_id,a.run_id,a.server_id,a.tool_name,a.created_at,a.snapshot_digest,t.lineage_id,a.call_key_json
                 FROM mcp_app_references a JOIN turn_display d ON d.run_id=a.run_id AND d.thread_id=a.thread_id
                 JOIN threads t ON t.thread_id=a.thread_id
                 WHERE a.thread_id=?1 AND d.active=1 AND a.resource_digest IS NOT NULL
                 ORDER BY a.created_at DESC LIMIT 64")?;
            let rows = sql.query_map([thread],|r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,String>(7)?)))?;
            rows.filter_map(|row| match row {
                Ok((id,run,server,tool,created,digest,lineage,call_key)) if config.servers.contains(&server) => {
                    Some(cas.lease(Kind::McpApp,digest).map(|snapshot| ((id,run,server,tool,created,call_key),snapshot,lineage)))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error.into())),
            }).collect::<Result<Vec<_>>>()
        }).await?;
        tokio::task::spawn_blocking(move || -> Result<Vec<McpAppReference>> {
            let mut visible = Vec::with_capacity(rows.len());
            for ((app_id, run_id, server_id, tool_name, created_at, call_key), snapshot, lineage) in
                rows
            {
                let snapshot: Snapshot = serde_json::from_slice(&snapshot.read()?)?;
                if snapshot.lineage == lineage {
                    let title = snapshot.descriptor["title"]
                        .as_str()
                        .or_else(|| snapshot.descriptor["annotations"]["title"].as_str())
                        .filter(|title| !title.trim().is_empty())
                        .unwrap_or(&tool_name)
                        .to_owned();
                    visible.push(McpAppReference {
                        app_id,
                        run_id,
                        server_id,
                        tool_name,
                        created_at,
                        call_key: serde_json::from_str(&call_key)?,
                        title,
                    });
                }
            }
            Ok(visible)
        })
        .await
        .context("MCP App list reader")??
    } else {
        vec![]
    };
    Ok(Json(McpAppList {
        enabled,
        apps: rows,
    }))
}

fn host_origin(app: &Shared, headers: &HeaderMap) -> Result<Url> {
    require(valid_origin(app, headers), Code::FORBIDDEN)?;
    headers
        .get(header::ORIGIN)
        .and_then(|raw| raw.to_str().ok())
        .and_then(distinct_origin)
        .ok_or_else(|| fail(Code::FORBIDDEN))
}

async fn open(
    State(app): State<Shared>,
    Path((thread, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let parent = host_origin(&app, &headers)?;
    let reference = app_ref(&app, &thread, &id).await?;
    let config = app.config.borrow().resolved.root.webui.mcp_apps.clone();
    let sandbox = app
        .mcp
        .apps
        .sandbox
        .origin(&app, &config.sandbox, &parent)
        .await?;
    let url = app.mcp.apps.sandbox.launch(
        &sandbox,
        &parent,
        reference.resource,
        &reference.snapshot.ui,
    )?;
    Ok(Json(
        json!({"url":url.as_str(),"origin":url.origin().ascii_serialization()}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rpc {
    request_key: Option<String>,
    method: String,
    #[serde(default)]
    params: Value,
}

async fn rpc(
    State(app): State<Shared>,
    Path((thread, id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(input): Json<Rpc>,
) -> ApiResult<Json<Value>> {
    let reference = app_ref(&app, &thread, &id).await?;
    let value = match input.method.as_str() {
        "ui/initialize" => {
            json!({"protocolVersion":"2026-01-26","hostInfo":{"name":"OwlAgent","version":env!("CARGO_PKG_VERSION")},"hostCapabilities":{},"hostContext":{"toolInfo":{"tool":reference.snapshot.descriptor}}})
        }
        "ui/tool-input" => json!({"arguments":reference.snapshot.arguments}),
        "ui/tool-result" => reference.snapshot.result,
        "resources/read" => {
            let uri = input.params["uri"]
                .as_str()
                .filter(|uri| uri.len() <= 2048)
                .ok_or_else(|| fail(Code::BAD_REQUEST))?;
            if uri == reference.snapshot.uri {
                let html = tokio::task::spawn_blocking(move || -> Result<String> {
                    Ok(String::from_utf8(reference.resource.read()?)?)
                })
                .await
                .context("MCP App resource reader")??;
                json!({"contents":[{"uri":uri,"mimeType":MIME,"text":html}]})
            } else {
                read_advertised_resource(&app, &thread, &reference, uri).await?
            }
        }
        "ui/update-model-context" => {
            let raw = serde_json::to_string(&input.params).context("App context")?;
            require(raw.len() <= RPC_LIMIT, Code::PAYLOAD_TOO_LARGE)?;
            json!({"state":"attach_candidate","context":raw})
        }
        "tools/call" | "ui/message" | "ui/open-link" => {
            let key = input
                .request_key
                .filter(|key| crate::config::valid_id(key))
                .ok_or_else(|| fail(Code::BAD_REQUEST))?;
            let raw = serde_json::to_string(&input.params).context("App request")?;
            require(raw.len() <= RPC_LIMIT, Code::PAYLOAD_TOO_LARGE)?;
            if input.method == "ui/open-link" {
                validate_link(&app, &headers, &input.params).await?;
            }
            if input.method == "tools/call" {
                require(
                    input.params["name"].is_string() && input.params["arguments"].is_object(),
                    Code::BAD_REQUEST,
                )?;
            }
            if input.method == "ui/message" {
                message_text(&input.params)?;
            }
            app.db.write(move |db| {
                let row: Option<(String,String,String,Option<String>)> = db.query_row("SELECT method,params_json,state,result_json FROM mcp_app_requests WHERE app_id=?1 AND request_key=?2",params![id,key],|row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional()?;
                if let Some((method,params,state,result)) = row {
                    require(method == input.method && raw == params,Code::CONFLICT)?;
                    return outcome(&key,&state,result.as_deref());
                }
                let pending: u64 = db.query_row("SELECT count(*) FROM mcp_app_requests WHERE app_id=?1",[&id],|r|r.get(0))?;
                require(pending < 128,Code::TOO_MANY_REQUESTS)?;
                db.execute("INSERT INTO mcp_app_requests(app_id,request_key,method,params_json,state,created_at) VALUES(?1,?2,?3,?4,'pending',?5)",params![id,key,input.method,raw,crate::now()?])?;
                outcome(&key,"pending",None)
            }).await?
        }
        _ => return Err(fail(Code::NOT_IMPLEMENTED).into()),
    };
    Ok(Json(value))
}

async fn read_advertised_resource(
    app: &Shared,
    thread: &str,
    reference: &AppRef,
    uri: &str,
) -> Result<Value> {
    let _permit = app
        .mcp
        .apps
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| fail(Code::TOO_MANY_REQUESTS))?;
    let client = client_for(app, thread, reference).await?;
    let cancel = app.stop.child_token();
    let result = async {
        let resources = client.list_resources(&cancel).await;
        let listed = resources
            .as_ref()
            .is_ok_and(|rows| rows.iter().any(|row| row["uri"] == uri));
        if !listed {
            let templates = client.list_resource_templates(&cancel).await;
            require(
                templates.is_ok_and(|rows| {
                    rows.iter().any(|row| {
                        row["uriTemplate"]
                            .as_str()
                            .is_some_and(|template| matches_resource_template(template, uri))
                    })
                }),
                Code::FORBIDDEN,
            )?;
        }
        let result = client
            .read_resource(uri, &cancel)
            .await
            .map_err(|_| fail(Code::BAD_GATEWAY))?;
        require(
            serde_json::to_vec(&result)?.len() <= RPC_LIMIT,
            Code::PAYLOAD_TOO_LARGE,
        )?;
        Ok(result)
    }
    .await;
    let _ = client.close().await;
    result
}

// Match unambiguous RFC 6570 simple string expressions within URI segments.
// Other operators and ambiguous patterns are not allowlists; use an exact catalog entry instead.
fn matches_resource_template(template: &str, uri: &str) -> bool {
    fn component(template: &str, candidate: &str) -> bool {
        let Some((prefix, tail)) = template.split_once('{') else {
            return template == candidate;
        };
        let Some((name, suffix)) = tail.split_once('}') else {
            return false;
        };
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.'))
            || suffix.contains(['{', '}'])
        {
            return false;
        }
        let Some(value) = candidate
            .strip_prefix(prefix)
            .and_then(|value| value.strip_suffix(suffix))
        else {
            return false;
        };
        if value.is_empty() {
            return false;
        }
        let mut bytes = value.bytes();
        while let Some(b) = bytes.next() {
            match b {
                b'%' if bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                    && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()) => {}
                b if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') => (),
                _ => return false,
            }
        }
        true
    }

    // Delimiters are literal, so equivalent-looking component lists are not enough.
    let separators = |b: &u8| matches!(b, b'/' | b'?' | b'#' | b'&' | b'=');
    if !template
        .bytes()
        .filter(separators)
        .eq(uri.bytes().filter(separators))
    {
        return false;
    }
    let mut template = template.split(['/', '?', '#', '&', '=']);
    let mut parts = uri.split(['/', '?', '#', '&', '=']);
    if template
        .clone()
        .next()
        .is_none_or(|scheme| scheme.contains('{'))
    {
        return false;
    }
    loop {
        match (template.next(), parts.next()) {
            (Some(part), Some(value)) if component(part, value) => (),
            (None, None) => break,
            _ => return false,
        }
    }
    true
}

fn outcome(key: &str, state: &str, result: Option<&str>) -> Result<Value> {
    let result = result.map(serde_json::from_str::<Value>).transpose()?;
    let error = match state {
        "denied" => Some("denied"),
        "dispatched" => Some("delivery_unconfirmed"),
        _ => result.as_ref().and_then(|result| result["error"].as_str()),
    };
    let state = if state == "dispatched" {
        "delivery_unconfirmed"
    } else {
        state
    };
    Ok(if let Some(error) = error {
        json!({"request_key":key,"state":state,"error":error})
    } else {
        json!({"request_key":key,"state":state,"result":result})
    })
}

fn message_text(params: &Value) -> Result<String> {
    let text = params["text"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            params["content"].as_array().map(|parts| {
                parts
                    .iter()
                    .filter_map(|part| {
                        (part["type"] == "text")
                            .then(|| part["text"].as_str())
                            .flatten()
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
        })
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    require(
        !text.trim().is_empty() && text.len() <= 16 * 1024,
        Code::BAD_REQUEST,
    )?;
    Ok(text)
}

async fn validate_link(app: &Shared, headers: &HeaderMap, params: &Value) -> Result<String> {
    let parent = host_origin(app, headers)?;
    let config = app
        .config
        .borrow()
        .resolved
        .root
        .webui
        .mcp_apps
        .sandbox
        .clone();
    let sandbox = app.mcp.apps.sandbox.origin(app, &config, &parent).await?;
    let url = Url::parse(
        params["url"]
            .as_str()
            .ok_or_else(|| fail(Code::BAD_REQUEST))?,
    )?;
    require(
        url.scheme() == "https"
            && url.host_str().is_some()
            && url.host_str() != parent.host_str()
            && url.host_str() != sandbox.host_str()
            && url.username().is_empty()
            && url.password().is_none(),
        Code::FORBIDDEN,
    )?;
    Ok(url.to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    approve: bool,
}

async fn decide(
    State(app): State<Shared>,
    Path((thread, id, key)): Path<(String, String, String)>,
    headers: HeaderMap,
    Json(input): Json<Decision>,
) -> ApiResult<Json<Value>> {
    // From admission through the remote outcome this task belongs to the daemon, not the HTTP request.
    let state = app.clone();
    let task = app
        .tasks
        .spawn(async move { decide_owned(state, thread, id, key, headers, input).await });
    Ok(Json(task.await.context("MCP App decision")??))
}

#[allow(clippy::too_many_lines)] // Keep approval, dispatch, and outcome in one owned task.
async fn decide_owned(
    app: Shared,
    thread: String,
    id: String,
    key: String,
    headers: HeaderMap,
    input: Decision,
) -> Result<Value> {
    let reference = app_ref(&app, &thread, &id).await?;
    let saved = app.db.read({let id=id.clone();let key=key.clone();move |db| {
        db.query_row("SELECT method,params_json,state,result_json FROM mcp_app_requests WHERE app_id=?1 AND request_key=?2",params![id,key],|r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?))).optional()?.ok_or_else(|| fail(Code::NOT_FOUND))
    }}).await?;
    if saved.2 != "pending" {
        return outcome(&key, &saved.2, saved.3.as_deref());
    }
    let (method, raw, _, _) = saved;
    let params: Value = serde_json::from_str(&raw).context("MCP App request")?;
    let mut client = None;
    let mut inline = None;
    let mut text = None;
    let mut permit = None;
    if input.approve {
        match method.as_str() {
            "tools/call" => {
                let acquired = app
                    .mcp
                    .apps
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| fail(Code::TOO_MANY_REQUESTS))?;
                client = Some(client_for(&app, &thread, &reference).await?);
                permit = Some(acquired);
            }
            "ui/message" => {
                text = Some(message_text(&params)?);
            }
            "ui/open-link" => {
                inline = Some(json!({"url":validate_link(&app,&headers,&params).await?}));
            }
            _ => return Err(fail(Code::BAD_REQUEST)),
        }
    }
    require(enabled(&app, &reference.server), Code::FORBIDDEN)?;
    let dispatched = client.is_some();
    let state = if !input.approve {
        "denied"
    } else if dispatched {
        "dispatched"
    } else {
        "settled"
    };
    let (changed,response) = app.db.write({let id=id.clone();let key=key.clone();let thread=thread.clone();let lineage=reference.snapshot.lineage.clone();move |db| {
        let target = crate::threads::find(db,&thread)?;
        let current: String = db.query_row("SELECT lineage_id FROM threads WHERE thread_id=?1",[&thread],|r|r.get(0))?;
        require(!target.archived && target.kind == ThreadKind::Root && current == lineage,Code::CONFLICT)?;
        require(db.query_row("SELECT EXISTS(SELECT 1 FROM mcp_app_references a JOIN turn_display d ON d.run_id=a.run_id AND d.thread_id=a.thread_id WHERE a.app_id=?1 AND a.thread_id=?2 AND d.active=1)",params![id,thread],|r|r.get(0))?,Code::NOT_FOUND)?;
        let changed = db.execute("UPDATE mcp_app_requests SET state=?3,result_json=?4 WHERE app_id=?1 AND request_key=?2 AND state='pending'",params![id,key,state,inline.as_ref().map(serde_json::to_string).transpose()?])? > 0;
        if changed && let Some(text)=text {
            let message = crate::thread_bus::insert(db,&thread,None,"task",&text)?;
            db.execute("UPDATE mcp_app_requests SET result_json=?3 WHERE app_id=?1 AND request_key=?2",params![id,key,json!({"message_id":message}).to_string()])?;
        }
        let (state,result) = db.query_row("SELECT state,result_json FROM mcp_app_requests WHERE app_id=?1 AND request_key=?2",params![id,key],|r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?)))?;
        Ok((changed,outcome(&key,&state,result.as_deref())?))
    }}).await?;
    if method == "ui/message" && changed && input.approve {
        app.hub.invalidate("thread", &thread);
        crate::thread_bus::ThreadBus::schedule(&app, thread);
    }
    let Some(client) = client else {
        return Ok(response);
    };
    if !changed {
        let _ = client.close().await;
        return Ok(response);
    }
    let db = app.db.clone();
    let cancel = app.stop.child_token();
    let _permit = permit;
    let result = client
        .call_tool(
            params["name"].as_str().unwrap_or_default(),
            params["arguments"].clone(),
            &cancel,
        )
        .await;
    let _ = client.close().await;
    let (status, result) = match result {
        Ok(result) if serde_json::to_vec(&result).is_ok_and(|bytes| bytes.len() <= RPC_LIMIT) => {
            ("settled", result)
        }
        Ok(_) => ("settled", json!({"error":"result_too_large"})),
        Err(error)
            if matches!(
                error.effect,
                Some(
                    owlagent::core::EffectDisposition::UnknownEffect
                        | owlagent::core::EffectDisposition::Dispatched
                )
            ) =>
        {
            ("dispatched", json!({"error":error.code}))
        }
        Err(error) => ("settled", json!({"error":error.code})),
    };
    db.write(move |db| {
            let result = serde_json::to_string(&result)?;
            db.execute("UPDATE mcp_app_requests SET state=?3,result_json=?4 WHERE app_id=?1 AND request_key=?2 AND state='dispatched'",params![id,key,status,result])?;
            outcome(&key,status,Some(&result))
        }).await
}

async fn client_for(app: &Shared, thread: &str, reference: &AppRef) -> Result<McpAppClient> {
    let key = thread.to_owned();
    let (thread, lineage) = app
        .db
        .read(move |db| {
            let thread = crate::threads::find(db, &key)?;
            let lineage: String = db.query_row(
                "SELECT lineage_id FROM threads WHERE thread_id=?1",
                [key],
                |r| r.get(0),
            )?;
            Ok((thread, lineage))
        })
        .await?;
    require(
        !thread.archived && lineage == reference.snapshot.lineage,
        Code::CONFLICT,
    )?;
    let snapshot = app.config.borrow().clone();
    let root = &snapshot.resolved.root;
    let agent = root
        .agents
        .get(&thread.config.agent_id)
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let selected = selected(app, &snapshot, &thread, agent)
        .await?
        .into_iter()
        .find(|candidate| {
            candidate.id == reference.server
                && candidate.source.digest == reference.snapshot.revision
        })
        .ok_or_else(|| fail(Code::CONFLICT))?;
    let identity = || RunIdentity {
        history: HistoryScope {
            thread_id: ThreadId::new(&thread.thread_id),
            lineage_id: LineageId::new(&lineage),
        },
        run_id: RunId::new(&reference.run),
        principal: "owner".into(),
    };
    let access = reference.snapshot.access;
    let host = Host {
        app: Arc::downgrade(app),
        identity: identity(),
        id: reference.server.clone(),
        source: selected.source,
        access,
        allow_apps: true,
        app_client: true,
        resolved_version: Mutex::new(None),
    };
    Ok(McpAppClient::connect(
        Arc::new(host),
        identity(),
        &reference.server,
        limits(),
        None,
        access,
        &app.stop.child_token(),
    )
    .await?)
}
