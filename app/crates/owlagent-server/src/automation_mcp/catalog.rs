use super::{Mcp, RpcError, RpcResult, api_error, projects, segment, success, threads};
use axum::http::{Method, StatusCode as Code};
use serde_json::{Map, Value, json};
use std::sync::LazyLock;

struct Tool {
    name: &'static str,
    description: &'static str,
    schema: Value,
    validator: jsonschema::Validator,
}

fn tool(
    name: &'static str,
    description: &'static str,
    fields: Value,
    required: &[&str],
    extra: bool,
) -> Tool {
    let mut schema = json!({"type":"object","required":required,"additionalProperties":extra});
    schema["properties"] = fields;
    let validator = jsonschema::validator_for(&schema).expect("management argument schema");
    Tool {
        name,
        description,
        schema,
        validator,
    }
}

fn action(
    name: &'static str,
    description: &'static str,
    actions: &[&str],
    mut routing: Value,
) -> Tool {
    routing["action"] = json!({"enum":actions});
    routing["input"] = json!({"type":"object","description":"Action-specific body fields from the owner API; they may also be supplied at top level."});
    tool(name, description, routing, &["action"], true)
}

static TOOLS: LazyLock<Vec<Tool>> = LazyLock::new(|| {
    let string = json!({"type":"string","minLength":1});
    let optional = json!({"type":["string","null"]});
    let paging = json!({"type":"integer","minimum":1,"maximum":100,"default":20});
    let wait = json!({"type":"integer","minimum":0,"maximum":30_000,"default":0});
    let mut project_fields = Map::new();
    for key in ["roots", "remote_roots"] {
        project_fields.insert(key.into(), json!({"type":["array","null"],"maxItems":64,
        "items":if key=="roots" {string.clone()} else {json!({"type":"object","properties":{"device_id":string,"working_directory":string},"required":["device_id","working_directory"],"additionalProperties":false})}}));
    }
    for key in ["name", "default_environment", "environment_profile_id"] {
        project_fields.insert(key.into(), optional.clone());
    }
    let mut daemon = tool(
        "inspect_usage_and_daemon",
        "Read usage or daemon status; shutdown requires the current expected_instance_id.",
        json!({"action":{"enum":["all","usage","recent_usage","status","shutdown"]},"expected_instance_id":string,"planned_restart":{"type":"boolean"}}),
        &[],
        true,
    );
    daemon.schema["if"] =
        json!({"required":["action"],"properties":{"action":{"const":"shutdown"}}});
    daemon.schema["then"] = json!({"required":["expected_instance_id"]});
    daemon.validator =
        jsonschema::validator_for(&daemon.schema).expect("management MCP daemon schema");
    vec![
        tool(
            "list_projects",
            "List accepted Projects. Cursor is scoped to this configuration and query.",
            json!({"query":{"type":["string","null"],"maxLength":512},"cursor":optional,"limit":paging}),
            &[],
            false,
        ),
        tool(
            "get_project",
            "Read one accepted Project.",
            json!({"project_id":string}),
            &["project_id"],
            false,
        ),
        tool(
            "create_project",
            "Create a Project from local or registered device roots and wait until accepted.",
            Value::Object(project_fields),
            &[],
            false,
        ),
        action(
            "manage_project",
            "Change Project configuration or its outbound MCP trust.",
            &["update", "delete", "resolve_cwd", "trust_mcp", "revoke_mcp"],
            json!({"project_id":string,"server_id":string,"expected_sha256":string,"cwd":string}),
        ),
        tool(
            "list_threads",
            "Search visible root Threads and Coordinator workers.",
            json!({"query":optional,"cursor":optional,"limit":paging,"project_id":optional,"projectless":{"type":"boolean","default":false},"coordinator_thread_id":optional,"active_only":{"type":"boolean"},"include_archived":{"type":"boolean","default":false}}),
            &[],
            false,
        ),
        tool(
            "get_thread",
            "Read a Thread, configuration and one saved transcript page.",
            json!({"thread_id":string,"history_cursor":optional,"history_limit":{"type":"integer","minimum":1,"maximum":100,"default":50}}),
            &["thread_id"],
            false,
        ),
        tool(
            "create_thread",
            "Create a Thread; optionally start its first Run. A model selection applies only to that Run.",
            json!({"prompt":optional,"task":optional,"title":optional,"agent_id":optional,"project_id":{"type":["string","null"],"minLength":1,"maxLength":128},"model_id":optional,"coordinator":{"type":"boolean"}}),
            &[],
            false,
        ),
        action(
            "manage_thread",
            "Edit, fork, rewind, compact, mark read or delete a Thread.",
            &[
                "update_metadata",
                "update_config",
                "set_coordination",
                "clear_context",
                "compact",
                "fork",
                "rewind",
                "mark_read",
                "delete",
            ],
            json!({"thread_id":string}),
        ),
        action(
            "manage_thread_links",
            "Manage owner links associated with a Thread.",
            &["list", "add", "remove"],
            json!({"thread_id":string}),
        ),
        tool(
            "send_thread_message",
            "Start a Run, steer an active eligible Run, or deliver via retained mailbox.",
            json!({"thread_id":string,"message":{"type":"string","minLength":1,"maxLength":16384},"delivery":{"enum":["auto","run_only","steer_only","mailbox"],"default":"auto"},"wait_ms":wait}),
            &["thread_id", "message"],
            false,
        ),
        tool(
            "wait_run",
            "Wait for an exact Run settlement or human-input boundary without polling. Zero checks the current snapshot.",
            json!({"run_id":string,"timeout_ms":wait}),
            &["run_id"],
            false,
        ),
        action(
            "manage_run",
            "Inspect, cancel or retry an exact Run.",
            &["inspect", "cancel", "retry"],
            json!({"run_id":string}),
        ),
        action(
            "respond_to_run",
            "Respond to an exact pending approval, question or outbound MCP interaction.",
            &["approval", "question", "mcp_interaction"],
            json!({"run_id":string,"thread_id":string,"execution_id":string,"interaction_id":string}),
        ),
        tool(
            "create_worker",
            "Create a worker of a Coordinator, optionally with a prompt.",
            json!({"thread_id":string,"input":{"type":"object"}}),
            &["thread_id"],
            true,
        ),
        action(
            "manage_mailbox",
            "Inspect, send or drain a Thread mailbox. list_pending is read-only; pass next_cursor from a page as cursor to continue.",
            &["list_pending", "send", "drain"],
            json!({"thread_id":string,"message":string,"cursor":{"type":"string","maxLength":256},
                "limit":{"type":"integer","minimum":1,"maximum":crate::thread_bus::INSPECT_LIMIT,"default":20}}),
        ),
        tool(
            "post_to_inbox",
            "Publish an owner Inbox item without starting a Run.",
            json!({"thread_id":string,"kind":{"enum":["result","needs_human","milestone"]},"title":{"type":"string","minLength":1,"maxLength":120},"message":{"type":"string","minLength":1,"maxLength":4096}}),
            &["thread_id", "kind", "title", "message"],
            false,
        ),
        action(
            "manage_inbox",
            "List and update retained Inbox items.",
            &[
                "list",
                "mark_read",
                "mark_all_read",
                "mark_done",
                "mark_all_done",
                "reopen",
            ],
            json!({"item_id":string}),
        ),
        action(
            "manage_memory",
            "List, read, edit, delete and search file memory. Use global, bot or project:<id> for scope.",
            &[
                "list_mounts",
                "list_files",
                "read",
                "write",
                "delete",
                "grep",
            ],
            json!({"scope":string,"path":string,"query":string}),
        ),
        tool(
            "get_thread_work",
            "Read a Thread's outstanding work and retained execution state.",
            json!({"thread_id":string}),
            &["thread_id"],
            false,
        ),
        tool(
            "list_schedules",
            "Page through schedule summaries, enabled first. Read a full definition with manage_schedule get.",
            json!({"limit":{"type":"integer","minimum":1,"maximum":50,"default":20},
                "cursor":{"type":"string","description":"The next_cursor from the previous schedule page."}}),
            &[],
            false,
        ),
        action(
            "manage_schedule",
            "Manage schedule rules, execution and retained occurrences.",
            &[
                "get",
                "preview",
                "create",
                "update",
                "delete",
                "run_now",
                "occurrences",
                "get_occurrence",
                "mark_read",
            ],
            json!({"schedule_id":string,"occurrence_id":string,
                "limit":{"type":"integer","minimum":1,"maximum":100,"default":20,"description":"Occurrence page size."},
                "cursor":{"type":"string","description":"The next_cursor from the previous occurrence page."}}),
        ),
        action(
            "manage_bot",
            "Inspect and manage the personal assistant and its notes.",
            &[
                "status",
                "messages",
                "send",
                "pause",
                "resume",
                "trigger_heartbeat",
                "list_notes",
                "get_note",
                "write_note",
                "clear_note",
            ],
            json!({"thread_id":string}),
        ),
        action(
            "manage_shares",
            "Manage Guest grant metadata. Share keys are issued only by the owner REST surface.",
            &["list", "create", "update", "revoke"],
            json!({"share_id":string}),
        ),
        action(
            "inspect_runtime",
            "Read safe runtime diagnostics and configuration selectors.",
            &[
                "all",
                "selectors",
                "config",
                "environments",
                "browsers",
                "mcp",
                "acp",
            ],
            json!({"project_id":optional}),
        ),
        action(
            "manage_environment",
            "Probe or control existing runtime connections and browser handoff.",
            &[
                "mcp_probe",
                "acp_probe",
                "envd_check",
                "envd_start",
                "envd_stop",
                "browser_handback",
                "browser_takeover",
            ],
            json!({"server_id":string,"agent_id":string,"browser_id":string,"note":{"type":"string","maxLength":4096}}),
        ),
        daemon,
    ]
});

pub(super) fn validate(name: &str, args: &Value) -> Result<(), RpcError> {
    let tool = TOOLS
        .iter()
        .find(|tool| tool.name == name)
        .ok_or_else(|| RpcError::invalid("Unknown tool"))?;
    if tool.validator.is_valid(args) {
        Ok(())
    } else {
        Err(RpcError::invalid(
            "Arguments do not match the tool input schema",
        ))
    }
}

pub(super) fn descriptions() -> Vec<Value> {
    TOOLS
        .iter()
        .map(|t| json!({"name":t.name,"description":t.description,"inputSchema":t.schema}))
        .collect()
}

pub(super) async fn call(mcp: &Mcp, name: &str, args: &Value) -> (Value, Option<String>) {
    match name {
        "list_projects" | "get_project" | "create_project" | "manage_project" => {
            projects::call(mcp, name, args).await
        }
        "list_threads"
        | "get_thread"
        | "create_thread"
        | "send_thread_message"
        | "post_to_inbox"
        | "manage_mailbox" => threads::call(mcp, name, args).await,
        _ => (
            operations(mcp, name, args).await.unwrap_or_else(api_error),
            None,
        ),
    }
}

fn input(args: &Value, remove: &[&str]) -> Value {
    args.get("input").cloned().unwrap_or_else(|| {
        Value::Object(
            args.as_object()
                .into_iter()
                .flatten()
                .filter(|(key, _)| *key != "action" && !remove.contains(&key.as_str()))
                .map(|(key, val)| (key.clone(), val.clone()))
                .collect(),
        )
    })
}

fn argument<'a>(args: &'a Value, key: &str) -> Option<&'a Value> {
    args.get(key).or_else(|| args.get("input")?.get(key))
}

fn query<'a>(args: &'a Value, fields: &[&'static str]) -> Vec<(&'static str, &'a Value)> {
    fields
        .iter()
        .filter_map(|&key| argument(args, key).map(|value| (key, value)))
        .collect()
}

// Static dispatch: REST remains the owner of request validation, fencing and
// side effects. Paths are composed only from known verbs and validated IDs.
#[expect(
    clippy::too_many_lines,
    reason = "auditable route allowlist for the management tool catalog"
)]
async fn operations(mcp: &Mcp, name: &str, a: &Value) -> Result<Value, Code> {
    use Method as M;
    let action = a["action"].as_str().unwrap_or_default();
    let thread = || segment(a, "thread_id");
    let schedule = || segment(a, "schedule_id");
    let body = |remove: &[&str]| Some(input(a, remove));
    let none = Vec::new;
    let (verb, path, options, data) = match (name, action) {
        ("wait_run", _) => {
            let run = segment(a, "run_id")?;
            let (run, timed_out) =
                crate::automation_wait::wait(&mcp.app, &run, a["timeout_ms"].as_u64().unwrap_or(0))
                    .await
                    .map_err(|e| crate::http::ApiError::from(e).0)?;
            return Ok(json!({"ok":true,"run":run,"timed_out":timed_out}));
        }
        ("get_thread_work", _) => (M::GET, format!("/threads/{}/work", thread()?), none(), None),
        ("create_worker", _) => (
            M::POST,
            format!("/threads/{}/workers", thread()?),
            none(),
            body(&["thread_id"]),
        ),
        ("manage_thread", v) => {
            let (verb, suffix, has_body) = match v {
                "update_metadata" => (M::PATCH, "/metadata", true),
                "update_config" => (M::PATCH, "/config", true),
                "set_coordination" => (M::PATCH, "", true),
                "clear_context" => (M::POST, "/clear-context", true),
                "compact" => (M::POST, "/compact", true),
                "fork" => (M::POST, "/fork", true),
                "rewind" => (M::POST, "/edit-message", true),
                "mark_read" => (M::POST, "/read", true),
                "delete" => (M::DELETE, "", false),
                _ => return Err(Code::BAD_REQUEST),
            };
            (
                verb,
                format!("/threads/{}{suffix}", thread()?),
                if v == "delete" {
                    query(
                        a,
                        &[
                            "expected_metadata_version",
                            "stop_active",
                            "cascade_workers",
                            "workspace_session",
                        ],
                    )
                } else {
                    query(a, &["metadata_version", "expected_version"])
                },
                has_body.then(|| input(a, &["thread_id"])),
            )
        }
        ("manage_thread_links", v) => (
            match v {
                "list" => M::GET,
                "add" => M::POST,
                "remove" => M::DELETE,
                _ => return Err(Code::BAD_REQUEST),
            },
            format!("/threads/{}/links", thread()?),
            query(a, &["target", "pin", "kind"]),
            (v != "list").then(|| input(a, &["thread_id"])),
        ),
        ("manage_run", v) => {
            let id = segment(a, "run_id")?;
            let run = crate::automation_wait::inspect(&mcp.app, &id)
                .await
                .map_err(|e| crate::http::ApiError::from(e).0)?;
            if v == "inspect" {
                return Ok(json!({"ok":true,"run":run}));
            }
            if !matches!(v, "cancel" | "retry") {
                return Err(Code::BAD_REQUEST);
            }
            (
                M::POST,
                format!("/threads/{}/runs/{id}/{v}", run.thread_id),
                none(),
                None,
            )
        }
        ("respond_to_run", v) => {
            let run_id = segment(a, "run_id")?;
            let run = crate::automation_wait::inspect(&mcp.app, &run_id)
                .await
                .map_err(|e| crate::http::ApiError::from(e).0)?;
            let thread = run.thread_id;
            if a.get("thread_id").is_some() && segment(a, "thread_id")? != thread {
                return Err(Code::BAD_REQUEST);
            }
            let path = match v {
                "approval" => format!("/threads/{thread}/runs/{run_id}/approvals"),
                "question" => format!(
                    "/threads/{thread}/executions/{}/respond",
                    segment(a, "execution_id")?
                ),
                "mcp_interaction" => format!(
                    "/threads/{thread}/interactions/{}/respond",
                    segment(a, "interaction_id")?
                ),
                _ => return Err(Code::BAD_REQUEST),
            };
            threads::require_response_target(mcp, &run_id, v, a).await?;
            (
                M::POST,
                path,
                none(),
                body(&["run_id", "thread_id", "execution_id", "interaction_id"]),
            )
        }
        ("manage_inbox", v) => {
            let (verb, path) = match v {
                "list" => (M::GET, "/inbox".into()),
                "mark_all_read" => (M::POST, "/inbox/read-all".into()),
                "mark_all_done" => (M::POST, "/inbox/done-all".into()),
                "mark_read" | "mark_done" | "reopen" => (
                    M::POST,
                    format!(
                        "/inbox/{}/{}",
                        segment(a, "item_id")?,
                        v.strip_prefix("mark_").unwrap_or(v)
                    ),
                ),
                _ => return Err(Code::BAD_REQUEST),
            };
            (
                verb,
                path,
                query(a, &["state", "section", "before", "limit"]),
                matches!(v, "mark_all_read" | "mark_all_done").then(|| input(a, &[])),
            )
        }
        ("manage_memory", "list_mounts") => (M::GET, "/memory/scopes".into(), none(), None),
        ("manage_memory", v) => {
            let scope = memory_scope(a)?;
            let path = format!("/memory/{scope}/files");
            match v {
                "list_files" => (M::GET, path, none(), None),
                "read" => {
                    if argument(a, "path")
                        .and_then(Value::as_str)
                        .is_none_or(|path| path.trim().is_empty())
                    {
                        return Err(Code::BAD_REQUEST);
                    }
                    (M::GET, path, query(a, &["path"]), None)
                }
                "write" => (M::PUT, path, none(), body(&["scope"])),
                "delete" | "grep" => {
                    return crate::memory::automation(&mcp.app, &scope, v, &input(a, &["scope"]))
                        .await
                        .map(success)
                        .map_err(|e| e.0);
                }
                _ => return Err(Code::BAD_REQUEST),
            }
        }
        ("list_schedules", _) => (
            M::GET,
            "/schedules".into(),
            query(a, &["cursor", "limit"]),
            None,
        ),
        ("manage_schedule", v) => {
            let (verb, path, has_body) = match v {
                "preview" => (M::POST, "/schedules/preview".into(), true),
                "create" => (M::POST, "/schedules".into(), true),
                "get" => (M::GET, format!("/schedules/{}", schedule()?), false),
                "update" => (M::PUT, format!("/schedules/{}", schedule()?), true),
                "delete" => (M::DELETE, format!("/schedules/{}", schedule()?), false),
                "run_now" => (M::POST, format!("/schedules/{}/run", schedule()?), false),
                "occurrences" => (
                    M::GET,
                    format!("/schedules/{}/occurrences", schedule()?),
                    false,
                ),
                "get_occurrence" | "mark_read" => (
                    if v == "mark_read" { M::POST } else { M::GET },
                    format!(
                        "/schedules/{}/occurrences/{}{}",
                        schedule()?,
                        segment(a, "occurrence_id")?,
                        if v == "mark_read" { "/read" } else { "" }
                    ),
                    false,
                ),
                _ => return Err(Code::BAD_REQUEST),
            };
            (
                verb,
                path,
                query(a, &["before", "cursor", "limit", "version"]),
                has_body.then(|| input(a, &["schedule_id", "occurrence_id"])),
            )
        }
        ("manage_bot", v) => {
            let (verb, path) = match v {
                "status" => (M::GET, "/bot".into()),
                "messages" => (M::GET, "/bot/messages".into()),
                "send" => (M::POST, "/bot/messages".into()),
                "pause" => (M::POST, "/bot/pause".into()),
                "resume" => (M::POST, "/bot/resume".into()),
                "trigger_heartbeat" => (M::POST, "/bot/heartbeat".into()),
                "list_notes" => (M::GET, "/bot/notes".into()),
                "get_note" | "write_note" | "clear_note" => (
                    match v {
                        "write_note" => M::PUT,
                        "clear_note" => M::DELETE,
                        _ => M::GET,
                    },
                    format!("/bot/notes/{}", thread()?),
                ),
                _ => return Err(Code::BAD_REQUEST),
            };
            (
                verb,
                path,
                query(a, &["before", "limit"]),
                matches!(v, "send" | "write_note").then(|| input(a, &["thread_id"])),
            )
        }
        ("manage_shares", v) => {
            let (verb, path) = match v {
                "list" => (M::GET, "/shares".into()),
                "create" => (M::POST, "/shares".into()),
                "update" => (M::PATCH, format!("/shares/{}", segment(a, "share_id")?)),
                "revoke" => (M::DELETE, format!("/shares/{}", segment(a, "share_id")?)),
                _ => return Err(Code::BAD_REQUEST),
            };
            (
                verb,
                path,
                query(a, &["scope", "target_id"]),
                matches!(v, "create" | "update").then(|| input(a, &["share_id"])),
            )
        }
        ("inspect_runtime", "browsers") => {
            return Ok(success(json!(crate::browser::inventory(&mcp.app))));
        }
        ("inspect_runtime", "all") => {
            let mut all = Map::new();
            all.insert(
                "browsers".into(),
                json!(crate::browser::inventory(&mcp.app)),
            );
            for (key, path) in [
                ("selectors", "/selectors"),
                ("config", "/config/status"),
                ("environments", "/envd"),
                ("mcp", "/mcp"),
                ("acp", "/acp/presets"),
            ] {
                all.insert(
                    key.into(),
                    mcp.rest(M::GET, path, &query(a, &["project_id"]), None)
                        .await?,
                );
            }
            return Ok(success(Value::Object(all)));
        }
        ("inspect_runtime", v) => (
            M::GET,
            match v {
                "selectors" => "/selectors",
                "config" => "/config/status",
                "environments" => "/envd",
                "mcp" => "/mcp",
                "acp" => "/acp/presets",
                _ => return Err(Code::BAD_REQUEST),
            }
            .into(),
            query(a, &["project_id"]),
            None,
        ),
        ("manage_environment", v) => {
            let (path, body) = match v {
                "mcp_probe" => {
                    return mcp
                        .rest(
                            M::POST,
                            &format!("/mcp/{}/probe", segment(a, "server_id")?),
                            &query(a, &["project_id"]),
                            None,
                        )
                        .await
                        .map(success);
                }
                "acp_probe" => (
                    format!("/agents/{}/acp/probe", segment(a, "agent_id")?),
                    None,
                ),
                "envd_check" => ("/envd/check".into(), None),
                "envd_start" => ("/envd/start".into(), None),
                "envd_stop" => ("/envd/stop".into(), None),
                "browser_handback" | "browser_takeover" => (
                    format!(
                        "/browsers/{}/{}",
                        segment(a, "browser_id")?,
                        v.trim_start_matches("browser_")
                    ),
                    (v == "browser_handback").then(|| json!({"note": a.get("note")})),
                ),
                _ => return Err(Code::BAD_REQUEST),
            };
            (M::POST, path, none(), body)
        }
        ("inspect_usage_and_daemon", "" | "all") => {
            let status = mcp.rest(M::GET, "/status", &[], None).await?;
            let usage = mcp
                .rest(
                    M::GET,
                    "/usage",
                    &query(
                        a,
                        &["project_id", "thread_id", "limit", "before", "from", "to"],
                    ),
                    None,
                )
                .await?;
            return Ok(json!({"ok":true,"status":status,"usage":usage}));
        }
        ("inspect_usage_and_daemon", v) => (
            if v == "shutdown" { M::POST } else { M::GET },
            match v {
                "status" => "/status",
                "usage" => "/usage",
                "recent_usage" => "/usage/recent",
                "shutdown" => "/daemon/shutdown",
                _ => return Err(Code::BAD_REQUEST),
            }
            .into(),
            query(
                a,
                &["project_id", "thread_id", "limit", "before", "from", "to"],
            ),
            (v == "shutdown").then(|| input(a, &[])),
        ),
        _ => return Err(Code::BAD_REQUEST),
    };
    let mut out = mcp.rest(verb, &path, &options, data).await?;
    if name == "manage_shares" && action == "create" {
        // The newly issued bearer belongs on the REST exchange only.
        if let Some(fields) = out.as_object_mut() {
            fields.remove("key");
            fields.remove("share_key");
        }
    }
    Ok(success(out))
}

fn memory_scope(args: &Value) -> Result<String, Code> {
    match args["scope"].as_str() {
        Some(s @ ("global" | "bot")) => Ok(s.into()),
        Some(s) => segment(
            &json!({"id":s.strip_prefix("project:").ok_or(Code::BAD_REQUEST)?}),
            "id",
        )
        .map(|id| format!("project:{id}")),
        _ => Err(Code::BAD_REQUEST),
    }
}

pub(super) fn resources(templates: bool) -> Vec<Value> {
    let values = [
        ("owlagent://status", "Instance status", false),
        ("owlagent://projects", "Accepted Projects", false),
        ("owlagent://inbox/open", "Open Inbox", false),
        ("owlagent://schedules", "Schedules", false),
        (
            "owlagent://threads/{thread_id}",
            "Thread and transcript",
            true,
        ),
        ("owlagent://memory/{scope}/{+path}", "File memory", true),
    ];
    values.into_iter().filter(|x| x.2==templates).map(|(uri,name,_)| json!({(if templates {"uriTemplate"} else {"uri"}):uri,"name":name,"mimeType":"application/json"})).collect()
}

pub(super) async fn resource(mcp: &Mcp, uri: &str) -> RpcResult {
    match uri {
        "owlagent://projects" => {
            return Ok(projects::call(mcp, "list_projects", &json!({"limit":100}))
                .await
                .0);
        }
        "owlagent://status" | "owlagent://inbox/open" | "owlagent://schedules" => {
            let path = match uri {
                "owlagent://status" => "/status",
                "owlagent://schedules" => "/schedules",
                _ => "/inbox",
            };
            let open = json!("open");
            let open_query = [("state", &open)];
            return mcp
                .rest(
                    Method::GET,
                    path,
                    if path == "/inbox" { &open_query } else { &[] },
                    None,
                )
                .await
                .map_err(|_| RpcError::invalid("Resource not available"));
        }
        _ => (),
    }
    if let Some(id) = uri.strip_prefix("owlagent://threads/") {
        let args = json!({"thread_id":id});
        segment(&args, "thread_id")
            .map_err(|_| RpcError::invalid("Invalid Thread resource URI"))?;
        let (item, _) = threads::call(mcp, "get_thread", &args).await;
        if item["ok"] == true {
            return Ok(item);
        }
    } else if let Some(rest) = uri.strip_prefix("owlagent://memory/")
        && let Some((scope, path)) = rest.split_once('/')
    {
        let args = json!({"action":"read","scope":scope,"path":path});
        return operations(mcp, "manage_memory", &args)
            .await
            .map_err(|_| RpcError::invalid("Memory resource not available"));
    }
    Err(RpcError::invalid("Unknown resource"))
}

#[test]
fn complete_catalog_has_unique_valid_descriptors() {
    let tools = descriptions();
    assert_eq!(tools.len(), 26);
    assert_eq!(
        tools
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        26
    );
    assert_eq!(resources(false).len() + resources(true).len(), 6);
    assert!(validate("create_thread", &json!({})).is_ok());
    assert!(validate("wait_run", &json!({"run_id":"a","timeout_ms":30001})).is_err());
}
