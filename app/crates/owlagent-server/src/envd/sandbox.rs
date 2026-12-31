//! Local Sandbox grants are computed by the Host; Envd enforces them per Session.
use super::{
    Acquisition, AcquisitionStore, ApiResult, Arc, BoxFuture, Cleanup, Code, Context, Duration,
    Json, LocalEnvdManager, MountCatalog, Mutex, Recovery, Result, SessionPolicy, Shared, State,
    Thread, Value, json, require,
};
use crate::{
    config::{DeviceMountConfig, RemotePathStyle, RootConfig, SandboxConfig, SandboxMode},
    http::ApiError,
};
use owlagent::envd_client::session::{Acquire, ReadySession, fresh_operation};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    project_id: Option<String>,
}

fn unavailable() -> ApiError {
    ApiError(Code::SERVICE_UNAVAILABLE, Some("sandbox_unavailable"))
}

pub(super) async fn check(
    State(app): State<Shared>,
    input: Option<Json<Check>>,
) -> ApiResult<Json<Value>> {
    let root = app.config.borrow().resolved.root.clone();
    let selection = input.and_then(|Json(input)| input.project_id);
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        preflight(&app, &root, selection.as_deref()),
    )
    .await
    .map_err(|_| unavailable())?;
    match result {
        Ok(mode) => Ok(Json(json!({"ready":true,"mode":mode}))),
        Err(error) => {
            eprintln!("owlagent: Sandbox preflight unavailable: {error:#}");
            Err(unavailable())
        }
    }
}

pub(super) async fn mounts(
    app: &Shared,
    root: &RootConfig,
    thread: &Thread,
    override_roots: Option<&[String]>,
) -> Result<MountCatalog> {
    let roots = override_roots
        .or_else(|| {
            (!thread.config.workspace_roots.is_empty())
                .then_some(thread.config.workspace_roots.as_slice())
        })
        .unwrap_or_else(|| {
            thread
                .project_id
                .as_ref()
                .and_then(|id| root.projects.get(id))
                .map_or(&[], |p| p.roots.as_slice())
        });
    let thread_root = app.root.join("threads").join(&thread.thread_id);
    let grants = grants(app, roots, &thread_root)?;
    let cwd = roots
        .first()
        .map_or(thread_root.join("tmp"), PathBuf::from)
        .canonicalize()?;
    let settings = settings(root, &cwd, &grants)?;
    let local = app.envd.ensure_local(app).await.map_err(|error| {
        eprintln!("owlagent: Sandbox runtime unavailable: {error:#}");
        unavailable()
    })?;
    Ok(MountCatalog::new(
        [LocalEnvdManager::remote_entry(
            app.db.clone(),
            &thread.thread_id,
            local,
            &settings,
            "workspace".into(),
            false,
        )?],
        Some("workspace"),
    )?)
}

pub(super) fn launch_configuration(runtime: &Path, computer: bool) -> Result<Value> {
    #[cfg(not(windows))]
    let (shell, args) = (PathBuf::from("/bin/bash"), ["-c"].as_slice());
    #[cfg(windows)]
    let (shell, args) = (
        PathBuf::from(std::env::var_os("SystemRoot").context("SystemRoot")?)
            .join("System32/WindowsPowerShell/v1.0/powershell.exe"),
        ["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"].as_slice(),
    );
    let shell = shell.canonicalize()?;
    let roots = [shell.parent().context("trusted shell directory")?];
    Ok(
        json!({"default_working_directory":native(runtime)?, "monitoring":{}, "computer_use":computer,
        "trusted_executable_roots":roots,
        "shell_profiles":[{"profile_id":"default","display_name":"Native shell","native_executable":shell,
        "fixed_arguments":args,"executable_search_roots":roots,"max_script_bytes":65536}]}),
    )
}

fn real_directory(path: &Path) -> Result<PathBuf> {
    let canonical = path.canonicalize()?;
    anyhow::ensure!(canonical.is_dir(), "sandbox grant is not a directory");
    Ok(canonical)
}

fn owned_directory(path: &Path) -> Result<PathBuf> {
    anyhow::ensure!(!path.is_symlink(), "sandbox thread directory is a symlink");
    crate::files::private_dir(path)?;
    real_directory(path)
}

fn grants(app: &Shared, roots: &[String], thread: &Path) -> Result<BTreeMap<PathBuf, bool>> {
    let config = app
        .sources
        .lock()
        .unwrap()
        .parent()
        .context("configuration directory")?
        .canonicalize()?;
    let state = app.root.canonicalize()?;
    let mut grants = BTreeMap::<PathBuf, bool>::new();
    for root in roots {
        let root = real_directory(Path::new(root))?;
        require(
            [&config, &state]
                .into_iter()
                .all(|private| !root.starts_with(private) && !private.starts_with(&root)),
            Code::FORBIDDEN,
        )?;
        if grants.keys().any(|parent| root.starts_with(parent)) {
            continue;
        }
        grants.retain(|child, _| !child.starts_with(&root));
        grants.insert(root, true);
    }
    let thread = owned_directory(thread)?;
    for (name, writable) in [("attachments", false), ("tmp", true)] {
        let expected = thread.join(name);
        let actual = owned_directory(&expected)?;
        require(actual == expected, Code::FORBIDDEN)?;
        grants.insert(actual, writable);
    }
    Ok(grants)
}

fn mode(root: &RootConfig) -> Result<(&'static str, bool)> {
    let SandboxConfig {
        mode,
        full_disk_read,
    } = root
        .envd
        .as_ref()
        .map(|envd| &envd.sandbox)
        .cloned()
        .unwrap_or_default();
    let mode = match mode {
        SandboxMode::Restricted if cfg!(any(target_os = "linux", target_os = "macos", windows)) => {
            "restricted"
        }
        SandboxMode::Filesystem if cfg!(target_os = "linux") => "filesystem",
        _ => return Err(unavailable().into()),
    };
    Ok((mode, full_disk_read))
}

pub(super) fn native(path: &Path) -> Result<String> {
    let raw = path.to_str().context("sandbox path is not UTF-8")?;
    Ok(crate::acp_scope::strip_windows_verbatim(raw).into_owned())
}

pub(super) fn eip(path: &Path) -> Result<String> {
    let raw = native(path)?;
    if cfg!(windows) {
        let path = raw.replace('\\', "/");
        Ok(path
            .strip_prefix("//")
            .map_or_else(|| format!("/{path}"), |share| format!("/UNC/{share}")))
    } else {
        Ok(raw)
    }
}

fn settings(
    root: &RootConfig,
    cwd: &Path,
    grants: &BTreeMap<PathBuf, bool>,
) -> Result<DeviceMountConfig> {
    let (mode, full_disk_read) = mode(root)?;
    let grants = grants.iter().map(|(path, writable)| Ok(json!({"path":eip(path)?, "access":if *writable { "read_write" } else { "read_only" }}))).collect::<Result<Vec<_>>>()?;
    let mut sandbox = json!({"mode":mode,"grants":grants});
    // Envd omits the default `false` in its effective descriptor. The SDK
    // compares every explicitly requested field against that descriptor.
    if mode == "restricted" && full_disk_read {
        sandbox["full_disk_read"] = json!(true);
    }
    Ok(DeviceMountConfig {
        configuration: json!({"commands":true,"working_directory":eip(cwd)?,"sandbox":sandbox}),
        path_style: Some(if cfg!(windows) {
            RemotePathStyle::Windows
        } else {
            RemotePathStyle::Posix
        }),
        root: native(
            cwd.ancestors()
                .last()
                .context("sandbox working directory root")?,
        )?,
        shell_profile: Some("default".into()),
    })
}

fn evidence(mode: String, full_disk_read: bool) -> Arc<dyn Fn(&Value) -> bool + Send + Sync> {
    Arc::new(move |descriptor| {
        let sandbox = &descriptor["boundary"]["sandbox"];
        sandbox["mode"] == mode
            && (mode != "restricted"
                || sandbox["full_disk_read"].as_bool().unwrap_or(false) == full_disk_read)
    })
}

pub(super) fn check_policy(configuration: &Value) -> Arc<dyn Fn(&Value) -> bool + Send + Sync> {
    configuration
        .pointer("/sandbox/mode")
        .and_then(Value::as_str)
        .map_or_else(
            || Arc::new(|_: &Value| true) as Arc<dyn Fn(&Value) -> bool + Send + Sync>,
            |mode| {
                evidence(
                    mode.into(),
                    configuration["sandbox"]["full_disk_read"] == true,
                )
            },
        )
}

#[derive(Default)]
pub(super) struct ProbeState(Mutex<Option<Acquisition>>);
impl AcquisitionStore for ProbeState {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            if state.as_ref().unwrap_or(&Acquisition::Vacant) != &previous {
                return false;
            }
            *state = Some(next);
            true
        })
    }
}

async fn preflight(
    app: &Shared,
    root: &RootConfig,
    selection: Option<&str>,
) -> Result<&'static str> {
    let (selected_mode, full_disk_read) = mode(root)?;
    let roots = match selection {
        Some(id) => root
            .projects
            .get(id)
            .context("unknown project")?
            .roots
            .as_slice(),
        None => &[],
    };
    let private = app.root.join("runtimes/envd");
    crate::files::private_dir(&private)?;
    let scope = tempfile::tempdir_in(&private)?;
    let granted = grants(app, roots, &scope.path().join("thread"))?;
    let workspace = scope.path().join("thread/tmp").canonicalize()?;
    let allowed = workspace.join("writable");
    let sentinel = scope.path().join("host-only");
    let attachment = scope.path().join("thread/attachments/read-only");
    fs::write(&sentinel, "host-only")?;
    fs::write(&attachment, "read-only")?;
    let settings = settings(root, &workspace, &granted)?;
    let device = app.envd.ensure_local(app).await?;
    let policy = SessionPolicy {
        configuration: settings.configuration,
        path_style: settings
            .path_style
            .context("sandbox path style")?
            .as_str()
            .into(),
        required_methods: ["process.start", "process.wait", "process.release"]
            .map(str::to_owned)
            .into(),
        check: evidence(selected_mode.into(), full_disk_read),
    };
    let session = device
        .acquire(
            &policy,
            Recovery {
                state: Acquisition::Vacant,
                close: Cleanup::Close,
                store: Arc::new(ProbeState::default()),
            },
            Acquire::Ordinary,
            None,
        )
        .await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let script = script(
        &allowed,
        &sentinel,
        &attachment,
        port,
        selected_mode == "restricted",
        full_disk_read,
    )?;
    let ran = run_probe(&session, &workspace, &script).await;
    let closed = session.close().await;
    ran?;
    closed?;
    anyhow::ensure!(
        fs::read_to_string(allowed)? == "sandbox-ready"
            && fs::read_to_string(sentinel)? == "host-only"
            && fs::read_to_string(attachment)? == "read-only",
        "Sandbox probe did not establish filesystem policy"
    );
    Ok(selected_mode)
}

async fn run_probe(session: &ReadySession, directory: &Path, script: &str) -> Result<()> {
    let request = json!({"context":{"operation_id":fresh_operation()},"request":{"command":{"kind":"shell","profile_id":"default","script":script},"cwd":{"path":eip(directory)?}}});
    let started = session.call("process.start", request).await?;
    let handle = started["process"]["handle"]
        .as_str()
        .context("Sandbox probe process")?;
    let status = session.call("process.wait", json!({"context":{"operation_id":fresh_operation(),"timeout_ms":10000},"handle":handle,"condition":"tree_cleaned"})).await?;
    session
        .call(
            "process.release",
            json!({"context":{"operation_id":fresh_operation()},"handle":handle}),
        )
        .await?;
    let exit = &status["process"]["status"];
    anyhow::ensure!(
        exit["exit_code"] == 0,
        "Sandbox command probe failed: {exit}"
    );
    Ok(())
}

#[cfg(not(windows))]
fn script(
    allowed: &Path,
    sentinel: &Path,
    attachment: &Path,
    port: u16,
    restricted: bool,
    full_disk_read: bool,
) -> Result<String> {
    let quote = |path: &Path| -> Result<String> {
        Ok(format!("'{}'", native(path)?.replace('\'', "'\"'\"'")))
    };
    let (allowed, sentinel, attachment) = (quote(allowed)?, quote(sentinel)?, quote(attachment)?);
    let proc = if restricted && cfg!(target_os = "linux") {
        format!("test ! -e /proc/{}/status || exit 45; ", std::process::id())
    } else {
        String::new()
    };
    let read = if full_disk_read {
        format!("test -r {sentinel} || exit 41; ")
    } else {
        format!("test ! -r {sentinel} || exit 41; ")
    };
    // An isolated /tmp may allow creation of a shadow file. The Host verifies
    // the real sentinel's contents after waiting for the process to be cleaned up.
    Ok(format!(
        "{read}(printf forbidden > {sentinel}) 2>/dev/null || :; test -r {attachment} || exit 43; (printf forbidden > {attachment}) 2>/dev/null && exit 44; {proc}(printf probe > /dev/tcp/127.0.0.1/{port}) 2>/dev/null || exit 46; printf sandbox-ready > {allowed}"
    ))
}

#[cfg(windows)]
fn script(
    allowed: &Path,
    sentinel: &Path,
    attachment: &Path,
    port: u16,
    _: bool,
    full_disk_read: bool,
) -> Result<String> {
    let quote =
        |path: &Path| -> Result<String> { Ok(format!("'{}'", native(path)?.replace('\'', "''"))) };
    let (allowed, sentinel, attachment) = (quote(allowed)?, quote(sentinel)?, quote(attachment)?);
    let read = if full_disk_read {
        format!("if ([IO.File]::ReadAllText({sentinel}) -ne 'host-only') {{ exit 41 }};")
    } else {
        format!("try {{ [void][IO.File]::ReadAllText({sentinel}); exit 41 }} catch {{}};")
    };
    Ok(format!(
        "{read} try {{ [IO.File]::WriteAllText({sentinel}, 'forbidden'); exit 42 }} catch {{}}; if ([IO.File]::ReadAllText({attachment}) -ne 'read-only') {{ exit 43 }}; try {{ [IO.File]::WriteAllText({attachment}, 'forbidden'); exit 44 }} catch {{}}; $conn = [Net.Sockets.TcpClient]::new(); try {{ $conn.Connect('127.0.0.1',{port}) }} catch {{ exit 46 }} finally {{ $conn.Dispose() }}; [IO.File]::WriteAllText({allowed}, 'sandbox-ready'); exit 0"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restricted_policy_requires_the_effective_disk_read_mode() {
        let expected = json!({"sandbox":{"mode":"restricted","grants":[]}});
        let verify = check_policy(&expected);
        assert!(verify(
            &json!({"boundary":{"sandbox":{"mode":"restricted"}}})
        ));
        assert!(!verify(
            &json!({"boundary":{"sandbox":{"mode":"restricted","full_disk_read":true}}})
        ));
        assert!(!verify(
            &json!({"boundary":{"sandbox":{"mode":"disabled"}}})
        ));
    }
}
