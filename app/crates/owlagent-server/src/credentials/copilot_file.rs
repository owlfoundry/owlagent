//! Explicit selection of a local Copilot CLI access grant. No refresh or token import.
use super::{AccountMeta, CredentialRegistry, OAuthClient, Subscription, copilot, store};
use crate::http::{ApiResult, Shared, fail, require};
use anyhow::{Context, Result};
use axum::{Json, extract::State, http::StatusCode as Code};
use owlagent::model::{
    ModelFuture,
    oauth::{AccessGrantSource, CredentialScope, CredentialSet, StoreError},
};
use owlagent_protocol::{
    AccountOrigin, CopilotAccountSource, CopilotSelection, CopilotSharedSignOut, CopilotSource,
    CopilotSources, SubscriptionKind,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read as _},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

const ISSUER: &str = "https://github.com";
const MAX_FILE: usize = 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
struct SelectionRecord {
    selection: Option<CopilotSelection>,
    revision: u64,
    timestamp: String,
}

pub(super) struct Binding {
    record: Option<SelectionRecord>,
    external: Option<External>,
}

struct External {
    meta: AccountMeta,
    access: Arc<Grant>,
    subscription: Subscription,
}

struct Grant {
    config: PathBuf,
    account_id: String,
    active: AtomicBool,
    token_revision: Mutex<(String, u64)>,
}

impl AccessGrantSource for Grant {
    fn load<'a>(
        &'a self,
        expected: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<CredentialSet, StoreError>> {
        Box::pin(async move {
            let config = self.config.clone();
            let file = tokio::task::spawn_blocking(move || load_file(&config))
                .await
                .map_err(|_| StoreError)?
                .map_err(|_| StoreError)?;
            if !self.active.load(Ordering::Acquire) || file.account_id != self.account_id {
                return Err(StoreError);
            }
            let token_digest = crate::checkpoint::hash(file.token.as_bytes());
            let mut state = self.token_revision.lock().unwrap();
            if state.0 != token_digest {
                state.0 = token_digest;
                state.1 = state.1.checked_add(1).ok_or(StoreError)?;
            }
            let grant = file.into_grant(state.1).map_err(|_| StoreError)?;
            (grant.scope() == expected)
                .then_some(grant)
                .ok_or(StoreError)
        })
    }
}

#[derive(Clone, Copy, Default)]
pub(super) enum BindingMode<T> {
    #[default]
    Legacy,
    Unbound,
    Selected(T),
}

impl Binding {
    pub fn open(root: &Path, client: &OAuthClient) -> Result<Self> {
        let path = record_path(root);
        let record = path
            .try_exists()?
            .then(|| store::read::<SelectionRecord>(&path))
            .transpose()?;
        let external = record
            .as_ref()
            .and_then(|record| bind_external(client, record).ok());
        Ok(Self { record, external })
    }

    pub fn mode(&self) -> BindingMode<&CopilotSelection> {
        match &self.record {
            Some(record) => record
                .selection
                .as_ref()
                .map_or(BindingMode::Unbound, BindingMode::Selected),
            None => BindingMode::Legacy,
        }
    }

    pub fn external(&self) -> Option<(AccountMeta, Subscription)> {
        self.external
            .as_ref()
            .map(|external| (external.meta.clone(), external.subscription.clone()))
    }

    fn save(
        &mut self,
        registry: &CredentialRegistry,
        selection: Option<CopilotSelection>,
    ) -> Result<Option<(String, u64)>> {
        let prior = match self.mode() {
            BindingMode::Selected(selected) if selected.source == CopilotSource::CopilotCliFile => {
                self.record
                    .as_ref()
                    .map(|record| (selected.account_id.clone(), record.revision))
            }
            BindingMode::Selected(selected) => registry
                .files
                .lock()
                .unwrap()
                .index
                .accounts
                .get(&selected.account_id)
                .map(|meta| (meta.account_id.clone(), meta.login_revision)),
            _ => None,
        };
        let record = SelectionRecord {
            selection,
            revision: self
                .record
                .as_ref()
                .map_or(0, |record| record.revision)
                .checked_add(1)
                .context("Copilot selection revisions exhausted")?,
            timestamp: crate::now()?,
        };
        let external = if record
            .selection
            .as_ref()
            .is_some_and(|q| q.source == CopilotSource::CopilotCliFile)
        {
            Some(bind_external(&registry.client, &record)?)
        } else {
            None
        };
        store::write(&record_path(&registry.root), &record)?;
        if let Some(old) = self.external.take() {
            old.access.active.store(false, Ordering::Release);
        }
        if let Some(current) = &external {
            registry.scheduler.reset(&current.meta);
        }
        self.record = Some(record);
        self.external = external;
        registry.scheduler.select_copilot(self.mode());
        registry.accounts_changed.send_replace(());
        Ok(prior)
    }
}

fn bind_external(client: &OAuthClient, record: &SelectionRecord) -> Result<External> {
    let config = config_path().context("Copilot CLI home is unavailable")?;
    bind_external_at(client, record, config)
}

fn bind_external_at(
    client: &OAuthClient,
    record: &SelectionRecord,
    config: PathBuf,
) -> Result<External> {
    let selection = record
        .selection
        .as_ref()
        .filter(|s| s.source == CopilotSource::CopilotCliFile)
        .context("Copilot CLI is not selected")?;
    let file = load_file(&config)?;
    require(file.account_id == selection.account_id, Code::CONFLICT)?;
    let token_digest = crate::checkpoint::hash(file.token.as_bytes());
    let meta = AccountMeta {
        account_id: file.account_id.clone(),
        subject: file.login.clone(),
        label: file.login.clone(),
        provider: SubscriptionKind::Copilot,
        source: AccountOrigin::ImportedCli,
        enabled: true,
        login_revision: record.revision,
        registered_at: record.timestamp.clone(),
        updated_at: record.timestamp.clone(),
    };
    let grant = file.into_grant(1)?;
    let access = Arc::new(Grant {
        config,
        account_id: meta.account_id.clone(),
        active: AtomicBool::new(true),
        token_revision: Mutex::new((token_digest, 1)),
    });
    let subscription =
        copilot::connect_access_only(client.clone(), grant.scope().clone(), access.clone())?;
    Ok(External {
        meta,
        access,
        subscription,
    })
}

fn record_path(root: &Path) -> PathBuf {
    root.join("copilot-selection.json")
}

fn config_path() -> Option<PathBuf> {
    let home = std::env::var_os("COPILOT_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::home_dir().map(|dir| dir.join(".copilot")))?;
    home.is_absolute().then(|| home.join("config.json"))
}

struct CliFile {
    data: Value,
    key: String,
    login: String,
    account_id: String,
    token: String,
    fingerprint: Fingerprint,
}

#[derive(PartialEq, Eq)]
struct Fingerprint {
    len: u64,
    modified: std::time::SystemTime,
    digest: String,
}

impl CliFile {
    fn into_grant(self, generation: u64) -> Result<CredentialSet> {
        Ok(copilot::CopilotCredentials {
            login: self.login,
            issuer: ISSUER.into(),
            client_id: "copilot_cli_file".into(),
            source: "copilot_cli_file".into(),
            access_token: self.token,
            refresh_token: None,
            access_expires_at: None,
            refresh_expires_at: None,
        }
        .into_set(generation)?)
    }
}

fn bounded_read(path: &Path) -> io::Result<(Vec<u8>, Fingerprint)> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let file = File::open(path)?;
    let before = file.metadata()?;
    let modified = before.modified()?;
    let mut bytes = Vec::new();
    (&file).take(MAX_FILE as u64 + 1).read_to_end(&mut bytes)?;
    let current = fs::symlink_metadata(path)?;
    if bytes.len() > MAX_FILE
        || !current.is_file()
        || current.len() != before.len()
        || current.len() != bytes.len() as u64
        || current.modified()? != modified
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let fingerprint = Fingerprint {
        len: current.len(),
        modified,
        digest: crate::checkpoint::hash(&bytes),
    };
    Ok((bytes, fingerprint))
}

fn still_current(path: &Path, expected: &Fingerprint) -> io::Result<()> {
    if bounded_read(path).is_ok_and(|(_, current)| current == *expected) {
        Ok(())
    } else {
        Err(io::ErrorKind::WouldBlock.into())
    }
}

fn load_file(config: &Path) -> Result<CliFile> {
    let read = || -> Result<_> {
        let settings = parse_jsonc(&bounded_read(&config.with_file_name("settings.json"))?.0)?;
        anyhow::ensure!(
            settings["storeTokenPlaintext"] == true,
            "plaintext Copilot CLI storage is not explicitly enabled"
        );
        let (bytes, fingerprint) = bounded_read(config)?;
        let data = parse_jsonc(&bytes)?;
        let user = data
            .get("lastLoggedInUser")
            .filter(|user| !user.is_null())
            .or_else(|| {
                data["loggedInUsers"]
                    .as_array()
                    .and_then(|users| users.first())
            })
            .context("missing Copilot CLI identity")?;
        let login = user["login"]
            .as_str()
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
            .context("invalid Copilot CLI login")?;
        let host = user["host"]
            .as_str()
            .filter(|host| *host == "github.com" || *host == ISSUER)
            .context("unsupported Copilot CLI host")?;
        let key = format!("{host}:{login}");
        let token = data["copilotTokens"]
            .get(&key)
            .or_else(|| {
                data["authTokens"]
                    .get(&key)
                    .and_then(|entry| entry.get("token"))
            })
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty() && s.len() <= 8192 && s.bytes().all(|b| b.is_ascii_graphic()))
            .context("missing Copilot CLI access grant")?;
        let account_id =
            crate::checkpoint::hash(format!("copilot_cli_file\0{ISSUER}\0{login}").as_bytes());
        Ok(CliFile {
            key,
            login: login.to_owned(),
            token: token.to_owned(),
            account_id,
            data,
            fingerprint,
        })
    };
    read().map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))
}

/// Strip comments and trailing commas outside JSON strings only.
fn parse_jsonc(bytes: &[u8]) -> Result<Value> {
    let bytes = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes);
    let mut clean = Vec::with_capacity(bytes.len());
    let (mut i, mut string, mut escaped) = (0, false, false);
    let mut comma = None;
    while i < bytes.len() {
        let byte = bytes[i];
        if string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                string = false;
            }
            clean.push(byte);
        } else if bytes[i..].starts_with(b"//") {
            i += bytes[i..]
                .iter()
                .position(|b| *b == b'\n')
                .unwrap_or(bytes.len() - i);
            clean.push(b' ');
            continue;
        } else if bytes[i..].starts_with(b"/*") {
            i += 4 + bytes[i + 2..]
                .windows(2)
                .position(|w| w == b"*/")
                .context("unterminated JSONC comment")?;
            clean.push(b' ');
            continue;
        } else {
            match byte {
                b',' => comma = Some(clean.len()),
                b'}' | b']' => {
                    if let Some(index) = comma.take() {
                        clean[index] = b' ';
                    }
                }
                b'"' => {
                    string = true;
                    comma = None;
                }
                b if !b.is_ascii_whitespace() => comma = None,
                _ => (),
            }
            clean.push(byte);
        }
        i += 1;
    }
    Ok(serde_json::from_slice(&clean)?)
}

fn sources(registry: &CredentialRegistry) -> CopilotSources {
    let files = registry.files.lock().unwrap();
    let mut accounts: Vec<_> = files
        .index
        .accounts
        .values()
        .filter(|meta| meta.provider == SubscriptionKind::Copilot)
        .map(|meta| CopilotAccountSource {
            source: CopilotSource::Native,
            account_id: meta.account_id.clone(),
            login: meta.subject.clone(),
            available: meta.enabled,
            file_revision: None,
        })
        .collect();
    drop(files);
    if let Some(file) = config_path().and_then(|path| load_file(&path).ok()) {
        accounts.push(CopilotAccountSource {
            source: CopilotSource::CopilotCliFile,
            account_id: file.account_id,
            login: file.login,
            available: true,
            file_revision: Some(file.fingerprint.digest),
        });
    }
    let binding = registry.copilot_binding.lock().unwrap();
    let selection = binding.mode();
    let selection = if let BindingMode::Selected(selection) = selection {
        Some(selection.clone())
    } else {
        None
    };
    CopilotSources {
        selection,
        accounts,
    }
}

pub(super) async fn list(State(app): State<Shared>) -> ApiResult<Json<CopilotSources>> {
    Ok(Json(
        tokio::task::spawn_blocking(move || sources(&app.credentials))
            .await
            .context("read Copilot sources")?,
    ))
}

pub(super) async fn select(
    State(app): State<Shared>,
    Json(selection): Json<CopilotSelection>,
) -> ApiResult<Code> {
    let state = app.clone();
    let prior = tokio::task::spawn_blocking(move || {
        let registry = &state.credentials;
        if selection.source == CopilotSource::Native {
            let files = registry.files.lock().unwrap();
            require(
                files
                    .index
                    .accounts
                    .get(&selection.account_id)
                    .is_some_and(|meta| meta.provider == SubscriptionKind::Copilot && meta.enabled),
                Code::NOT_FOUND,
            )?;
        }
        registry
            .copilot_binding
            .lock()
            .unwrap()
            .save(registry, Some(selection))
    })
    .await
    .context("select Copilot source")??;
    super::quotas::forget_binding(&app, prior).await?;
    Ok(Code::NO_CONTENT)
}

pub(super) async fn unbind(State(app): State<Shared>) -> ApiResult<Code> {
    let state = app.clone();
    let prior = tokio::task::spawn_blocking(move || {
        let registry = &state.credentials;
        registry
            .copilot_binding
            .lock()
            .unwrap()
            .save(registry, None)
    })
    .await
    .context("unbind Copilot locally")??;
    super::quotas::forget_binding(&app, prior).await?;
    Ok(Code::NO_CONTENT)
}

pub(super) async fn sign_out(
    State(app): State<Shared>,
    Json(request): Json<CopilotSharedSignOut>,
) -> ApiResult<Code> {
    require(request.confirm, Code::BAD_REQUEST)?;
    let state = app.clone();
    let prior = tokio::task::spawn_blocking(move || {
        let registry = &state.credentials;
        let mut binding = registry.copilot_binding.lock().unwrap();
        require(
            matches!(binding.mode(), BindingMode::Selected(selection)
                if selection.source == CopilotSource::CopilotCliFile && selection.account_id == request.account_id),
            Code::CONFLICT,
        )?;
        let path = config_path().ok_or_else(|| fail(Code::NOT_FOUND))?;
        // A sidecar lock serializes simultaneous sign-outs without keeping the
        // target open for replacement on Windows. External writers may ignore it.
        let lock = OpenOptions::new().write(true).create(true).truncate(false)
            .open(path.with_file_name(".owlagent-signout.lock"))?;
        lock.try_lock().map_err(|error| match error {
            fs::TryLockError::WouldBlock => fail(Code::CONFLICT),
            fs::TryLockError::Error(error) => error.into(),
        })?;
        let mut file = load_file(&path)?;
        require(
            file.account_id == request.account_id
                && file.fingerprint.digest == request.expected_file_revision,
            Code::CONFLICT,
        )?;
        if let Some(tokens) = file.data["copilotTokens"].as_object_mut() {
            tokens.remove(&file.key);
        }
        if let Some(entry) = file.data["authTokens"]
            .as_object_mut()
            .and_then(|tokens| tokens.get_mut(&file.key))
            .and_then(Value::as_object_mut)
        {
            entry.remove("token");
        }
        let bytes = serde_json::to_vec_pretty(&file.data)?;
        crate::files::publish_checked(&path, &bytes, || still_current(&path, &file.fingerprint))
            .map_err(|error| if error.kind() == io::ErrorKind::WouldBlock { fail(Code::CONFLICT) } else { error.into() })?;
        binding.save(registry, None)
    })
    .await
    .context("sign out of shared Copilot CLI file")??;
    super::quotas::forget_binding(&app, prior).await?;
    Ok(Code::NO_CONTENT)
}

#[test]
fn jsonc_preserves_comments_inside_strings() -> Result<()> {
    let value = parse_jsonc(br#"{/* true */ "url": "https://github.com", "escape": "\\\"/*keep*/", "list":[1,], // comment
    }"#)?;
    assert_eq!(value["url"], ISSUER);
    assert_eq!(value["list"][0], 1);
    assert!(value["escape"].as_str().unwrap().ends_with("/*keep*/"));
    Ok(())
}

#[test]
fn sign_out_compare_after_staging_preserves_an_external_edit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.json");
    fs::write(&path, b"{\"fixture\":1}")?;
    let (_, sampled) = bounded_read(&path)?;
    let (staged, ready) = std::sync::mpsc::channel();
    let (changed, edited) = std::sync::mpsc::channel();
    let external = b"{\"fixture\":2}";
    let writer = path.clone();
    let edit = std::thread::spawn(move || -> Result<()> {
        ready.recv()?;
        fs::write(writer, external)?;
        changed.send(())?;
        Ok(())
    });
    let error = crate::files::publish_checked(&path, b"{}", || {
        staged.send(()).unwrap();
        edited
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        still_current(&path, &sampled)
    })
    .unwrap_err();
    edit.join().unwrap()?;
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert_eq!(fs::read(path)?, external);
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    Ok(())
}

#[tokio::test]
async fn external_reauth_hides_cache_and_rejects_an_inflight_quota_writeback() -> Result<()> {
    use axum::{Router, routing::get};
    use serde_json::json;
    use tokio::{net::TcpListener, sync::Notify, time::timeout};
    let dir = tempfile::tempdir()?;
    let (server, app) = crate::tests::Server::inspected(dir.path()).await;
    let path = dir.path().join("config.json");
    fs::write(
        path.with_file_name("settings.json"),
        br#"{"storeTokenPlaintext":true}"#,
    )?;
    fs::write(&path, br#"{"lastLoggedInUser":{"login":"fixture","host":"github.com"},"copilotTokens":{"github.com:fixture":"test-access"}}"#)?;
    let id = load_file(&path)?.account_id;
    let record = SelectionRecord {
        selection: Some(CopilotSelection {
            source: CopilotSource::CopilotCliFile,
            account_id: id.clone(),
        }),
        revision: 1,
        timestamp: crate::now()?,
    };
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let listen = TcpListener::bind("127.0.0.1:0").await?;
    let client = OAuthClient::loopback(listen.local_addr()?)?;
    let provider = Router::new().route(
        "/copilot_internal/user",
        get({
            let (started, release) = (started.clone(), release.clone());
            async move || {
                started.notify_one();
                release.notified().await;
                Json(json!({"copilot_plan":"new-plan"}))
            }
        }),
    );
    let peer = tokio::spawn(async move { axum::serve(listen, provider).await.unwrap() });
    let external = bind_external_at(&client, &record, path)?;
    let meta = external.meta.clone();
    app.credentials.scheduler.reset(&meta);
    *app.credentials.copilot_binding.lock().unwrap() = Binding {
        record: Some(record),
        external: Some(external),
    };
    let key = format!("account:{id}");
    let cached = key.clone();
    let generation = meta.registered_at.clone();
    app.db.write(move |db| {
        db.execute("INSERT INTO quota_cache(source_key,login_revision,generation,checked_at,observed_at,snapshot_json,status)
            VALUES(?1,1,?3,?2,?2,'{\"plan\":\"old-plan\",\"buckets\":[]}','available')",
            rusqlite::params![cached, time::OffsetDateTime::now_utc().unix_timestamp()-60, generation])?;
        Ok(())
    }).await?;
    let refresh = tokio::spawn(super::quotas::force(State(app.clone())));
    let deadline = std::time::Duration::from_secs(10);
    timeout(deadline, started.notified()).await?;
    // The generation tracker has now seen a definitive authentication rejection.
    app.credentials.scheduler.reauthenticate(&meta);
    let Json(hidden) = super::quotas::list(State(app.clone())).await.unwrap();
    assert_eq!(
        hidden.items[0].status,
        owlagent_protocol::QuotaStatus::Unavailable
    );
    assert!(hidden.items[0].snapshot.is_none());
    release.notify_one();
    let Json(refreshed) = timeout(deadline, refresh).await??.unwrap();
    assert!(refreshed.items[0].snapshot.is_none());
    assert!(
        !app.db
            .read(move |db| Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM quota_cache WHERE source_key=?)",
                [key],
                |r| r.get::<_, bool>(0),
            )?))
            .await?
    );
    drop(app);
    server.stop().await;
    peer.abort();
    Ok(())
}
