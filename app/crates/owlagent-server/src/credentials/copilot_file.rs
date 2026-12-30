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
    fs::{self, File},
    io::Read as _,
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
    let selection = record
        .selection
        .as_ref()
        .filter(|s| s.source == CopilotSource::CopilotCliFile)
        .context("Copilot CLI is not selected")?;
    let config = config_path().context("Copilot CLI home is unavailable")?;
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
    revision: String,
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

fn bounded_file(path: &Path) -> Result<Vec<u8>> {
    anyhow::ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "expected a regular Copilot CLI file"
    );
    let mut bytes = Vec::new();
    File::open(path)?
        .take(u64::try_from(MAX_FILE)? + 1)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() <= MAX_FILE, "Copilot CLI file exceeds limit");
    Ok(bytes)
}

fn load_file(config: &Path) -> Result<CliFile> {
    let read = || -> Result<_> {
        let settings = parse_jsonc(&bounded_file(&config.with_file_name("settings.json"))?)?;
        anyhow::ensure!(
            settings["storeTokenPlaintext"] == true,
            "plaintext Copilot CLI storage is not explicitly enabled"
        );
        let bytes = bounded_file(config)?;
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
        let revision = crate::checkpoint::hash(&bytes);
        Ok(CliFile {
            key,
            login: login.to_owned(),
            token: token.to_owned(),
            account_id,
            data,
            revision,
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
            file_revision: Some(file.revision),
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
        let mut file = load_file(&path)?;
        require(
            file.account_id == request.account_id
                && file.revision == request.expected_file_revision,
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
        require(
            crate::checkpoint::hash(&bounded_file(&path)?) == file.revision,
            Code::CONFLICT,
        )?;
        crate::files::publish(&path, &bytes)?;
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
