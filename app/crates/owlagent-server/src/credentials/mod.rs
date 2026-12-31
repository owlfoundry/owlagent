//! Only SDK subscriptions cross this boundary. Each clone shares the SDK's
//! single rotation owner with all model adapters and account discovery calls.
mod copilot_file;
mod import;
pub(crate) mod login;
mod metadata;
mod pool;
pub(crate) mod store;
use crate::{
    checkpoint::hash,
    config::{
        ApiProviderConfig, AutoPromptCache, ModelPreset, OpenAiApiDialect, ProviderConfig,
        RootConfig, SecretRef, SubscriptionPoolConfig, ValueSource,
    },
    files,
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode as Code,
    routing::{get, patch, post, put},
};
use owlagent::{
    ModelBinding, ModelProfile, ThreadId,
    core::{PrivateNetworkAccess, ProviderOrigin},
    model::{
        ApiProvider, CacheTtl, ModelCapabilities, ModelRoute, ProbeOptions, PromptCacheConfig,
        Support,
        adapters::{
            AuthSource, AuthorizedTarget, EndpointPolicy, ScopedHeaders, TransportLimits,
            anthropic::{AnthropicMessages, MessagesOptions},
            google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
            openai::{
                ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses,
                PromptCacheKeyPolicy, ResponsesOptions,
            },
        },
        discover_models,
        oauth::{
            CredentialSet, OAuthClient, Subscription, chatgpt, codex, copilot,
            google_ai_plan as google, grok,
        },
        probe_connection,
    },
};
use owlagent_protocol::{
    Account as PublicAccount, AccountOrigin, AccountPatch, Accounts, KeyInput, ModelRequest,
    SubscriptionKind,
};
pub(crate) use pool::{ModelCandidate, unavailable_model};
use pool::{PoolScheduler, PoolScope};
mod quotas;
pub(crate) use quotas::hydrate as hydrate_quotas;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
};
use store::Account;
use tokio::sync::watch;
use uuid::Uuid;

const CODEX: &str = "codex_subscription";
const CHATGPT: &str = "chatgpt_subscription";
const COPILOT: &str = "copilot_subscription";
const GROK: &str = "grok_subscription";
const GOOGLE: &str = "google_ai_plan";
fn invalid() -> anyhow::Error {
    fail(Code::UNPROCESSABLE_ENTITY)
}
pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/auth/accounts", get(accounts))
        .route("/auth/quotas", get(quotas::list))
        .route("/auth/quotas/refresh", post(quotas::force))
        .route("/auth/accounts/copilot/sources", get(copilot_file::list))
        .route(
            "/auth/accounts/copilot/selection",
            put(copilot_file::select).delete(copilot_file::unbind),
        )
        .route(
            "/auth/accounts/copilot/sign-out-shared-file",
            post(copilot_file::sign_out),
        )
        .route("/auth/accounts/{account_id}", patch(patch_account))
        .route(
            "/auth/keys/{key}",
            get(key_status).put(put_key).delete(delete_key),
        )
        .route("/auth/logout/{provider}/{account_id}", post(logout))
        .route("/auth/import/{provider}", post(import::account))
        .route("/auth/login/{provider}", post(login::start))
        .route("/auth/login/sessions/{id}/callback", post(login::callback))
        .route("/auth/login/sessions/{id}", get(login::status))
        .route("/models/controls", get(crate::model_controls::get))
        .route("/models/probe", post(probe))
        .route("/models/discover", post(discover))
}
#[derive(Serialize, Deserialize, Clone)]
struct Keys {
    version: u32,
    keys: BTreeMap<String, String>,
}
#[derive(Serialize, Deserialize, Clone)]
struct Index<T = AccountMeta> {
    version: u32,
    installation: String,
    chatgpt_client: Option<String>,
    accounts: BTreeMap<String, T>,
}

#[derive(Clone, Serialize, Deserialize)]
struct AccountMeta {
    account_id: String,
    provider: SubscriptionKind,
    subject: String,
    label: String,
    enabled: bool,
    source: AccountOrigin,
    login_revision: u64,
    updated_at: String,
    registered_at: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum IndexEntry {
    Legacy(String),
    Current(AccountMeta),
}

fn group_provider(group: crate::config::GroupProvider) -> SubscriptionKind {
    use crate::config::GroupProvider;
    match group {
        GroupProvider::Codex => SubscriptionKind::Codex,
        GroupProvider::Grok => SubscriptionKind::Grok,
    }
}

pub(crate) fn validate_groups(data: &FsPath, root: &RootConfig) -> Result<()> {
    if root.subscription_groups.is_empty() {
        return Ok(());
    }
    let path = data.join("auth/oauth_accounts.json");
    if !path.try_exists()? {
        return Ok(());
    }
    let index: Index<IndexEntry> = store::read(&path)?;
    for (id, group) in &root.subscription_groups {
        for member in &group.accounts {
            let provider = match index.accounts.get(&member.account) {
                Some(IndexEntry::Current(meta)) => Some(meta.provider),
                Some(IndexEntry::Legacy(kind)) => SubscriptionKind::from_name(kind),
                None => None,
            };
            ensure!(
                provider.is_none_or(|provider| provider == group_provider(group.provider)),
                "subscription group {id}: account {} belongs to a different provider",
                member.account,
            );
        }
    }
    Ok(())
}
struct StateFiles {
    index: Index,
    keys: Keys,
    accounts: BTreeMap<String, (Arc<Account>, Subscription)>,
}
pub struct CredentialRegistry {
    root: PathBuf,
    files: Mutex<StateFiles>,
    client: OAuthClient,
    scheduler: Arc<PoolScheduler>,
    quota_refresh: quotas::Refreshes,
    copilot_binding: Mutex<copilot_file::Binding>,
    sessions: Mutex<BTreeMap<String, login::Session>>,
    pub(crate) accounts_changed: watch::Sender<()>,
    #[cfg(test)]
    pub fixture: Mutex<Option<Arc<dyn owlagent::Model>>>,
    #[cfg(test)]
    pub(crate) transcription_fixture: Mutex<Option<reqwest::Url>>,
}
fn connect(client: OAuthClient, provider: &str, a: Arc<Account>) -> Result<Subscription> {
    let s = a.scope();
    match provider {
        CODEX => codex::connect(client, s, a),
        CHATGPT => chatgpt::connect(client, s, a),
        COPILOT => copilot::connect(client, s, a),
        GROK => grok::connect(client, s, a),
        GOOGLE => {
            let reg = google::Registration {
                client_id: s.application.clone(),
                client_secret: a.client_secret().context("registration")?,
            };
            google::connect(client, s, a, reg)
        }
        _ => return Err(invalid()),
    }
    .map_err(|_| invalid())
}
fn account_id(provider: &str, set: &owlagent::model::oauth::CredentialScope) -> String {
    hash(format!("{provider}\0{}\0{}", set.issuer, set.account).as_bytes())
}
impl CredentialRegistry {
    pub(crate) fn forget_thread(&self, id: &str) {
        self.scheduler.forget_thread(id);
    }

    pub fn open(root: &FsPath) -> Result<Self> {
        Self::with_client(root, OAuthClient::new()?)
    }
    #[expect(
        clippy::too_many_lines,
        reason = "validate and upgrade credential files before opening the registry"
    )]
    pub(crate) fn with_client(root: &FsPath, client: OAuthClient) -> Result<Self> {
        let root = root.join("auth");
        files::private_dir(&root.join("oauth"))?;
        let path = root.join("api_keys.json");
        let keys = if path.try_exists()? {
            store::read(&path)?
        } else {
            Keys {
                version: 1,
                keys: BTreeMap::new(),
            }
        };
        let path = root.join("oauth_accounts.json");
        let index: Index<IndexEntry> = if path.try_exists()? {
            store::read(&path)?
        } else {
            Index {
                version: 2,
                installation: Uuid::new_v4().urn().to_string(),
                chatgpt_client: None,
                accounts: BTreeMap::new(),
            }
        };
        ensure!(
            keys.version == 1 && matches!(index.version, 1 | 2),
            "unknown credential version"
        );
        let scheduler = Arc::new(PoolScheduler::default());
        let mut accounts = BTreeMap::new();
        let mut metadata = BTreeMap::new();
        for (id, entry) in index.accounts {
            ensure!(
                id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()),
                "bad account id"
            );
            let account = Arc::new(Account::open(root.join(format!("oauth/{id}.json")))?);
            let scope = account.scope();
            let meta = match entry {
                IndexEntry::Legacy(name) => {
                    ensure!(index.version == 1, "legacy entry in current index");
                    let provider = SubscriptionKind::from_name(&name).ok_or_else(invalid)?;
                    AccountMeta {
                        account_id: id.clone(),
                        provider,
                        subject: scope.account.clone(),
                        label: scope.account.clone(),
                        enabled: true,
                        source: AccountOrigin::Native,
                        login_revision: 1,
                        updated_at: crate::now()?,
                        registered_at: String::new(),
                    }
                }
                IndexEntry::Current(meta) => meta,
            };
            let kind = meta.provider.storage_kind();
            ensure!(
                account_id(kind, &scope) == id
                    && meta.account_id == id
                    && meta.subject == scope.account,
                "account mismatch"
            );
            let sub = connect(client.clone(), kind, account.clone())?;
            scheduler.reset(&meta);
            if account.status() != "current" {
                scheduler.reauthenticate(&meta);
            }
            metadata.insert(id.clone(), meta);
            accounts.insert(id, (account, sub));
        }
        let changed = index.version != 2 || !path.try_exists()?;
        let index = Index {
            version: 2,
            installation: index.installation,
            chatgpt_client: index.chatgpt_client,
            accounts: metadata,
        };
        if changed {
            store::write(&path, &index)?;
        }
        let copilot_binding = copilot_file::Binding::open(&root, &client)?;
        if let Some((external, _)) = copilot_binding.external() {
            scheduler.reset(&external);
        }
        scheduler.select_copilot(copilot_binding.mode());
        Ok(Self {
            root,
            files: Mutex::new(StateFiles {
                index,
                keys,
                accounts,
            }),
            client,
            scheduler,
            quota_refresh: quotas::Refreshes::default(),
            copilot_binding: Mutex::new(copilot_binding),
            sessions: Mutex::default(),
            accounts_changed: watch::Sender::new(()),
            #[cfg(test)]
            fixture: Mutex::default(),
            #[cfg(test)]
            transcription_fixture: Mutex::default(),
        })
    }
    pub fn key(&self, key: &str) -> Result<String> {
        self.files
            .lock()
            .unwrap()
            .keys
            .keys
            .get(key)
            .cloned()
            .ok_or_else(invalid)
    }
    fn save_key(&self, k: String, v: Option<String>) -> Result<()> {
        require(
            !k.is_empty()
                && k.len() <= 256
                && v.as_ref().is_none_or(|s| !s.is_empty() && s.len() <= 16384),
            Code::BAD_REQUEST,
        )?;
        let mut f = self.files.lock().unwrap();
        let mut keys = f.keys.clone();
        if let Some(v) = v {
            keys.keys.insert(k, v);
        } else {
            keys.keys.remove(&k);
        }
        store::write(&self.root.join("api_keys.json"), &keys)?;
        f.keys = keys;
        self.accounts_changed.send_replace(());
        Ok(())
    }
    fn install(
        &self,
        provider: SubscriptionKind,
        set: &CredentialSet,
        id_token: Option<String>,
        client_secret: Option<String>,
        source: AccountOrigin,
    ) -> Result<AccountMeta> {
        let kind = provider.storage_kind();
        let id = account_id(kind, set.scope());
        let mut files = self.files.lock().unwrap();
        let previous = files.index.accounts.get(&id);
        let login_revision = self
            .scheduler
            .last_login_revision(&id)
            .checked_add(1)
            .context("account login revisions exhausted")?;
        let now = crate::now()?;
        let meta = AccountMeta {
            account_id: id.clone(),
            provider,
            subject: set.scope().account.clone(),
            label: previous.map_or_else(|| set.scope().account.clone(), |a| a.label.clone()),
            enabled: previous.is_none_or(|a| a.enabled),
            source,
            login_revision,
            registered_at: previous.map_or_else(|| now.clone(), |a| a.registered_at.clone()),
            updated_at: now,
        };
        let account = Arc::new(Account::prepare(
            self.root.join(format!("oauth/{id}.json")),
            set,
            id_token,
            client_secret,
        ));
        let subscription = connect(self.client.clone(), kind, account.clone())?;
        account.publish(files.accounts.get(&id).map(|(old, _)| old.as_ref()))?;
        let mut index = files.index.clone();
        index.accounts.insert(id.clone(), meta.clone());
        if provider == SubscriptionKind::Chatgpt {
            index.chatgpt_client = Some(set.scope().application.clone());
        }
        store::write(&self.root.join("oauth_accounts.json"), &index)?;
        files.index = index;
        files.accounts.insert(id, (account, subscription));
        self.scheduler.reset(&meta);
        self.accounts_changed.send_replace(());
        Ok(meta)
    }

    #[cfg(test)]
    pub(crate) fn fixture_copilot(&self, subject: &str) -> Result<String> {
        let grant = copilot::CopilotCredentials {
            login: subject.into(),
            issuer: "https://github.com".into(),
            client_id: "fixture-client".into(),
            source: "fixture".into(),
            access_token: format!("fixture-{subject}"),
            refresh_token: None,
            access_expires_at: None,
            refresh_expires_at: None,
        }
        .into_set(0)?;
        self.install(
            SubscriptionKind::Copilot,
            &grant,
            None,
            None,
            AccountOrigin::Native,
        )
        .map(|account| account.account_id)
    }

    fn logout(&self, provider: SubscriptionKind, id: &str) -> Result<()> {
        let mut files = self.files.lock().unwrap();
        let mut index = files.index.clone();
        require(
            index
                .accounts
                .remove(id)
                .is_some_and(|a| a.provider == provider),
            Code::NOT_FOUND,
        )?;
        store::write(&self.root.join("oauth_accounts.json"), &index)?;
        files.index = index;
        self.scheduler.enabled(id, false);
        self.accounts_changed.send_replace(());
        let (account, _) = files.accounts.remove(id).context("account")?;
        account.logout()
    }

    fn subscriptions(
        &self,
        id: &str,
        kind: &str,
        pool: &SubscriptionPoolConfig,
        thread: Option<&ThreadId>,
    ) -> Vec<(AccountMeta, Subscription)> {
        let selected = if kind == COPILOT {
            let binding = self.copilot_binding.lock().unwrap();
            match binding.mode() {
                copilot_file::BindingMode::Selected(selection)
                    if selection.source == owlagent_protocol::CopilotSource::CopilotCliFile =>
                {
                    return binding
                        .external()
                        .filter(|(meta, _)| {
                            self.scheduler
                                .health(meta, time::OffsetDateTime::now_utc())
                                .0
                                == owlagent_protocol::AccountHealth::Healthy
                        })
                        .into_iter()
                        .collect();
                }
                copilot_file::BindingMode::Selected(selection) => {
                    Some(selection.account_id.clone())
                }
                copilot_file::BindingMode::Unbound => return Vec::new(),
                copilot_file::BindingMode::Legacy => None,
            }
        } else {
            None
        };
        let f = self.files.lock().unwrap();
        let eligible = |a: &&AccountMeta| {
            a.provider.storage_kind() == kind
                && f.accounts
                    .get(&a.account_id)
                    .is_some_and(|(a, _)| a.status() != "retired")
        };
        let candidates = if let Some(id) = &selected {
            f.index
                .accounts
                .get(id)
                .into_iter()
                .filter(eligible)
                .collect()
        } else if pool.accounts.is_empty() {
            let mut all: Vec<_> = f.index.accounts.values().filter(eligible).collect();
            all.sort_by_key(|a| (&a.registered_at, &a.account_id));
            all
        } else {
            pool.accounts
                .iter()
                .filter_map(|id| f.index.accounts.get(id))
                .filter(eligible)
                .collect()
        };
        self.scheduler
            .select(
                id,
                thread,
                pool.strategy,
                candidates,
                time::OffsetDateTime::now_utc(),
            )
            .into_iter()
            .map(|a| (a.clone(), f.accounts[&a.account_id].1.clone()))
            .collect()
    }

    fn grouped_subscriptions(
        &self,
        id: &str,
        model: &str,
        group: &crate::config::SubscriptionGroup,
    ) -> Vec<(AccountMeta, Subscription)> {
        let files = self.files.lock().unwrap();
        let provider = group_provider(group.provider);
        let candidates = group
            .accounts
            .iter()
            .filter_map(|member| {
                let meta = files.index.accounts.get(&member.account)?;
                let (account, _) = files.accounts.get(&member.account)?;
                let status = account.status();
                // Orphaned reservations were fenced at registry startup. An active
                // Grok flight shares the same SDK subscription while it rotates.
                (meta.provider == provider
                    && (status == "current"
                        || (provider == SubscriptionKind::Grok && status == "reserved")))
                    .then_some((meta, member.weight))
            })
            .collect();
        self.scheduler
            .group(id, model, group, candidates)
            .into_iter()
            .map(|meta| (meta.clone(), files.accounts[&meta.account_id].1.clone()))
            .collect()
    }

    fn subscription(
        &self,
        id: &str,
        kind: &str,
        pool: &SubscriptionPoolConfig,
    ) -> Result<Subscription> {
        self.subscriptions(id, kind, pool, None)
            .into_iter()
            .next()
            .map(|(_, subscription)| subscription)
            .ok_or_else(invalid)
    }

    fn account_view(&self, meta: &AccountMeta) -> PublicAccount {
        let (health, cooldown_until) = self.scheduler.health(meta, time::OffsetDateTime::now_utc());
        PublicAccount {
            account_id: meta.account_id.clone(),
            provider: meta.provider,
            subject: meta.subject.clone(),
            label: meta.label.clone(),
            enabled: meta.enabled,
            source: meta.source,
            health,
            cooldown_until: cooldown_until.and_then(|time| {
                time.format(&time::format_description::well_known::Rfc3339)
                    .ok()
            }),
            login_revision: meta.login_revision,
            updated_at: meta.updated_at.clone(),
        }
    }

    fn patch_account(&self, id: &str, patch: AccountPatch) -> Result<PublicAccount> {
        let mut files = self.files.lock().unwrap();
        let mut index = files.index.clone();
        let meta = index
            .accounts
            .get_mut(id)
            .ok_or_else(|| fail(Code::NOT_FOUND))?;
        if let Some(label) = patch.label {
            require(
                !label.trim().is_empty()
                    && label.len() <= 256
                    && !label.chars().any(char::is_control),
                Code::BAD_REQUEST,
            )?;
            meta.label = label;
        }
        let enabled_changed = patch.enabled.is_some_and(|enabled| enabled != meta.enabled);
        if let Some(enabled) = patch.enabled {
            meta.enabled = enabled;
        }
        meta.updated_at = crate::now()?;
        let meta = meta.clone();
        store::write(&self.root.join("oauth_accounts.json"), &index)?;
        files.index = index;
        self.scheduler.enabled(id, meta.enabled);
        if enabled_changed {
            self.accounts_changed.send_replace(());
        }
        Ok(self.account_view(&meta))
    }

    pub fn secret(&self, reference: &SecretRef) -> Result<String> {
        match reference {
            SecretRef::Key { key_ref } => self.key(key_ref),
            SecretRef::Env { env } => {
                require(
                    !env.to_ascii_uppercase().starts_with("OWLAGENT_")
                        && !env.contains(['\0', '=']),
                    Code::BAD_REQUEST,
                )?;
                std::env::var(env).map_err(|_| invalid())
            }
        }
    }
    pub(crate) fn realtime_key(&self, id: &str, config: &ProviderConfig) -> Result<String> {
        let (provider, config) = api_provider(config).ok_or_else(invalid)?;
        self.api_key(id, provider, config)
    }

    fn api_key(
        &self,
        id: &str,
        provider: ApiProvider,
        config: &ApiProviderConfig,
    ) -> Result<String> {
        if let Some(reference) = &config.auth {
            return self.secret(reference);
        }
        let var = match provider {
            ApiProvider::Anthropic => "ANTHROPIC_API_KEY",
            ApiProvider::Google => "GOOGLE_API_KEY",
            ApiProvider::OpenRouter => "OPENROUTER_API_KEY",
            _ => "OPENAI_API_KEY",
        };
        self.key(id)
            .or_else(|_| self.secret(&SecretRef::Env { env: var.into() }))
    }
    pub(crate) fn codex_transcription_accounts(
        &self,
        root: &RootConfig,
        thread: &ThreadId,
    ) -> Vec<Arc<Account>> {
        let mut seen = std::collections::HashSet::new();
        root.providers
            .iter()
            .filter_map(|(id, config)| {
                let ProviderConfig::Codex(pool) = config else {
                    return None;
                };
                Some(self.subscriptions(id, CODEX, pool, Some(thread)))
            })
            .flatten()
            .filter_map(|(meta, _)| {
                if !seen.insert(meta.account_id.clone()) {
                    return None;
                }
                self.files
                    .lock()
                    .unwrap()
                    .accounts
                    .get(&meta.account_id)
                    .map(|(account, _)| account.clone())
            })
            .collect()
    }

    pub(crate) fn codex_transcription_request(
        client: &reqwest::Client,
        account: &Account,
    ) -> Option<reqwest::RequestBuilder> {
        let (token, subject) = account.codex_transcription_grant()?;
        Some(
            client
                .post("https://chatgpt.com/backend-api/transcribe")
                .bearer_auth(token)
                .header("chatgpt-account-id", subject),
        )
    }

    pub(crate) fn openai_transcription_request(
        &self,
        client: &reqwest::Client,
        root: &RootConfig,
        model: Option<&str>,
    ) -> Option<(reqwest::RequestBuilder, String)> {
        let selected = match model {
            Some(model) => Some(root.route(model).ok()?),
            None => None,
        };
        root.providers
            .iter()
            .filter_map(|(id, candidate)| {
                if selected.is_some_and(|(provider, _, _)| provider != id) {
                    return None;
                }
                let (provider, config) = api_provider(candidate)?;
                if !matches!(
                    provider,
                    ApiProvider::OpenAi | ApiProvider::OpenAiCompatible
                ) {
                    return None;
                }
                let mut base = reqwest::Url::parse(
                    config
                        .base_url
                        .as_deref()
                        .unwrap_or("https://api.openai.com/v1"),
                )
                .ok()?;
                if !base.username().is_empty()
                    || base.password().is_some()
                    || base.query().is_some()
                    || base.fragment().is_some()
                {
                    return None;
                }
                if !(base.scheme() == "https"
                    || (base.scheme() == "http"
                        && config.allow_loopback
                        && matches!(base.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))))
                {
                    return None;
                }
                let path = format!("{}/audio/transcriptions", base.path().trim_end_matches('/'));
                base.set_path(&path);
                let key = self.api_key(id, provider, config).ok()?;
                let auth = self.model_headers(id, provider, config, &key).ok()?;
                let mut request = client.post(base);
                for (name, value) in auth.headers {
                    request = request.header(name, value);
                }
                let chosen = selected.filter(|(selected, _, _)| id == selected);
                Some((
                    chosen.is_some(),
                    request,
                    chosen
                        .map_or("gpt-transcribe", |(_, model, _)| model)
                        .to_owned(),
                ))
            })
            .max_by_key(|(chosen, _, _)| *chosen)
            .map(|(_, request, model)| (request, model))
    }

    pub fn price_overlay(&self, root: &RootConfig) -> Result<owlagent::prices::PriceOverlay> {
        let files = self.files.lock().unwrap();
        root.pricing.overlay(&root.providers, |family, id| {
            files
                .index
                .accounts
                .get(id)
                .filter(|account| account.provider.storage_kind() == family)
                .map(|account| account.subject.clone())
        })
    }
    pub(crate) fn model_ready(
        &self,
        root: &RootConfig,
        id: &str,
        model: &str,
        preset: Option<&ModelPreset>,
    ) -> bool {
        if let Some(group_id) = preset.and_then(|preset| preset.subscription_group.as_deref()) {
            return root.subscription_groups.get(group_id).is_some_and(|group| {
                !self
                    .grouped_subscriptions(group_id, model, group)
                    .is_empty()
            });
        }
        self.provider_ready(id, &root.providers[id])
    }

    pub fn provider_ready(&self, id: &str, config: &ProviderConfig) -> bool {
        if let Some((kind, pool_config)) = pool(config) {
            return self.subscription(id, kind, pool_config).is_ok();
        }
        api_provider(config).is_some_and(|(kind, config)| self.api_key(id, kind, config).is_ok())
    }

    /// An injected test provider does not use the production model registry.
    #[cfg_attr(not(test), allow(clippy::unused_self))]
    pub(crate) fn fixture_model_id(&self) -> Option<&'static str> {
        #[cfg(test)]
        if self.fixture.lock().unwrap().is_some() {
            return Some("fixture");
        }
        None
    }

    /// Inspect the SDK route without assigning a subscription to a Thread.
    pub(crate) fn model_profile(&self, root: &RootConfig, spec: &str) -> Result<ModelProfile> {
        #[cfg(test)]
        if let Some(model) = self.fixture.lock().unwrap().as_ref() {
            return Ok(model.profile().clone());
        }
        let (id, name, preset) = root.route(spec).map_err(|_| invalid())?;
        let config = &root.providers[id];
        if let Some((kind, pool)) = pool(config) {
            let accounts = if let Some(group) = preset.and_then(|p| p.subscription_group.as_deref())
            {
                self.grouped_subscriptions(
                    group,
                    name,
                    root.subscription_groups.get(group).ok_or_else(invalid)?,
                )
            } else {
                self.subscriptions(id, kind, pool, None)
            };
            let (_, sub) = accounts
                .into_iter()
                .next()
                .ok_or_else(|| fail(Code::SERVICE_UNAVAILABLE))?;
            let binding = subscription_binding(sub, kind, name, root.auto_prompt_cache)?;
            let profile = binding.adapter().profile();
            return Ok(metadata::enrich(
                profile.clone(),
                &profile.route.origin.api_family,
                preset,
            ));
        }
        let (provider, config) = api_provider(config).ok_or_else(invalid)?;
        let binding =
            self.static_model(id, provider, config, preset, name, root.auto_prompt_cache)?;
        Ok(binding.adapter().profile().clone())
    }

    pub fn model(
        &self,
        root: &RootConfig,
        spec: &str,
        thread: &ThreadId,
    ) -> Result<Vec<ModelBinding<'static>>> {
        self.model_candidates(root, spec, thread).map(|candidates| {
            candidates
                .into_iter()
                .map(|candidate| candidate.binding)
                .collect()
        })
    }

    pub(crate) fn model_candidates(
        &self,
        root: &RootConfig,
        spec: &str,
        thread: &ThreadId,
    ) -> Result<Vec<pool::ModelCandidate>> {
        #[cfg(test)]
        if let Some(f) = self.fixture.lock().unwrap().clone() {
            return Ok(vec![
                ModelBinding::new(f, owlagent::model::EgressPolicy::LocalOnly).into(),
            ]);
        }
        let (id, name, preset) = root.route(spec).map_err(|_| invalid())?;
        let config = &root.providers[id];
        if let Some((kind, pool)) = pool(config) {
            let group = preset
                .and_then(|preset| preset.subscription_group.as_deref())
                .map(|name| {
                    root.subscription_groups
                        .get(name)
                        .map(|group| (name, group))
                        .ok_or_else(invalid)
                })
                .transpose()?;
            let candidates = if let Some((group_id, group)) = group {
                self.grouped_subscriptions(group_id, name, group)
            } else {
                self.subscriptions(id, kind, pool, Some(thread))
            };
            require(!candidates.is_empty(), Code::SERVICE_UNAVAILABLE)?;
            let scope = PoolScope {
                provider: id.into(),
                thread: thread.clone(),
                strategy: if group.is_some() {
                    crate::config::PoolStrategy::Ordered
                } else {
                    pool.strategy
                },
                cooldown_seconds: group
                    .map_or(pool.cooldown_seconds, |(_, group)| group.cooldown_seconds),
                group_credits: group.map(|(_, group)| group.allow_credits),
            };
            return candidates
                .into_iter()
                .map(|(account, sub)| {
                    let binding = subscription_binding(sub, kind, name, root.auto_prompt_cache)?;
                    self.scheduler
                        .candidate(&binding, scope.clone(), account, preset)
                })
                .collect();
        }
        let (provider, config) = api_provider(config).ok_or_else(invalid)?;
        self.static_model(id, provider, config, preset, name, root.auto_prompt_cache)
            .map(|binding| vec![binding.into()])
    }
    fn static_model(
        &self,
        id: &str,
        provider: ApiProvider,
        config: &ApiProviderConfig,
        preset: Option<&ModelPreset>,
        name: &str,
        cache: AutoPromptCache,
    ) -> Result<ModelBinding<'static>> {
        let policy = policy(config);
        let limits = TransportLimits::default();
        let base = config.base_url.as_deref();
        let origin = static_origin(id, name, provider, config);
        let dialect = origin.api_family.clone();
        let url = origin.endpoint_or_deployment.clone();

        let metadata_family = match provider {
            ApiProvider::OpenRouter => "openrouter",
            ApiProvider::OpenAiCompatible => "openai_compatible",
            ApiProvider::Anthropic => "anthropic",
            ApiProvider::Google => "google",
            ApiProvider::OpenAi => "openai",
        };
        let mut profile = metadata::enrich(static_profile(origin), metadata_family, preset);
        profile.route.scope = metadata_family.into();
        let key = self.api_key(id, provider, config)?;
        let auth = Arc::new(self.model_headers(id, provider, config, &key)?);
        let anthropic_cache =
            if cache.enabled(true) && profile.capabilities.cache_breakpoints == Support::Yes {
                PromptCacheConfig::all(CacheTtl::FiveMinutes)
            } else {
                PromptCacheConfig::OFF
            };
        match provider {
            ApiProvider::Anthropic => AnthropicMessages::bind(
                profile,
                base,
                MessagesOptions {
                    prompt_cache: anthropic_cache,
                    ..MessagesOptions::default()
                },
                &policy,
                limits,
                auth,
            )
            .map(AnthropicMessages::into_binding),
            ApiProvider::Google => GoogleGenerateContent::bind(
                profile,
                GoogleDeployment::GenerativeLanguage,
                base,
                GenerateContentOptions::default(),
                &policy,
                limits,
                auth,
            )
            .map(GoogleGenerateContent::into_binding),
            _ if dialect == "responses" => OpenAiResponses::bind(
                profile,
                &url,
                ResponsesOptions {
                    affinity_header: config.session_affinity_header.clone(),
                    prompt_cache_key: cache_key(cache),
                    ..Default::default()
                },
                &policy,
                limits,
                auth,
            )
            .map(OpenAiResponses::into_binding),
            _ => OpenAiChatCompletions::bind(
                profile,
                &url,
                ChatCompletionsOptions {
                    prompt_cache_key: cache_key(cache),
                    ..ChatCompletionsOptions::default()
                },
                &policy,
                limits,
                auth,
            )
            .map(OpenAiChatCompletions::into_binding),
        }
        .map_err(|_| invalid())
    }

    fn model_headers(
        &self,
        id: &str,
        provider: ApiProvider,
        config: &ApiProviderConfig,
        key: &str,
    ) -> Result<StaticHeaders> {
        require(
            !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic()),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let (name, value) = match provider {
            ApiProvider::Google => ("x-goog-api-key", key.to_owned()),
            ApiProvider::Anthropic => ("x-api-key", key.to_owned()),
            _ => ("authorization", format!("Bearer {key}")),
        };
        let mut headers = BTreeMap::from([(name.to_owned(), value)]);
        for (name, value) in &config.extra_headers {
            let name = name.to_ascii_lowercase();
            require(
                !matches!(
                    name.as_str(),
                    "authorization" | "x-api-key" | "x-goog-api-key"
                ) && !headers.contains_key(&name),
                Code::UNPROCESSABLE_ENTITY,
            )?;
            let value = match value {
                ValueSource::Literal(value) => value.clone(),
                ValueSource::Secret(reference) => self.secret(reference)?,
            };
            headers.insert(name, value);
        }
        Ok(StaticHeaders {
            account: id.to_owned(),
            headers,
        })
    }
}

fn subscription_binding(
    sub: Subscription,
    kind: &str,
    name: &str,
    cache: AutoPromptCache,
) -> Result<ModelBinding<'static>> {
    let limits = TransportLimits::default();
    let sub = match kind {
        CODEX | CHATGPT => sub.with_prompt_cache_policy(cache_key(cache)),
        COPILOT | GROK if !cache.enabled(false) => {
            sub.with_prompt_cache_policy(PromptCacheKeyPolicy::Disabled)
        }
        _ => sub,
    };
    match kind {
        CODEX | CHATGPT => sub
            .responses(name, limits)
            .map(OpenAiResponses::into_binding),
        COPILOT | GROK => sub
            .chat_completions(name, limits)
            .map(OpenAiChatCompletions::into_binding),
        GOOGLE => sub
            .interactions(name, limits)
            .map(owlagent::model::adapters::google::GoogleAiPlan::into_binding),
        _ => return Err(invalid()),
    }
    .map_err(|_| invalid())
}

const fn cache_key(cache: AutoPromptCache) -> PromptCacheKeyPolicy {
    if cache.enabled(false) {
        PromptCacheKeyPolicy::Auto
    } else {
        PromptCacheKeyPolicy::Disabled
    }
}

struct StaticHeaders {
    account: String,
    headers: BTreeMap<String, String>,
}
impl AuthSource for StaticHeaders {
    fn is_network_free(&self) -> bool {
        true
    }

    fn headers<'a>(
        &'a self,
        target: &'a AuthorizedTarget,
        _: owlagent::model::CancellationToken,
    ) -> owlagent::model::ModelFuture<'a, Result<ScopedHeaders, owlagent::core::SafeFailure>> {
        Box::pin(async move {
            ScopedHeaders::for_target(target, &self.headers, self.account.clone(), "bound".into())
        })
    }
}

fn static_origin(
    id: &str,
    name: &str,
    provider: ApiProvider,
    config: &ApiProviderConfig,
) -> ProviderOrigin {
    let base = config.base_url.as_deref();
    let (family, dialect, url) = match provider {
        ApiProvider::Anthropic => (
            "anthropic",
            "anthropic-messages",
            base.unwrap_or("https://api.anthropic.com").to_owned(),
        ),
        ApiProvider::Google => (
            "google",
            "google-gla",
            base.unwrap_or("https://generativelanguage.googleapis.com")
                .to_owned(),
        ),
        _ => {
            let root = base
                .unwrap_or(if provider == ApiProvider::OpenRouter {
                    "https://openrouter.ai/api/v1"
                } else {
                    "https://api.openai.com/v1"
                })
                .trim_end_matches('/');
            if config.api == Some(OpenAiApiDialect::Responses) {
                ("openai", "responses", format!("{root}/responses"))
            } else {
                ("openai", "chat", format!("{root}/chat/completions"))
            }
        }
    };
    ProviderOrigin {
        adapter: family.into(),
        api_family: dialect.into(),
        endpoint_or_deployment: url,
        account: Some(id.into()),
        model: Some(name.into()),
        session: None,
    }
}

pub(crate) fn pricing_route(
    id: &str,
    name: &str,
    config: &ProviderConfig,
    subject: &impl Fn(&str, &str) -> Option<String>,
) -> (&'static str, Option<Vec<ProviderOrigin>>) {
    if let Some((kind, api)) = api_provider(config) {
        let origin = static_origin(id, name, kind, api);
        let adapter = match kind {
            ApiProvider::Anthropic => "anthropic",
            ApiProvider::Google => "google",
            _ => "openai",
        };
        return (adapter, Some(vec![origin]));
    }
    let (adapter, family, endpoint, model, accounts) = match config {
        ProviderConfig::Codex(pool) => (
            "openai",
            "codex",
            "https://chatgpt.com/backend-api/codex/responses",
            name,
            &pool.accounts,
        ),
        ProviderConfig::Chatgpt(pool) => (
            "openai",
            "chatgpt",
            "https://api.openai.com/v1/responses",
            name,
            &pool.accounts,
        ),
        ProviderConfig::Copilot(pool) => (
            "openai",
            "copilot",
            "https://api.githubcopilot.com/chat/completions",
            name,
            &pool.accounts,
        ),
        ProviderConfig::Grok(pool) => (
            "openai",
            "grok",
            "https://api.x.ai/v1/chat/completions",
            name,
            &pool.accounts,
        ),
        ProviderConfig::GoogleAiPlan(pool) => (
            "google",
            "google-ai-plan",
            "https://generativelanguage.googleapis.com/v1beta/interactions:createPerUserQuota",
            if name == "gemini-flash-lite-latest" {
                "gemini-3.5-flash-lite"
            } else {
                name
            },
            &pool.accounts,
        ),
        _ => unreachable!("only subscription providers remain"),
    };
    let kind = pool(config).expect("subscription provider").0;
    let origins = (!accounts.is_empty()).then(|| {
        accounts
            .iter()
            .filter_map(|id| subject(kind, id))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|account| ProviderOrigin {
                adapter: adapter.into(),
                api_family: family.into(),
                endpoint_or_deployment: endpoint.into(),
                account: Some(account),
                model: Some(model.into()),
                session: None,
            })
            .collect()
    });
    (adapter, origins)
}

fn static_profile(origin: ProviderOrigin) -> ModelProfile {
    let openai = origin.adapter == "openai";
    ModelProfile {
        route: ModelRoute {
            scope: origin.adapter.clone(),
            dialect: origin.api_family.clone(),
            model_id: origin.model.clone().expect("static origin has a model"),
            origin,
        },
        capabilities: ModelCapabilities {
            http: Support::Yes,
            function_tools: Support::Yes,
            native_json_schema: Support::Yes,
            instruction_roles: Some(
                [if openai {
                    "developer".into()
                } else {
                    "system".into()
                }]
                .into(),
            ),
            ..Default::default()
        },
    }
}
fn api_provider(config: &ProviderConfig) -> Option<(ApiProvider, &ApiProviderConfig)> {
    use ProviderConfig as C;
    Some(match config {
        C::Openai(c) => (ApiProvider::OpenAi, c),
        C::OpenaiCompatible(c) => (ApiProvider::OpenAiCompatible, c),
        C::Anthropic(c) => (ApiProvider::Anthropic, c),
        C::Google(c) => (ApiProvider::Google, c),
        C::Openrouter(c) => (ApiProvider::OpenRouter, c),
        _ => return None,
    })
}

fn pool(config: &ProviderConfig) -> Option<(&'static str, &SubscriptionPoolConfig)> {
    use ProviderConfig as C;
    Some(match config {
        C::Codex(c) => (CODEX, c),
        C::Chatgpt(c) => (CHATGPT, c),
        C::Copilot(c) => (COPILOT, c),
        C::Grok(c) => (GROK, c),
        C::GoogleAiPlan(c) => (GOOGLE, c),
        _ => return None,
    })
}

fn policy(config: &ApiProviderConfig) -> EndpointPolicy {
    EndpointPolicy {
        allow_loopback_cleartext: config.allow_loopback,
        private_network_access: if config.allow_loopback {
            PrivateNetworkAccess::AllowLocal
        } else {
            PrivateNetworkAccess::Deny
        },
        ..Default::default()
    }
}
async fn accounts(State(app): State<Shared>) -> Json<Accounts> {
    let files = app.credentials.files.lock().unwrap();
    Json(Accounts {
        accounts: files
            .index
            .accounts
            .values()
            .map(|meta| app.credentials.account_view(meta))
            .collect(),
        keys: files.keys.keys.keys().cloned().collect(),
    })
}

async fn patch_account(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<AccountPatch>,
) -> ApiResult<Json<PublicAccount>> {
    let state = app.clone();
    let account = tokio::task::spawn_blocking(move || state.credentials.patch_account(&id, input))
        .await
        .context("account")??;
    app.hub.invalidate("account", &account.account_id);
    Ok(Json(account))
}
async fn key_status(State(app): State<Shared>, Path(key): Path<String>) -> Json<Value> {
    Json(json!({"configured":app.credentials.key(&key).is_ok()}))
}
async fn put_key(
    State(app): State<Shared>,
    Path(key): Path<String>,
    Json(input): Json<KeyInput>,
) -> ApiResult<Code> {
    let state = app.clone();
    let changed = key.clone();
    tokio::task::spawn_blocking(move || state.credentials.save_key(key, Some(input.api_key)))
        .await
        .context("key")??;
    app.hub.invalidate("account", &changed);
    Ok(Code::NO_CONTENT)
}
async fn delete_key(State(app): State<Shared>, Path(key): Path<String>) -> ApiResult<Code> {
    let state = app.clone();
    let changed = key.clone();
    tokio::task::spawn_blocking(move || state.credentials.save_key(key, None))
        .await
        .context("key")??;
    app.hub.invalidate("account", &changed);
    Ok(Code::NO_CONTENT)
}
async fn logout(
    State(app): State<Shared>,
    Path((provider, id)): Path<(String, String)>,
) -> ApiResult<Code> {
    let state = app.clone();
    let changed = id.clone();
    tokio::task::spawn_blocking(move || {
        let provider =
            SubscriptionKind::from_name(&provider).ok_or_else(|| fail(Code::NOT_FOUND))?;
        state.credentials.logout(provider, &id)
    })
    .await
    .context("logout")??;
    quotas::forget(&app, changed.clone()).await?;
    app.hub.invalidate("account", &changed);
    Ok(Code::NO_CONTENT)
}
async fn probe(State(app): State<Shared>, Json(q): Json<ModelRequest>) -> ApiResult<Json<Value>> {
    catalog(&app, q, true).await
}
async fn discover(
    State(app): State<Shared>,
    Json(q): Json<ModelRequest>,
) -> ApiResult<Json<Value>> {
    catalog(&app, q, false).await
}
async fn catalog(app: &Shared, query: ModelRequest, probe: bool) -> ApiResult<Json<Value>> {
    let snapshot = app.config.borrow().resolved.clone();
    let root = &snapshot.root;
    let id = match (&query.provider_id, &query.model_spec) {
        (Some(provider), None) => provider.as_str(),
        (None, Some(model)) => root.route(model).map_err(|_| fail(Code::NOT_FOUND))?.0,
        _ => return Err(fail(Code::BAD_REQUEST).into()),
    };
    let config = root
        .providers
        .get(id)
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    let registry = &app.credentials;
    let models = match pool(config) {
        Some((CHATGPT, pool)) => {
            chatgpt::discover_chatgpt_models(&registry.subscription(id, CHATGPT, pool)?).await
        }
        Some((COPILOT, pool)) => {
            copilot::discover_copilot_models(&registry.subscription(id, COPILOT, pool)?).await
        }
        Some(_) => return Err(invalid().into()),
        None => {
            let (provider, config) = api_provider(config).ok_or_else(invalid)?;
            let policy = policy(config);
            let opts = ProbeOptions {
                base_url: config.base_url.clone(),
                allow_loopback_cleartext: policy.allow_loopback_cleartext,
                private_network_access: policy.private_network_access,
            };
            let key = registry.api_key(id, provider, config)?;
            if probe {
                probe_connection(provider, &key, &opts)
                    .await
                    .map(|()| vec![])
            } else {
                discover_models(provider, &key, &opts).await
            }
        }
    }
    .map_err(|_| fail(Code::BAD_GATEWAY))?;
    Ok(Json(if probe {
        json!({"ok":true})
    } else {
        json!({"models":models.into_iter().map(|model|json!({"id":model.id,"display_name":model.display_name})).collect::<Vec<_>>()})
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_protocol::AccountHealth;
    use time::OffsetDateTime;

    #[tokio::test]
    async fn grok_group_shares_active_reservations_but_rejects_restart_orphans() -> Result<()> {
        use owlagent::model::oauth::{AtomicRecord, AtomicStore, Reservation, Version};
        use std::time::{Duration, SystemTime};
        let dir = tempfile::tempdir()?;
        let registry = CredentialRegistry::open(dir.path())?;
        let now = SystemTime::now();
        let set = grok::GrokCredentials {
            account_id: "grok-fixture".into(),
            issuer: "https://auth.x.ai".into(),
            client_id: "fixture-client".into(),
            create_time: now,
            expires_at: now + Duration::from_secs(3600),
            access_token: "fixture-access".into(),
            refresh_token: Some("fixture-refresh".into()),
        }
        .into_set("fixture".into(), 1)?;
        let meta = registry.install(
            SubscriptionKind::Grok,
            &set,
            None,
            None,
            AccountOrigin::Native,
        )?;
        let group = crate::config::SubscriptionGroup {
            name: None,
            provider: crate::config::GroupProvider::Grok,
            strategy: crate::config::GroupStrategy::Ordered,
            allow_credits: false,
            cooldown_seconds: 60,
            accounts: vec![crate::config::WeightedAccount {
                account: meta.account_id.clone(),
                weight: 1,
            }],
        };
        let account = registry.files.lock().unwrap().accounts[&meta.account_id]
            .0
            .clone();
        let scope = account.scope();
        let AtomicRecord::Current { revision, .. } = account.read(&scope).await.unwrap() else {
            panic!("current account");
        };
        assert!(
            account
                .reserve(
                    Version {
                        generation: 1,
                        revision
                    },
                    &Reservation {
                        scope,
                        generation: 1,
                        operation: Uuid::new_v4(),
                        reserved_revision: Uuid::new_v4(),
                    }
                )
                .await
                .unwrap()
        );
        assert_eq!(
            registry
                .grouped_subscriptions("single", "grok-fixture", &group)
                .len(),
            1
        );
        let mut root = RootConfig::default();
        root.subscription_groups
            .insert("single".into(), group.clone());
        validate_groups(dir.path(), &root)?;
        root.subscription_groups.get_mut("single").unwrap().provider =
            crate::config::GroupProvider::Codex;
        assert!(
            validate_groups(dir.path(), &root)
                .unwrap_err()
                .to_string()
                .contains("different provider")
        );
        root.subscription_groups.get_mut("single").unwrap().accounts[0].account =
            "logged-out".into();
        validate_groups(dir.path(), &root)?;
        drop(account);
        drop(registry);
        let reopened = CredentialRegistry::open(dir.path())?;
        assert!(
            reopened
                .grouped_subscriptions("single", "grok-fixture", &group)
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn logout_and_login_do_not_reuse_a_live_health_revision() {
        let dir = tempfile::tempdir().unwrap();
        let registry = CredentialRegistry::open(dir.path()).unwrap();
        let provider = SubscriptionKind::Copilot;
        let login = || {
            let id = registry.fixture_copilot("alice").unwrap();
            registry.files.lock().unwrap().index.accounts[&id].clone()
        };
        let old = login();
        registry.scheduler.reauthenticate(&old);
        let now = OffsetDateTime::now_utc();
        assert_eq!(
            registry.scheduler.health(&old, now).0,
            AccountHealth::ReauthRequired
        );
        registry.logout(provider, &old.account_id).unwrap();
        let replacement = login();
        assert_eq!(replacement.account_id, old.account_id);
        assert!(replacement.login_revision > old.login_revision);
        registry.scheduler.reauthenticate(&old);
        assert_eq!(
            registry.scheduler.health(&replacement, now).0,
            AccountHealth::Healthy
        );
        assert_eq!(
            registry
                .subscriptions("copilot", COPILOT, &SubscriptionPoolConfig::default(), None)
                .len(),
            1
        );
        registry.scheduler.reauthenticate(&replacement);
        assert_eq!(
            registry.scheduler.health(&replacement, now).0,
            AccountHealth::ReauthRequired
        );
    }
}

#[cfg(test)]
#[test]
fn shared_gateway_providers_keep_distinct_account_origins_and_price_cards() {
    use owlagent::core::{CostCatalog, ModelCostInput, ModelCostQuote, PriceContext, Usage};
    let provider = json!({"kind":"openai_compatible", "api":"responses", "base_url":"https://example.invalid/v1"});
    let rule = |id, rate| {
        json!({"matcher":{"provider":id,"model":"gpt-5"},
        "effective_from":"2025-01-01T00:00:00Z", "tiers":[{"bands":[{
            "rule_id":id,"max_input_tokens":null,"unit_divisor":1_000_000,
            "tariffs":{"input":{"rate":rate},"output":"included","cache_read":"included","cache_write":"included",
            "input_audio":"included","input_other":"included","reasoning":"included","output_audio":"included","output_other":"included"}
        }]}]})
    };
    let dir = tempfile::tempdir().unwrap();
    let registry = CredentialRegistry::open(dir.path()).unwrap();
    let mut accounts = registry.accounts_changed.subscribe();
    let account_id = registry.fixture_copilot("fixture-subject").unwrap();
    assert!(accounts.has_changed().unwrap());
    accounts.borrow_and_update();
    let root: RootConfig = serde_json::from_value(json!({"providers":{
        "gateway-a": provider, "gateway-b": provider,
        "copilot":{"kind":"copilot","accounts":[account_id]}
    },"pricing":{"overrides":{
        "gateway-a/gpt-5":[rule("gateway-a","1")],"gateway-b/gpt-5":[rule("gateway-b","2")],
        "copilot/gpt-5":[rule("copilot","3")]
    }}}))
    .unwrap();
    let origin = |id: &str| {
        registry
            .save_key(id.into(), Some(format!("fixture-{id}")))
            .unwrap();
        registry
            .model(
                &root,
                &format!("{id}/gpt-5"),
                &ThreadId::new("owner-thread"),
            )
            .unwrap()[0]
            .adapter()
            .profile()
            .route
            .origin
            .clone()
    };
    let a = origin("gateway-a");
    let b = origin("gateway-b");
    assert_eq!(a.endpoint_or_deployment, b.endpoint_or_deployment);
    assert_eq!(a.account.as_deref(), Some("gateway-a"));
    assert_eq!(b.account.as_deref(), Some("gateway-b"));
    assert!(!a.is_compatible_with(&b));
    let catalog = owlagent::prices::bundled().with_overlay(registry.price_overlay(&root).unwrap());
    let served = origin("copilot");
    assert_eq!(served.account.as_deref(), Some("fixture-subject"));
    assert_ne!(served.account.as_deref(), Some(account_id.as_str()));
    let time = time::OffsetDateTime::now_utc();
    let input = |origin: ProviderOrigin| ModelCostInput {
        selected_model_id: None,
        provider: origin.adapter.clone(),
        model: "gpt-5".into(),
        origin,
        request_start: time,
        response_at: time,
        usage: Usage {
            input_tokens: Some(1_000_000),
            output_tokens: Some(0),
            ..Usage::default()
        },
        price_context: PriceContext::default(),
    };
    for (route, expected) in [(a, "1"), (b, "2"), (served.clone(), "3")] {
        let quote = catalog.evaluate(&input(route));
        assert!(
            matches!(quote, ModelCostQuote::Applied { amount, .. } if amount.to_string() == expected),
            "{quote:?}"
        );
    }
    registry
        .logout(SubscriptionKind::Copilot, &account_id)
        .unwrap();
    assert!(accounts.has_changed().unwrap());
    let catalog = owlagent::prices::bundled().with_overlay(registry.price_overlay(&root).unwrap());
    assert!(!matches!(
        catalog.evaluate(&input(served)),
        ModelCostQuote::Applied { .. }
    ));
}
