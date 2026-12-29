//! Only SDK subscriptions cross this boundary. Each clone shares the SDK's
//! single rotation owner with all model adapters and account discovery calls.
mod login;
pub(crate) mod store;
use crate::{
    checkpoint::hash,
    files,
    http::{ApiResult, Shared, fail, require},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode as Code,
    routing::{get, post},
};
use owlagent::{
    ModelBinding, ModelProfile, ThreadId,
    core::{PrivateNetworkAccess, ProviderOrigin},
    model::{
        ApiProvider, ModelCapabilities, ModelRoute, ProbeOptions, Support,
        adapters::{
            EndpointPolicy, StaticApiKey, TransportLimits,
            anthropic::{AnthropicMessages, MessagesOptions},
            google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
            openai::{
                ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses, ResponsesOptions,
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
use owlagent_protocol::{KeyInput, ModelRequest};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
};
use store::Account;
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
        .route(
            "/auth/keys/{key}",
            get(key_status).put(put_key).delete(delete_key),
        )
        .route("/auth/logout/{provider}/{account_id}", post(logout))
        .route("/auth/login/{provider}", post(login::start))
        .route("/auth/login/sessions/{id}/callback", post(login::callback))
        .route("/auth/login/sessions/{id}", get(login::status))
        .route("/models/probe", post(probe))
        .route("/models/discover", post(discover))
}
#[derive(Serialize, Deserialize, Clone)]
struct Keys {
    version: u32,
    keys: BTreeMap<String, String>,
}
#[derive(Serialize, Deserialize, Clone)]
struct Index {
    version: u32,
    installation: String,
    chatgpt_client: Option<String>,
    accounts: BTreeMap<String, String>,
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
    sessions: Mutex<BTreeMap<String, login::Session>>,
    #[cfg(test)]
    pub fixture: Mutex<Option<Arc<dyn owlagent::Model>>>,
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
    pub fn open(root: &FsPath) -> Result<Self> {
        Self::with_client(root, OAuthClient::new()?)
    }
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
        let index = if path.try_exists()? {
            store::read(&path)?
        } else {
            let index = Index {
                version: 1,
                installation: Uuid::new_v4().urn().to_string(),
                chatgpt_client: None,
                accounts: BTreeMap::new(),
            };
            store::write(&path, &index)?;
            index
        };
        ensure!(
            keys.version == 1 && index.version == 1,
            "unknown credential version"
        );
        let mut accounts = BTreeMap::new();
        for (id, provider) in &index.accounts {
            ensure!(
                id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()),
                "bad account id"
            );
            let a = Arc::new(Account::open(root.join(format!("oauth/{id}.json")))?);
            ensure!(account_id(provider, &a.scope()) == *id, "account mismatch");
            let sub = connect(client.clone(), provider, a.clone())?;
            accounts.insert(id.clone(), (a, sub));
        }
        Ok(Self {
            root,
            files: Mutex::new(StateFiles {
                index,
                keys,
                accounts,
            }),
            client,
            sessions: Mutex::default(),
            #[cfg(test)]
            fixture: Mutex::default(),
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
        Ok(())
    }
    fn install(
        &self,
        provider: &str,
        set: &CredentialSet,
        id_token: Option<String>,
        client_secret: Option<String>,
    ) -> Result<String> {
        let id = account_id(provider, set.scope());
        let mut f = self.files.lock().unwrap();
        require(!f.accounts.contains_key(&id), Code::CONFLICT)?;
        let a = Arc::new(Account::create(
            self.root.join(format!("oauth/{id}.json")),
            set,
            id_token,
            client_secret,
        )?);
        let subscription = connect(self.client.clone(), provider, a.clone())?;
        let mut idx = f.index.clone();
        idx.accounts.insert(id.clone(), provider.into());
        if provider == CHATGPT {
            idx.chatgpt_client = Some(set.scope().application.clone());
        }
        store::write(&self.root.join("oauth_accounts.json"), &idx)?;
        f.index = idx;
        f.accounts.insert(id.clone(), (a, subscription));
        Ok(id)
    }
    fn subscription(&self, kind: &str, auth: &Value) -> Result<Subscription> {
        let f = self.files.lock().unwrap();
        let id = auth["account_id"].as_str().ok_or_else(invalid)?;
        require(
            f.index.accounts.get(id).is_some_and(|p| p == kind),
            Code::NOT_FOUND,
        )?;
        let (a, s) = f.accounts.get(id).ok_or_else(invalid)?;
        // A concurrent refresh may have reserved the record. The shared SDK owner
        // joins the in-flight rotation or rejects a persisted orphan reservation.
        require(a.status() != "retired", Code::CONFLICT)?;
        Ok(s.clone())
    }
    fn api_key(&self, auth: &Value) -> Result<String> {
        if let Some(key) = auth["credential_ref"].as_str() {
            return self.key(key);
        }
        let var = auth["env"].as_str().ok_or_else(invalid)?;
        require(
            !var.starts_with("OWLAGENT_") && !var.contains(['\0', '=']),
            Code::BAD_REQUEST,
        )?;
        std::env::var(var).map_err(|_| invalid())
    }
    pub fn model(&self, m: &Value, _thread: &ThreadId) -> Result<ModelBinding<'static>> {
        #[cfg(test)]
        if let Some(f) = self.fixture.lock().unwrap().clone() {
            return Ok(ModelBinding::new(
                f,
                owlagent::model::EgressPolicy::LocalOnly,
            ));
        }
        let name = m["model"]
            .as_str()
            .or_else(|| m["model_id"].as_str())
            .ok_or_else(invalid)?;
        let auth = &m["auth"];
        let kind = auth["kind"].as_str().unwrap_or("api_key");
        let limits = TransportLimits::default();
        if kind != "api_key" {
            let sub = self.subscription(kind, auth)?;
            return match kind {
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
            .map_err(|_| invalid());
        }
        Self::static_model(m, name, &self.api_key(auth)?, limits)
    }
    fn static_model(
        m: &Value,
        name: &str,
        key: &str,
        limits: TransportLimits,
    ) -> Result<ModelBinding<'static>> {
        let policy = policy(m);
        let base = m["base_url"].as_str();
        let provider = provider(m)?;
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
                if m["api"] == "responses" {
                    ("openai", "responses", format!("{root}/responses"))
                } else {
                    ("openai", "chat", format!("{root}/chat/completions"))
                }
            }
        };
        let profile = static_profile(name, family, dialect, &url);
        let auth = Arc::new(
            match provider {
                ApiProvider::Google => StaticApiKey::header("x-goog-api-key", key),
                ApiProvider::Anthropic => StaticApiKey::header("x-api-key", key),
                _ => StaticApiKey::new(key),
            }
            .map_err(|_| invalid())?,
        );
        match provider {
            ApiProvider::Anthropic => AnthropicMessages::bind(
                profile,
                base,
                MessagesOptions::default(),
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
                ResponsesOptions::default(),
                &policy,
                limits,
                auth,
            )
            .map(OpenAiResponses::into_binding),
            _ => OpenAiChatCompletions::bind(
                profile,
                &url,
                ChatCompletionsOptions::default(),
                &policy,
                limits,
                auth,
            )
            .map(OpenAiChatCompletions::into_binding),
        }
        .map_err(|_| invalid())
    }
}
fn static_profile(name: &str, family: &str, dialect: &str, url: &str) -> ModelProfile {
    ModelProfile {
        route: ModelRoute {
            scope: family.into(),
            dialect: dialect.into(),
            model_id: name.into(),
            origin: ProviderOrigin {
                adapter: family.into(),
                api_family: dialect.into(),
                endpoint_or_deployment: url.into(),
                account: Some("static".into()),
                model: Some(name.into()),
                session: None,
            },
        },
        capabilities: ModelCapabilities {
            http: Support::Yes,
            function_tools: Support::Yes,
            native_json_schema: Support::Yes,
            instruction_roles: Some(
                [if family == "openai" {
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
fn provider(m: &Value) -> Result<ApiProvider> {
    match m["provider"].as_str() {
        Some("openai") => Ok(ApiProvider::OpenAi),
        Some("openai_compatible") => Ok(ApiProvider::OpenAiCompatible),
        Some("anthropic") => Ok(ApiProvider::Anthropic),
        Some("google") => Ok(ApiProvider::Google),
        Some("openrouter") => Ok(ApiProvider::OpenRouter),
        _ => Err(invalid()),
    }
}
fn policy(m: &Value) -> EndpointPolicy {
    let local = m["allow_loopback"] == true;
    EndpointPolicy {
        allow_loopback_cleartext: local,
        private_network_access: if local {
            PrivateNetworkAccess::AllowLocal
        } else {
            PrivateNetworkAccess::Deny
        },
        ..Default::default()
    }
}
async fn accounts(State(app): State<Shared>) -> Json<Value> {
    let f = app.credentials.files.lock().unwrap();
    let accounts = f.accounts.iter().map(|(id,(account,_))| {
        json!({"account_id":id, "provider":f.index.accounts[id], "status":account.status()})
    }).collect::<Vec<_>>();
    Json(json!({"accounts":accounts, "keys":f.keys.keys.keys().collect::<Vec<_>>()}))
}
async fn key_status(State(app): State<Shared>, Path(key): Path<String>) -> Json<Value> {
    Json(json!({"configured":app.credentials.key(&key).is_ok()}))
}
async fn put_key(
    State(app): State<Shared>,
    Path(key): Path<String>,
    Json(input): Json<KeyInput>,
) -> ApiResult<Code> {
    tokio::task::spawn_blocking(move || app.credentials.save_key(key, Some(input.api_key)))
        .await
        .context("key")??;
    Ok(Code::NO_CONTENT)
}
async fn delete_key(State(app): State<Shared>, Path(key): Path<String>) -> ApiResult<Code> {
    tokio::task::spawn_blocking(move || app.credentials.save_key(key, None))
        .await
        .context("key")??;
    Ok(Code::NO_CONTENT)
}
async fn logout(
    State(app): State<Shared>,
    Path((provider, id)): Path<(String, String)>,
) -> ApiResult<Code> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        let c = &app.credentials;
        let mut f = c.files.lock().unwrap();
        let mut idx = f.index.clone();
        require(idx.accounts.remove(&id) == Some(provider), Code::NOT_FOUND)?;
        store::write(&c.root.join("oauth_accounts.json"), &idx)?;
        f.index = idx;
        let (a, _) = f.accounts.remove(&id).context("account")?;
        a.logout()
    })
    .await
    .context("logout")??;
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
    let tree = app.config.borrow().tree.clone();
    let model = tree
        .get(&format!("models/{}", query.model_id))
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    let auth = &model["auth"];
    let kind = auth["kind"].as_str().unwrap_or("api_key");
    let registry = &app.credentials;
    let models = match kind {
        CHATGPT => chatgpt::discover_chatgpt_models(&registry.subscription(kind, auth)?).await,
        COPILOT => copilot::discover_copilot_models(&registry.subscription(kind, auth)?).await,
        "api_key" => {
            let policy = policy(model);
            let opts = ProbeOptions {
                base_url: model["base_url"].as_str().map(str::to_owned),
                allow_loopback_cleartext: policy.allow_loopback_cleartext,
                private_network_access: policy.private_network_access,
            };
            let key = registry.api_key(auth)?;
            if probe {
                probe_connection(provider(model)?, &key, &opts)
                    .await
                    .map(|()| vec![])
            } else {
                discover_models(provider(model)?, &key, &opts).await
            }
        }
        _ => return Err(invalid().into()),
    }
    .map_err(|_| fail(Code::BAD_GATEWAY))?;
    Ok(Json(if probe {
        json!({"ok":true})
    } else {
        json!({"models":models.into_iter().map(|model|json!({"id":model.id,"display_name":model.display_name})).collect::<Vec<_>>()})
    }))
}
