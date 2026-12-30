use super::{
    AccessGrantSource, AtomicStore, CredentialScope, CredentialSet, OAuthClient, OAuthError,
    OAuthSource, OAuthTarget, RefreshFailure, Replacement, RotationOwner, SingleOwnerStore,
    chatgpt, codex, copilot,
    google_ai_plan::{self as google, Registration},
    grok,
    identity::{payload, subject},
    protocol::{LoginError, expiry, required, send},
};
use crate::{
    CancellationToken, ConnectionError, DiscoveredModel, ModelProfile, Support, Transport,
    adapters::{
        TransportLimits, env_profile,
        openai::{
            ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses, PromptCacheKeyPolicy,
            ResponsesOptions,
        },
    },
    discovery::{DEADLINE, read_json, read_json_bounded},
};
use owlagent_core::SafeFailure;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(super) const OPENAI: &str = "https://auth.openai.com";
/// Secret extensions of the same credential generation. Only serialize to the Host's credential store.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum GrantDetails {
    Bearer,
    ChatGpt {
        id_token: Option<String>,
        scope: String,
    },
    Copilot {
        refresh_expires_at: Option<SystemTime>,
    },
    Grok {
        created_at: SystemTime,
    },
    Google {
        key: Vec<u8>,
        nonce: Option<String>,
        registration: String,
        refresh_expires_at: Option<SystemTime>,
    },
}
impl CredentialSet {
    /// Restore the private extension persisted with this exact credential generation.
    #[must_use]
    pub fn with_details(mut self, details: GrantDetails) -> Self {
        self.details = details;
        self
    }
}
pub(super) fn scope(
    family: &str,
    persistence: String,
    issuer: String,
    account: String,
    application: String,
) -> CredentialScope {
    CredentialScope {
        provider_family: family.into(),
        persistence,
        issuer,
        account,
        application,
        tenant: None,
    }
}
pub(super) fn indefinite() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(253_402_300_799)
}
pub(super) fn jwt_expiry(token: &str) -> SystemTime {
    payload(token)
        .ok()
        .and_then(|v| v["exp"].as_u64())
        .and_then(|exp| UNIX_EPOCH.checked_add(Duration::from_secs(exp.saturating_sub(30))))
        .unwrap_or_else(indefinite)
}
pub(super) enum Store {
    Sdk(Arc<dyn SingleOwnerStore>),
    Atomic(Arc<dyn AtomicStore>),
}
pub(super) struct Grant {
    client: OAuthClient,
    registration: Option<Registration>,
}
impl Grant {
    pub(super) fn validate(&self, set: &CredentialSet) -> Result<(), OAuthError> {
        match (set.scope.provider_family.as_str(), &set.details) {
            ("codex", GrantDetails::Bearer)
            | ("copilot", GrantDetails::Copilot { .. })
            | ("grok", GrantDetails::Grok { .. }) => Ok(()),
            ("chatgpt", GrantDetails::ChatGpt { scope, id_token }) => {
                if !scope.split_whitespace().any(|s| s == chatgpt::PLAN) {
                    return Err(OAuthError::ReconsentRequired);
                }
                if let Some(id) = id_token
                    && payload(id).map_err(|_| OAuthError::Incompatible)?["sub"]
                        != set.scope.account
                {
                    return Err(OAuthError::Incompatible);
                }
                Ok(())
            }
            (
                "google-ai-plan",
                GrantDetails::Google {
                    registration,
                    refresh_expires_at,
                    ..
                },
            ) if self
                .registration
                .as_ref()
                .is_some_and(|reg| reg.binding() == *registration) =>
            {
                if refresh_expires_at.is_some_and(|t| t <= SystemTime::now()) {
                    return Err(OAuthError::Reauthenticate);
                }
                Ok(())
            }
            _ => Err(OAuthError::Incompatible),
        }
    }
    pub(super) async fn refresh(
        &self,
        set: &CredentialSet,
    ) -> Result<(Replacement, GrantDetails), RefreshFailure> {
        let scope = &set.scope;
        let token = set.refresh_token().ok_or(RefreshFailure::Rejected)?;
        if let GrantDetails::Google {
            refresh_expires_at, ..
        }
        | GrantDetails::Copilot { refresh_expires_at } = &set.details
            && refresh_expires_at.is_some_and(|t| t <= SystemTime::now())
        {
            return Err(RefreshFailure::Rejected);
        }
        let mut fields = vec![
            ("client_id", scope.application.as_str()),
            ("refresh_token", token),
            ("grant_type", "refresh_token"),
        ];
        let discovered;
        let url = match &set.details {
            GrantDetails::Bearer => codex::TOKEN,
            GrantDetails::ChatGpt { .. } => {
                fields.push(("resource", chatgpt::RESOURCE));
                chatgpt::TOKEN
            }
            GrantDetails::Copilot { .. } => copilot::TOKEN,
            GrantDetails::Google { .. } => {
                return google::refresh(
                    &self.client,
                    self.registration
                        .as_ref()
                        .ok_or(RefreshFailure::Incompatible)?,
                    set,
                    token,
                )
                .await
                .map_err(classify);
            }
            GrantDetails::Grok { .. } => {
                discovered = grok::discover(&self.client, &scope.issuer)
                    .await
                    .map_err(|_| RefreshFailure::RefreshNotDispatched)?;
                required(&discovered, "token_endpoint")
                    .map_err(|_| RefreshFailure::RefreshNotDispatched)?
            }
        };
        let request = self
            .client
            .form(url, &fields)
            .map_err(|_| RefreshFailure::RefreshNotDispatched)?;
        let response = send(request).await.map_err(classify)?;
        if matches!(set.details, GrantDetails::ChatGpt { .. })
            && matches!(
                response.body["error"].as_str(),
                Some(
                    "invalid_refresh_token"
                        | "token_expired"
                        | "refresh_token_expired"
                        | "refresh_token_invalidated"
                        | "refresh_token_reused"
                )
            )
        {
            return Err(RefreshFailure::Rejected);
        }
        let doc = response.success().map_err(classify)?;
        self.decode(set, &doc).await.map_err(classify)
    }
    async fn decode(
        &self,
        set: &CredentialSet,
        doc: &Value,
    ) -> Result<(Replacement, GrantDetails), LoginError> {
        let scope = &set.scope;
        let access = required(doc, "access_token")?;
        let mut expires = doc
            .get("expires_in")
            .map(expiry)
            .transpose()?
            .unwrap_or_else(|| jwt_expiry(access));
        let details = match &set.details {
            GrantDetails::Bearer => {
                let claims = doc["id_token"]
                    .as_str()
                    .and_then(|v| payload(v).ok())
                    .unwrap_or_default();
                if codex::account(doc, &claims).is_some_and(|id| id != scope.account) {
                    return Err(LoginError::Identity);
                }
                GrantDetails::Bearer
            }
            GrantDetails::ChatGpt {
                id_token,
                scope: previous,
            } => {
                let id = if doc.get("id_token").is_some() {
                    let id = required(doc, "id_token")?;
                    if subject(&payload(id)?, &[OPENAI], &scope.application, None)? != scope.account
                    {
                        return Err(LoginError::Identity);
                    }
                    Some(id.into())
                } else {
                    id_token.clone()
                };
                let granted = doc
                    .get("scope")
                    .map_or(Ok(previous.as_str()), |_| required(doc, "scope"))?;
                if !granted.split_whitespace().any(|s| s == chatgpt::PLAN) {
                    return Err(LoginError::ReconsentRequired);
                }
                GrantDetails::ChatGpt {
                    id_token: id,
                    scope: granted.into(),
                }
            }
            GrantDetails::Copilot { .. } => {
                required(doc, "refresh_token")?;
                expires = expiry(&doc["expires_in"])?;
                if copilot::login(&self.client, access).await? != scope.account {
                    return Err(LoginError::Identity);
                }
                GrantDetails::Copilot {
                    refresh_expires_at: doc
                        .get("refresh_token_expires_in")
                        .map(expiry)
                        .transpose()?,
                }
            }
            GrantDetails::Grok { .. } => {
                expires = expiry(&doc["expires_in"])?;
                if grok::principal(doc).is_some_and(|id| id != scope.account) {
                    return Err(LoginError::Identity);
                }
                set.details.clone()
            }
            GrantDetails::Google { .. } => return Err(LoginError::Invalid),
        };
        Ok((replacement(doc, expires, set)?, details))
    }
}
fn classify(e: LoginError) -> RefreshFailure {
    match e {
        LoginError::Identity => RefreshFailure::Incompatible,
        LoginError::ReconsentRequired => RefreshFailure::ReconsentRequired,
        LoginError::Reauthenticate => RefreshFailure::Rejected,
        _ => RefreshFailure::Uncertain,
    }
}
pub(super) fn replacement(
    doc: &Value,
    expires_at: SystemTime,
    set: &CredentialSet,
) -> Result<Replacement, LoginError> {
    let scope = &set.scope;
    for (key, expected) in [
        ("issuer", &scope.issuer),
        ("iss", &scope.issuer),
        ("application", &scope.application),
        ("client_id", &scope.application),
        ("account_id", &scope.account),
        ("account", &scope.account),
    ] {
        if doc.get(key).is_some_and(|v| v != expected.as_str()) {
            return Err(LoginError::Identity);
        }
    }
    let refresh_token = if doc["refresh_token"].is_null() {
        None
    } else {
        Some(required(doc, "refresh_token")?.into())
    };
    Ok(Replacement {
        access_token: required(doc, "access_token")?.into(),
        refresh_token,
        expires_at,
    })
}

/// Share this handle across account calls, discovery and all models using one grant.
#[derive(Clone)]
pub struct Subscription {
    client: OAuthClient,
    owner: Arc<RotationOwner>,
    prompt_cache_key: Option<PromptCacheKeyPolicy>,
}

pub(super) enum QuotaEndpoint {
    Codex,
    Copilot,
}

impl Subscription {
    pub(super) fn bind_copilot_access_only(
        client: OAuthClient,
        scope: CredentialScope,
        source: Arc<dyn AccessGrantSource>,
    ) -> Result<Self, OAuthError> {
        if scope.issuer != copilot::ISSUER || scope.provider_family != "copilot" {
            return Err(OAuthError::Incompatible);
        }
        let owner = RotationOwner::access_only(scope, source, DEADLINE)?;
        Ok(Self {
            client,
            owner,
            prompt_cache_key: None,
        })
    }

    /// Apply a request-body cache-key policy without changing account or session routing.
    /// `Auto` derives a key on the supported Responses subscriptions. Chat routes
    /// without known cache-key support continue to omit it.
    #[must_use]
    pub const fn with_prompt_cache_policy(mut self, policy: PromptCacheKeyPolicy) -> Self {
        self.prompt_cache_key = Some(policy);
        self
    }

    pub(super) async fn quota<T: serde::de::DeserializeOwned>(
        &self,
        kind: QuotaEndpoint,
    ) -> Result<T, ConnectionError> {
        let (family, raw) = match kind {
            QuotaEndpoint::Codex => ("codex", "https://chatgpt.com/backend-api/wham/usage"),
            QuotaEndpoint::Copilot => ("copilot", "https://api.github.com/copilot_internal/user"),
        };
        if self.family() != family {
            return Err(ConnectionError::Invalid);
        }
        tokio::time::timeout(DEADLINE, async {
            let url = self.client.url(raw).map_err(|_| ConnectionError::Invalid)?;
            let mut rejected = None;
            loop {
                let grant = self
                    .owner
                    .grant(rejected, CancellationToken::new())
                    .await
                    .map_err(|_| ConnectionError::Rejected)?;
                let mut headers = super::grant_headers(&self.owner, &grant)
                    .map_err(|_| ConnectionError::Invalid)?;
                if family == "copilot" {
                    let mut token = reqwest::header::HeaderValue::from_str(&format!(
                        "token {}",
                        grant.access_token()
                    ))
                    .map_err(|_| ConnectionError::Invalid)?;
                    token.set_sensitive(true);
                    headers.insert(reqwest::header::AUTHORIZATION, token);
                }
                let response = self
                    .client
                    .http
                    .get(url.clone())
                    .headers(headers)
                    .header("accept", "application/json")
                    .header(
                        "user-agent",
                        concat!("owlagent/", env!("CARGO_PKG_VERSION")),
                    )
                    .send()
                    .await
                    .map_err(|_| ConnectionError::Transport)?;
                if response.status() == reqwest::StatusCode::UNAUTHORIZED {
                    self.owner.note_access_rejection(grant.generation);
                    if rejected.is_none() {
                        rejected = Some(grant.generation);
                        continue;
                    }
                }
                if !response.status().is_success() {
                    return Err(ConnectionError::Rejected);
                }
                let body = read_json_bounded(response, 512 * 1024).await?;
                return serde_json::from_value(body).map_err(|_| ConnectionError::Malformed);
            }
        })
        .await
        .map_err(|_| ConnectionError::Timeout)?
    }

    pub(super) fn bind(
        client: OAuthClient,
        scope: CredentialScope,
        store: Store,
        family: &str,
        registration: Option<Registration>,
    ) -> Result<Self, OAuthError> {
        let valid = match family {
            "codex" => scope.issuer == OPENAI && scope.application == codex::CLIENT,
            "chatgpt" => scope.issuer == OPENAI && scope.application != "dynamic_agent_client",
            "copilot" => scope.issuer == copilot::ISSUER,
            "grok" => client
                .url(&format!(
                    "{}/.well-known/openid-configuration",
                    scope.issuer
                ))
                .is_ok(),
            "google-ai-plan" => {
                scope.issuer == google::ISSUER
                    && registration.as_ref().is_some_and(|r| {
                        r.client_id == scope.application && !r.client_secret.is_empty()
                    })
            }
            _ => false,
        };
        if !valid || scope.provider_family != family {
            return Err(OAuthError::Incompatible);
        }
        let owner = RotationOwner::subscription(
            scope,
            store,
            Grant {
                client: client.clone(),
                registration,
            },
        )?;
        Ok(Self {
            client,
            owner,
            prompt_cache_key: None,
        })
    }
    fn family(&self) -> &str {
        &self.owner.scope().provider_family
    }
    fn route(
        &self,
        model: &str,
        api: &str,
        adapter: &str,
    ) -> Result<(ModelProfile, Arc<OAuthSource>), SafeFailure> {
        let url = self.client.url(api).map_err(|_| OAuthError::TargetDenied)?;
        let policy = self.client.policy();
        let mut profile = env_profile(model, adapter, self.family(), url.as_str());
        profile.route.origin.account = Some(self.owner.scope().account.clone());
        let caps = &mut profile.capabilities;
        caps.media_bytes = Support::Yes;
        let mut images =
            BTreeSet::from(["image/png".into(), "image/jpeg".into(), "image/webp".into()]);
        if self.family() != "grok" {
            images.insert("image/gif".into());
        }
        caps.image_mime = Some(images);
        if matches!(self.family(), "codex" | "chatgpt" | "google-ai-plan") {
            caps.document_mime = Some(["application/pdf".into()].into());
        }
        caps.parallel_tools = Support::Yes;
        caps.tool_choice = Support::Yes;
        if self.family() == "google-ai-plan" {
            caps.reasoning_control = Support::No;
            caps.thinking_control = Support::Yes;
        } else {
            caps.reasoning_control = Support::Yes;
        }
        let target = OAuthTarget::new(
            profile.route.origin.clone(),
            url.as_str(),
            Transport::Http,
            policy.allow_loopback_cleartext,
        )?;
        let source = OAuthSource::bind(self.owner.clone(), vec![target])?;
        Ok((profile, Arc::new(source)))
    }
    /// Create a fresh Responses adapter per live Run. The prepared history supplies the raw Thread ID.
    /// # Errors
    /// Rejects a non-Responses account or invalid model.
    pub fn responses(
        &self,
        model: &str,
        limits: TransportLimits,
    ) -> Result<OpenAiResponses, SafeFailure> {
        let api = match self.family() {
            "codex" => "https://chatgpt.com/backend-api/codex/responses",
            "chatgpt" => "https://api.openai.com/v1/responses",
            _ => return Err(OAuthError::TargetDenied.into()),
        };
        let (mut profile, auth) = self.route(model, api, "openai")?;
        profile.capabilities.request_local_instructions = Support::Yes;
        profile.capabilities.reasoning_replay = Support::Yes;
        if self.prompt_cache_key.is_some() {
            profile.capabilities.prompt_cache_key = Support::Yes;
        }
        let url = profile.route.origin.endpoint_or_deployment.clone();
        let adapter = OpenAiResponses::bind(
            profile,
            &url,
            ResponsesOptions {
                prompt_cache_key: self.prompt_cache_key.unwrap_or_default(),
                ..ResponsesOptions::default()
            },
            &self.client.policy(),
            limits,
            auth,
        )?;
        Ok(adapter.subscription(self.family() == "codex"))
    }
    /// # Errors
    /// Rejects a non-chat account or invalid model.
    pub fn chat_completions(
        &self,
        model: &str,
        limits: TransportLimits,
    ) -> Result<OpenAiChatCompletions, SafeFailure> {
        let api = match self.family() {
            "copilot" => "https://api.githubcopilot.com/chat/completions",
            "grok" => "https://api.x.ai/v1/chat/completions",
            _ => return Err(OAuthError::TargetDenied.into()),
        };
        let (profile, auth) = self.route(model, api, "openai")?;
        let url = profile.route.origin.endpoint_or_deployment.clone();
        OpenAiChatCompletions::bind(
            profile,
            &url,
            ChatCompletionsOptions {
                prompt_cache_key: self.prompt_cache_key.unwrap_or_default(),
                ..ChatCompletionsOptions::default()
            },
            &self.client.policy(),
            limits,
            auth,
        )
    }
    /// # Errors
    /// Rejects a foreign account or invalid model.
    pub fn interactions(
        &self,
        model: &str,
        limits: TransportLimits,
    ) -> Result<crate::adapters::google::GoogleAiPlan, SafeFailure> {
        if self.family() != "google-ai-plan" {
            return Err(OAuthError::TargetDenied.into());
        }
        let model = if model == "gemini-flash-lite-latest" {
            "gemini-3.5-flash-lite"
        } else {
            model
        };
        let (profile, auth) = self.route(
            model,
            "https://generativelanguage.googleapis.com/v1beta/interactions:createPerUserQuota",
            "google",
        )?;
        crate::adapters::google::GoogleAiPlan::bind(profile, &self.client.policy(), limits, auth)
    }
    pub(super) async fn discover(
        &self,
        family: &str,
    ) -> Result<Vec<DiscoveredModel>, ConnectionError> {
        if self.family() != family {
            return Err(ConnectionError::Invalid);
        }
        let chat = family == "chatgpt";
        let raw = if chat {
            "https://api.openai.com/v1/models"
        } else {
            "https://api.githubcopilot.com/models"
        };
        tokio::time::timeout(DEADLINE, async {
            let url = self.client.url(raw).map_err(|_| ConnectionError::Invalid)?;
            let mut rejected = None;
            let body = loop {
                let grant = self
                    .owner
                    .grant(rejected, CancellationToken::new())
                    .await
                    .map_err(|_| ConnectionError::Rejected)?;
                let mut req = self
                    .client
                    .http
                    .get(url.clone())
                    .bearer_auth(grant.access_token());
                if !chat {
                    req = req.headers(copilot::headers());
                }
                let response = req.send().await.map_err(|_| ConnectionError::Transport)?;
                if response.status().as_u16() == 401 && rejected.is_none() {
                    self.owner.note_access_rejection(grant.generation);
                    rejected = Some(grant.generation);
                    continue;
                }
                if !response.status().is_success() {
                    return Err(ConnectionError::Rejected);
                }
                break read_json(response).await?;
            };
            let mut seen = HashSet::new();
            let mut models = Vec::new();
            let list = if chat { "models" } else { "data" };
            for row in body[list].as_array().ok_or(ConnectionError::Malformed)? {
                let (id, label) = if chat {
                    if row["visibility"] != "list" {
                        continue;
                    }
                    ("slug", "display_name")
                } else {
                    if !row["supported_endpoints"]
                        .as_array()
                        .is_some_and(|a| a.iter().any(|v| v == "/chat/completions"))
                    {
                        continue;
                    }
                    ("id", "name")
                };
                let id = required(row, id).map_err(|_| ConnectionError::Malformed)?;
                if chat || seen.insert(id) {
                    models.push(DiscoveredModel {
                        id: id.into(),
                        display_name: row[label].as_str().map(str::to_owned),
                    });
                }
            }
            Ok(models)
        })
        .await
        .map_err(|_| ConnectionError::Timeout)?
    }
}

use crate::{HeaderPolicy, RequestSettings};
use std::collections::BTreeMap;
pub(crate) fn normalize(
    profile: &ModelProfile,
    mut settings: RequestSettings,
    mut policy: HeaderPolicy,
    mut headers: BTreeMap<String, String>,
) -> (RequestSettings, HeaderPolicy, BTreeMap<String, String>) {
    let family = profile.route.origin.api_family.as_str();
    if matches!(family, "codex" | "chatgpt") {
        settings.temperature = None;
        settings.max_output_tokens = None;
        if family == "codex" {
            let allowed = |name: &String, _: &mut String| {
                !matches!(
                    name.to_ascii_lowercase().as_str(),
                    "x-codex-turn-state" | "x-codex-routing-hint"
                )
            };
            policy.defaults.retain(allowed);
            headers.retain(allowed);
        }
    } else if family == "google-ai-plan" {
        policy.defaults.clear();
        headers.clear();
        if settings.thinking.as_deref() == Some("xhigh") {
            settings.thinking = Some("high".into());
        }
    }
    (settings, policy, headers)
}
