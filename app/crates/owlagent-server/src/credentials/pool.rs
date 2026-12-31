use super::{AccountMeta, copilot_file::BindingMode, metadata};
use crate::config::{GroupStrategy, ModelPreset, PoolStrategy, SubscriptionGroup};
use owlagent::{
    Model, ModelBinding, ModelProfile, SafeFailure, ThreadId,
    core::{ErrorKind, PrivateNetworkAccess},
    model::{
        CancellationToken, DispatchDisposition, DispatchError, EgressPolicy, EstablishError,
        GenerationAdmission, GenerationPath, ModelAdapter, ModelFuture, ModelStream,
        ModelStreamRequest, NewGenerationReason, PreparedModelRequest, PrimaryFailureKind,
        Rejection, Transport, establish,
    },
};
use owlagent_protocol::AccountHealth;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use time::{Duration, OffsetDateTime};

#[derive(Clone, Copy)]
enum Health {
    Reauthenticate,
    Cooldown(OffsetDateTime),
}

pub(super) struct PoolScheduler {
    state: Mutex<State>,
    salt: uuid::Uuid,
}

impl Default for PoolScheduler {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            salt: uuid::Uuid::new_v4(),
        }
    }
}

struct State {
    cursors: HashMap<String, usize>,
    sticky: lru::LruCache<(String, ThreadId), String>,
    health: HashMap<String, (u64, Health)>,
    enabled: HashMap<String, bool>,
    quota_exhausted: HashMap<String, (u64, i64)>,
    copilot: BindingMode<String>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            cursors: HashMap::new(),
            sticky: lru::LruCache::new(std::num::NonZeroUsize::new(1_024).unwrap()),
            health: HashMap::new(),
            enabled: HashMap::new(),
            quota_exhausted: HashMap::new(),
            copilot: BindingMode::default(),
        }
    }
}

impl State {
    fn health(
        &self,
        account: &AccountMeta,
        now: OffsetDateTime,
    ) -> (AccountHealth, Option<OffsetDateTime>) {
        if !self
            .enabled
            .get(&account.account_id)
            .copied()
            .unwrap_or(account.enabled)
        {
            return (AccountHealth::Disabled, None);
        }
        if self
            .health
            .get(&account.account_id)
            .is_some_and(|(revision, _)| *revision != account.login_revision)
        {
            return (AccountHealth::ReauthRequired, None);
        }
        match self.health.get(&account.account_id) {
            Some((revision, health)) if *revision == account.login_revision => match health {
                Health::Reauthenticate => (AccountHealth::ReauthRequired, None),
                Health::Cooldown(until) if *until > now => (AccountHealth::Cooldown, Some(*until)),
                Health::Cooldown(_) => (AccountHealth::Healthy, None),
            },
            _ => (AccountHealth::Healthy, None),
        }
    }

    fn exhausted(&self, account: &AccountMeta, now: OffsetDateTime) -> bool {
        self.quota_exhausted
            .get(&account.account_id)
            .is_some_and(|(revision, until)| {
                *revision == account.login_revision && *until > now.unix_timestamp()
            })
    }
}

impl PoolScheduler {
    pub(super) fn forget_thread(&self, id: &str) {
        let mut state = self.state.lock().unwrap();
        let keys: Vec<_> = state
            .sticky
            .iter()
            .filter(|((_, thread), _)| thread.as_str() == id)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            state.sticky.pop(&key);
        }
    }

    pub fn health(
        &self,
        account: &AccountMeta,
        now: OffsetDateTime,
    ) -> (AccountHealth, Option<OffsetDateTime>) {
        self.state.lock().unwrap().health(account, now)
    }

    pub fn reauthenticate(&self, account: &AccountMeta) {
        self.record(account, Health::Reauthenticate);
    }

    pub fn last_login_revision(&self, account: &str) -> u64 {
        self.state
            .lock()
            .unwrap()
            .health
            .get(account)
            .map_or(0, |(revision, _)| *revision)
    }

    pub fn reset(&self, account: &AccountMeta) {
        // Keep this fence after logout: an old Run can still report health for its binding.
        let mut state = self.state.lock().unwrap();
        state
            .enabled
            .insert(account.account_id.clone(), account.enabled);
        state.quota_exhausted.remove(&account.account_id);
        state.health.insert(
            account.account_id.clone(),
            (
                account.login_revision,
                Health::Cooldown(OffsetDateTime::UNIX_EPOCH),
            ),
        );
    }

    pub fn select_copilot(&self, binding: BindingMode<&owlagent_protocol::CopilotSelection>) {
        self.state.lock().unwrap().copilot = match binding {
            BindingMode::Legacy => BindingMode::Legacy,
            BindingMode::Unbound => BindingMode::Unbound,
            BindingMode::Selected(selection) => BindingMode::Selected(selection.account_id.clone()),
        };
    }

    pub fn enabled(&self, account: &str, enabled: bool) {
        self.state
            .lock()
            .unwrap()
            .enabled
            .insert(account.into(), enabled);
    }

    pub fn quota(&self, account: &AccountMeta, exhausted_until: Option<i64>) {
        let mut state = self.state.lock().unwrap();
        if state
            .health
            .get(&account.account_id)
            .is_some_and(|(rev, _)| *rev == account.login_revision)
        {
            if let Some(until) = exhausted_until {
                state
                    .quota_exhausted
                    .insert(account.account_id.clone(), (account.login_revision, until));
            } else {
                state.quota_exhausted.remove(&account.account_id);
            }
        }
    }

    pub fn group<'a>(
        &self,
        id: &str,
        model: &str,
        group: &SubscriptionGroup,
        accounts: Vec<(&'a AccountMeta, u16)>,
    ) -> Vec<&'a AccountMeta> {
        let state = self.state.lock().unwrap();
        let now = OffsetDateTime::now_utc();
        let mut candidates: Vec<_> = accounts
            .into_iter()
            .filter_map(|(account, weight)| {
                let exhausted = state.exhausted(account, now);
                if state.health(account, now).0 != AccountHealth::Healthy
                    || exhausted && !group.allow_credits
                {
                    return None;
                }
                let score = if group.strategy == GroupStrategy::Weighted {
                    let digest = crate::checkpoint::hash(
                        format!(
                            "{}\0{id}\0{model}\0{}\0{}",
                            self.salt, account.account_id, account.login_revision
                        )
                        .as_bytes(),
                    );
                    let sample =
                        u32::from_str_radix(&digest[..8], 16).expect("digest is hexadecimal");
                    let uniform = (f64::from(sample) + 1.0) / (f64::from(u32::MAX) + 2.0);
                    -uniform.ln() / f64::from(weight)
                } else {
                    0.0
                };
                Some((account, exhausted, score))
            })
            .collect();
        candidates.sort_by(|left, right| left.1.cmp(&right.1).then(left.2.total_cmp(&right.2)));
        candidates
            .into_iter()
            .map(|(account, _, _)| account)
            .collect()
    }

    fn record(&self, account: &AccountMeta, health: Health) {
        let mut state = self.state.lock().unwrap();
        if let Some((revision, current)) = state.health.get_mut(&account.account_id)
            && *revision == account.login_revision
            && !matches!(*current, Health::Reauthenticate)
        {
            *current = health;
        }
    }

    pub fn select<'a>(
        &self,
        provider: &str,
        thread: Option<&ThreadId>,
        strategy: PoolStrategy,
        mut accounts: Vec<&'a AccountMeta>,
        now: OffsetDateTime,
    ) -> Vec<&'a AccountMeta> {
        let mut state = self.state.lock().unwrap();
        accounts.retain(|a| state.health(a, now).0 == AccountHealth::Healthy);
        if accounts.is_empty() || strategy == PoolStrategy::Ordered {
            return accounts;
        }
        let Some(thread) = thread else {
            return accounts;
        };
        let key = (provider.to_owned(), thread.clone());
        let position = state.sticky.get(&key).and_then(|id| {
            accounts
                .iter()
                .position(|account| &account.account_id == id)
        });
        let first = position.unwrap_or_else(|| {
            let cursor = state.cursors.entry(provider.into()).or_default();
            let index = *cursor % accounts.len();
            *cursor = cursor.wrapping_add(1);
            index
        });
        accounts.rotate_left(first);
        state.sticky.put(key, accounts[0].account_id.clone());
        accounts
    }

    pub fn candidate(
        self: &Arc<Self>,
        binding: &ModelBinding<'static>,
        scope: PoolScope,
        account: AccountMeta,
        preset: Option<&ModelPreset>,
    ) -> anyhow::Result<ModelCandidate> {
        let ModelAdapter::Unary(model) = binding.adapter().clone() else {
            anyhow::bail!("subscription pool requires a unary model");
        };
        let family = &model.profile().route.origin.api_family;
        let profile = metadata::enrich(model.profile().clone(), family, preset);
        let tracked = Arc::new(Tracked {
            pool: self.clone(),
            scope,
            account,
            profile,
            model,
            remaining: None,
        });
        Ok(ModelCandidate {
            binding: ModelBinding::new(tracked.clone(), binding.egress().clone()),
            tracked: Some(tracked),
        })
    }
}

pub(crate) struct ModelCandidate {
    pub binding: ModelBinding<'static>,
    tracked: Option<Arc<Tracked>>,
}

impl From<ModelBinding<'static>> for ModelCandidate {
    fn from(binding: ModelBinding<'static>) -> Self {
        Self {
            binding,
            tracked: None,
        }
    }
}

impl ModelCandidate {
    // Freeze the authorized suffix only after checkpoint promotion and compatibility filtering.
    pub(crate) fn with_fallback_order(candidates: Vec<Self>) -> Vec<ModelBinding<'static>> {
        let accounts: Arc<[Option<AccountMeta>]> = candidates
            .iter()
            .map(|candidate| {
                candidate
                    .tracked
                    .as_ref()
                    .map(|tracked| tracked.account.clone())
            })
            .collect();
        candidates
            .into_iter()
            .enumerate()
            .map(|(index, candidate)| {
                if let Some(tracked) = candidate.tracked
                    && tracked.scope.group_credits == Some(true)
                {
                    let mut tracked = (*tracked).clone();
                    tracked.remaining = Some((accounts.clone(), index + 1));
                    ModelBinding::new(Arc::new(tracked), candidate.binding.egress().clone())
                } else {
                    candidate.binding
                }
            })
            .collect()
    }
}

/// Preserve the checkpoint route without using the retired or paused credential.
/// The SDK establishes a local pre-dispatch refusal and owns any resulting fallback.
pub(crate) fn unavailable_model(profile: ModelProfile) -> ModelBinding<'static> {
    ModelBinding::new(Arc::new(UnavailableModel(profile)), EgressPolicy::LocalOnly)
}

struct UnavailableModel(ModelProfile);

impl Model for UnavailableModel {
    fn profile(&self) -> &ModelProfile {
        &self.0
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish(
            &self.0,
            request,
            admission,
            cancel,
            Transport::Http,
            |_| async {
                Err(DispatchError::new(
                    SafeFailure::new(
                        ErrorKind::CapabilityOrLifecycle,
                        "checkpoint_route_unavailable",
                        "The checkpoint's provider route is unavailable",
                    ),
                    DispatchDisposition::Rejected(Rejection::Availability),
                ))
            },
        ))
    }
}

#[derive(Clone)]
pub(super) struct PoolScope {
    pub provider: String,
    pub thread: ThreadId,
    pub strategy: PoolStrategy,
    pub cooldown_seconds: u64,
    pub group_credits: Option<bool>,
}

#[derive(Clone)]
struct Tracked {
    pool: Arc<PoolScheduler>,
    scope: PoolScope,
    account: AccountMeta,
    profile: ModelProfile,
    model: Arc<dyn Model>,
    remaining: Option<(Arc<[Option<AccountMeta>]>, usize)>,
}

fn can_use_quota(
    state: &State,
    now: OffsetDateTime,
    account: &AccountMeta,
    credits: Option<bool>,
    remaining: &[Option<AccountMeta>],
) -> bool {
    !state.exhausted(account, now)
        || (credits != Some(false)
            && !remaining.iter().flatten().any(|other| {
                state.health(other, now).0 == AccountHealth::Healthy && !state.exhausted(other, now)
            }))
}

impl Model for Tracked {
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    fn private_network_access(&self) -> Option<PrivateNetworkAccess> {
        self.model.private_network_access()
    }

    fn repair_projection(
        &self,
        original: &PreparedModelRequest,
        rejection: Rejection,
    ) -> Option<PreparedModelRequest> {
        self.model.repair_projection(original, rejection)
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(async move {
            let eligible = {
                let state = self.pool.state.lock().unwrap();
                let now = OffsetDateTime::now_utc();
                state.health(&self.account, now).0 == AccountHealth::Healthy
                    && (self.account.provider != owlagent_protocol::SubscriptionKind::Copilot
                        || match &state.copilot {
                            BindingMode::Legacy => true,
                            BindingMode::Unbound => false,
                            BindingMode::Selected(id) => id == &self.account.account_id,
                        })
                    && {
                        let remaining = if matches!(
                            request.path,
                            GenerationPath::NewGeneration(
                                NewGenerationReason::Primary
                                    | NewGenerationReason::Recovery
                                    | NewGenerationReason::Fallback
                                    | NewGenerationReason::ExactRepair
                                    | NewGenerationReason::Trim
                                    | NewGenerationReason::OutputRetry
                                    | NewGenerationReason::Compaction
                            )
                        ) {
                            self.remaining
                                .as_ref()
                                .map_or(&[][..], |(accounts, start)| &accounts[*start..])
                        } else {
                            &[]
                        };
                        can_use_quota(
                            &state,
                            now,
                            &self.account,
                            self.scope.group_credits,
                            remaining,
                        )
                    }
            };
            if !eligible {
                return UnavailableModel(self.profile.clone())
                    .stream(request, admission, cancel)
                    .await;
            }
            let result = self.model.stream(request, admission, cancel).await;
            match &result {
                Ok(_) if self.scope.strategy == PoolStrategy::RoundRobin => {
                    let mut state = self.pool.state.lock().unwrap();
                    let current = state
                        .health
                        .get(&self.account.account_id)
                        .is_some_and(|(revision, _)| *revision == self.account.login_revision);
                    if current
                        && state.health(&self.account, OffsetDateTime::now_utc()).0
                            == AccountHealth::Healthy
                    {
                        state.sticky.put(
                            (self.scope.provider.clone(), self.scope.thread.clone()),
                            self.account.account_id.clone(),
                        );
                    }
                }
                Err(error) => {
                    if error.failure.code == "oauth_reauthenticate"
                        || error.cause.is_some_and(|cause| {
                            cause.http_status == Some(401) && cause.kind == PrimaryFailureKind::Auth
                        })
                    {
                        self.pool.reauthenticate(&self.account);
                    } else if error
                        .cause
                        .is_some_and(|cause| cause.kind == PrimaryFailureKind::Quota)
                    {
                        let seconds = i64::try_from(self.scope.cooldown_seconds.min(86_400))
                            .unwrap_or(86_400);
                        self.pool.record(
                            &self.account,
                            Health::Cooldown(
                                OffsetDateTime::now_utc() + Duration::seconds(seconds),
                            ),
                        );
                    }
                }
                _ => (),
            }
            result
        })
    }
}

#[cfg(test)]
fn fixture_account(id: &str) -> AccountMeta {
    AccountMeta {
        account_id: id.into(),
        provider: owlagent_protocol::SubscriptionKind::Codex,
        subject: id.into(),
        label: id.into(),
        enabled: true,
        source: owlagent_protocol::AccountOrigin::Native,
        login_revision: 1,
        updated_at: String::new(),
        registered_at: String::new(),
    }
}

#[test]
fn an_exhausted_account_yields_only_to_eligible_routes_remaining_in_this_run() {
    let [a, b, c] = ["a", "b", "c"].map(fixture_account);
    let pool = PoolScheduler::default();
    for known in [&a, &b, &c] {
        pool.reset(known);
    }
    let now = OffsetDateTime::now_utc();
    let until = (now + Duration::minutes(5)).unix_timestamp();
    let remaining = [Some(b.clone()), Some(c.clone())];
    let can_use = |account, credits, remaining| {
        can_use_quota(
            &pool.state.lock().unwrap(),
            now,
            account,
            credits,
            remaining,
        )
    };
    assert!(can_use(&a, Some(true), &remaining[..]));
    pool.quota(&a, Some(until));
    assert!(!can_use(&a, Some(true), &remaining[..]));
    pool.quota(&b, Some(until));
    assert!(!can_use(&b, Some(true), &remaining[1..]));
    let mut replacement = c.clone();
    replacement.login_revision += 1;
    pool.reset(&replacement);
    assert!(can_use(&b, Some(true), &remaining[1..]));
    assert!(!can_use(&b, Some(false), &[]));
}

#[tokio::test]
async fn compaction_does_not_dispatch_on_credits_while_an_included_route_remains() {
    use owlagent::{
        core::{
            CanonicalHistory, ContributionKey, HistoryScope, LineageId, ModelAttemptId, ResponseId,
            RunId, UsageId, UsageRecordId,
        },
        harness::testing::TestHost,
        model::{
            DispatchEvidence, GenerationBinding, GenerationLimits, ProjectionOptions, Support,
            prepare,
            testing::{ScriptedModel, fixture_profile},
        },
    };
    let pool = Arc::new(PoolScheduler::default());
    let [a, b] = ["a", "b"].map(fixture_account);
    let scope = PoolScope {
        provider: "codex".into(),
        thread: ThreadId::new("thread"),
        strategy: PoolStrategy::Ordered,
        cooldown_seconds: 60,
        group_credits: Some(true),
    };
    let candidate = |account: &AccountMeta| {
        pool.reset(account);
        let mut profile = fixture_profile();
        profile.capabilities.http = Support::Yes;
        profile.route.origin.account = Some(account.account_id.clone());
        let upstream = Arc::new(ScriptedModel::from_steps([Vec::new()]).with_profile(profile));
        let binding = ModelBinding::new(upstream.clone(), EgressPolicy::LocalOnly);
        (
            pool.candidate(&binding, scope.clone(), account.clone(), None)
                .unwrap(),
            upstream,
        )
    };
    let (primary, provider) = candidate(&a);
    let (fallback, _) = candidate(&b);
    let bindings = ModelCandidate::with_fallback_order(vec![primary, fallback]);
    let model = bindings[0].adapter().unary().unwrap();
    let profile = model.profile();
    let request = |id: &str| ModelStreamRequest {
        prepared: prepare(
            &CanonicalHistory {
                scope: HistoryScope {
                    thread_id: scope.thread.clone(),
                    lineage_id: LineageId::new("lineage"),
                },
                messages: Vec::new(),
            },
            profile,
            ProjectionOptions {
                requested_id: profile.route.model_id.clone(),
                ..Default::default()
            },
        )
        .unwrap(),
        binding: GenerationBinding {
            run: RunId::new("run"),
            attempt: ModelAttemptId::new(id),
            response: ResponseId::new(id),
            route: profile.route.clone(),
            contribution: ContributionKey {
                usage_id: UsageId::new("usage"),
                record_id: UsageRecordId::new(id),
                response_ordinal: 0,
            },
        },
        path: GenerationPath::NewGeneration(NewGenerationReason::Compaction),
        limits: GenerationLimits::default(),
        authorize_reuse: None,
    };
    let host = TestHost::new(provider.clone());
    let reset = (OffsetDateTime::now_utc() + Duration::minutes(5)).unix_timestamp();
    pool.quota(&a, Some(reset));
    let Err(error) = model
        .stream(request("included-remains"), &host, CancellationToken::new())
        .await
    else {
        panic!("compaction dispatched on credits despite a remaining included route");
    };
    assert_eq!(error.rejection, Some(Rejection::Availability));
    assert_eq!(
        error.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert!(provider.received().is_empty());

    pool.quota(&b, Some(reset));
    model
        .stream(request("credits-only"), &host, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(provider.received().len(), 1);
}

#[test]
fn sticky_accounts_evict_the_least_recent_thread_and_forget_deleted_threads() {
    let pool = PoolScheduler::default();
    let account = fixture_account("a");
    let now = OffsetDateTime::now_utc();
    let use_thread = |provider: &str, thread: &str| {
        pool.select(
            provider,
            Some(&ThreadId::new(thread)),
            PoolStrategy::RoundRobin,
            vec![&account],
            now,
        );
    };
    for id in 0..1024 {
        use_thread("codex", &format!("thread_{id}"));
    }
    use_thread("codex", "thread_0");
    use_thread("codex", "thread_latest");
    {
        let state = pool.state.lock().unwrap();
        assert_eq!(state.sticky.len(), 1024);
        assert!(
            state
                .sticky
                .contains(&("codex".into(), ThreadId::new("thread_0")))
        );
        assert!(
            !state
                .sticky
                .contains(&("codex".into(), ThreadId::new("thread_1")))
        );
    }
    use_thread("grok", "thread_0");
    pool.forget_thread("thread_0");
    assert!(
        pool.state
            .lock()
            .unwrap()
            .sticky
            .iter()
            .all(|((_, id), _)| id.as_str() != "thread_0")
    );
}
