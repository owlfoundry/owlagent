use super::{AccountMeta, metadata};
use crate::config::{ModelPreset, PoolStrategy};
use owlagent::{
    Model, ModelBinding, ModelProfile, SafeFailure, ThreadId,
    core::{ErrorKind, PrivateNetworkAccess},
    model::{
        CancellationToken, DispatchDisposition, DispatchError, EgressPolicy, EstablishError,
        GenerationAdmission, ModelAdapter, ModelFuture, ModelStream, ModelStreamRequest,
        PreparedModelRequest, PrimaryFailureKind, Rejection, Transport, establish,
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

#[derive(Default)]
pub(super) struct PoolScheduler {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    cursors: HashMap<String, usize>,
    sticky: HashMap<(String, ThreadId), String>,
    health: HashMap<String, (u64, Health)>,
}

impl State {
    fn health(
        &self,
        account: &AccountMeta,
        now: OffsetDateTime,
    ) -> (AccountHealth, Option<OffsetDateTime>) {
        if !account.enabled {
            return (AccountHealth::Disabled, None);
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
}

impl PoolScheduler {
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
        self.state.lock().unwrap().health.insert(
            account.account_id.clone(),
            (
                account.login_revision,
                Health::Cooldown(OffsetDateTime::UNIX_EPOCH),
            ),
        );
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
        state.sticky.insert(key, accounts[0].account_id.clone());
        accounts
    }

    pub fn bind(
        self: &Arc<Self>,
        binding: &ModelBinding<'static>,
        scope: PoolScope,
        account: AccountMeta,
        preset: Option<&ModelPreset>,
    ) -> anyhow::Result<ModelBinding<'static>> {
        let ModelAdapter::Unary(model) = binding.adapter().clone() else {
            anyhow::bail!("subscription pool requires a unary model");
        };
        let family = &model.profile().route.origin.api_family;
        let profile = metadata::enrich(model.profile().clone(), family, preset);
        Ok(ModelBinding::new(
            Arc::new(Tracked {
                pool: self.clone(),
                scope,
                account,
                profile,
                model,
            }),
            binding.egress().clone(),
        ))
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
}

struct Tracked {
    pool: Arc<PoolScheduler>,
    scope: PoolScope,
    account: AccountMeta,
    profile: ModelProfile,
    model: Arc<dyn Model>,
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
                        state.sticky.insert(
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
