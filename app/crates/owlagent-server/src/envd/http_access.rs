//! Invalidate only the HTTP carrier that supplied a failed on-demand access.
use super::{Arc, BoxFuture, CancellationToken, Carrier, Device, EnvironmentError, HashMap, Mutex};
use owlagent::{
    EnvironmentBinding, EnvironmentSource,
    envd_client::{protocol::ErrorKind, session::SessionError, transport::TransportError},
    harness::{
        checkpoint::PortableState,
        environment::{
            self as env, EnvironmentConnector, EnvironmentDescriptor, EnvironmentExecution,
        },
    },
};
use serde_json::Value;
use std::sync::Weak;

pub(super) type Registry = Arc<Mutex<HashMap<String, Carrier>>>;

#[derive(Clone)]
pub(super) struct Current {
    registry: Weak<Mutex<HashMap<String, Carrier>>>,
    name: String,
    id: uuid::Uuid,
}

impl Current {
    pub(super) fn new(registry: &Registry, name: &str, id: uuid::Uuid) -> Self {
        Self {
            registry: Arc::downgrade(registry),
            name: name.into(),
            id,
        }
    }

    pub(super) fn evict(&self) {
        if let Some(registry) = self.registry.upgrade() {
            super::evict_failed_http(&registry, &self.name, self.id);
        }
    }
}

pub(super) struct Access {
    pub device: Device,
    pub http: Option<Current>,
}

impl Access {
    pub(super) async fn describe(&self) -> Result<Value, SessionError> {
        self.device
            .describe()
            .await
            .inspect_err(|error| self.failed(error))
    }

    pub(super) fn evict(&self) {
        if let Some(http) = &self.http {
            http.evict();
        }
    }

    pub(super) fn failed(&self, error: &SessionError) {
        if matches!(
            error,
            SessionError::Policy
                | SessionError::Transport(
                    TransportError::Disconnected
                        | TransportError::NotAdmitted
                        | TransportError::Rejected
                        | TransportError::InvalidResponse(_)
                )
        ) || matches!(error, SessionError::Transport(TransportError::Remote(error)) if matches!(error.kind,
            ErrorKind::StaleGeneration | ErrorKind::ProviderUnavailable | ErrorKind::NotInitialized
        )) {
            self.evict();
        }
    }
}

pub(super) struct Source<S>(pub S, pub Current);

impl<S: EnvironmentSource> EnvironmentSource for Source<S> {
    fn descriptor(&self) -> EnvironmentDescriptor {
        self.0.descriptor()
    }

    fn native_paths_pending(&self) -> bool {
        self.0.native_paths_pending()
    }

    fn validate_state(
        &self,
        binding: &EnvironmentBinding,
        state: Option<&PortableState>,
    ) -> env::Result<()> {
        self.0.validate_state(binding, state)
    }

    fn ensure_ready(
        &self,
        state: Option<PortableState>,
        stop: CancellationToken,
    ) -> BoxFuture<'_, env::Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async move {
            Ok(Box::new(Connector(
                self.0.ensure_ready(state, stop).await?,
                self.1.clone(),
            )) as Box<dyn EnvironmentConnector>)
        })
    }
}

struct Connector(Box<dyn EnvironmentConnector>, Current);

impl EnvironmentConnector for Connector {
    fn open(
        self: Box<Self>,
        stop: CancellationToken,
    ) -> BoxFuture<'static, env::Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move {
            self.0.open(stop).await.inspect_err(|error| {
                if matches!(
                    error,
                    EnvironmentError::Unavailable
                        | EnvironmentError::Stale
                        | EnvironmentError::Cleanup
                ) {
                    self.1.evict();
                }
            })
        })
    }
}
