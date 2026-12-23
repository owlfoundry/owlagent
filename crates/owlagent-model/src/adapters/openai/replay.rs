use crate::{
    CancellationToken, EstablishError, GenerationPath, ModelStream, ModelStreamRequest, Rejection,
    Transport,
};

use super::super::endpoint::IoScope;

#[cfg(feature = "oauth")]
use {
    super::super::{
        endpoint::BoundEndpoint,
        http::{authorize_headers, before_send},
    },
    crate::{
        DispatchError, DispatchRequest,
        adapters::{AuthSource, ScopedHeaders},
        oauth::RecoveryTicket,
    },
    std::sync::{Arc, Mutex},
};

#[cfg(feature = "oauth")]
type RecoverySlot = Arc<Mutex<Option<RecoveryTicket>>>;

pub(super) struct ReplayAttempt {
    pub(super) io: IoScope,
    #[cfg(feature = "oauth")]
    inbound: Option<RecoveryTicket>,
    #[cfg(feature = "oauth")]
    outbound: Option<RecoverySlot>,
}

impl ReplayAttempt {
    #[cfg(feature = "oauth")]
    pub(super) async fn authorize(
        &mut self,
        endpoint: &BoundEndpoint,
        dispatch: &DispatchRequest,
        auth: &dyn AuthSource,
    ) -> Result<ScopedHeaders, DispatchError> {
        if let Some(ticket) = self.inbound.take() {
            return self
                .io
                .run(ticket.recover(&endpoint.target, dispatch.cancel.clone()))
                .await
                .map_err(before_send)?
                .map_err(before_send);
        }
        authorize_headers(endpoint, dispatch, auth, &self.io).await
    }

    #[cfg(feature = "oauth")]
    pub(super) fn can_recover(&self) -> bool {
        self.outbound.is_some()
    }

    #[cfg(feature = "oauth")]
    pub(super) fn record(&self, ticket: RecoveryTicket) {
        if let Some(slot) = &self.outbound {
            *slot
                .lock()
                .expect("no Host code or awaits in the recovery slot") = Some(ticket);
        }
    }
}

/// Use the original permit at most once. Availability can change only transport;
/// authentication can change only the credential for the original destination.
pub(super) async fn establish_once<Fut>(
    mut request: ModelStreamRequest,
    cancel: CancellationToken,
    transport: Transport,
    permit_switch: bool,
    io: IoScope,
    establish: impl Fn(ModelStreamRequest, Transport, bool, ReplayAttempt) -> Fut,
) -> Result<ModelStream, EstablishError>
where
    Fut: Future<Output = Result<ModelStream, EstablishError>>,
{
    let eligible = (permit_switch || cfg!(feature = "oauth"))
        && matches!(request.path, GenerationPath::NewGeneration(_))
        && request.authorize_reuse.is_some();
    let replay = eligible.then(|| {
        (
            request.prepared.clone(),
            request.binding.clone(),
            request.limits,
            request.authorize_reuse.take(),
        )
    });
    #[cfg(feature = "oauth")]
    let slot = eligible.then(RecoverySlot::default);
    let result = establish(
        request,
        transport,
        permit_switch && eligible,
        ReplayAttempt {
            io: io.clone(),
            #[cfg(feature = "oauth")]
            inbound: None,
            #[cfg(feature = "oauth")]
            outbound: slot.clone(),
        },
    )
    .await;
    let Err(mut error) = result else {
        return result;
    };
    #[cfg(feature = "oauth")]
    let ticket = slot.and_then(|slot| {
        slot.lock()
            .expect("no Host code or awaits in the recovery slot")
            .take()
    });
    let auth_retry = {
        #[cfg(feature = "oauth")]
        {
            ticket.is_some() && error.rejection.is_none()
        }
        #[cfg(not(feature = "oauth"))]
        {
            false
        }
    };
    let switch = permit_switch && error.rejection == Some(Rejection::Availability);
    if (auth_retry || switch)
        && !cancel.is_cancelled()
        && let Some((prepared, binding, limits, authorize_reuse)) = replay
        && let Some(proof) = error.reuse.take()
    {
        return establish(
            ModelStreamRequest {
                prepared,
                binding,
                limits,
                authorize_reuse,
                path: GenerationPath::ReuseVerifiedPreDispatch(proof),
            },
            if switch { Transport::Http } else { transport },
            false,
            ReplayAttempt {
                io,
                #[cfg(feature = "oauth")]
                inbound: ticket,
                #[cfg(feature = "oauth")]
                outbound: None,
            },
        )
        .await;
    }
    error.release_reuse(&cancel).await;
    Err(error)
}
