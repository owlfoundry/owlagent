use crate::{
    CancellationToken, DispatchError, DispatchRequest, EstablishError, GenerationPath, ModelStream,
    ModelStreamRequest, Rejection, Transport,
};

use super::{
    AuthSource, ScopedHeaders,
    endpoint::{BoundEndpoint, IoScope},
    http::authorize_headers,
};

#[cfg(feature = "oauth")]
use {
    super::http::before_send,
    crate::oauth::RecoveryTicket,
    reqwest::header::{AUTHORIZATION, HeaderValue},
    std::sync::{Arc, Mutex},
};

#[cfg(feature = "oauth")]
#[derive(Default)]
struct RecoverySlot {
    ticket: Option<RecoveryTicket>,
    burst: bool,
    authorization: Option<HeaderValue>,
}

pub(super) struct ReplayAttempt {
    pub(super) io: IoScope,
    #[cfg(feature = "oauth")]
    inbound: Option<RecoveryTicket>,
    #[cfg(feature = "oauth")]
    outbound: Option<Arc<Mutex<RecoverySlot>>>,
    #[cfg(feature = "oauth")]
    previous_authorization: Option<HeaderValue>,
}

impl ReplayAttempt {
    pub(super) async fn authorize(
        &mut self,
        endpoint: &BoundEndpoint,
        dispatch: &DispatchRequest,
        auth: &dyn AuthSource,
    ) -> Result<ScopedHeaders, DispatchError> {
        #[cfg(feature = "oauth")]
        if let Some(ticket) = self.inbound.take() {
            return self
                .io
                .run(ticket.recover(&endpoint.target, dispatch.cancel.clone()))
                .await
                .map_err(before_send)?
                .map_err(|failure| {
                    // This ticket came from a verified HTTP 401. Preserve that refusal
                    // if reauthorization conclusively needs a new login before any resend.
                    let cause = (failure.code == "oauth_reauthenticate").then_some(
                        crate::PrimaryFailureCause::http(401, crate::PrimaryFailureKind::Auth),
                    );
                    before_send(failure).with_cause(cause)
                });
        }
        authorize_headers(endpoint, dispatch, auth, &self.io).await
    }

    #[cfg(feature = "oauth")]
    pub(super) fn can_recover(&self) -> bool {
        self.outbound.is_some()
    }

    #[cfg(feature = "oauth")]
    pub(super) fn record_burst(&self) {
        if let Some(slot) = &self.outbound {
            slot.lock().expect("recovery slot").burst = true;
        }
    }

    #[cfg(feature = "oauth")]
    pub(super) fn record(&self, ticket: RecoveryTicket) {
        if let Some(slot) = &self.outbound {
            slot.lock()
                .expect("no Host code or awaits in the recovery slot")
                .ticket = Some(ticket);
        }
    }

    #[cfg_attr(
        not(feature = "oauth"),
        expect(
            clippy::unused_self,
            reason = "only oauth records outbound authorization"
        )
    )]
    pub(super) fn note_authorization(&self, auth: &ScopedHeaders) {
        #[cfg(not(feature = "oauth"))]
        let _ = auth;
        #[cfg(feature = "oauth")]
        if let Some(slot) = &self.outbound
            && auth.recovery.is_some()
        {
            slot.lock()
                .expect("no Host code or awaits in the recovery slot")
                .authorization = auth.headers.get(AUTHORIZATION).cloned();
        }
    }

    #[cfg(feature = "oauth")]
    pub(super) fn previous_authorization(&self) -> Option<&HeaderValue> {
        self.previous_authorization.as_ref()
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
    let slot = eligible.then(Arc::<Mutex<RecoverySlot>>::default);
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
            #[cfg(feature = "oauth")]
            previous_authorization: None,
        },
    )
    .await;
    let Err(mut error) = result else {
        return result;
    };
    #[cfg(feature = "oauth")]
    let RecoverySlot {
        ticket,
        burst,
        authorization,
    } = slot.map_or_else(RecoverySlot::default, |slot| {
        std::mem::take(
            &mut *slot
                .lock()
                .expect("no Host code or awaits in the recovery slot"),
        )
    });
    let same_route_retry = {
        #[cfg(feature = "oauth")]
        {
            (ticket.is_some() || burst) && error.rejection.is_none()
        }
        #[cfg(not(feature = "oauth"))]
        {
            false
        }
    };
    let switch = permit_switch && error.rejection == Some(Rejection::Availability);
    if (same_route_retry || switch)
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
                #[cfg(feature = "oauth")]
                previous_authorization: authorization,
            },
        )
        .await;
    }
    error.release_reuse(&cancel).await;
    Err(error)
}
