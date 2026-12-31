use std::{sync::Arc, time::Duration};

use futures_util::future::BoxFuture;
use owlagent_envd_client::tunnel::{BrowserMode, BrowserSlot, BrowserState, Tunnel};
use tokio_util::sync::CancellationToken;

use super::{BrowserError, BrowserSource, CDP_BYTES, CdpSendPermit, CdpTransport};

const PREPARATION_TIMEOUT: Duration = Duration::from_secs(125);
const DESCRIBE_INTERVAL: Duration = Duration::from_secs(1);

/// Lazy acquisition of a Host-authorized Device browser slot.
pub struct EnvdBrowserSource {
    browser: BrowserSlot,
    acquisition: Acquisition,
}

enum Acquisition {
    Fresh(Option<BrowserMode>, Option<String>),
    Retained(String),
}

impl EnvdBrowserSource {
    /// Authorize preparation on first use. An omitted mode follows the Device policy.
    #[must_use]
    pub fn new(browser: BrowserSlot, mode: Option<BrowserMode>) -> Self {
        Self {
            browser,
            acquisition: Acquisition::Fresh(mode, None),
        }
    }

    /// Use continuity on the first claim. A retained-only source remains retained-only.
    #[must_use]
    pub fn resumable(mut self, continuity_key: String) -> Self {
        match &mut self.acquisition {
            Acquisition::Fresh(_, key) => *key = Some(continuity_key),
            Acquisition::Retained(key) => *key = continuity_key,
        }
        self
    }

    /// Reclaim only a retained slot using its original continuity key.
    #[must_use]
    pub fn resume(browser: BrowserSlot, continuity_key: String) -> Self {
        Self {
            browser,
            acquisition: Acquisition::Retained(continuity_key),
        }
    }

    async fn prepare(
        &self,
        current: BrowserState,
        mode: Option<BrowserMode>,
    ) -> Result<BrowserState, BrowserError> {
        let mut state = self
            .browser
            .prepare(&current, mode)
            .await
            .map_err(|_| acquisition_failed())?;
        let slot = state.descriptor()["slot"]
            .as_str()
            .ok_or_else(acquisition_failed)?
            .to_owned();
        let mode = mode.map(|mode| match mode {
            BrowserMode::Attach => "attach",
            BrowserMode::Managed => "managed",
        });
        loop {
            let descriptor = state.descriptor();
            if descriptor["slot"].as_str() != Some(&slot)
                || mode.is_some_and(|mode| descriptor["mode"].as_str() != Some(mode))
            {
                return Err(acquisition_failed());
            }
            match descriptor["phase"].as_str() {
                Some("prepared") => return Ok(state),
                Some("preparing" | "awaiting_approval" | "launching") => (),
                _ => return Err(acquisition_failed()),
            }
            tokio::time::sleep(DESCRIBE_INTERVAL).await;
            state = self
                .browser
                .describe()
                .await
                .map_err(|_| acquisition_failed())?;
        }
    }
}

impl BrowserSource for EnvdBrowserSource {
    fn ensure_ready(&self) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        self.ensure_ready_with_cancel(CancellationToken::new())
    }

    fn ensure_ready_with_cancel(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        Box::pin(async move {
            let state = tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(disconnected()),
                state = self.browser.describe() => state.map_err(|_| acquisition_failed())?,
            };
            let tunnel = match &self.acquisition {
                Acquisition::Fresh(mode, key) => {
                    let prepared = tokio::select! {
                        biased;
                        () = cancel.cancelled() => return Err(disconnected()),
                        prepared = tokio::time::timeout(PREPARATION_TIMEOUT, self.prepare(state, *mode)) =>
                            prepared.map_err(|_| BrowserError::refused("browser_preparation_timeout"))??,
                    };
                    match key {
                        Some(key) => self.browser.open_resumable(&prepared, key).await,
                        None => self.browser.open(&prepared).await,
                    }
                }
                Acquisition::Retained(key) => {
                    if state.descriptor()["phase"] != "disconnected"
                        || state.retained_slot().is_none()
                    {
                        return Err(BrowserError::refused("browser_retained_slot_unavailable"));
                    }
                    self.browser.open_resumable(&state, key).await
                }
            }
            .map_err(|_| acquisition_failed())?;
            Ok(Arc::new(tunnel) as Arc<dyn CdpTransport>)
        })
    }
}

fn acquisition_failed() -> BrowserError {
    BrowserError::refused("browser_preparation_failed")
}

fn disconnected() -> BrowserError {
    BrowserError::refused("browser_disconnected")
}

impl CdpTransport for Tunnel {
    fn send(
        &self,
        message: String,
        permit: CdpSendPermit,
    ) -> BoxFuture<'_, Result<(), BrowserError>> {
        Box::pin(async move {
            self.send_guarded(message.into(), move |write| {
                permit.commit(|| {
                    write().map_err(|error| match error {
                        owlagent_envd_client::transport::TransportError::NotAdmitted => {
                            disconnected()
                        }
                        _ => BrowserError::unknown("browser_disconnected"),
                    })
                })
            })
            .await
            .map_err(|_| disconnected())?
        })
    }

    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async move {
            let Some(bytes) = self.receive().await else {
                return Ok(None);
            };
            if bytes.len() > CDP_BYTES {
                return Err(BrowserError::refused("browser_cdp_message_limit"));
            }
            String::from_utf8(bytes.into())
                .map(Some)
                .map_err(|_| disconnected())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Tunnel::close(self);
        Box::pin(std::future::ready(()))
    }
}
