use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::BytesMut;
use owlagent_core::{OperationId, TerminalEffectOutcome};
use owlagent_model::CancellationToken;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Execution, files::ReaderClaim, observation_error, request_digest, string};
use crate::environment::{
    Action, EnvironmentError, Result,
    desktop::{
        ClipboardRead, ComputerActionResult, ComputerAnchor, ComputerDescription, ComputerDisplay,
        ComputerEffect, ComputerImage, ComputerInput, ComputerReceipt, InputPermit, MAX_TEXT_BYTES,
        ObservedComputer, Region, ScrollUnit, jpeg_size,
    },
};
use owlagent_envd_client::{
    esf1::MAX_PAYLOAD,
    protocol::{Effect, Receipt, ReceiptOutcome, ReceiptStage, SessionId},
    session::{DeviceIdentity, OriginalOperation, ReadySession, fresh_operation},
    transport::{DispatchGuard, Reader, ReaderKind, TransportError as Error},
};

fn default_scroll_units() -> Vec<ScrollUnit> {
    vec![ScrollUnit::Pixels]
}

impl Execution {
    pub(super) async fn describe_desktop(
        &self,
        cancel: &CancellationToken,
    ) -> Result<ComputerDescription> {
        self.require(Action::ComputerDescribe)?;
        self.desktop_description(cancel).await
    }

    async fn desktop_description(&self, cancel: &CancellationToken) -> Result<ComputerDescription> {
        #[derive(Deserialize)]
        struct DisplayInfo {
            target_id: String,
            name: String,
            width: u32,
            height: u32,
        }
        #[derive(Deserialize)]
        struct Description {
            #[serde(default)]
            targets: Vec<DisplayInfo>,
            observe_ready: bool,
            input_ready: bool,
            #[serde(default = "default_scroll_units")]
            scroll_units: Vec<ScrollUnit>,
        }
        let result = self.observe("computer.describe", json!({}), cancel).await?;
        let result: Description =
            serde_json::from_value(result).map_err(|_| EnvironmentError::Io)?;
        let targets = result
            .targets
            .into_iter()
            .map(|target| ComputerDisplay {
                target_id: target.target_id,
                name: target.name,
                width: target.width,
                height: target.height,
            })
            .collect();
        Ok(ComputerDescription {
            targets,
            observe_ready: result.observe_ready,
            input_ready: result.input_ready,
            scroll_units: result.scroll_units,
        })
    }

    pub(super) async fn observe_desktop(
        &self,
        target_id: Option<&str>,
        max_dimension: u16,
        cancel: &CancellationToken,
    ) -> Result<ObservedComputer> {
        self.require(Action::ComputerObserve)?;
        let mut params = json!({"max_dimension": max_dimension});
        if let Some(target_id) = target_id {
            params["target_id"] = json!(target_id);
        }
        let (value, claim) = self
            .open_desktop_reader("computer.observe", params, cancel)
            .await?;
        let detail = &value["observation"];
        let anchor = ComputerAnchor {
            id: string(detail, "observation_id")?.to_owned(),
            target_id: string(detail, "target_id")?.to_owned(),
            image_size: image_size(detail, ["width", "height"], max_dimension)?,
            native: None,
        };
        if target_id.is_some_and(|target| target != anchor.target_id)
            || detail["mime_type"] != "image/jpeg"
        {
            return Err(EnvironmentError::Io);
        }
        let length = image_length(&value)?;
        let image = self
            .read_desktop_image(
                &value,
                claim,
                ReaderKind::Observation { size_bytes: length },
                anchor.image_size,
                length,
                cancel,
            )
            .await?;
        Ok(ObservedComputer { anchor, image })
    }

    pub(super) async fn zoom_desktop(
        &self,
        anchor: &ComputerAnchor,
        region: Region,
        max_dimension: u16,
        cancel: &CancellationToken,
    ) -> Result<ComputerImage> {
        self.require(Action::ComputerZoom)?;
        let region = json!(region);
        let params =
            json!({"observation_id": anchor.id, "region": region, "max_dimension": max_dimension});
        let (value, claim) = self
            .open_desktop_reader("computer.zoom", params, cancel)
            .await?;
        let detail = &value["image"];
        let size = image_size(detail, ["image_width", "image_height"], max_dimension)?;
        if detail["source_observation_id"] != anchor.id
            || detail["target_id"] != anchor.target_id
            || detail["source_width"] != anchor.image_size[0]
            || detail["source_height"] != anchor.image_size[1]
            || detail["region"] != region
            || detail["mime_type"] != "image/jpeg"
        {
            return Err(EnvironmentError::Io);
        }
        let length = image_length(&value)?;
        self.read_desktop_image(
            &value,
            claim,
            ReaderKind::Zoom { size_bytes: length },
            size,
            length,
            cancel,
        )
        .await
    }

    // Install cleanup ownership inside the open task. Cancellation may drop the join handle,
    // but cannot strand a reader returned after the caller stopped waiting.
    async fn open_desktop_reader(
        &self,
        method: &'static str,
        mut params: Value,
        cancel: &CancellationToken,
    ) -> Result<(Value, ReaderClaim)> {
        let session = self.session.clone();
        let cleanup_failed = self.cleanup_failed.clone();
        let cancelled = cancel.clone();
        params["context"]["operation_id"] = json!(fresh_operation());
        let open = tokio::spawn(async move {
            if cancelled.is_cancelled() {
                return Err(EnvironmentError::Cancelled);
            }
            let value = session
                .call(method, params)
                .await
                .map_err(observation_error)?;
            let handle = string(&value, "reader")?.to_owned();
            Ok((value, ReaderClaim::new(session, handle, cleanup_failed)))
        });
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(EnvironmentError::Cancelled),
            result = open => result.map_err(|_| EnvironmentError::Io)?,
        }
    }

    async fn attach_desktop_reader(
        &self,
        value: &Value,
        mut claim: ReaderClaim,
        kind: ReaderKind,
        cancel: &CancellationToken,
    ) -> Result<Reader> {
        let handle = string(value, "reader")?;
        let attach = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(EnvironmentError::Cancelled),
            result = self.session.attach_claimed_reader(handle, kind) => result.map_err(observation_error),
        };
        if attach.is_ok() {
            claim.attached();
        } else if let Some(cleanup) = claim.discard() {
            let _ = cleanup.await;
        }
        attach
    }

    async fn read_desktop_image(
        &self,
        value: &Value,
        claim: ReaderClaim,
        kind: ReaderKind,
        size: [u32; 2],
        length: u64,
        cancel: &CancellationToken,
    ) -> Result<ComputerImage> {
        let mut reader = self
            .attach_desktop_reader(value, claim, kind, cancel)
            .await?;
        let length = usize::try_from(length).map_err(|_| EnvironmentError::Limit)?;
        let mut bytes = BytesMut::new();
        let read = async {
            loop {
                let chunk = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                    chunk = reader.next_chunk() => chunk.map_err(observation_error)?,
                };
                let Some(chunk) = chunk else {
                    return Ok(());
                };
                if chunk.len() > length - bytes.len() {
                    return Err(EnvironmentError::Io);
                }
                bytes.extend_from_slice(&chunk);
            }
        }
        .await;
        if let Err(error) = read {
            if reader.abandon().await.is_err() {
                self.cleanup_failed();
            }
            return Err(error);
        }
        reader.close(&fresh_operation()).await.map_err(|error| {
            if !matches!(error, Error::Integrity) {
                self.cleanup_failed();
            }
            observation_error(error)
        })?;
        if cancel.is_cancelled() {
            return Err(EnvironmentError::Cancelled);
        }
        if bytes.len() != length
            || jpeg_size(&bytes) != Some(size)
            || !bytes.ends_with(&[0xff, 0xd9])
        {
            return Err(EnvironmentError::Io);
        }
        Ok(ComputerImage {
            jpeg: bytes.freeze(),
            size,
        })
    }

    pub(super) async fn read_desktop_clipboard(
        &self,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<ClipboardRead> {
        self.require(Action::ComputerReadClipboard)?;
        if !(1..=MAX_TEXT_BYTES).contains(&max_bytes) {
            return Err(EnvironmentError::InvalidArguments);
        }
        let value = self
            .observe(
                "computer.read_clipboard",
                json!({"max_bytes": max_bytes}),
                cancel,
            )
            .await?;
        match (value["status"].as_str(), value["text"].as_str()) {
            (Some("text"), Some(text)) if text.len() <= max_bytes => Ok(ClipboardRead::Text {
                text: text.to_owned(),
            }),
            (Some("no_content"), None) => Ok(ClipboardRead::NoContent),
            (Some("no_text"), None) => Ok(ClipboardRead::NoText),
            _ => Err(EnvironmentError::Io),
        }
    }

    pub(super) async fn write_desktop_clipboard(
        &self,
        text: &str,
        operation: &OperationId,
        permit: InputPermit,
        cancel: &CancellationToken,
    ) -> Result<ComputerActionResult> {
        self.require(Action::ComputerWriteClipboard)?;
        if text.len() > MAX_TEXT_BYTES || text.contains('\0') {
            return Err(EnvironmentError::InvalidArguments);
        }
        self.mutate_desktop(
            "computer.write_clipboard",
            json!({"text": text}),
            operation,
            permit,
            cancel,
        )
        .await
    }

    pub(super) async fn input_desktop(
        &self,
        anchor: Option<&ComputerAnchor>,
        input: &ComputerInput,
        operation: &OperationId,
        permit: InputPermit,
        cancel: &CancellationToken,
    ) -> Result<ComputerActionResult> {
        self.require(input.action())?;
        if anchor.is_some() != input.needs_anchor() {
            return Err(EnvironmentError::InvalidArguments);
        }
        if let ComputerInput::Scroll { unit, .. } = input {
            let description = self.desktop_description(cancel).await?;
            if !description.scroll_units.contains(unit) {
                return Err(EnvironmentError::Unsupported);
            }
        }
        let (method, mut params) = input_request(input);
        if let Some(anchor) = anchor {
            params["observation_id"] = json!(anchor.id);
        }
        self.mutate_desktop(method, params, operation, permit, cancel)
            .await
    }

    async fn mutate_desktop(
        &self,
        name: &str,
        params: Value,
        operation: &OperationId,
        permit: InputPermit,
        cancel: &CancellationToken,
    ) -> Result<ComputerActionResult> {
        let (receipt, result) = self
            .send_desktop(name, params, operation, permit, cancel)
            .await?;
        let Some(value) = result else {
            return Ok(ComputerActionResult {
                receipt,
                effect: ComputerEffect::Unknown,
                input_cleanup_complete: false,
            });
        };
        let cleanup = if name == "computer.write_clipboard" {
            "cleanup_complete"
        } else {
            "input_cleanup_complete"
        };
        let result = ComputerActionResult {
            receipt,
            effect: serde_json::from_value(value["effect"].clone())
                .map_err(|_| EnvironmentError::UnknownEffect)?,
            input_cleanup_complete: value[cleanup]
                .as_bool()
                .ok_or(EnvironmentError::UnknownEffect)?,
        };
        if !result.input_uncertain() {
            self.desktop.release(operation);
        }
        Ok(result)
    }

    pub(super) async fn read_desktop_accessibility(
        &self,
        request: crate::environment::AccessibilityRequest,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let action = request.action();
        self.require(action)?;
        if action.is_computer_mutation() {
            return Err(EnvironmentError::Unsupported);
        }
        let method = action
            .accessibility_method()
            .ok_or(EnvironmentError::Unsupported)?;
        self.observe(method, request.arguments().clone(), cancel)
            .await
    }

    pub(super) async fn mutate_desktop_accessibility(
        &self,
        request: crate::environment::AccessibilityRequest,
        operation: &OperationId,
        permit: InputPermit,
        cancel: &CancellationToken,
    ) -> Result<crate::environment::AccessibilityMutationResult> {
        let action = request.action();
        self.require(action)?;
        if !action.is_computer_mutation() {
            return Err(EnvironmentError::Unsupported);
        }
        let method = action
            .accessibility_method()
            .ok_or(EnvironmentError::Unsupported)?;
        let (receipt, reply) = self
            .send_desktop(
                method,
                request.arguments().clone(),
                operation,
                permit,
                cancel,
            )
            .await?;
        let value = reply.ok_or(EnvironmentError::UnknownEffect)?;
        let effect: ComputerEffect = serde_json::from_value(value["effect"].clone())
            .map_err(|_| EnvironmentError::UnknownEffect)?;
        let dispatch_complete = value["dispatch_complete"]
            .as_bool()
            .ok_or(EnvironmentError::UnknownEffect)?;
        let observation = if request.arguments()["readback"].as_bool() == Some(true) {
            value["observation"].clone()
        } else {
            Value::Null
        };
        if dispatch_complete && !matches!(effect, ComputerEffect::Partial | ComputerEffect::Unknown)
        {
            self.desktop.release(operation);
        }
        let content = json!({"operation_id":receipt.operation_id,"effect":effect,"native_status":value["native_status"],
            "dispatch_complete":dispatch_complete,"application_outcome":"unverified","observation":observation});
        Ok(crate::environment::AccessibilityMutationResult {
            receipt,
            effect,
            dispatch_complete,
            content,
        })
    }

    async fn send_desktop(
        &self,
        name: &str,
        mut params: Value,
        operation: &OperationId,
        permit: InputPermit,
        cancel: &CancellationToken,
    ) -> Result<(ComputerReceipt, Option<Value>)> {
        params["context"]["operation_id"] = json!(operation);
        let digest = request_digest(name, params.clone())?;
        let original = OriginalOperation {
            id: operation,
            method: name,
            digest: Some(&digest),
        };
        let admission = Arc::new(Mutex::new(Admission::Pending));
        let abandon_pending = AbandonPending(admission.clone());
        let correlation = Correlation {
            device: self.session.device().identity().clone(),
            session: self.session.selector().id.clone(),
            method: name.to_owned(),
            digest: digest.clone(),
        };
        let journal = self.desktop.clone();
        let id = operation.clone();
        let guard = desktop_guard(permit, cancel.clone(), admission, move |send| {
            journal.reserve(id.clone(), correlation.clone())?;
            let sent = send();
            if !sent {
                journal.release(&id);
            }
            Ok(sent)
        });
        let call = self.session.call_computer_mutation(name, params, guard);
        tokio::pin!(call);
        let result = tokio::select! {
            biased;
            result = &mut call => result,
            () = cancel.cancelled() => {
                // The same lock covers the irreversible send, so the owner can distinguish
                // denying a queued call from waiting for an already sent call.
                abandon_pending.require_sent(|| EnvironmentError::Cancelled)?;
                self.dispatch_mutation(operation, cancel, &mut call).await
            }
        };
        abandon_pending.require_sent(|| {
            result
                .as_ref()
                .err()
                .cloned()
                .map_or(EnvironmentError::Io, observation_error)
        })?;
        if let Ok(value) = result {
            let receipt: Receipt = serde_json::from_value(value["receipt"].clone())
                .map_err(|_| EnvironmentError::UnknownEffect)?;
            self.session
                .verify_receipt(&receipt, &original)
                .map_err(|_| EnvironmentError::UnknownEffect)?;
            return Ok((computer_receipt(receipt)?, Some(value)));
        }
        let error = result.expect_err("checked successful response");
        if error.effect() == Effect::NotDispatched {
            let failure = self.mutation_error(&error, &original);
            if failure != EnvironmentError::UnknownEffect {
                self.desktop.release(operation);
            }
            return Err(failure);
        }
        // Generic receipts establish the original terminal result, not native input cleanup.
        let receipt = tokio::time::timeout(
            Duration::from_secs(2),
            self.desktop.receipt(&self.session, operation),
        )
        .await
        .map_err(|_| EnvironmentError::UnknownEffect)?
        .map_err(|_| EnvironmentError::UnknownEffect)?;
        Ok((computer_receipt(receipt)?, None))
    }
}

#[derive(Clone)]
struct Correlation {
    device: DeviceIdentity,
    session: SessionId,
    method: String,
    digest: String,
}

impl Correlation {
    fn original<'a>(
        &'a self,
        owner: &ReadySession,
        operation: &'a OperationId,
    ) -> Result<OriginalOperation<'a>> {
        if &self.device != owner.device().identity() || self.session != owner.selector().id {
            return Err(EnvironmentError::Stale);
        }
        Ok(OriginalOperation {
            id: operation,
            method: &self.method,
            digest: Some(&self.digest),
        })
    }
}

#[derive(Default)]
pub(super) struct Journal(Mutex<HashMap<OperationId, Correlation>>);

impl Journal {
    fn reserve(&self, operation: OperationId, correlation: Correlation) -> Result<()> {
        let mut pending = self.0.lock().expect("desktop receipt journal");
        if pending.contains_key(&operation) {
            return Err(EnvironmentError::UnknownEffect);
        }
        if pending.len() >= 1024 {
            return Err(EnvironmentError::Limit);
        }
        pending.insert(operation, correlation);
        Ok(())
    }

    fn release(&self, operation: &OperationId) {
        self.0
            .lock()
            .expect("desktop receipt journal")
            .remove(operation);
    }

    pub(super) async fn receipt(
        &self,
        owner: &ReadySession,
        operation: &OperationId,
    ) -> Result<Receipt> {
        let correlation = self
            .0
            .lock()
            .expect("desktop receipt journal")
            .get(operation)
            .cloned()
            .ok_or(EnvironmentError::UnknownEffect)?;
        owner
            .receipt(&correlation.original(owner, operation)?)
            .await
            .map_err(|_| EnvironmentError::UnknownEffect)
    }

    pub(super) fn acknowledge_cleanup(
        &self,
        owner: &ReadySession,
        receipt: &Receipt,
    ) -> Result<()> {
        let mut pending = self.0.lock().expect("desktop receipt journal");
        let original = pending
            .get(&receipt.operation_id)
            .ok_or(EnvironmentError::UnknownEffect)?
            .original(owner, &receipt.operation_id)?;
        owner
            .verify_receipt(receipt, &original)
            .map_err(|_| EnvironmentError::UnknownEffect)?;
        computer_receipt(receipt.clone())?;
        pending.remove(&receipt.operation_id);
        Ok(())
    }
}

// The carrier may still own a pending connection after its observer dropped. Closing
// this local fence under the send lock prevents a late first body handoff.
struct AbandonPending(Arc<Mutex<Admission>>);

impl AbandonPending {
    fn require_sent(&self, reason: impl FnOnce() -> EnvironmentError) -> Result<()> {
        let mut admission = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*admission {
            Admission::Sent => Ok(()),
            Admission::Refused(reason) => Err(reason.clone()),
            Admission::Pending => {
                let reason = reason();
                *admission = Admission::Refused(reason.clone());
                Err(reason)
            }
        }
    }
}

impl Drop for AbandonPending {
    fn drop(&mut self) {
        let _ = self.require_sent(|| EnvironmentError::Cancelled);
    }
}

enum Admission {
    Pending,
    Refused(EnvironmentError),
    Sent,
}

fn desktop_guard(
    mut permit: InputPermit,
    cancel: CancellationToken,
    admission: Arc<Mutex<Admission>>,
    mut send_exact: impl FnMut(&mut dyn FnMut() -> bool) -> Result<bool> + Send + 'static,
) -> DispatchGuard {
    Box::new(move |send| {
        let mut state = admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(*state, Admission::Pending) {
            return;
        }
        if cancel.is_cancelled() {
            *state = Admission::Refused(EnvironmentError::Cancelled);
            return;
        }
        match permit.try_commit(|| send_exact(send)) {
            Ok(false) => (),
            Ok(true) => *state = Admission::Sent,
            Err(reason) => *state = Admission::Refused(reason),
        }
    })
}

fn computer_receipt(receipt: Receipt) -> Result<ComputerReceipt> {
    if receipt.stage != ReceiptStage::Completed {
        return Err(EnvironmentError::UnknownEffect);
    }
    let outcome = match receipt.outcome {
        Some(ReceiptOutcome::Succeeded) => TerminalEffectOutcome::Succeeded,
        Some(ReceiptOutcome::Failed | ReceiptOutcome::TimedOut) => TerminalEffectOutcome::Failed,
        Some(ReceiptOutcome::Cancelled) => TerminalEffectOutcome::Cancelled,
        _ => return Err(EnvironmentError::UnknownEffect),
    };
    Ok(ComputerReceipt {
        operation_id: receipt.operation_id,
        outcome,
    })
}

fn image_length(value: &Value) -> Result<u64> {
    value["size_bytes"]
        .as_u64()
        .filter(|length| (1..=MAX_PAYLOAD as u64).contains(length))
        .ok_or(EnvironmentError::Limit)
}

fn image_size(value: &Value, keys: [&str; 2], limit: u16) -> Result<[u32; 2]> {
    let axis = |key: &str| {
        value[key]
            .as_u64()
            .and_then(|axis| u16::try_from(axis).ok())
            .filter(|axis| (1..=limit).contains(axis))
            .map(u32::from)
            .ok_or(EnvironmentError::Io)
    };
    Ok([axis(keys[0])?, axis(keys[1])?])
}

fn input_request(input: &ComputerInput) -> (&'static str, Value) {
    match input {
        ComputerInput::Click {
            point,
            button,
            count,
        } => {
            // EIP fingerprints typed parameters, which omit the protocol default.
            let mut params = json!({"point": point, "button": button});
            if *count != 1 {
                params["count"] = json!(count);
            }
            ("computer.click", params)
        }
        ComputerInput::Move { point } => ("computer.move", json!({"point": point})),
        ComputerInput::Drag {
            start,
            end,
            button,
            duration_ms,
        } => {
            let mut params = json!({"start": start, "end": end, "button": button});
            if *duration_ms != 500 {
                params["duration_ms"] = json!(duration_ms);
            }
            ("computer.drag", params)
        }
        ComputerInput::Scroll {
            point,
            delta_x,
            delta_y,
            unit,
        } => (
            "computer.scroll",
            json!({"point": point, "delta_x": delta_x, "delta_y": delta_y, "unit": unit}),
        ),
        ComputerInput::TypeText { text } => ("computer.type_text", json!({"text": text})),
        ComputerInput::PressKeys { keys } => ("computer.press_keys", json!({"keys": keys})),
    }
}

#[cfg(feature = "realtime")]
mod screen {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use super::super::Execution;
    use super::{
        CancellationToken, EnvironmentError, Reader, ReaderKind, Result, fresh_operation,
        jpeg_size, observation_error,
    };
    use crate::environment::{
        Action,
        desktop::{
            DesktopFrame, DisplayGeometry, EnvdFrameProof, FrameGeometry, ScreenCapture,
            ScreenStream,
        },
    };
    use owlagent_core::BoxFuture;
    use serde_json::json;

    impl Execution {
        pub(in crate::environment::envd) async fn screen(
            &self,
            display: &str,
            capture: ScreenCapture,
            cancel: &CancellationToken,
        ) -> Result<Box<dyn ScreenStream>> {
            self.require(Action::ComputerObserve)?;
            for method in [
                "computer.open_screen_stream",
                "computer.close_screen_stream",
            ] {
                self.session
                    .methods()
                    .require(method)
                    .map_err(|_| EnvironmentError::Unsupported)?;
            }
            if capture.max_fps != 1 || !(256..=2048).contains(&capture.max_long_edge) {
                return Err(EnvironmentError::Unsupported);
            }
            let (value, claim) = self.open_desktop_reader("computer.open_screen_stream", json!({
                "target_id":display,"max_dimension":capture.max_long_edge,"min_interval_ms":1000,"diff_skip":capture.suppress_unchanged,
            }), cancel).await?;
            if value["target_id"] != display || value["mime_type"] != "image/jpeg" {
                return Err(EnvironmentError::Io);
            }
            let reader = self
                .attach_desktop_reader(
                    &value,
                    claim,
                    ReaderKind::Screen {
                        max_dimension: capture.max_long_edge.into(),
                    },
                    cancel,
                )
                .await?;
            Ok(Box::new(EnvdScreen {
                reader: Some(reader),
                display: display.to_owned(),
                cleanup_failed: self.cleanup_failed.clone(),
            }))
        }
    }

    struct EnvdScreen {
        reader: Option<Reader>,
        display: String,
        cleanup_failed: Arc<AtomicBool>,
    }

    impl ScreenStream for EnvdScreen {
        fn next(
            &mut self,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<Option<DesktopFrame>>> {
            Box::pin(async move {
                let reader = self.reader.as_mut().ok_or(EnvironmentError::Stale)?;
                let frame = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                    frame = reader.next_frame() => frame.map_err(observation_error)?,
                };
                frame
                    .map(|frame| {
                        let size = [frame.width, frame.height];
                        if jpeg_size(&frame.jpeg) != Some(size)
                            || !frame.jpeg.ends_with(&[0xff, 0xd9])
                        {
                            return Err(EnvironmentError::Io);
                        }
                        Ok(DesktopFrame {
                            jpeg: frame.jpeg,
                            geometry: DisplayGeometry {
                                display: self.display.clone(),
                                image_size: size,
                                evidence: FrameGeometry::Envd {
                                    proof: EnvdFrameProof(()),
                                },
                            },
                        })
                    })
                    .transpose()
            })
        }

        fn close(&mut self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                if let Some(reader) = self.reader.take() {
                    reader.close(&fresh_operation()).await.map_err(|error| {
                        self.cleanup_failed.store(true, Ordering::Release);
                        observation_error(error)
                    })?;
                }
                Ok(())
            })
        }
    }
}
