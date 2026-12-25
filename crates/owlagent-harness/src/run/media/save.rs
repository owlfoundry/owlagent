use std::sync::{Arc, Mutex};

use bytes::Bytes;
use owlagent_core::{
    Content, EffectDisposition, ModelCallId, ModelResponse, OperationId, ResponseId, ResponsePart,
    SafeFailure, TerminalEffectOutcome,
};
use owlagent_model::OutputRequirement;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::run::{
    RunUse,
    bindings::{LiveRun, check_running, interrupted},
    driver::RunDriver,
    execution::{Dispatch, DispatchContext, EffectSupervision, PreparedInvocation},
};
use crate::{
    capability::{
        CapabilityState,
        media::{NativeImageKey, NativeImageStatus, media_error},
    },
    checkpoint::Frontier,
    tools::{
        AdmissionKey, EffectEvidence, EffectOwner, EffectTarget, OrderingPolicy,
        effect::EffectFrontier, ordering::ObservedOwner,
    },
};

use super::inline;

pub(in crate::run) const KEY: &str = "owlagent.native_images";
const MAX_ENTRIES: usize = 256;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SavedImage {
    response: ResponseId,
    key: NativeImageKey,
    operation: OperationId,
    reference: Option<String>,
}

impl RunDriver {
    #[expect(
        clippy::too_many_lines,
        reason = "image admission, publication and reconciliation share one owner"
    )]
    pub(in crate::run) async fn save_native_images(
        &mut self,
        live: &LiveRun,
        state: &CapabilityState,
        call: &ModelCallId,
        response: &mut ModelResponse,
    ) -> Result<(), SafeFailure> {
        let Some(saver) = &live.native_image_saver else {
            return if self.pending_native.is_some() {
                Err(media_error("native_image_saver_missing"))
            } else {
                Ok(())
            };
        };
        let mut entries = self.saved_images()?;
        let mut current = Vec::new();
        for (index, part) in response.parts.iter().enumerate() {
            let ResponsePart::Content(Content::Image {
                media_type, source, ..
            }) = part
            else {
                continue;
            };
            let Some(bytes) = inline(source).filter(|bytes| !bytes.is_empty()) else {
                return Err(media_error("native_image_bytes_required"));
            };
            let key = NativeImageKey {
                call: call.clone(),
                occurrence: u32::try_from(index)
                    .map_err(|_| media_error("native_image_occurrence_limit"))?,
                sha256: hex::encode(Sha256::digest(bytes)),
            };
            let entry = if let Some(index) = entries.iter().position(|entry| entry.key == key) {
                if entries[index].response != response.id {
                    return Err(media_error("native_image_occurrence_conflict"));
                }
                index
            } else {
                if entries.len() >= MAX_ENTRIES {
                    return Err(media_error("native_image_checkpoint_limit"));
                }
                entries.push(SavedImage {
                    response: response.id.clone(),
                    key: key.clone(),
                    operation: crate::run::pipeline::new_operation(),
                    reference: None,
                });
                entries.len() - 1
            };
            let effect = save_effect(&entries[entry]);
            let status = if let Some(reference) = entries[entry].reference.clone() {
                // Restore already checked this reference under reconciliation authority.
                NativeImageStatus::Confirmed(reference)
            } else {
                if !(live.authority)(&live.identity, effect.as_run_use()) {
                    return Err(media_error("native_image_save_denied"));
                }
                // A failed first lookup can already require reconciliation under this exact key.
                self.record_images(&entries);
                tokio::select! {
                    biased;
                    error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
                    status = query_status(saver.as_ref(), &key) => status?,
                }
            };
            let reference = match status {
                NativeImageStatus::Confirmed(reference) => checked_ref(reference)?,
                NativeImageStatus::Missing if entries[entry].reference.is_none() => {
                    let result = Arc::new(Mutex::new(None));
                    let sink = result.clone();
                    let saver = saver.clone();
                    let media_type = media_type.clone();
                    let image = bytes.clone();
                    let saving = key.clone();
                    let invocation = PreparedInvocation {
                        supervision: EffectSupervision::Ordinary,
                        effect,
                        #[cfg(feature = "browser")]
                        browser_wait: None,
                        ordering: OrderingPolicy::Independent,
                        transferable: false,
                        wait_mode: crate::run::execution::WaitMode::Owner,
                        release_at: None,
                        enclosing: None,
                        materialize: Box::new(move || {
                            Box::pin(async move {
                                let dispatch: Dispatch =
                                    Box::new(move |DispatchContext { cancellation, .. }| {
                                        Box::pin(async move {
                                            let outcome = saver
                                                .save(&saving, &media_type, image, cancellation)
                                                .await
                                                .and_then(checked_ref);
                                            let outcome = match outcome {
                                                Ok(reference) => Ok(reference),
                                                Err(mut error) => {
                                                    match query_status(saver.as_ref(), &saving)
                                                        .await
                                                    {
                                                        Ok(NativeImageStatus::Confirmed(
                                                            reference,
                                                        )) => checked_ref(reference),
                                                        Ok(NativeImageStatus::Missing) => {
                                                            error.effect = None;
                                                            Err(error)
                                                        }
                                                        _ => Err(media_error(
                                                            "native_image_reconcile_required",
                                                        )),
                                                    }
                                                }
                                            };
                                            let disposition = match &outcome {
                                                Ok(_) => EffectDisposition::Terminal {
                                                    outcome: TerminalEffectOutcome::Succeeded,
                                                },
                                                Err(error)
                                                    if error.code
                                                        != "native_image_reconcile_required"
                                                        && error.effect
                                                            != Some(
                                                                EffectDisposition::UnknownEffect,
                                                            ) =>
                                                {
                                                    EffectDisposition::Terminal {
                                                        outcome: TerminalEffectOutcome::Failed,
                                                    }
                                                }
                                                Err(_) => EffectDisposition::UnknownEffect,
                                            };
                                            *sink.lock().expect("native image completion") =
                                                Some(outcome);
                                            EffectEvidence::operation(disposition)
                                        })
                                    });
                                Ok(dispatch)
                            })
                        }),
                        authorize: Box::new(|| true),
                        authorize_objects: None,
                        cleanup: Box::new(|| Box::pin(async { true })),
                        observe_during_cleanup: true,
                        #[cfg(feature = "mcp")]
                        mcp_release: None,
                    };
                    let wait = Box::pin(self.admit_prepared(live, state, invocation, None)).await;
                    let wait = match wait {
                        Ok(wait) => wait,
                        Err(error) => {
                            // No foreground dispatch is returned on failed admission. Still
                            // preserve evidence from an earlier, potentially dispatched owner.
                            let effect = save_effect(&entries[entry]);
                            if !effect_may_have_run(live, &effect) {
                                entries.remove(entry);
                                self.record_images(&entries);
                            }
                            return Err(error);
                        }
                    };
                    let (_, evidence) = wait.await;
                    let result = result.lock().expect("native image completion").take();
                    match result {
                        Some(Ok(reference)) => reference,
                        other => {
                            if matches!(
                                evidence.disposition,
                                EffectDisposition::NotDispatched
                                    | EffectDisposition::Terminal {
                                        outcome: TerminalEffectOutcome::Failed
                                    }
                            ) {
                                entries.remove(entry);
                                self.record_images(&entries);
                            }
                            check_running(
                                &live.cancellation,
                                live.configuration.limits().deadline,
                            )?;
                            return other
                                .unwrap_or_else(|| {
                                    Err(media_error(
                                        if evidence.disposition == EffectDisposition::NotDispatched
                                        {
                                            "native_image_save_denied"
                                        } else {
                                            "native_image_reconcile_required"
                                        },
                                    ))
                                })
                                .map(|_| ());
                        }
                    }
                }
                NativeImageStatus::Missing | NativeImageStatus::Uncertain => {
                    return Err(media_error("native_image_reconcile_required"));
                }
            };
            if entries[entry]
                .reference
                .as_ref()
                .is_some_and(|previous| previous != &reference)
            {
                return Err(media_error("native_image_reference_changed"));
            }
            entries[entry].reference = Some(reference.clone());
            self.record_images(&entries);
            check_running(&live.cancellation, live.configuration.limits().deadline)?;
            current.push(json!({"occurrence":key.occurrence,"reference":reference}));
        }
        if !current.is_empty() {
            response.annotations.insert(KEY.into(), json!(current));
        }
        Ok(())
    }

    pub(in crate::run) async fn reconcile_native_images(
        &mut self,
        live: &LiveRun,
        frontier: &Frontier,
    ) -> Result<(), SafeFailure> {
        let mut entries = self.saved_images()?;
        if entries.is_empty() {
            // The accepted response is independent of whether any saver lookup or
            // effect reached its own checkpoint. Resume it rather than generating again.
            return Ok(());
        }
        let ordering = live.execution.ordering.as_deref();
        let saver = live
            .native_image_saver
            .as_ref()
            .ok_or_else(|| media_error("native_image_saver_missing"))?;
        for entry in &mut entries {
            let effect = save_effect(entry);
            let admission = AdmissionKey {
                scope: live.identity.history.clone(),
                owner: effect.owner.clone(),
            };
            if !(live.authority)(
                &live.identity,
                RunUse::Reconcile {
                    admission: &admission,
                    operation: &effect.operation,
                },
            ) {
                return Err(media_error("native_image_restore_denied"));
            }
            let status = tokio::select! {
                biased;
                error = interrupted(&live.cancellation, live.configuration.limits().deadline) => return Err(error),
                status = query_status(saver.as_ref(), &entry.key) => status?,
            };
            let disposition = match status {
                NativeImageStatus::Confirmed(reference) => {
                    let reference = checked_ref(reference)?;
                    if entry
                        .reference
                        .as_ref()
                        .is_some_and(|original| original != &reference)
                    {
                        return Err(media_error("native_image_reference_changed"));
                    }
                    entry.reference = Some(reference);
                    EffectDisposition::Terminal {
                        outcome: TerminalEffectOutcome::Succeeded,
                    }
                }
                NativeImageStatus::Missing if entry.reference.is_none() => {
                    let exact = matches!(frontier, Frontier::BeforeEffect { effect: original } if **original == effect);
                    if !exact && !effect_may_have_run(live, &effect) {
                        continue;
                    }
                    EffectDisposition::Terminal {
                        outcome: TerminalEffectOutcome::Failed,
                    }
                }
                _ => return Err(media_error("native_image_reconcile_required")),
            };
            if let Some(ordering) = ordering
                && let Some(original) = ordering
                    .snapshot()
                    .entries
                    .into_iter()
                    .find(|item| item.admission == admission)
                && ordering
                    .recover(
                        &original,
                        ObservedOwner::Done,
                        Some((
                            effect.target,
                            effect.operation,
                            EffectEvidence::operation(disposition),
                        )),
                    )
                    .is_none()
            {
                return Err(media_error("native_image_reconcile_required"));
            }
        }
        entries.retain(|entry| entry.reference.is_some());
        self.record_images(&entries);
        Ok(())
    }

    fn saved_images(&self) -> Result<Vec<SavedImage>, SafeFailure> {
        self.extensions.get(KEY).map_or_else(
            || Ok(Vec::new()),
            |value| {
                let entries: Vec<SavedImage> = serde_json::from_value(value.clone())
                    .map_err(|_| media_error("native_image_checkpoint_invalid"))?;
                if entries.len() > MAX_ENTRIES
                    || entries.iter().any(|entry| {
                        entry.key.sha256.len() != 64 || entry.operation.as_str().is_empty()
                    })
                {
                    return Err(media_error("native_image_checkpoint_invalid"));
                }
                Ok(entries)
            },
        )
    }

    fn record_images(&mut self, entries: &[SavedImage]) {
        if entries.is_empty() {
            self.extensions.remove(KEY);
        } else {
            self.extensions.insert(KEY.into(), json!(entries));
        }
    }
}

/// Reject an impossible response before any occurrence enters saver reconciliation.
pub(in crate::run) fn needs_native_save(response: &ModelResponse) -> Result<bool, SafeFailure> {
    let mut count = 0;
    for part in &response.parts {
        if let ResponsePart::Content(Content::Image { source, .. }) = part {
            if inline(source).is_none_or(Bytes::is_empty) {
                return Err(media_error("native_image_bytes_required"));
            }
            count += 1;
            if count > MAX_ENTRIES {
                return Err(media_error("native_image_checkpoint_limit"));
            }
        }
    }
    Ok(count > 0)
}

pub(in crate::run) fn output_digest(output: &OutputRequirement) -> String {
    hex::encode(Sha256::digest(
        serde_json::to_vec(output).expect("output serialization"),
    ))
}

fn effect_may_have_run(live: &LiveRun, effect: &EffectFrontier) -> bool {
    live.execution.ordering.as_ref().is_some_and(|ordering| {
        ordering.snapshot().entries.iter().any(|entry| {
            entry.admission.scope == live.identity.history
                && entry.admission.owner == effect.owner
                && entry.operations.iter().any(|record| {
                    record.operation == effect.operation
                        && record.disposition != Some(EffectDisposition::NotDispatched)
                })
        })
    })
}

async fn query_status(
    saver: &dyn crate::capability::media::NativeImageSaver,
    key: &NativeImageKey,
) -> Result<NativeImageStatus, SafeFailure> {
    tokio::time::timeout(std::time::Duration::from_secs(5), saver.status(key))
        .await
        .map_err(|_| media_error("native_image_reconcile_required"))?
}

fn checked_ref(reference: String) -> Result<String, SafeFailure> {
    if reference.trim().is_empty()
        || reference.len() > 4096
        || reference.chars().any(char::is_control)
    {
        return Err(media_error("native_image_reference_invalid"));
    }
    Ok(reference)
}

fn save_effect(saved: &SavedImage) -> EffectFrontier {
    EffectFrontier {
        owner: EffectOwner::MediaSave {
            media_id: saved.operation.as_str().into(),
        },
        operation: saved.operation.clone(),
        target: EffectTarget {
            surface: "owlagent.native_image_saver".into(),
            provider: None,
            device: None,
            generation: None,
            session: None,
        },
        method: "save_image".into(),
        operands: Arc::new(json!(saved.key)),
        proposal: Arc::new(json!({"response":saved.response})),
        decision: Arc::new(json!(null)),
    }
}
