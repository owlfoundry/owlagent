use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::Usage;
use owlagent_harness::{
    run::{HarnessRunResult, PublicCallRoute, RunDisposition},
    tools::{DeferredRequest, DeferredRequestKind},
    usage::UsageDisplay,
};
use serde_json::Value;

use crate::wire::{
    BaseEvent, Event, Interrupt, NonNullJson, RunFinishedOutcome, TokenCount, TokenUsage,
};

use super::{Batch, Error, HarnessAguiStreamObserver, ScopedCall, Source, ordered_children};

impl HarnessAguiStreamObserver {
    pub(super) fn usage(
        &mut self,
        source: &Source<'_>,
        report: &UsageDisplay,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let key = (source.owner.clone(), report.scope.usage_id.clone());
        if self
            .frontiers
            .get(&key)
            .is_some_and(|sequence| *sequence > report.scope.sequence)
        {
            return Err(Error::Source("usage frontier moved backwards"));
        }
        self.frontiers.insert(key, report.scope.sequence);
        if let Some(gap) = &report.gap
            && self
                .gaps
                .get(&gap.key)
                .is_none_or(|revision| *revision < gap.revision)
        {
            self.gaps.insert(gap.key.clone(), gap.revision);
        }
        for entry in &report.records {
            let record = &entry.record;
            if record.key.usage_id != report.scope.usage_id {
                return Err(Error::Source("usage contribution is outside its report"));
            }
            if let Some(prior) = self.usage.get(&record.key) {
                if !prior.same_attribution(record)
                    || prior.revision == record.revision
                        && prior.usage.counts != record.usage.counts
                {
                    return Err(Error::Source("usage revision has conflicting evidence"));
                }
                if prior.revision >= record.revision {
                    continue;
                }
            }
            self.usage.insert(record.key.clone(), record.clone());
        }
        batch.events.push(source.harness(
            "owlagent.harness.usage_report",
            serde_json::to_value(report)?,
        ));
        Ok(())
    }

    fn terminal_usage(&self) -> Result<Option<Vec<TokenUsage>>, Error> {
        let mut groups: BTreeMap<(&str, &str), Usage> = BTreeMap::new();
        for (key, record) in self.usage.iter() {
            if self
                .gaps
                .get(key)
                .is_some_and(|revision| *revision > record.revision)
            {
                continue;
            }
            let counts = record.usage.counts;
            let total = match groups.entry((&record.provider, &record.model)) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(counts);
                    continue;
                }
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            };
            macro_rules! accumulate { ($($field:ident),+) => { $(
                total.$field = total.$field.zip(counts.$field).map(|(left, right)|
                    left.checked_add(right).ok_or(crate::wire::OutOfRange)).transpose()?;
            )+ }; }
            accumulate!(
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
                reasoning_tokens
            );
        }
        let totals = groups
            .into_iter()
            .map(|((provider, model), totals)| {
                let bounded = |count: Option<u64>| count.map(TokenCount::try_from).transpose();
                Ok(TokenUsage {
                    provider: Some(provider.into()),
                    model: Some(model.into()),
                    input_tokens: bounded(totals.input_tokens)?,
                    output_tokens: bounded(totals.output_tokens)?,
                    cached_input_tokens: bounded(totals.cache_read_tokens)?,
                    cache_write_input_tokens: bounded(totals.cache_write_tokens)?,
                    reasoning_tokens: bounded(totals.reasoning_tokens)?,
                    total_tokens: bounded(
                        totals
                            .input_tokens
                            .zip(totals.output_tokens)
                            .map(|(input, output)| {
                                input.checked_add(output).ok_or(crate::wire::OutOfRange)
                            })
                            .transpose()?,
                    )?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok((!totals.is_empty()).then_some(totals))
    }

    pub(super) fn terminal<O>(
        &mut self,
        source: &Source<'_>,
        result: &HarnessRunResult<O>,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let usage = self.terminal_usage()?;
        let mut header = source.base.clone();
        let disposition = result.outcome.disposition();
        match disposition {
            RunDisposition::Failed(failure) => {
                batch.events.push(Event::RunError {
                    header,
                    message: failure.message.clone(),
                    code: Some(failure.code.clone()),
                    usage,
                });
                return Ok(());
            }
            RunDisposition::Cancelled if !self.started => {
                batch.events.push(Event::RunError {
                    header,
                    message: "Run cancelled before start".into(),
                    code: Some("cancelled".into()),
                    usage,
                });
                return Ok(());
            }
            _ => (),
        }
        let outcome = self.terminal_outcome(
            source,
            disposition,
            result
                .deferred
                .as_ref()
                .map(|deferred| deferred.requests.as_slice()),
            batch,
        )?;
        let children = ordered_children(&self.scopes);
        if let Some(active) = children.get(&None) {
            if !matches!(disposition, RunDisposition::Cancelled) {
                return Err(Error::Source(
                    "Run completed with an active inline invocation",
                ));
            }
            self.cancel_children(source, &children, active, batch)?;
        }
        self.close_owner(source, batch)?;
        let value = project_result(
            &mut header,
            disposition,
            result.public_view.as_ref(),
            result.output.is_some(),
        );
        batch.events.push(Event::RunFinished {
            header,
            thread_id: self.thread.as_str().into(),
            run_id: self.run.as_str().into(),
            result: value,
            outcome: Some(outcome),
            usage,
        });
        Ok(())
    }

    fn terminal_outcome(
        &mut self,
        source: &Source<'_>,
        disposition: &RunDisposition,
        deferred: Option<&[DeferredRequest]>,
        batch: &mut Batch,
    ) -> Result<RunFinishedOutcome, Error> {
        let frontend = self.pending_frontend();
        let outcome = match TurnEvidence::classify(disposition, !frontend.is_empty(), deferred)? {
            TurnEvidence::Success => {
                let mut pending = Vec::new();
                for (key, mut call) in frontend {
                    self.publish_call(source, &key, &mut call, batch);
                    pending.push(call.id.clone());
                    self.calls.insert(key, call);
                }
                RunFinishedOutcome::Success {
                    pending_tool_call_ids: (!pending.is_empty()).then_some(pending),
                }
            }
            TurnEvidence::Interrupt(deferred) => {
                let mut ids = BTreeSet::new();
                let mut interrupts = Vec::with_capacity(deferred.len());
                for request in deferred {
                    if request.request_id.is_empty() || !ids.insert(&request.request_id) {
                        return Err(Error::Route("interrupt IDs are empty or duplicated"));
                    }
                    let key = self.call_key(&self.run, &request.occurrence.call);
                    let Some(call) = self
                        .calls
                        .get(&key)
                        .filter(|call| call.published && call.visible && !call.answered)
                    else {
                        return Err(Error::Route("interrupt has no visible unsettled call"));
                    };
                    if call.proposal.route == PublicCallRoute::RetainedExternal {
                        return Err(Error::Route(
                            "retained external work cannot interrupt a turn",
                        ));
                    }
                    let (reason, response_schema) = match &request.kind {
                        DeferredRequestKind::Approval(_) => ("approval", None),
                        DeferredRequestKind::ExternalResult(external) => (
                            "external_result",
                            external.result_schema.as_object().cloned(),
                        ),
                    };
                    interrupts.push(Interrupt {
                        id: request.request_id.clone(),
                        reason: reason.into(),
                        message: None,
                        tool_call_id: Some(call.id.clone()),
                        response_schema,
                        expires_at: Some(
                            request
                                .expires_at
                                .format(&time::format_description::well_known::Rfc3339)
                                .map_err(|_| Error::Route("invalid interrupt expiry"))?,
                        ),
                        metadata: None,
                        subagent_run_id: None,
                    });
                }
                RunFinishedOutcome::Interrupt { interrupts }
            }
            TurnEvidence::Cancelled => RunFinishedOutcome::Cancelled,
        };
        Ok(outcome)
    }

    fn pending_frontend(&self) -> Vec<(ScopedCall, super::Call)> {
        let mut calls = self
            .calls
            .iter()
            .filter(|(_, call)| call.proposal.route == PublicCallRoute::Frontend && !call.answered)
            .map(|(key, call)| (key.clone(), call.clone()))
            .collect::<Vec<_>>();
        calls.sort_by_key(|(_, call)| call.order);
        calls
    }

    fn cancel_children(
        &mut self,
        source: &Source<'_>,
        tree: &BTreeMap<super::Owner, BTreeSet<String>>,
        ids: &BTreeSet<String>,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        for id in ids {
            let owner = Some(id.clone());
            if let Some(children) = tree.get(&owner) {
                self.cancel_children(source, tree, children, batch)?;
            }
            self.close_child(
                &Source {
                    header: source.header,
                    owner,
                    base: source.base.clone(),
                },
                &RunDisposition::Cancelled,
                batch,
            )?;
        }
        Ok(())
    }
}

/// Classify only explicit ownership and the actual terminal settlement evidence.
enum TurnEvidence<'a> {
    Success,
    Interrupt(&'a [DeferredRequest]),
    Cancelled,
}

impl<'a> TurnEvidence<'a> {
    fn classify(
        disposition: &RunDisposition,
        frontend: bool,
        deferred: Option<&'a [DeferredRequest]>,
    ) -> Result<Self, Error> {
        match (disposition, deferred) {
            (RunDisposition::Completed, None) => Ok(Self::Success),
            (RunDisposition::Completed, Some(_)) => {
                Err(Error::Route("completed Run includes a deferred batch"))
            }
            (RunDisposition::Suspended, Some(requests)) if !requests.is_empty() => {
                if frontend {
                    Err(Error::Route("frontend and blocking interrupt in one turn"))
                } else {
                    Ok(Self::Interrupt(requests))
                }
            }
            (RunDisposition::Suspended, _) => Err(Error::Route(
                "provider suspended without an outside decision",
            )),
            (RunDisposition::Cancelled, _) => Ok(Self::Cancelled),
            (RunDisposition::Failed(_), _) => {
                unreachable!("failures are projected before selecting an outcome")
            }
        }
    }
}

fn project_result(
    header: &mut BaseEvent,
    disposition: &RunDisposition,
    view: Option<&Value>,
    has_value: bool,
) -> Option<NonNullJson> {
    if !matches!(disposition, RunDisposition::Completed) {
        return None;
    }
    let value = view
        .cloned()
        .and_then(|value| NonNullJson::try_from(value).ok());
    if value.is_none() && (has_value || view == Some(&Value::Null)) {
        header
            .metadata
            .get_or_insert_default()
            .insert("owlagent.result_omitted".into(), true.into());
    }
    value
}

#[cfg(test)]
mod tests;
