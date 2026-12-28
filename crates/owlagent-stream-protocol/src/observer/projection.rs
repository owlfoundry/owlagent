use owlagent_core::{CallArguments, CallDisposition};
use owlagent_harness::run::{
    BrowserHumanControlPhase, ModelPartKey, OmittedMediaKind, PublicCall, PublicCallRoute,
    PublicPartKind, PublicReply, PublicResultPart, RunDisposition, RunObservation,
};
use serde_json::{Value, json};

use crate::{
    consumer::{TOOL_OUTCOME_KEY, ToolOutcome},
    processor::EntityKind,
    wire::{
        ContentPart, Event, MessageContent, NonNullJson, PROTOCOL_VERSION, ReasoningMarker,
        SubagentFinishedOutcome, ToolMarker,
    },
};

use super::{
    AguiObserver, Batch, Call, CallAssociation, Error, Presentation, Scope, ScopedCall, Source,
};

impl AguiObserver {
    #[allow(
        clippy::too_many_lines,
        reason = "Keep the domain observation dispatch table together."
    )]
    pub(super) fn convert(
        &mut self,
        source: &Source<'_>,
        item: &RunObservation,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        match item {
            RunObservation::RunStarted if source.owner.is_none() && !self.started => {
                self.started = true;
                batch.events.push(Event::RunStarted {
                    header: source.base.clone(),
                    thread_id: self.thread.as_str().into(),
                    run_id: self.run.as_str().into(),
                    protocol_version: Some(PROTOCOL_VERSION.into()),
                    parent_run_id: None,
                    input: None,
                });
            }
            RunObservation::Child {
                parent_run,
                header,
                observation,
            } => {
                if parent_run != &source.header.run_id
                    || header.run_id == self.run
                    || header.run_id == *parent_run
                    || header.sequence == 0
                {
                    return Err(Error::Source("invalid inline parent or child identity"));
                }
                let id = header.run_id.as_str().to_owned();
                let child = Source::new(header, Some(id.clone()))?;
                let (name, prestart) = match observation.as_ref() {
                    RunObservation::ChildStarted { name } => (Some(name), None),
                    RunObservation::ChildPrestartFailed {
                        name, disposition, ..
                    } => (Some(name), Some(disposition.as_ref())),
                    _ => (None, None),
                };
                if let Some(name) = name {
                    if self.scopes.get(&id).is_some() {
                        return Err(Error::Source("inline invocation reused"));
                    }
                    self.scopes.insert(
                        id.clone(),
                        Scope {
                            thread: header.thread_id.clone(),
                            parent: source.owner.clone(),
                            last: header.sequence,
                            open: true,
                        },
                    );
                    batch.events.push(Event::SubagentStarted {
                        header: child.base.clone(),
                        subagent_run_id: id,
                        name: name.clone(),
                        description: None,
                        parent_subagent_run_id: source.owner.clone(),
                        parent_tool_call_id: None,
                        parent_message_id: None,
                    });
                    if let Some(disposition) = prestart {
                        self.close_child(&child, disposition, batch)?;
                    }
                } else {
                    let scope = self
                        .scopes
                        .get_mut(&id)
                        .ok_or(Error::Source("unknown child"))?;
                    if scope.thread != header.thread_id
                        || scope.parent != source.owner
                        || scope.last >= header.sequence
                        || !scope.open
                    {
                        return Err(Error::Source("foreign, terminated or out-of-order child"));
                    }
                    scope.last = header.sequence;
                    self.convert(&child, observation, batch)?;
                }
            }
            RunObservation::ChildFinished { disposition, .. } => {
                self.close_child(source, disposition, batch)?;
            }
            RunObservation::RunStarted | RunObservation::ChildStarted { .. } => {
                return Err(Error::Source("unexpected start"));
            }
            RunObservation::StepStarted { ordinal } => {
                let key = (source.owner.clone(), *ordinal);
                if self.steps.get(&key).is_some() {
                    return Err(Error::Source("step already active"));
                }
                self.steps.insert(key, ());
                batch.events.push(Event::StepStarted {
                    header: source.base.clone(),
                    subagent_run_id: source.owner.clone(),
                    step_name: ordinal.to_string(),
                });
            }
            RunObservation::StepFinished { ordinal } => {
                self.close_text(source, None, batch)?;
                self.close_step(source, *ordinal, batch)?;
            }
            RunObservation::ModelPartStarted { key, kind } => {
                self.open_part(source, key, *kind, batch)?;
            }
            RunObservation::ModelTextDelta {
                attempt,
                response,
                part,
                text,
            } => {
                let key = ModelPartKey {
                    attempt: attempt.clone(),
                    response: response.clone(),
                    part: *part,
                };
                // A resumed provider stream can begin with a delta for an already-open native part.
                if self
                    .parts
                    .get(&(source.owner.clone(), key.clone()))
                    .is_none()
                {
                    self.open_part(source, &key, PublicPartKind::Text, batch)?;
                }
                self.part_delta(source, &key, text, batch)?;
            }
            RunObservation::ModelPartDelta { key, delta } => {
                self.part_delta(source, key, delta, batch)?;
            }
            RunObservation::ToolArgumentsProgress { key, bytes } => {
                if !self
                    .parts
                    .get(&(source.owner.clone(), key.clone()))
                    .is_some_and(|part| part.open && part.kind == PublicPartKind::ToolArguments)
                {
                    return Err(Error::Source("argument progress without open part"));
                }
                batch.events.push(source.harness("owlagent.harness.tool_arguments", json!({"phase":"delta", "attempt":key.attempt,"response":key.response,"part":key.part,"bytes":bytes})));
            }
            RunObservation::ModelPartFinished { key } => {
                if !self
                    .parts
                    .get(&(source.owner.clone(), key.clone()))
                    .is_some_and(|part| part.kind == PublicPartKind::Text)
                {
                    self.close_part(source, key, batch)?;
                }
            }
            RunObservation::ModelAttemptFinished { attempt, response } => {
                self.close_parts(source, batch, |key, part| {
                    &key.attempt == attempt
                        && &key.response == response
                        && part.kind != PublicPartKind::Text
                })?;
            }
            RunObservation::CallsAccepted { response, calls } => {
                let mut before = None;
                for call in calls {
                    if &call.key.response_id != response
                        || before.is_some_and(|ordinal| ordinal >= call.key.ordinal)
                    {
                        return Err(Error::Source("unordered accepted calls"));
                    }
                    before = Some(call.key.ordinal);
                    self.accept_call(source, call, batch)?;
                }
            }
            RunObservation::DeferredCallsResumed {
                origin_run,
                response,
                calls,
            } => {
                self.resume_calls(source, origin_run, response, calls, batch)?;
            }
            RunObservation::CallReplied(reply) => self.reply(source, reply, batch)?,
            RunObservation::UsageReport(report) => self.usage(source, report, batch)?,
            RunObservation::MemoryContext {
                response,
                mounts,
                truncated,
            }
            | RunObservation::MemoryRecall {
                response,
                mounts,
                truncated,
            } => {
                let kind = if matches!(item, RunObservation::MemoryContext { .. }) {
                    "memory_context"
                } else {
                    "memory_recall"
                };
                let value =
                    json!({"kind":kind, "response":response,"mounts":mounts,"truncated":truncated});
                let event = source.harness("owlagent.harness.context", value.clone());
                if !self.processor.retain(&event).map_err(Error::Processor)? {
                    return Ok(());
                }
                let key = (source.owner.clone(), response.clone());
                if let Some(sources) = self.memory.get_mut(&key) {
                    sources.push(value.clone());
                } else {
                    self.memory.insert(key, vec![value.clone()]);
                }
                batch.events.push(event);
            }
            RunObservation::BrowserHumanControl {
                browser_key,
                call,
                phase,
            } => {
                let key = self.call_key(&source.header.run_id, call);
                if let Some(call) = self
                    .calls
                    .get(&key)
                    .filter(|call| call.visible && call.published && !call.answered)
                {
                    let phase = match phase {
                        BrowserHumanControlPhase::Waiting => "waiting",
                        BrowserHumanControlPhase::Resumed => "resumed",
                        BrowserHumanControlPhase::Yielded => "yielded",
                    };
                    batch.events.push(source.custom(
                        "owlagent.browser.human_control",
                        json!({"browser_key":browser_key,"tool_call_id":call.id,"phase":phase}),
                    ));
                }
            }
            RunObservation::ModelRequest { attempt, .. } => {
                self.close_text(source, None, batch)?;
                batch.events.push(
                    source.harness("owlagent.harness.model_request", json!({"attempt":attempt})),
                );
            }
            RunObservation::ModelResponse { response, accepted } => {
                self.close_text(source, Some(response), batch)?;
                batch.events.push(source.harness(
                    "owlagent.harness.model_response",
                    json!({"response":response,"accepted":accepted}),
                ));
            }
            #[cfg(feature = "realtime")]
            RunObservation::LiveOutput(output) => self.live_output(source, output, batch)?,
            // Steering receipts and recovery internals are not automatically converted to CUSTOM.
            _ => (),
        }
        Ok(())
    }

    fn open_part(
        &mut self,
        source: &Source<'_>,
        key: &ModelPartKey,
        kind: PublicPartKind,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let slot = (source.owner.clone(), key.clone());
        if self.parts.get(&slot).is_some() {
            return Err(Error::Source("duplicate provider part"));
        }
        let mut presentation = Presentation {
            kind,
            id: None,
            visible: false,
            open: true,
        };
        if kind == PublicPartKind::ToolArguments {
            batch.events.push(source.harness("owlagent.harness.tool_arguments", json!({"phase":"start", "attempt":key.attempt,"response":key.response,"part":key.part})));
        } else {
            let id = self.allocate("message")?;
            let (header, subagent_run_id, message_id) =
                (source.base.clone(), source.owner.clone(), id.clone());
            let start = match kind {
                PublicPartKind::Text => Event::TextMessageStart {
                    header,
                    subagent_run_id,
                    message_id,
                    role: None,
                    name: None,
                },
                _ => Event::ReasoningMessageStart {
                    header,
                    subagent_run_id,
                    message_id,
                    role: ReasoningMarker::Reasoning,
                },
            };
            presentation.visible = self.visible(EntityKind::Message, &id, &start)?;
            if presentation.visible {
                batch.events.push(start);
            }
            presentation.id = Some(id);
        }
        self.parts.insert(slot, presentation);
        Ok(())
    }

    fn part_delta(
        &mut self,
        source: &Source<'_>,
        key: &ModelPartKey,
        delta: &str,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let part = self
            .parts
            .get(&(source.owner.clone(), key.clone()))
            .filter(|part| part.open)
            .ok_or(Error::Source("part delta without open part"))?;
        if part.kind == PublicPartKind::ToolArguments {
            return Err(Error::Source(
                "unexpected textual delta for an argument part",
            ));
        } else if let Some(message_id) = part.id.as_ref().filter(|_| part.visible).cloned() {
            let (header, subagent_run_id, delta) =
                (source.base.clone(), source.owner.clone(), delta.into());
            batch.events.push(match part.kind {
                PublicPartKind::Text => Event::TextMessageContent {
                    header,
                    subagent_run_id,
                    message_id,
                    delta,
                },
                _ => Event::ReasoningMessageContent {
                    header,
                    subagent_run_id,
                    message_id,
                    delta,
                },
            });
        }
        Ok(())
    }

    fn close_part(
        &mut self,
        source: &Source<'_>,
        key: &ModelPartKey,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let part = self
            .parts
            .get_mut(&(source.owner.clone(), key.clone()))
            .filter(|part| part.open)
            .ok_or(Error::Source("part end without open part"))?;
        part.open = false;
        if part.kind == PublicPartKind::ToolArguments {
            batch.events.push(source.harness("owlagent.harness.tool_arguments", json!({"phase":"end", "attempt":key.attempt,"response":key.response,"part":key.part})));
        } else if let Some(message_id) = part.id.as_ref().filter(|_| part.visible).cloned() {
            let (mut header, subagent_run_id) = (source.base.clone(), source.owner.clone());
            batch.events.push(match part.kind {
                PublicPartKind::Text => {
                    if let Some(memory) = self
                        .memory
                        .get(&(source.owner.clone(), key.response.clone()))
                    {
                        header
                            .metadata
                            .get_or_insert_default()
                            .insert("memory_sources".into(), Value::Array(memory.clone()));
                    }
                    Event::TextMessageEnd {
                        header,
                        subagent_run_id,
                        message_id,
                    }
                }
                _ => Event::ReasoningMessageEnd {
                    header,
                    subagent_run_id,
                    message_id,
                },
            });
        }
        Ok(())
    }

    fn resume_calls(
        &mut self,
        source: &Source<'_>,
        origin_run: &owlagent_core::RunId,
        response: &owlagent_core::ResponseId,
        calls: &[PublicCall],
        batch: &mut Batch,
    ) -> Result<(), Error> {
        if source.owner.is_some() || origin_run == &source.header.run_id {
            return Err(Error::Source("deferred restore requires a prior root Run"));
        }
        let mut before = None;
        for proposal in calls {
            let key = ScopedCall {
                run: origin_run.clone(),
                call: proposal.key.clone(),
            };
            let current = ScopedCall {
                run: source.header.run_id.clone(),
                call: proposal.key.clone(),
            };
            if &proposal.key.response_id != response
                || before.is_some_and(|ordinal| ordinal >= proposal.key.ordinal)
                || self.calls.get(&key).is_some()
                || self.calls.get(&current).is_some()
                || self.resumed.get(&current).is_some()
                || proposal.route == PublicCallRoute::Frontend
                || proposal.arguments.is_some()
            {
                return Err(Error::Source("invalid restored call source"));
            }
            before = Some(proposal.key.ordinal);
            let published = self.prior_calls.get(&key).cloned();
            let call = if let Some(id) = published {
                self.inverse.insert(id.clone(), key.clone());
                batch
                    .known_tools
                    .push((id.clone(), proposal.name.clone(), None));
                Call {
                    proposal: proposal.clone(),
                    id,
                    published: true,
                    visible: true,
                    answered: false,
                    order: self.next,
                }
            } else if proposal.route == PublicCallRoute::Output {
                let id = self.allocate("tool")?;
                let visible =
                    self.visible(EntityKind::Tool, &id, &tool_start(source, proposal, &id))?;
                Call {
                    proposal: proposal.clone(),
                    id,
                    published: false,
                    visible,
                    answered: false,
                    order: self.next,
                }
            } else {
                return Err(Error::Source("missing prior call association"));
            };
            self.resumed.insert(current, key.clone());
            self.calls.insert(key, call);
        }
        Ok(())
    }

    fn accept_call(
        &mut self,
        source: &Source<'_>,
        proposal: &PublicCall,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let key = ScopedCall {
            run: source.header.run_id.clone(),
            call: proposal.key.clone(),
        };
        if self.calls.get(&key).is_some() || self.resumed.get(&key).is_some() {
            return Err(Error::Source("canonical call accepted twice"));
        }
        let id = self.allocate("tool")?;
        let opener = tool_start(source, proposal, &id);
        let visible = self.visible(EntityKind::Tool, &id, &opener)?;
        if source.owner.is_some() && proposal.route == PublicCallRoute::Frontend {
            return Err(Error::Route(
                "inline invocation cannot leave a frontend obligation",
            ));
        }
        if !visible && proposal.route == PublicCallRoute::Frontend {
            return Err(Error::Route("actionable frontend call is hidden"));
        }
        let mut call = Call {
            proposal: proposal.clone(),
            id,
            published: false,
            visible,
            answered: false,
            order: self.next,
        };
        if !matches!(
            proposal.route,
            PublicCallRoute::Frontend | PublicCallRoute::Output
        ) {
            self.publish_call(source, &key, &mut call, batch);
        }
        self.calls.insert(key, call);
        Ok(())
    }

    pub(super) fn publish_call(
        &mut self,
        source: &Source<'_>,
        key: &ScopedCall,
        call: &mut Call,
        batch: &mut Batch,
    ) {
        if call.published || !call.visible {
            return;
        }
        call.published = true;
        let id = call.id.clone();
        self.inverse.insert(id.clone(), key.clone());
        batch.associations.push(CallAssociation {
            thread: self.thread.clone(),
            source: key.clone(),
            tool_call_id: id.clone(),
        });
        batch.events.push(tool_start(source, &call.proposal, &id));
        let args = match &call.proposal.arguments {
            Some(CallArguments::Json(value)) => value.to_string(),
            Some(CallArguments::InvalidRaw(raw)) => raw.clone(),
            None => String::new(),
        };
        batch.events.push(Event::ToolCallArgs {
            header: source.base.clone(),
            subagent_run_id: source.owner.clone(),
            tool_call_id: id.clone(),
            delta: args,
        });
        batch.events.push(Event::ToolCallEnd {
            header: source.base.clone(),
            subagent_run_id: source.owner.clone(),
            tool_call_id: id,
        });
    }

    fn reply(
        &mut self,
        source: &Source<'_>,
        reply: &PublicReply,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let key = self.call_key(&source.header.run_id, &reply.call);
        let mut call = self
            .calls
            .get(&key)
            .cloned()
            .ok_or(Error::Source("reply without accepted call"))?;
        if call.answered || call.proposal.route == PublicCallRoute::Frontend {
            return Err(Error::Source(
                "duplicate reply or frontend result from Harness",
            ));
        }
        call.answered = true;
        self.publish_call(source, &key, &mut call, batch);
        if call.visible {
            let message_id = self.allocate("message")?;
            let (content, images, unavailable) = project_reply(reply)?;
            let mut header = source.base.clone();
            if let Some((key, value)) = match &reply.disposition {
                Some(CallDisposition::Failed(_)) => Some(("owlagent.system_failure", true.into())),
                Some(CallDisposition::Denied { .. }) => {
                    Some((TOOL_OUTCOME_KEY, ToolOutcome::Denied.as_str().into()))
                }
                Some(CallDisposition::Skipped { .. }) => {
                    Some((TOOL_OUTCOME_KEY, ToolOutcome::Skipped.as_str().into()))
                }
                _ => None,
            } {
                header
                    .metadata
                    .get_or_insert_default()
                    .insert(key.into(), value);
            }
            let result = Event::ToolCallResult {
                header,
                subagent_run_id: source.owner.clone(),
                message_id: message_id.clone(),
                tool_call_id: call.id.clone(),
                content,
                role: Some(ToolMarker::Tool),
            };
            if !self.visible(EntityKind::Message, &message_id, &result)? {
                return Err(Error::Source("visible call would lose its result"));
            }
            batch.events.push(result);
            if !images.is_empty() || unavailable > 0 {
                batch.events.push(source.custom(
                    "owlagent.tool_images",
                    json!({"tool_call_id":call.id, "images":images,"unavailable":unavailable}),
                ));
            }
        }
        self.calls.insert(key, call);
        Ok(())
    }

    fn close_text(
        &mut self,
        source: &Source<'_>,
        response: Option<&owlagent_core::ResponseId>,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let keys = self
            .parts
            .iter()
            .filter(|((owner, key), part)| {
                owner == &source.owner
                    && part.kind == PublicPartKind::Text
                    && response.is_none_or(|id| &key.response == id)
            })
            .map(|((_, key), _)| key.clone())
            .collect::<Vec<_>>();
        for key in keys {
            self.close_part(source, &key, batch)?;
            self.parts.remove(&(source.owner.clone(), key));
        }
        let delivered = self
            .memory
            .iter()
            .filter(|((owner, id), _)| {
                owner == &source.owner && response.is_none_or(|response| id == response)
            })
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in delivered {
            self.memory.remove(&key);
        }
        Ok(())
    }

    fn close_step(
        &mut self,
        source: &Source<'_>,
        ordinal: u64,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        if self
            .steps
            .remove(&(source.owner.clone(), ordinal))
            .is_none()
        {
            return Err(Error::Source("step finish without start"));
        }
        batch.events.push(Event::StepFinished {
            header: source.base.clone(),
            subagent_run_id: source.owner.clone(),
            step_name: ordinal.to_string(),
        });
        Ok(())
    }

    fn close_parts(
        &mut self,
        source: &Source<'_>,
        batch: &mut Batch,
        matches: impl Fn(&ModelPartKey, &Presentation) -> bool,
    ) -> Result<(), Error> {
        let keys = self
            .parts
            .iter()
            .filter(|((owner, key), part)| owner == &source.owner && matches(key, part))
            .map(|((_, key), _)| key.clone())
            .collect::<Vec<_>>();
        for key in keys {
            if self
                .parts
                .get(&(source.owner.clone(), key.clone()))
                .is_some_and(|part| part.open)
            {
                self.close_part(source, &key, batch)?;
            }
            self.parts.remove(&(source.owner.clone(), key));
        }
        Ok(())
    }

    pub(super) fn close_owner(
        &mut self,
        source: &Source<'_>,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        self.close_parts(source, batch, |_, _| true)?;
        let steps = self
            .steps
            .iter()
            .filter(|((owner, _), ())| owner == &source.owner)
            .map(|((_, step), ())| *step)
            .collect::<Vec<_>>();
        for step in steps {
            self.close_step(source, step, batch)?;
        }
        self.close_text(source, None, batch)?;
        #[cfg(feature = "realtime")]
        self.release_live(source, batch);
        Ok(())
    }

    pub(super) fn close_child(
        &mut self,
        source: &Source<'_>,
        disposition: &RunDisposition,
        batch: &mut Batch,
    ) -> Result<(), Error> {
        let id = source
            .owner
            .clone()
            .ok_or(Error::Source("child terminal in root scope"))?;
        self.close_owner(source, batch)?;
        let scope = self
            .scopes
            .get_mut(&id)
            .ok_or(Error::Source("missing child"))?;
        scope.open = false;
        let header = source.base.clone();
        let subagent_run_id = id;
        batch.events.push(match disposition {
            RunDisposition::Completed => Event::SubagentFinished {
                header,
                subagent_run_id,
                result: None,
                outcome: Some(SubagentFinishedOutcome::Success),
            },
            RunDisposition::Failed(failure) => Event::SubagentError {
                header,
                subagent_run_id,
                message: failure.message.clone(),
                code: Some(failure.code.clone()),
            },
            RunDisposition::Cancelled => Event::SubagentError {
                header,
                subagent_run_id,
                message: "Inline invocation cancelled".into(),
                code: Some("cancelled".into()),
            },
            RunDisposition::Suspended => {
                return Err(Error::Route(
                    "inline invocation did not settle its own input",
                ));
            }
        });
        Ok(())
    }
}

fn tool_start(source: &Source<'_>, proposal: &PublicCall, id: &str) -> Event {
    Event::ToolCallStart {
        header: source.base.clone(),
        subagent_run_id: source.owner.clone(),
        tool_call_id: id.into(),
        tool_call_name: proposal.name.clone(),
        parent_message_id: None,
    }
}

fn project_reply(reply: &PublicReply) -> Result<(MessageContent, Vec<Value>, usize), Error> {
    let mut parts = Vec::new();
    let mut images = Vec::new();
    let mut unavailable = 0;
    for item in &reply.content {
        let (text, metadata) = match item {
            PublicResultPart::Text(text) => (text.clone(), None),
            PublicResultPart::Structured(value) => (value.to_string(), None),
            PublicResultPart::Object {
                reference,
                media_type,
                display_name,
            } => {
                let object = &reference.object_id;
                if object.strip_prefix("obj_").is_none_or(|id| {
                    id.is_empty()
                        || !id
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
                }) {
                    return Err(Error::Source("invalid public object identity"));
                }
                let kind = object_kind(media_type.as_deref());
                let descriptor = json!({
                    "object_ref": format!("owlagent-object://{object}"),
                    "kind": kind,
                    "media_type": media_type,
                    "display_name": display_name,
                });
                if kind == "image" {
                    images.push(descriptor.clone());
                }
                (
                    String::new(),
                    NonNullJson::try_from(json!({"owlagent.object_ref":descriptor})).ok(),
                )
            }
            PublicResultPart::MediaOmitted {
                kind,
                media_type,
                display_name,
            } => {
                if *kind == OmittedMediaKind::Image {
                    unavailable += 1;
                }
                (
                    String::new(),
                    NonNullJson::try_from(json!({"owlagent.media_omitted":{
                        "kind": kind,
                        "media_type": media_type,
                        "display_name": display_name,
                    }}))
                    .ok(),
                )
            }
        };
        parts.push(ContentPart::Text {
            id: None,
            text,
            metadata,
        });
    }
    let content = match parts.as_slice() {
        [] => MessageContent::Text(reply.disposition.as_ref().map_or_else(
            String::new,
            |disposition| match disposition {
                CallDisposition::Failed(failure) => failure.message.clone(),
                CallDisposition::Denied { reason } | CallDisposition::Skipped { reason } => {
                    reason.clone()
                }
                _ => serde_json::to_string(disposition).unwrap_or_default(),
            },
        )),
        [
            ContentPart::Text {
                text,
                metadata: None,
                ..
            },
        ] => MessageContent::Text(text.clone()),
        _ => MessageContent::Parts(parts),
    };
    Ok((content, images, unavailable))
}

fn object_kind(media_type: Option<&str>) -> &'static str {
    let media_type = media_type
        .and_then(|value| value.split(';').next())
        .unwrap_or_default()
        .trim();
    match media_type.split_once('/') {
        Some((kind, _)) if kind.eq_ignore_ascii_case("image") => "image",
        Some((kind, _)) if kind.eq_ignore_ascii_case("audio") => "audio",
        Some((kind, _)) if kind.eq_ignore_ascii_case("video") => "video",
        Some((kind, _)) if kind.eq_ignore_ascii_case("text") => "document",
        _ if media_type.eq_ignore_ascii_case("application/pdf") => "document",
        _ => "object",
    }
}
