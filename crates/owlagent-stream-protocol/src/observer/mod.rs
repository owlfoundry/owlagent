//! Process-local conversion of ordered public Harness observations.

mod projection;
#[cfg(feature = "realtime")]
mod realtime;
mod terminal;

use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{CallKey, ContributionKey, ModelUsageRecord, RunId, ThreadId, UsageId};
use owlagent_harness::run::{
    EventHeader, HarnessObservation, HarnessRunEvent, ModelPartKey, PublicCall, PublicPartKind,
};
use serde_json::{Value, json};

use crate::{
    consumer::{Grammar, StreamError},
    fragment::{self, FragmentError},
    processor::{self, AguiEventProcessor, Identity},
    transaction::Journal,
    wire::{BaseEvent, Event, Timestamp},
};

#[derive(Debug, thiserror::Error)]
pub enum AguiObservationError {
    #[error("invalid source observation: {0}")]
    Source(&'static str),
    #[error("unsupported interaction route: {0}")]
    Route(&'static str),
    #[error("audience processor rejected projection: {0}")]
    Processor(String),
    #[error(transparent)]
    Stream(#[from] StreamError),
    #[error(transparent)]
    Fragment(#[from] FragmentError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Number(#[from] crate::wire::OutOfRange),
}

type Error = AguiObservationError;
type Owner = Option<String>;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ScopedCall {
    pub run: RunId,
    pub call: CallKey,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallAssociation {
    pub thread: ThreadId,
    pub source: ScopedCall,
    pub tool_call_id: String,
}

#[derive(Debug, Default)]
pub struct ObservationBatch {
    pub durable: Vec<Event>,
    pub transient: Vec<Event>,
    pub associations: Vec<CallAssociation>,
    /// Highest root observation represented by a durable frame in this batch.
    pub watermark: Option<u64>,
}

#[derive(Clone)]
struct Scope {
    thread: ThreadId,
    parent: Owner,
    last: u64,
    open: bool,
}

#[derive(Clone)]
struct Presentation {
    kind: PublicPartKind,
    id: Option<String>,
    visible: bool,
    open: bool,
}

#[derive(Clone)]
struct Call {
    proposal: PublicCall,
    id: String,
    published: bool,
    visible: bool,
    answered: bool,
    order: u64,
}

#[derive(Default)]
struct Batch {
    events: Vec<Event>,
    associations: Vec<CallAssociation>,
    known_tools: Vec<(String, String, Owner)>,
}

struct Source<'a> {
    header: &'a EventHeader,
    owner: Owner,
    base: BaseEvent,
}

impl<'a> Source<'a> {
    fn new(header: &'a EventHeader, owner: Owner) -> Result<Self, Error> {
        let ms = i64::try_from(
            header
                .occurred_at
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .map_err(|_| crate::wire::OutOfRange)?;
        Ok(Self {
            header,
            owner,
            base: BaseEvent {
                timestamp: Some(Timestamp::try_from(ms)?),
                ..BaseEvent::default()
            },
        })
    }
    fn custom(&self, name: &str, value: Value) -> Event {
        Event::Custom {
            header: self.base.clone(),
            subagent_run_id: self.owner.clone(),
            name: name.into(),
            value,
        }
    }
    fn harness(&self, name: &str, event: Value) -> Event {
        let mut envelope = json!({"thread_id":self.header.thread_id, "run_id":self.header.run_id, "sequence":self.header.sequence, "occurred_at":self.header.occurred_at});
        envelope["event"] = event;
        self.custom(name, envelope)
    }
}

/// Convert one Harness Thread/Run, excluding inline child sources.
pub struct HarnessAguiObserver {
    inner: HarnessAguiStreamObserver,
}

/// Convert a root Run and its inline descendants in root production order.
pub struct HarnessAguiStreamObserver {
    thread: ThreadId,
    run: RunId,
    last: u64,
    next: u64,
    started: bool,
    finished: bool,
    grammar: Grammar,
    scopes: Journal<String, Scope>,
    parts: Journal<(Owner, ModelPartKey), Presentation>,
    calls: Journal<ScopedCall, Call>,
    resumed: Journal<ScopedCall, ScopedCall>,
    prior_calls: BTreeMap<ScopedCall, String>,
    inverse: Journal<String, ScopedCall>,
    usage: Journal<ContributionKey, ModelUsageRecord>,
    frontiers: Journal<(Owner, UsageId), u64>,
    gaps: Journal<ContributionKey, u64>,
    steps: Journal<(Owner, u64), ()>,
    memory: Journal<(Owner, owlagent_core::ResponseId), Vec<Value>>,
    #[cfg(feature = "realtime")]
    live: Journal<realtime::PartKey, realtime::Transcript>,
    processor: Box<dyn AguiEventProcessor + Send + Sync>,
}

impl HarnessAguiObserver {
    #[must_use]
    pub fn new(thread: ThreadId, run: RunId) -> Self {
        Self {
            inner: HarnessAguiStreamObserver::new(thread, run),
        }
    }

    #[must_use]
    pub fn with_processor(
        mut self,
        processor: impl AguiEventProcessor + Send + Sync + 'static,
    ) -> Self {
        self.inner = self.inner.with_processor(processor);
        self
    }

    /// Supply the trusted, unanswered call associations for this audience's prior delivery.
    ///
    /// # Errors
    /// Rejects foreign, duplicate or malformed associations and reconfiguration after start.
    pub fn with_prior_calls(
        mut self,
        calls: impl IntoIterator<Item = CallAssociation>,
    ) -> Result<Self, Error> {
        self.inner = self.inner.with_prior_calls(calls)?;
        Ok(self)
    }

    /// # Errors
    /// Rejects foreign, child, out-of-order or unprojectable observations atomically.
    pub fn observe<O>(&mut self, item: &HarnessRunEvent<O>) -> Result<ObservationBatch, Error> {
        self.inner.observe_item(item, false)
    }

    /// # Errors
    /// Returns truncation if no root terminal was delivered.
    pub fn finish(&self) -> Result<(), StreamError> {
        self.inner.finish()
    }

    #[must_use]
    pub fn source_call(&self, id: &str) -> Option<&ScopedCall> {
        self.inner.source_call(id)
    }

    #[must_use]
    pub fn projected_call(&self, source: &ScopedCall) -> Option<&str> {
        self.inner.projected_call(source)
    }
}

impl HarnessAguiStreamObserver {
    #[must_use]
    pub fn new(thread: ThreadId, run: RunId) -> Self {
        Self {
            thread,
            run,
            last: 0,
            next: 0,
            started: false,
            finished: false,
            grammar: Grammar::default(),
            scopes: Journal::default(),
            parts: Journal::default(),
            calls: Journal::default(),
            resumed: Journal::default(),
            prior_calls: BTreeMap::new(),
            inverse: Journal::default(),
            usage: Journal::default(),
            frontiers: Journal::default(),
            gaps: Journal::default(),
            steps: Journal::default(),
            memory: Journal::default(),
            #[cfg(feature = "realtime")]
            live: Journal::default(),
            processor: Box::new(Identity),
        }
    }

    #[must_use]
    pub fn with_processor(
        mut self,
        processor: impl AguiEventProcessor + Send + Sync + 'static,
    ) -> Self {
        self.processor = Box::new(processor);
        self
    }

    /// Supply previously published, unanswered call IDs from the trusted Host journal for the
    /// same audience. An association does not authorize a call absent from the restored cut.
    ///
    /// # Errors
    /// Rejects foreign, duplicate or malformed associations and reconfiguration after start.
    pub fn with_prior_calls(
        mut self,
        calls: impl IntoIterator<Item = CallAssociation>,
    ) -> Result<Self, Error> {
        if self.last != 0 || !self.prior_calls.is_empty() {
            return Err(Error::Source("cannot replace prior call associations"));
        }
        let mut ids = BTreeSet::new();
        for association in calls {
            let run = association.source.run.as_str();
            let prefix = format!("{}:{run}:tool:", run.len());
            if association.thread != self.thread
                || association.source.run == self.run
                || !association
                    .tool_call_id
                    .strip_prefix(&prefix)
                    .is_some_and(|ordinal| {
                        ordinal
                            .parse::<u64>()
                            .is_ok_and(|number| number != 0 && number.to_string() == ordinal)
                    })
                || !ids.insert(association.tool_call_id.clone())
                || self
                    .prior_calls
                    .insert(association.source, association.tool_call_id)
                    .is_some()
            {
                return Err(Error::Source("invalid prior call association"));
            }
        }
        Ok(self)
    }

    fn call_key(&self, run: &RunId, call: &CallKey) -> ScopedCall {
        let key = ScopedCall {
            run: run.clone(),
            call: call.clone(),
        };
        self.resumed.get(&key).cloned().unwrap_or(key)
    }

    #[must_use]
    pub fn source_call(&self, id: &str) -> Option<&ScopedCall> {
        self.inverse.get(&id.into())
    }

    #[must_use]
    pub fn projected_call(&self, source: &ScopedCall) -> Option<&str> {
        self.calls
            .get(source)
            .filter(|item| item.published && item.visible)
            .map(|item| item.id.as_str())
    }

    /// Ordered, immutable correlation from successful publication is maintained even after a child terminates.
    ///
    /// # Errors
    /// Rejects foreign, out-of-order or unprojectable observations atomically.
    pub fn observe<O>(&mut self, item: &HarnessRunEvent<O>) -> Result<ObservationBatch, Error> {
        self.observe_item(item, true)
    }

    /// # Errors
    /// Reports truncation unless the root terminal was delivered.
    pub fn finish(&self) -> Result<(), StreamError> {
        if self.finished {
            self.grammar.finish()
        } else {
            Err(StreamError::Truncated)
        }
    }

    fn observe_item<O>(
        &mut self,
        item: &HarnessRunEvent<O>,
        children: bool,
    ) -> Result<ObservationBatch, Error> {
        let header = match item {
            HarnessRunEvent::Observation { header, .. } => header,
            HarnessRunEvent::Result(event) => &event.header,
        };
        if self.finished
            || header.thread_id != self.thread
            || header.run_id != self.run
            || header.sequence <= self.last
        {
            return Err(Error::Source(
                "wrong source, terminated Run or non-increasing sequence",
            ));
        }
        let prior = (self.next, self.started, self.finished);
        let source = Source::new(header, None)?;
        let result = self
            .convert_item(item, children, &source)
            .and_then(|batch| self.publish(batch, header.sequence));
        self.settle_transaction(result.is_ok());
        if result.is_ok() {
            self.last = header.sequence;
        } else {
            (self.next, self.started, self.finished) = prior;
        }
        result
    }

    fn convert_item<O>(
        &mut self,
        item: &HarnessRunEvent<O>,
        children: bool,
        source: &Source<'_>,
    ) -> Result<Batch, Error> {
        let mut batch = Batch::default();
        match item {
            HarnessRunEvent::Observation { observation, .. } => {
                if !self.started && !matches!(observation, HarnessObservation::RunStarted) {
                    if let HarnessObservation::UsageReport(report) = observation {
                        self.usage(source, report, &mut Batch::default())?;
                        return Ok(batch);
                    }
                    return Err(Error::Source("missing root start"));
                }
                if !children && matches!(observation, HarnessObservation::Child { .. }) {
                    return Err(Error::Source("child source in single-Run observer"));
                }
                self.convert(source, observation, &mut batch)?;
            }
            HarnessRunEvent::Result(event) => {
                if event.result.outcome.identity().run_id != self.run
                    || event.result.outcome.identity().history.thread_id != self.thread
                {
                    return Err(Error::Source("terminal identity differs from source"));
                }
                self.terminal(source, &event.result, &mut batch)?;
                self.finished = true;
            }
        }
        Ok(batch)
    }

    fn publish(&mut self, batch: Batch, sequence: u64) -> Result<ObservationBatch, Error> {
        let mut result = ObservationBatch {
            associations: batch.associations,
            ..ObservationBatch::default()
        };
        let mut visible = Vec::new();
        for (ordinal, event) in batch.events.into_iter().enumerate() {
            let Some(event) =
                processor::process(&*self.processor, event).map_err(Error::Processor)?
            else {
                continue;
            };
            if fragment::is_transient(&event) {
                result
                    .transient
                    .extend(fragment::fragment(event, sequence, ordinal)?);
            } else {
                visible.push((ordinal, event));
            }
        }
        for (ordinal, event) in &visible {
            result
                .durable
                .extend(fragment::fragment(event.clone(), sequence, *ordinal)?);
        }
        self.grammar.apply_with_known_tools(
            visible.into_iter().map(|(_, event)| event),
            batch.known_tools,
        )?;
        result.watermark = (!result.durable.is_empty()).then_some(sequence);
        Ok(result)
    }

    fn settle_transaction(&mut self, commit: bool) {
        macro_rules! settle { ($($field:ident),+) => { $(if commit { self.$field.commit(); } else { self.$field.rollback(); })+ }; }
        settle!(
            scopes, parts, calls, resumed, inverse, usage, frontiers, gaps, steps, memory
        );
        #[cfg(feature = "realtime")]
        settle!(live);
    }

    fn allocate(&mut self, kind: &str) -> Result<String, Error> {
        self.next = self
            .next
            .checked_add(1)
            .ok_or(Error::Source("wire identity exhausted"))?;
        let run = self.run.as_str();
        Ok(format!("{}:{run}:{kind}:{}", run.len(), self.next))
    }

    fn visible(
        &self,
        kind: crate::processor::EntityKind,
        id: &str,
        opener: &Event,
    ) -> Result<bool, Error> {
        self.processor
            .visible(
                crate::processor::Entity {
                    kind,
                    id,
                    owner: opener.owner(),
                },
                opener,
            )
            .map_err(Error::Processor)
    }
}

fn ordered_children(scopes: &Journal<String, Scope>) -> BTreeMap<Owner, BTreeSet<String>> {
    let mut children: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for (id, scope) in scopes.iter().filter(|(_, scope)| scope.open) {
        children
            .entry(scope.parent.clone())
            .or_default()
            .insert(id.clone());
    }
    children
}
