//! Incremental presentation of the Host's filtered AG-UI journal.
//!
//! Assign a contiguous durable position starting at one **after** processing and
//! fragmentation. This is independent of the source observation sequence. Pass transient
//! deliveries separately; they can be dropped or coalesced without changing a display cut.

mod citations;
mod fold;
mod interactions;
mod paging;
mod patch;
mod snapshot;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io::{self, Write},
};

use owlagent_core::{RunId, ThreadId};
use serde::{Deserialize, Serialize};

pub use interactions::{InteractionPrompt, PendingInteraction, PendingInteractions};
pub use paging::{DISPLAY_PAGE_ITEMS, PagedDisplaySnapshot, SealedDisplayPage};
pub use patch::{
    FIELD_CHARS, Item, ItemChange, ItemFields, ItemId, ItemKind, ItemList, ItemPatch, ItemShape,
    ItemStatus, ItemValue, OBSERVATION_BYTES,
};
pub use snapshot::{
    CONTINUATION_VERSION, ContentAvailability, ContentBinding, ContentRef, DisplayContinuation,
    DisplaySnapshot, ResumeExpected,
};

use crate::{
    consumer::{Grammar, RunPhase},
    correlation::{CallAssociation, ScopedCall},
    fragment::{self, CustomEventAssembler},
    transaction::Journal,
    wire::{self, Event},
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisplayIdentity {
    pub thread: ThreadId,
    pub run: RunId,
    pub producer_incarnation: String,
    pub audience: String,
    pub processor_version: String,
    pub retention_version: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FramePosition {
    Durable(u64),
    Transient,
}

/// Host-supplied association from the same authorized journal position. A call association
/// belongs to its projected opener (or accompanies a later visible frame for that same call).
/// For an assembled custom event, supply its correlation at the completing slice.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrameCorrelation {
    pub request: Option<String>,
    pub call: Option<CallAssociation>,
    /// Scoped replacements for entire display fields, keyed by field name (e.g. `args`).
    /// A message snapshot projecting more than one target cannot carry these bindings.
    pub content_refs: BTreeMap<String, ContentRef>,
    /// Previously projected root call name, when a fresh Run first sees its carried result.
    /// Requires the original call association from the Host's authorized predecessor journal.
    pub prior_call_name: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunStatus {
    Idle,
    Open,
    Finished,
    Failed,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Observed {
    pub position: FramePosition,
    /// A verified redelivery or an incomplete slice has no new application event.
    pub event: Option<Event>,
    pub patch: Option<ItemPatch>,
}

#[derive(Debug, thiserror::Error)]
pub enum DisplayError {
    #[error("display journal gap or conflict: {0}; obtain a consistent cut or suffix")]
    Journal(&'static str),
    #[error("invalid display patch: {0}")]
    Patch(&'static str),
    #[error("incompatible display cut: {0}; obtain a fresh compatible cut")]
    Cut(&'static str),
    #[error("invalid content reference: {0}; obtain a fresh compatible cut")]
    Content(&'static str),
    #[error("invalid pending interaction: {0}")]
    Interaction(&'static str),
    #[error(transparent)]
    Grammar(#[from] crate::consumer::StreamError),
    #[error(transparent)]
    Fragment(#[from] fragment::FragmentGap),
}

type Owner = Option<String>;
type Request = Option<String>;
type RequestScope = (Owner, Request);
type ActiveItems = HashMap<Owner, HashMap<Request, BTreeSet<u64>>>;

/// Detached, single-Run display state. The Host remains responsible for assigning positions,
/// authorizing publication and keeping the running producer resident during reconnects.
pub struct DisplayFold {
    identity: DisplayIdentity,
    watermark: Option<u64>,
    evidence: Option<String>,
    evidence_verified: bool,
    grammar: Grammar,
    fragments: CustomEventAssembler,
    items: ItemList,
    active: ActiveItems,
    calls: Journal<ScopedCall, ItemId>,
    sealed_pages: Vec<std::sync::Arc<SealedDisplayPage>>,
    inverse_calls: HashMap<ItemId, ScopedCall>,
    tails: BTreeMap<RequestScope, ItemId>,
    pending: PendingInteractions,
}

impl DisplayFold {
    #[must_use]
    pub fn new(identity: DisplayIdentity) -> Self {
        Self {
            identity,
            watermark: None,
            evidence: None,
            evidence_verified: false,
            grammar: Grammar::for_display(),
            fragments: CustomEventAssembler::default(),
            items: ItemList::default(),
            active: HashMap::new(),
            calls: Journal::default(),
            sealed_pages: Vec::new(),
            inverse_calls: HashMap::new(),
            tails: BTreeMap::new(),
            pending: PendingInteractions::default(),
        }
    }

    #[must_use]
    pub fn items(&self) -> &[Item] {
        self.items.items()
    }

    #[must_use]
    pub fn state(&self) -> &serde_json::Value {
        self.grammar.visible_state()
    }

    #[must_use]
    pub const fn run_status(&self) -> RunStatus {
        match self.grammar.phase() {
            RunPhase::Idle => RunStatus::Idle,
            RunPhase::Open => RunStatus::Open,
            RunPhase::Finished => RunStatus::Finished,
            RunPhase::Failed => RunStatus::Failed,
        }
    }

    #[must_use]
    pub const fn watermark(&self) -> Option<u64> {
        self.watermark
    }

    #[must_use]
    pub fn tail(&self, owner: Option<&str>, request: Option<&str>) -> Option<&Item> {
        self.tails
            .get(&(owner.map(str::to_owned), request.map(str::to_owned)))
            .and_then(|id| self.items.get(id))
    }

    #[must_use]
    pub fn call(&self, source: &ScopedCall) -> Option<&Item> {
        self.calls.get(source).and_then(|id| self.items.get(id))
    }

    /// Commit exactly one visible delivery, or leave the fold unchanged. For a same-position
    /// retry the actual frame and correlation must equal the bounded, exact watermark evidence.
    /// If proof is unavailable (such as for omitted, externalized or oversized payloads), replay after
    /// the watermark, not retry that position. No older position is accepted.
    ///
    /// # Errors
    /// Rejects incompatible positions, correlation, fragments, grammar or patch changes.
    pub fn apply(
        &mut self,
        position: FramePosition,
        frame: Event,
        correlation: &FrameCorrelation,
    ) -> Result<Observed, DisplayError> {
        let observed = |event, patch| Observed {
            position,
            event,
            patch,
        };
        if fragment::is_transient(&frame) {
            if position != FramePosition::Transient || *correlation != FrameCorrelation::default() {
                return Err(DisplayError::Journal(
                    "transient frames cannot carry a durable position or correlation",
                ));
            }
            return Ok(observed(
                self.accept_transient(&frame).then_some(frame),
                None,
            ));
        }
        let FramePosition::Durable(next) = position else {
            return Err(DisplayError::Journal(
                "durable frame lacks a journal position",
            ));
        };
        let evidence = if correlation.content_refs.is_empty() {
            compact_json(&(&frame, correlation), fragment::FRAME_BYTES)
        } else {
            None
        };
        if Some(next) == self.watermark {
            return if self.evidence_verified && self.evidence.is_some() && self.evidence == evidence
            {
                Ok(observed(None, None))
            } else {
                Err(DisplayError::Journal(
                    "unverified or conflicting redelivery",
                ))
            };
        }
        if self.watermark.unwrap_or_default().checked_add(1) != Some(next) {
            return Err(DisplayError::Journal("gap or backwards position"));
        }
        self.check_frame(&frame)?;
        self.check_correlation(correlation)?;
        let owner = frame.owner().map(str::to_owned);
        let (event, slice) = if fragment::is_fragment(&frame) {
            self.fragments.prepare(
                &self.identity.producer_incarnation,
                self.identity.run.as_str(),
                &frame,
            )?
        } else {
            (Some(frame), None)
        };
        let Some(event) = event else {
            if *correlation != FrameCorrelation::default()
                || !self.grammar.owner_is_open(owner.as_deref())
            {
                return Err(DisplayError::Journal(
                    "nonfinal fragment carries new association or has a closed owner",
                ));
            }
            self.fragments.commit_slice(slice);
            self.advance(next, evidence);
            return Ok(observed(None, None));
        };
        let plan = self.plan(next, &event, correlation)?;
        self.items.validate(&plan.patch)?;
        let known_tools = plan.prior_tool.iter().cloned().collect();
        // The grammar has its own touched-key journal. Once it commits there is no fallible
        // work left: the patch, slice and correlation were checked above against this cut.
        let event = if matches!(
            event,
            Event::TextMessageContent { .. }
                | Event::ReasoningMessageContent { .. }
                | Event::ToolCallArgs { .. }
        ) {
            // Explicit deltas only read grammar identity. The item plan validates the same
            // open/owner condition directly through its hash index, with no document clone.
            Some(event)
        } else {
            self.grammar
                .apply_with_known_tools([event], known_tools)?
                .events
                .pop()
        };
        self.fragments.commit_slice(slice);
        self.commit_plan(&plan);
        // Proof must not retain the payload that the presentation omitted or externalized.
        let excluded_payload = plan.omit_evidence
            || plan.patch.changes.iter().any(|change| {
                let data = match change {
                    ItemChange::Create { item } => &item.data,
                    ItemChange::Update { set, .. } => set,
                };
                data.values()
                    .any(|value| matches!(value, ItemValue::Reference(_) | ItemValue::Omitted))
            });
        self.advance(next, if excluded_payload { None } else { evidence });
        Ok(observed(
            event,
            (!plan.patch.changes.is_empty()).then_some(plan.patch),
        ))
    }

    fn advance(&mut self, position: u64, evidence: Option<String>) {
        self.watermark = Some(position);
        self.evidence_verified = evidence.is_some();
        self.evidence = evidence;
    }

    fn check_frame(&self, frame: &Event) -> Result<(), DisplayError> {
        if matches!(
            frame,
            Event::TextMessageChunk { .. }
                | Event::ReasoningMessageChunk { .. }
                | Event::ToolCallChunk { .. }
        ) {
            return Err(DisplayError::Journal(
                "normalize shorthand before journaling visible frames",
            ));
        }
        if let Event::RunStarted {
            thread_id,
            run_id,
            protocol_version,
            ..
        } = frame
            && (self.grammar.phase() != RunPhase::Idle
                || thread_id != self.identity.thread.as_str()
                || run_id != self.identity.run.as_str()
                || protocol_version.as_deref() != Some(wire::PROTOCOL_VERSION))
        {
            return Err(DisplayError::Journal("foreign Run or incompatible start"));
        }
        if matches!(frame, Event::RunError { .. } | Event::RunFinished { .. })
            && !self.fragments.is_empty()
        {
            return Err(DisplayError::Journal(
                "Run terminal overtook an incomplete fragment group",
            ));
        }
        if matches!(
            frame,
            Event::SubagentFinished { .. } | Event::SubagentError { .. }
        ) && self.fragments.has_owner(frame.owner())
        {
            return Err(DisplayError::Journal(
                "child terminal overtook an incomplete fragment group",
            ));
        }
        Ok(())
    }

    fn check_correlation(&self, correlation: &FrameCorrelation) -> Result<(), DisplayError> {
        if correlation
            .request
            .as_ref()
            .is_some_and(|id| id.is_empty() || id.len() > 4096)
        {
            return Err(DisplayError::Journal("invalid request correlation"));
        }
        for reference in correlation.content_refs.values() {
            reference.validate_scope(&self.identity)?;
        }
        Ok(())
    }

    fn accept_transient(&self, event: &Event) -> bool {
        if !self.grammar.owner_is_open(event.owner()) {
            return false;
        }
        if let Event::Custom { name, value, .. } = event
            && name == "owlagent.harness.tool_progress"
        {
            return value["tool_call_id"]
                .as_str()
                .and_then(|id| self.items.get(&ItemId::new(ItemKind::ToolCall, id)))
                .is_some_and(|item| {
                    item.status == ItemStatus::InProgress
                        && event
                            .owner()
                            .is_none_or(|owner| item.owner.as_deref() == Some(owner))
                });
        }
        true
    }
}

fn compact_json(value: &impl Serialize, limit: usize) -> Option<String> {
    struct Bounded(Vec<u8>, usize);
    impl Write for Bounded {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.0.len().saturating_add(buf.len()) > self.1 {
                return Err(io::Error::other("display byte budget"));
            }
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut buf = Bounded(Vec::new(), limit);
    serde_json::to_writer(&mut buf, value).ok()?;
    String::from_utf8(buf.0).ok()
}
