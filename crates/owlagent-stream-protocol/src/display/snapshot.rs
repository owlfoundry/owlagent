use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::{
    DisplayError, DisplayFold, DisplayIdentity, FrameCorrelation, Item, ItemId, ItemKind, ItemList,
    ItemStatus, ItemValue, RequestScope, citations, compact_json,
};
use crate::{
    consumer::{Grammar, RunPhase},
    correlation::ScopedCall,
    fragment::{self, AssemblyCut, CustomEventAssembler},
    transaction::Journal,
    wire::{Event, Timestamp},
};

pub const CONTINUATION_VERSION: u32 = 2;

/// An opaque Host retention reference. It is scoped to one authorized display projection
/// and never grants access to private state or Agent objects.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentRef {
    pub id: String,
    pub scope: DisplayIdentity,
    pub required: bool,
    pub expires_at: Option<Timestamp>,
    #[serde(default)]
    pub unavailable: bool,
}

impl ContentRef {
    pub(super) fn validate(&self) -> Result<(), DisplayError> {
        if self.id.is_empty() || self.id.len() > 2048 || self.required && self.unavailable {
            return Err(DisplayError::Content("invalid descriptor"));
        }
        Ok(())
    }

    pub(super) fn validate_scope(&self, identity: &DisplayIdentity) -> Result<(), DisplayError> {
        self.validate()?;
        if &self.scope != identity {
            return Err(DisplayError::Content(
                "reference scope differs from the display cut",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContentAvailability {
    Available,
    Unavailable,
    Invalid,
}

/// Trusted Host preflight for the exact retained journal cut. The validator checks the
/// reference's scope, availability and integrity under the current retention policy.
#[derive(Clone, Copy)]
pub struct ResumeExpected<'a> {
    pub identity: &'a DisplayIdentity,
    pub watermark: Option<u64>,
    /// The Host's journal delivery at this exact watermark, not evidence taken from the cut.
    /// Omit when unavailable: resume still accepts the suffix, but cannot skip the watermark.
    pub watermark_frame: Option<(&'a Event, &'a FrameCorrelation)>,
    pub now: Timestamp,
    pub content: &'a dyn Fn(&ContentRef) -> ContentAvailability,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisplaySnapshot {
    pub items: Vec<Item>,
    pub continuation: DisplayContinuation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisplayContinuation {
    pub version: u32,
    pub identity: DisplayIdentity,
    pub watermark: Option<u64>,
    pub next_ordinal: u64,
    pub content_refs: Vec<ContentBinding>,
    // One bounded, exact frame identity is evidence for redelivery, not a replay log.
    evidence: Option<String>,
    grammar: Grammar,
    fragments: AssemblyCut,
    calls: Journal<ScopedCall, ItemId>,
    tails: Vec<(RequestScope, ItemId)>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentBinding {
    pub item: ItemId,
    pub field: String,
    pub reference: ContentRef,
}

pub(super) fn references(items: &[Item]) -> Vec<ContentBinding> {
    items
        .iter()
        .flat_map(|item| {
            item.data.iter().filter_map(|(field, value)| {
                let ItemValue::Reference(reference) = value else {
                    return None;
                };
                Some(ContentBinding {
                    item: item.id.clone(),
                    field: field.clone(),
                    reference: reference.clone(),
                })
            })
        })
        .collect()
}

impl DisplayFold {
    /// Export a detached cut at the last committed durable frame. No event is synthesized.
    #[must_use]
    pub fn snapshot(&self) -> DisplaySnapshot {
        let items = self.items().to_vec();
        DisplaySnapshot {
            continuation: self.continuation(references(&items)),
            items,
        }
    }

    pub(super) fn continuation(&self, content_refs: Vec<ContentBinding>) -> DisplayContinuation {
        let mut grammar = self.grammar.clone();
        grammar.detach_display();
        DisplayContinuation {
            version: CONTINUATION_VERSION,
            identity: self.identity.clone(),
            watermark: self.watermark,
            next_ordinal: self.items().len() as u64 + 1,
            content_refs,
            evidence: self.evidence.clone(),
            grammar,
            fragments: self.fragments.cut(),
            calls: self.calls.clone(),
            tails: self
                .tails
                .iter()
                .map(|(scope, id)| (scope.clone(), id.clone()))
                .collect(),
        }
    }

    /// Validate and rebuild a snapshot in isolation. Swap only after every check succeeds.
    /// A fresh Host sidecar replacement is separate from reconnecting the durable display.
    ///
    /// # Errors
    /// Rejects foreign, inconsistent or unsupported cuts, including unavailable required content.
    pub fn resume(
        &mut self,
        snapshot: DisplaySnapshot,
        expected: ResumeExpected<'_>,
    ) -> Result<(), DisplayError> {
        if &self.identity != expected.identity {
            return Err(DisplayError::Cut(
                "cannot replace this fold with a different projection or Run",
            ));
        }
        let replacement = Self::from_snapshot(snapshot, expected)?;
        *self = replacement;
        Ok(())
    }

    /// Construct a fold from a validated flat cut at the expected journal watermark.
    ///
    /// # Errors
    /// Rejects inconsistent continuations, mismatched identity or unavailable required content.
    pub fn from_snapshot(
        snapshot: DisplaySnapshot,
        expected: ResumeExpected<'_>,
    ) -> Result<Self, DisplayError> {
        let DisplaySnapshot {
            mut items,
            continuation: cut,
        } = snapshot;
        let DisplayContinuation {
            version,
            identity,
            watermark,
            next_ordinal,
            content_refs,
            evidence,
            mut grammar,
            fragments,
            calls,
            tails,
        } = cut;
        if version != CONTINUATION_VERSION
            || expected.identity != &identity
            || expected.watermark != watermark
            || next_ordinal != items.len() as u64 + 1
            || watermark == Some(0)
            || items.last().is_some_and(|_| watermark.is_none())
            || watermark.is_none() && (evidence.is_some() || expected.watermark_frame.is_some())
        {
            return Err(DisplayError::Cut(
                "version, projection identity, watermark or next ordinal differs",
            ));
        }
        let evidence_verified = validate_evidence(evidence.as_ref(), expected.watermark_frame)?;
        grammar.restore_display(identity.thread.as_str(), identity.run.as_str(), watermark)?;
        let fragments = CustomEventAssembler::restore(
            fragments,
            &identity.producer_incarnation,
            identity.run.as_str(),
            watermark.unwrap_or(0),
            |owner| grammar.owner_is_open(owner),
        )?;
        if references(&items) != content_refs {
            return Err(DisplayError::Content(
                "item references and cut manifest disagree",
            ));
        }
        let mut last_creation = 0;
        for item in &mut items {
            if item.position > watermark.unwrap_or(0)
                || item.created_position < last_creation
                || !citations::valid_item(item)
            {
                return Err(DisplayError::Cut("invalid item position or citation"));
            }
            last_creation = item.created_position;
            validate_item(item, &grammar)?;
            for value in item.data.values_mut() {
                if let ItemValue::Reference(reference) = value {
                    reference.validate_scope(&identity)?;
                    let availability = (expected.content)(reference);
                    if availability == ContentAvailability::Invalid {
                        return Err(DisplayError::Content("Host rejected reference integrity"));
                    }
                    if availability == ContentAvailability::Unavailable
                        || reference.unavailable
                        || reference
                            .expires_at
                            .is_some_and(|expires| expires.get() <= expected.now.get())
                    {
                        if reference.required {
                            return Err(DisplayError::Content("required content is unavailable"));
                        }
                        reference.unavailable = true;
                    }
                }
            }
        }
        let mut fold = Self {
            watermark,
            evidence,
            evidence_verified,
            grammar,
            fragments,
            items: ItemList::from_items(items)?,
            ..Self::new(identity)
        };
        fold.restore_indexes(calls, tails)?;
        Ok(fold)
    }

    fn restore_indexes(
        &mut self,
        calls: Journal<ScopedCall, ItemId>,
        tails: Vec<(RequestScope, ItemId)>,
    ) -> Result<(), DisplayError> {
        let mut messages = BTreeSet::new();
        for item in self.items.items() {
            if matches!(
                item.id.kind,
                ItemKind::TextMessage | ItemKind::ReasoningMessage
            ) && !messages.insert(&item.id.id)
            {
                return Err(DisplayError::Cut("duplicate visible message ID"));
            }
            Self::index_active(&mut self.active, item);
        }
        for (tool, id) in self.grammar.projected_entities() {
            let projected = if tool {
                self.items
                    .get(&ItemId::new(ItemKind::ToolCall, id))
                    .is_some()
            } else {
                messages.contains(&id.to_owned())
            };
            if !projected {
                return Err(DisplayError::Cut(
                    "streamed grammar entity has no display item",
                ));
            }
        }
        for (source, id) in calls.iter() {
            if id.kind != ItemKind::ToolCall
                || self.items.get(id).is_none()
                || source.run.as_str().is_empty()
                || source.call.response_id.as_str().is_empty()
                || self
                    .inverse_calls
                    .insert(id.clone(), source.clone())
                    .is_some()
            {
                return Err(DisplayError::Cut("invalid call association"));
            }
        }
        self.calls = calls;
        for (scope, id) in tails {
            if !self.grammar.owner_is_open(scope.0.as_deref())
                || id.kind != ItemKind::TextMessage
                || self
                    .items
                    .get(&id)
                    .is_none_or(|item| item.owner != scope.0 || item.request != scope.1)
                || self.tails.insert(scope, id).is_some()
            {
                return Err(DisplayError::Cut("invalid revisable request tail"));
            }
        }
        Ok(())
    }
}

fn validate_item(item: &Item, grammar: &Grammar) -> Result<(), DisplayError> {
    if item.status == ItemStatus::InProgress && grammar.phase() != RunPhase::Open {
        return Err(DisplayError::Cut("terminal cut has an in-progress item"));
    }
    if item.id.kind == ItemKind::Observation {
        if item.id.id != item.created_position.to_string()
            || item.status != ItemStatus::Completed
            || item.shape != super::ItemShape::default()
            || !item.data.contains_key("event")
            || matches!(item.data.get("event"), Some(ItemValue::Json(value)) if value["name"].as_str().is_some_and(|name| matches!(name, "owlagent.harness.tool_progress" | "owlagent.browser.human_control" | "owlagent.desktop.overlay" | fragment::FRAGMENT_NAME)))
        {
            return Err(DisplayError::Cut("invalid durable observation"));
        }
        return Ok(());
    }
    if item.id.kind == ItemKind::ToolCall {
        return validate_tool(item, grammar);
    }
    if let Some(shape) = grammar.entity_shape(false, &item.id.id) {
        let in_progress = item.status == ItemStatus::InProgress;
        let transcript = item.data.get("transcript") == Some(&ItemValue::Json(true.into()));
        if shape.open && !in_progress
            || !shape.open && in_progress && !transcript
            || item.owner.as_deref() != shape.owner
            || item.shape.role.as_deref() != shape.role
            || item.shape.name.as_deref() != shape.name
            || item.shape.parent_message_id.as_deref() != shape.parent
        {
            return Err(DisplayError::Cut(
                "item shape or lifecycle differs from visible grammar",
            ));
        }
    } else if item.status == ItemStatus::InProgress
        && item.data.get("transcript") != Some(&ItemValue::Json(true.into()))
    {
        return Err(DisplayError::Cut("missing grammar entity"));
    }
    if !matches!(
        item.data.get("content"),
        Some(ItemValue::Inline(_) | ItemValue::Reference(_) | ItemValue::Omitted)
    ) || (item.id.kind == ItemKind::ReasoningMessage)
        != (item.shape.role.as_deref() == Some("reasoning"))
    {
        return Err(DisplayError::Cut("invalid message content or role"));
    }
    if matches!(item.status, ItemStatus::Waiting | ItemStatus::Interrupted) {
        let waits = !grammar.owner_is_closed(&item.owner)
            && grammar.display_finish().is_some_and(|finish| {
                finish.waits(None, false, &item.owner, item.request.as_ref())
            });
        if !item.is_visible()
            || (item.status == ItemStatus::Waiting) != waits
            || grammar.phase() == RunPhase::Open && !grammar.owner_is_closed(&item.owner)
        {
            return Err(DisplayError::Cut(
                "message settlement differs from Run lifecycle",
            ));
        }
    }
    Ok(())
}

fn validate_tool(item: &Item, grammar: &Grammar) -> Result<(), DisplayError> {
    use serde_json::Value;
    let id = item.id.id.as_str();
    let shape = grammar.entity_shape(true, id);
    let Some(ItemValue::Json(Value::Bool(args_complete))) = item.data.get("args_complete") else {
        return Err(DisplayError::Cut("missing tool argument cursor"));
    };
    if !item.is_visible() {
        // A pruned snapshot-only call keeps its ordinal, but no live entity or payload.
        if shape.is_some()
            || item.status != ItemStatus::Interrupted
            || item.shape.parent_message_id.is_none()
            || item.shape.name.is_none()
            || item.shape.role.is_some()
            || !args_complete
            || item.data.get("args") != Some(&ItemValue::Omitted)
            || item.data.len() != 3
        {
            return Err(DisplayError::Cut("invalid pruned tool call"));
        }
        return Ok(());
    }
    let shape = shape.ok_or(DisplayError::Cut("tool item has no grammar entity"))?;
    let closed_owner = grammar.owner_is_closed(&item.owner);
    let pending = grammar.pending_call(id);
    let reply = grammar.tool_reply(id);
    let expected = if let Some((message, evidence)) = reply {
        if !matches!(item.data.get("result_message_id"), Some(ItemValue::Inline(id)) if id == message)
            || !item.data.contains_key("result")
            || item.data.get("result_outcome")
                != evidence.outcome.map(super::fold::outcome_value).as_ref()
        {
            return Err(DisplayError::Cut("tool result differs from accepted reply"));
        }
        super::fold::reply_status(evidence)
    } else {
        if item.data.contains_key("result")
            || item.data.contains_key("result_message_id")
            || item.data.contains_key("result_outcome")
        {
            return Err(DisplayError::Cut("tool has no accepted reply"));
        }
        if closed_owner {
            ItemStatus::Interrupted
        } else if grammar.phase() == RunPhase::Open {
            ItemStatus::InProgress
        } else if grammar.display_finish().is_some_and(|finish| {
            finish.waits(Some(id), pending, &item.owner, item.request.as_ref())
        }) {
            ItemStatus::Waiting
        } else {
            ItemStatus::Interrupted
        }
    };
    if item.status != expected
        || item.owner.as_deref() != shape.owner
        || item.shape.role.as_deref() != shape.role
        || item.shape.name.as_deref() != shape.name
        || item.shape.parent_message_id.as_deref() != shape.parent
        || shape.open != (expected == ItemStatus::InProgress && !args_complete)
        || !args_complete
            && (!shape.explicit
                || matches!(
                    expected,
                    ItemStatus::Waiting | ItemStatus::Completed | ItemStatus::Failed
                ))
        || !matches!(
            item.data.get("args"),
            Some(ItemValue::Inline(_) | ItemValue::Reference(_) | ItemValue::Omitted)
        )
    {
        return Err(DisplayError::Cut(
            "tool item differs from visible grammar or settlement",
        ));
    }
    Ok(())
}

fn validate_evidence(
    evidence: Option<&String>,
    host_frame: Option<(&Event, &FrameCorrelation)>,
) -> Result<bool, DisplayError> {
    if let Some(bytes) = evidence {
        if bytes.len() > fragment::FRAME_BYTES {
            return Err(DisplayError::Cut("oversized watermark evidence"));
        }
        let (event, association): (Event, FrameCorrelation) = serde_json::from_str(bytes)
            .map_err(|_| DisplayError::Cut("invalid watermark evidence"))?;
        if fragment::is_transient(&event)
            || !association.content_refs.is_empty()
            || matches!(event, Event::MessagesSnapshot { .. })
            || compact_json(&(event, association), fragment::FRAME_BYTES).as_ref() != Some(bytes)
        {
            return Err(DisplayError::Cut(
                "noncanonical or transient watermark evidence",
            ));
        }
        if let Some(frame) = host_frame {
            if compact_json(&frame, fragment::FRAME_BYTES).as_ref() != Some(bytes) {
                return Err(DisplayError::Cut(
                    "watermark evidence differs from the Host journal",
                ));
            }
            return Ok(true);
        }
    }
    Ok(false)
}
