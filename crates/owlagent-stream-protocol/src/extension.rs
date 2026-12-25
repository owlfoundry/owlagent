//! Typed projections for supplements supplied by an authorized Host.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::wire::{BaseEvent, Event};

const MAX_CITATIONS: usize = 64;
const CITATION_BYTES: usize = 24 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ExtensionError {
    #[error("unregistered or reserved custom event name")]
    Name,
    #[error("custom event supplied reserved metadata")]
    Metadata,
    #[error("citation message identity is empty")]
    Message,
}

/// Construct a third-party event in the namespace authenticated by the embedding Host.
///
/// # Errors
/// Rejects invalid or reserved names and reserved metadata.
/// Callers supply the Host-authenticated namespace; this function does not authenticate it.
pub fn capability_custom(
    namespace: &str,
    kind: &str,
    header: BaseEvent,
    subagent_run_id: Option<String>,
    value: Value,
) -> Result<Event, ExtensionError> {
    let reserved = |key: &str| {
        let prefix = key.split('.').next().unwrap_or_default();
        prefix.eq_ignore_ascii_case("owlagent") || prefix.eq_ignore_ascii_case("ag-ui")
    };
    let valid = |name: &str| {
        name.split('.').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
        })
    };
    if reserved(namespace)
        || !valid(namespace)
        || !valid(kind)
        || !kind
            .strip_prefix(namespace)
            .is_some_and(|rest| rest.starts_with('.'))
    {
        return Err(ExtensionError::Name);
    }
    if header
        .metadata
        .as_ref()
        .is_some_and(|map| map.keys().any(|key| reserved(key)))
    {
        return Err(ExtensionError::Metadata);
    }
    Ok(Event::Custom {
        header,
        subagent_run_id,
        name: kind.into(),
        value,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CitationTarget {
    Content,
    Marker,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CitationAnchor {
    pub target: CitationTarget,
    /// Zero-based Unicode code-point offset.
    pub start: usize,
    /// Exclusive Unicode code-point offset.
    pub end: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CitationSource {
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excerpts: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TextCitation {
    pub anchor: CitationAnchor,
    pub sources: Vec<CitationSource>,
}

/// Visible text associated with one citation target, and its source text before redaction.
pub struct CitationText<'a> {
    pub original: &'a str,
    pub visible: &'a str,
}

/// Assemble citation changes for one already-authorized projected message.
///
/// Append entries via `project`, or replace the whole set with `replace = true`. An anchor is
/// retained only when the caller supplies unmodified text for its target; callers with an exact
/// offset map can supply already-remapped anchors against the visible text. This companion holds
/// only accepted citation entries, and does not retain the underlying text.
pub struct CitationProjection {
    message_id: String,
    subagent_run_id: Option<String>,
    entries: Vec<TextCitation>,
}

impl CitationProjection {
    /// # Errors
    /// Rejects a missing projected message identifier.
    pub fn new(
        message_id: String,
        subagent_run_id: Option<String>,
    ) -> Result<Self, ExtensionError> {
        if message_id.is_empty() {
            return Err(ExtensionError::Message);
        }
        Ok(Self {
            message_id,
            subagent_run_id,
            entries: Vec::new(),
        })
    }

    /// Return a citation supplement, omitting unprovable anchors and enforcing the per-message
    /// budget. An empty replacement clears the prior citation set.
    #[must_use]
    pub fn project(
        &mut self,
        header: BaseEvent,
        content: &CitationText<'_>,
        marker: Option<&CitationText<'_>>,
        citations: impl IntoIterator<Item = TextCitation>,
        replace: bool,
    ) -> Option<Event> {
        let boundary = |text: &CitationText<'_>| {
            (text.original == text.visible).then(|| text.visible.chars().count())
        };
        let (content, marker) = (boundary(content), marker.and_then(boundary));
        let mut entries = if replace {
            Vec::new()
        } else {
            self.entries.clone()
        };
        let prior = entries.len();
        extend_citations(&mut entries, citations, |target| match target {
            CitationTarget::Content => content,
            CitationTarget::Marker => marker,
        });
        if !replace && entries.len() == prior {
            return None;
        }
        let value = if replace {
            json!({"message_id":self.message_id, "citations":entries,"replace":true})
        } else {
            json!({"message_id":self.message_id, "citations":entries[prior..]})
        };
        self.entries = entries;
        Some(Event::Custom {
            header,
            subagent_run_id: self.subagent_run_id.clone(),
            name: "owlagent.text_citations".into(),
            value,
        })
    }
}

pub(crate) fn extend_citations(
    entries: &mut Vec<TextCitation>,
    citations: impl IntoIterator<Item = TextCitation>,
    length: impl Fn(CitationTarget) -> Option<usize>,
) {
    let mut bytes =
        2 + entries.iter().map(citation_bytes).sum::<usize>() + entries.len().saturating_sub(1);
    for mut citation in citations {
        if entries.len() == MAX_CITATIONS {
            break;
        }
        if citation.anchor.start >= citation.anchor.end
            || length(citation.anchor.target).is_none_or(|end| citation.anchor.end > end)
            || !(1..=4).contains(&citation.sources.len())
        {
            continue;
        }
        for source in &mut citation.sources {
            truncate(&mut source.title, 256);
            source.excerpts.truncate(2);
            for excerpt in &mut source.excerpts {
                truncate(excerpt, 512);
            }
            if source
                .locator
                .as_ref()
                .is_some_and(|s| s.chars().nth(2048).is_some())
            {
                source.locator = None;
            }
        }
        let cost = citation_bytes(&citation) + usize::from(!entries.is_empty());
        if !entries.contains(&citation) && cost <= CITATION_BYTES - bytes {
            bytes += cost;
            entries.push(citation);
        }
    }
}

fn truncate(text: &mut String, characters: usize) {
    if let Some((end, _)) = text.char_indices().nth(characters) {
        text.truncate(end);
    }
}

fn citation_bytes(citation: &TextCitation) -> usize {
    serde_json::to_vec(citation).map_or(CITATION_BYTES + 1, |bytes| bytes.len())
}
