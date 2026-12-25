//! Byte-bounded fragmentation for durable custom events.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::wire::{BaseEvent, Event};

pub const FRAGMENT_NAME: &str = "owlagent.stream.fragment";
pub const INLINE_BYTES: usize = 48 * 1024;
pub const FRAME_BYTES: usize = 64 * 1024;
pub const ASSEMBLY_BYTES: usize = 64 * 1024 * 1024;
const MAX_ASSEMBLIES: usize = 8;

#[must_use]
pub fn is_transient(event: &Event) -> bool {
    matches!(event, Event::Custom { name, .. } if matches!(name.as_str(),
        "owlagent.harness.tool_progress" | "owlagent.browser.human_control" | "owlagent.desktop.overlay"))
}

#[derive(Debug, thiserror::Error)]
pub enum FragmentError {
    #[error("custom event exceeds its byte budget")]
    Budget,
    #[error("fragment frames cannot be used as original events")]
    Nested,
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Split a filtered durable custom event, returning the full batch or nothing.
///
/// # Errors
/// Returns an error for nested fragments, oversized events or envelopes, or JSON encoding failure.
pub fn fragment(event: Event, sequence: u64, ordinal: usize) -> Result<Vec<Event>, FragmentError> {
    let Event::Custom {
        name,
        subagent_run_id,
        header,
        ..
    } = &event
    else {
        return Ok(vec![event]);
    };
    if name == FRAGMENT_NAME {
        return Err(FragmentError::Nested);
    }
    let original = serde_json::to_string(&event)?;
    if is_transient(&event) {
        // Lossy observations are never promoted to durable frames.
        return Ok(if original.len() <= FRAME_BYTES {
            vec![event]
        } else {
            vec![]
        });
    }
    if original.len() <= INLINE_BYTES {
        return Ok(vec![event]);
    }
    if original.len() > ASSEMBLY_BYTES {
        return Err(FragmentError::Budget);
    }
    let id = format!("{sequence}:{ordinal}");
    let make = |index: u32, count: u32, data: &str| Event::Custom {
        name: FRAGMENT_NAME.into(),
        header: BaseEvent {
            timestamp: header.timestamp,
            ..BaseEvent::default()
        },
        subagent_run_id: subagent_run_id.clone(),
        value: json!({ "id": id, "index": index, "count": count, "data": data }),
    };
    let overhead = serde_json::to_vec(&make(u32::MAX, u32::MAX, ""))?.len();
    let budget = FRAME_BYTES
        .checked_sub(overhead)
        .filter(|b| *b > 0)
        .ok_or(FragmentError::Budget)?;
    let mut slices = Vec::new();
    let (mut start, mut used) = (0, 0);
    for (index, scalar) in original.char_indices() {
        let width = match scalar {
            '"' | '\\' | '\u{8}' | '\u{9}' | '\u{a}' | '\u{c}' | '\u{d}' => 2,
            '\u{0}'..='\u{1f}' => 6,
            _ => scalar.len_utf8(),
        };
        if width > budget {
            return Err(FragmentError::Budget);
        }
        if used + width > budget {
            slices.push(&original[start..index]);
            start = index;
            used = 0;
        }
        used += width;
    }
    slices.push(&original[start..]);
    let count = u32::try_from(slices.len()).map_err(|_| FragmentError::Budget)?;
    slices
        .into_iter()
        .zip(0..count)
        .map(|(data, index)| {
            let frame = make(index, count, data);
            if serde_json::to_vec(&frame)?.len() > FRAME_BYTES {
                return Err(FragmentError::Budget);
            }
            Ok(frame)
        })
        .collect()
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AssemblyKey {
    pub producer: String,
    pub run: String,
    pub id: String,
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
#[error("fragment gap: {reason}")]
pub struct FragmentGap {
    pub key: Option<AssemblyKey>,
    pub reason: &'static str,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Slice {
    id: String,
    index: u32,
    count: u32,
    data: String,
}

struct Assembly {
    owner: Option<String>,
    count: u32,
    next: u32,
    text: String,
}

#[derive(Default)]
pub struct CustomEventAssembler {
    pending: BTreeMap<AssemblyKey, Assembly>,
    bytes: usize,
}

/// A delivery frame and any gaps discovered when its Run terminated.
#[derive(Debug)]
pub struct AssemblyObservation {
    pub event: Option<Event>,
    pub gaps: Vec<FragmentGap>,
}

impl CustomEventAssembler {
    /// Accept a frame from an authenticated producer and Run. Other groups survive a gap.
    ///
    /// # Errors
    /// Reports a gap for malformed, unordered, mismatched or oversized input.
    pub fn observe(
        &mut self,
        producer: &str,
        run: &str,
        frame: Event,
    ) -> Result<AssemblyObservation, FragmentGap> {
        let gaps = if matches!(frame, Event::RunFinished { .. } | Event::RunError { .. }) {
            self.finish(producer, run)
        } else {
            Vec::new()
        };
        let Event::Custom {
            name,
            value,
            subagent_run_id,
            ..
        } = &frame
        else {
            return Ok(AssemblyObservation {
                event: Some(frame),
                gaps,
            });
        };
        if name != FRAGMENT_NAME {
            return Ok(AssemblyObservation {
                event: Some(frame),
                gaps,
            });
        }
        let key = value
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty())
            .map(|id| AssemblyKey {
                producer: producer.into(),
                run: run.into(),
                id: id.into(),
            });
        let result = self.append(key.as_ref(), subagent_run_id.as_ref(), value, &frame);
        result
            .map(|event| AssemblyObservation { event, gaps })
            .map_err(|reason| {
                if let Some(key) = &key {
                    self.remove(key);
                }
                FragmentGap { key, reason }
            })
    }

    fn append(
        &mut self,
        key: Option<&AssemblyKey>,
        owner: Option<&String>,
        value: &serde_json::Value,
        frame: &Event,
    ) -> Result<Option<Event>, &'static str> {
        let key = key.ok_or("missing ID")?;
        if serde_json::to_vec(frame)
            .map_err(|_| "invalid envelope")?
            .len()
            > FRAME_BYTES
        {
            return Err("envelope exceeds limit");
        }
        let slice = Slice::deserialize(value).map_err(|_| "invalid fragment fields")?;
        if slice.count == 0 || slice.index >= slice.count || slice.data.is_empty() {
            return Err("invalid index, count, or empty data");
        }
        if self.bytes + slice.data.len() > ASSEMBLY_BYTES {
            return Err("assembly byte limit");
        }
        if !self.pending.contains_key(key) {
            if slice.index != 0 {
                return Err("missing initial fragment");
            }
            if self.pending.len() == MAX_ASSEMBLIES {
                return Err("concurrent assembly limit");
            }
            self.pending.insert(
                key.clone(),
                Assembly {
                    owner: owner.cloned(),
                    count: slice.count,
                    next: 0,
                    text: String::new(),
                },
            );
        }
        let assembly = self.pending.get_mut(key).ok_or("missing assembly")?;
        if assembly.next != slice.index
            || assembly.count != slice.count
            || assembly.owner.as_ref() != owner
        {
            return Err("conflicting owner, count or index");
        }
        self.bytes += slice.data.len();
        assembly.next += 1;
        assembly.text.push_str(&slice.data);
        if assembly.next != assembly.count {
            return Ok(None);
        }
        let assembly = self.remove(key).ok_or("missing assembly")?;
        let event: Event =
            serde_json::from_str(&assembly.text).map_err(|_| "invalid original JSON")?;
        if !matches!(&event, Event::Custom { name, .. } if name != FRAGMENT_NAME)
            || is_transient(&event)
            || event.owner() != owner.map(String::as_str)
        {
            return Err("original is not a matching durable custom event");
        }
        Ok(Some(event))
    }

    fn remove(&mut self, key: &AssemblyKey) -> Option<Assembly> {
        let assembly = self.pending.remove(key)?;
        self.bytes -= assembly.text.len();
        Some(assembly)
    }

    /// Discard this delivery scope's incomplete groups and report each gap.
    #[must_use]
    pub fn finish(&mut self, producer: &str, run: &str) -> Vec<FragmentGap> {
        let keys = self
            .pending
            .keys()
            .filter(|key| key.producer == producer && key.run == run)
            .cloned()
            .collect::<Vec<_>>();
        keys.into_iter()
            .map(|key| {
                self.remove(&key);
                FragmentGap {
                    key: Some(key),
                    reason: "incomplete assembly",
                }
            })
            .collect()
    }
}
