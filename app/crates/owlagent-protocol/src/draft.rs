//! Transport framing and authored attachment token syntax, independent of the replica engine.

use serde::{Deserialize, Serialize};

use crate::Prediction;

pub const CONTENT: u8 = 0;
pub const OPTIONS: u8 = 1;
pub const MAX_BYTES: usize = 512 * 1024;
pub const MAX_CHARS: usize = 256 * 1024;
pub const TOKEN_MARKER: char = '\u{fffc}';

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DraftFrame {
    Hello {
        draft_id: String,
        participant_id: String,
        docs: Vec<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prediction: Option<serde_json::Value>,
    },
    Ack {
        draft_id: String,
        seq: u32,
    },
    Reject {
        code: String,
        seq: u32,
    },
    Promoted {
        draft_id: String,
        thread_id: String,
    },
    #[serde(rename = "prediction.changed")]
    PredictionChanged {
        draft_id: String,
        prediction: Option<Prediction>,
    },
    Presence {
        participant_id: String,
        editor: Option<EditorPresence>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct EditorPresence {
    pub name: String,
    pub color: String,
    pub typing: bool,
    pub anchor: Option<String>,
    pub head: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum DraftCommand {
    Presence { editor: Option<EditorPresence> },
}

#[must_use]
pub fn pack(doc: u8, mut seq: u32, sync: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(6 + sync.len());
    frame.push(doc);
    while seq >= 128 {
        frame.push(seq.to_le_bytes()[0] & 127 | 128);
        seq >>= 7;
    }
    frame.push(seq.to_le_bytes()[0]);
    frame.extend_from_slice(sync);
    frame
}

#[must_use]
pub fn unpack(frame: &[u8]) -> Option<(u8, u32, &[u8])> {
    let (&doc, tail) = frame.split_first()?;
    let mut seq = 0;
    for (i, b) in tail.iter().copied().take(5).enumerate() {
        if i == 4 && b > 15 {
            return None;
        }
        seq |= u32::from(b & 127) << (i * 7);
        if b < 128 {
            return Some((doc, seq, &tail[i + 1..]));
        }
    }
    None
}

/// An inline token has two object-replacement delimiters and a stable registry key.
#[must_use]
pub fn token_key(key: &str) -> bool {
    let Some(id) = key.strip_prefix("inline-") else {
        return false;
    };
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
}

pub fn tokens(text: &str) -> impl Iterator<Item = (std::ops::Range<usize>, &str)> {
    let mut consumed = 0;
    text.match_indices(TOKEN_MARKER)
        .filter_map(move |(start, marker)| {
            if start < consumed {
                return None;
            }
            let begin = start + marker.len();
            let end = begin + 43;
            let key = text.get(begin..end)?;
            if token_key(key) && text[end..].starts_with(TOKEN_MARKER) {
                consumed = end + marker.len();
                Some((start..consumed, key))
            } else {
                None
            }
        })
}
