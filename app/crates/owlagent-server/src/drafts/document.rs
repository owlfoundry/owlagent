//! Validated projections and consumption of immutable Yjs v1 captures.
use crate::http::{fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_protocol::{DraftCapture, Prediction, RunMode, draft};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use yrs::{
    Any, Doc, GetString, Map, OffsetKind, Options, Out, ReadTxn, StateVector, Text, Transact,
    Update, updates::decoder::Decode,
};

pub(super) const EMPTY: &[u8] = &[0, 0];
const MAX_DORMANT_ATTACHMENTS: usize = 64;

pub(super) fn replica(kind: u8) -> Doc {
    let doc = Doc::with_options(Options {
        offset_kind: OffsetKind::Utf16,
        ..Options::default()
    });
    if kind == draft::CONTENT {
        doc.get_or_insert_text("text");
        doc.get_or_insert_map("attachments");
    } else {
        doc.get_or_insert_map("options");
    }
    doc
}

pub(super) fn apply(doc: &Doc, bytes: &[u8]) -> Result<Vec<u8>> {
    let update = Update::decode_v1(bytes).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    let mut tx = doc.transact_mut();
    tx.apply_update(update)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(!tx.has_missing_updates(), Code::CONFLICT)?;
    Ok(tx.encode_update_v1())
}

pub(super) fn load(kind: u8, bytes: &[u8]) -> Result<Doc> {
    let doc = replica(kind);
    apply(&doc, bytes)?;
    Ok(doc)
}

pub(super) fn full(doc: &Doc) -> Vec<u8> {
    doc.transact()
        .encode_state_as_update_v1(&StateVector::default())
}

pub(super) struct Content {
    text: String,
    registry: HashMap<String, String>,
    pub(super) attachments: Vec<String>,
    pub(super) preview: String,
    pub(super) count: u8,
    pub(super) unsent: bool,
}

impl Content {
    fn parts(&self) -> Result<Vec<Value>> {
        let mut parts = Vec::new();
        let mut offset = 0;
        for (range, key) in draft::tokens(&self.text) {
            if offset < range.start {
                parts.push(json!(self.text[offset..range.start]));
            }
            let id = self
                .registry
                .get(key)
                .filter(|id| ready(id))
                .ok_or_else(|| fail(Code::CONFLICT))?;
            parts.push(json!({"attachment_id": id}));
            offset = range.end;
        }
        if offset < self.text.len() {
            parts.push(json!(self.text[offset..]));
        }
        Ok(parts)
    }
}

pub(super) fn ready(id: &str) -> bool {
    !matches!(id, "pending" | "failed")
}

pub(super) fn content(doc: &Doc) -> Result<Content> {
    let tx = doc.transact();
    require(
        tx.root_refs()
            .all(|(name, _)| matches!(name, "text" | "attachments")),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let text = tx.get_text("text").expect("initialized document");
    let map = tx.get_map("attachments").expect("initialized document");
    require(
        tx.get_map("text").is_some_and(|map| map.len(&tx) == 0)
            && tx
                .get_array("attachments")
                .is_some_and(|a| yrs::Array::len(&a, &tx) == 0),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    require(
        text.diff(&tx, |_| ()).iter().all(|chunk| {
            chunk.attributes.is_none() && matches!(chunk.insert, Out::Any(Any::String(_)))
        }),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let units = text.len(&tx);
    let text = text.get_string(&tx);
    require(
        usize::try_from(units).ok() == Some(text.encode_utf16().count())
            && !text.contains('\0')
            && text.chars().count() <= draft::MAX_CHARS,
        Code::UNPROCESSABLE_ENTITY,
    )?;
    require(map.len(&tx) <= 72, Code::PAYLOAD_TOO_LARGE)?;
    let mut registry = HashMap::new();
    for (key, val) in map.iter(&tx) {
        let Out::Any(Any::String(id)) = val else {
            return Err(fail(Code::UNPROCESSABLE_ENTITY));
        };
        require(
            draft::token_key(key) && (!ready(&id) || crate::threads::valid_id("att", &id)),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        registry.insert(key.to_owned(), id.to_string());
    }
    let mut excerpt = String::new();
    let mut offset = 0;
    let mut live = HashSet::new();
    let mut count = 0;
    for (range, key) in draft::tokens(&text) {
        count += 1;
        require(count <= 8, Code::PAYLOAD_TOO_LARGE)?;
        live.insert(key);
        excerpt.push_str(&text[offset..range.start]);
        excerpt.push(' ');
        offset = range.end;
    }
    excerpt.push_str(&text[offset..]);
    require(
        registry
            .keys()
            .filter(|key| !live.contains(key.as_str()))
            .count()
            <= MAX_DORMANT_ATTACHMENTS,
        Code::PAYLOAD_TOO_LARGE,
    )?;
    let preview = excerpt
        .lines()
        .map(|line| {
            line.split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .filter(|ch| {
                    !ch.is_control()
                        && !matches!(*ch, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
                })
                .take(120)
                .collect::<String>()
        })
        .find(|s| !s.is_empty())
        .unwrap_or_default();
    let attachments = registry.values().filter(|id| ready(id)).cloned().collect();
    let unsent = count > 0 || !text.trim().is_empty();
    Ok(Content {
        text,
        registry,
        attachments,
        preview,
        count,
        unsent,
    })
}

/// Clear the captured text and trim dormant attachments against the resulting latest text.
/// Live tokens (including concurrently inserted uses of a captured key) are never pruned.
pub(super) fn consume_content(doc: &Doc, clear: &[u8]) -> Result<Vec<u8>> {
    let text = doc.get_or_insert_text("text");
    let map = doc.get_or_insert_map("attachments");
    let mut tx = doc.transact_mut();
    let update = Update::decode_v1(clear).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    tx.apply_update(update)
        .map_err(|_| fail(Code::UNPROCESSABLE_ENTITY))?;
    require(!tx.has_missing_updates(), Code::CONFLICT)?;
    let text = text.get_string(&tx);
    let live: HashSet<_> = draft::tokens(&text).map(|(_, key)| key).collect();
    let mut dormant: Vec<_> = map
        .keys(&tx)
        .filter(|key| !live.contains(*key))
        .map(str::to_owned)
        .collect();
    dormant.sort_unstable();
    for key in dormant.iter().skip(MAX_DORMANT_ATTACHMENTS) {
        map.remove(&mut tx, key);
    }
    Ok(tx.encode_update_v1())
}

fn prediction_value(value: Any) -> Result<Prediction> {
    let Any::Map(map) = value else {
        return Err(fail(Code::UNPROCESSABLE_ENTITY));
    };
    let (Some(Any::String(id)), Some(Any::String(text))) =
        (map.get("continuation_id"), map.get("text"))
    else {
        return Err(fail(Code::UNPROCESSABLE_ENTITY));
    };
    require(
        map.len() == 2
            && crate::threads::valid_id("run", id)
            && !text.is_empty()
            && text.len() <= 16 * 1024
            && !text.contains('\0'),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    Ok(Prediction {
        continuation_id: id.to_string(),
        text: text.to_string(),
    })
}

pub(super) fn options(doc: &Doc) -> Result<(RunMode, Option<Prediction>)> {
    let tx = doc.transact();
    require(
        tx.root_refs().all(|(name, _)| name == "options")
            && tx
                .get_array("options")
                .is_some_and(|a| yrs::Array::len(&a, &tx) == 0),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let map = tx.get_map("options").expect("initialized document");
    let mut mode = RunMode::Normal;
    let mut prediction = None;
    for (key, val) in map.iter(&tx) {
        match (key, val) {
            ("mode", Out::Any(Any::String(s))) if s.as_ref() == "normal" => (),
            ("mode", Out::Any(Any::String(s))) if s.as_ref() == "goal" => mode = RunMode::Goal,
            ("mode", Out::Any(Any::String(s))) if s.as_ref() == "worktree" => {
                mode = RunMode::Worktree;
            }
            ("prediction", Out::Any(v)) => prediction = Some(prediction_value(v)?),
            _ => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
        }
    }
    Ok((mode, prediction))
}

pub(super) fn external_options(doc: &Doc, update: &[u8]) -> Result<Vec<u8>> {
    let (_, before) = options(doc)?;
    super::option_ops::authorize(&full(doc), update)?;
    let delta = apply(doc, update)?;
    let (_, after) = options(doc)?;
    require(before == after, Code::FORBIDDEN)?;
    Ok(delta)
}

pub(super) fn set_prediction(doc: &Doc, prediction: Option<&Prediction>) -> Vec<u8> {
    let map = doc.get_or_insert_map("options");
    let mut tx = doc.transact_mut();
    if let Some(prediction) = prediction {
        map.insert(
            &mut tx,
            "prediction",
            Any::Map(Arc::new(HashMap::from([
                (
                    "continuation_id".to_owned(),
                    Any::from(prediction.continuation_id.as_str()),
                ),
                ("text".to_owned(), Any::from(prediction.text.as_str())),
            ]))),
        );
    } else {
        map.remove(&mut tx, "prediction");
    }
    tx.encode_update_v1()
}

pub(crate) struct Capture {
    pub(super) id: String,
    pub(super) content: Vec<u8>,
    pub(super) options: Option<Vec<u8>>,
    pub(super) clear: Vec<u8>,
    pub(super) clear_options: Option<Vec<u8>>,
}

pub(crate) fn capture(
    value: DraftCapture,
    parts: &[Value],
    mode: Option<RunMode>,
    allow_options: bool,
) -> Result<Capture> {
    require(
        crate::threads::valid_id("draft", &value.draft_id),
        Code::BAD_REQUEST,
    )?;
    require(
        allow_options || value.options_update_base64.is_none(),
        Code::FORBIDDEN,
    )?;
    let encoded =
        value.update_base64.len() + value.options_update_base64.as_ref().map_or(0, String::len);
    require(
        encoded <= (draft::MAX_BYTES + 2).div_ceil(3) * 4 + 4,
        Code::PAYLOAD_TOO_LARGE,
    )?;
    let content_bytes = STANDARD
        .decode(value.update_base64)
        .map_err(|_| fail(Code::BAD_REQUEST))?;
    let options_bytes = value
        .options_update_base64
        .map(|s| STANDARD.decode(s).map_err(|_| fail(Code::BAD_REQUEST)))
        .transpose()?;
    require(
        content_bytes.len() + options_bytes.as_ref().map_or(0, Vec::len) <= draft::MAX_BYTES,
        Code::PAYLOAD_TOO_LARGE,
    )?;
    let doc = load(draft::CONTENT, &content_bytes)?;
    let expected = content(&doc)?.parts()?;
    let submitted = parts
        .iter()
        .map(|value| {
            value
                .as_str()
                .or_else(|| value.get("text").and_then(Value::as_str))
                .map_or_else(|| value.clone(), |s| json!(s))
        })
        .collect::<Vec<_>>();
    require(expected == submitted, Code::CONFLICT)?;
    let text = doc.get_or_insert_text("text");
    let mut tx = doc.transact_mut();
    let length = text.len(&tx);
    if length != 0 {
        text.remove_range(&mut tx, 0, length);
    }
    let clear = tx.encode_update_v1();
    let clear_options = options_bytes
        .as_ref()
        .map(|bytes| {
            let doc = load(draft::OPTIONS, bytes)?;
            require(
                options(&doc)?.0 == mode.unwrap_or(RunMode::Normal),
                Code::CONFLICT,
            )?;
            let map = doc.get_or_insert_map("options");
            let mut tx = doc.transact_mut();
            map.remove(&mut tx, "mode");
            Ok::<_, anyhow::Error>(tx.encode_update_v1())
        })
        .transpose()?;
    Ok(Capture {
        id: value.draft_id,
        content: content_bytes,
        options: options_bytes,
        clear,
        clear_options,
    })
}

pub(super) fn verify_capture(kind: u8, latest: &[u8], captured: &[u8]) -> Result<()> {
    let doc = load(kind, latest)?;
    let before = doc.transact().snapshot();
    apply(&doc, captured)?;
    require(doc.transact().snapshot() == before, Code::CONFLICT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::ApiError;
    use yrs::Array;

    fn prediction() -> Prediction {
        Prediction {
            continuation_id: "run_11111111111111111111111111111111".into(),
            text: "host-only".into(),
        }
    }

    #[test]
    fn external_options_rejects_invisible_prediction_and_unknown_key_operations() {
        let a = replica(draft::OPTIONS);
        let b = replica(draft::OPTIONS);
        let (host, losing) = if a.client_id() > b.client_id() {
            (a, b)
        } else {
            (b, a)
        };
        let expected = prediction();
        set_prediction(&host, Some(&expected));
        set_prediction(
            &losing,
            Some(&Prediction {
                text: "losing write".into(),
                ..expected.clone()
            }),
        );
        let ordinary = load(draft::OPTIONS, &full(&host)).unwrap();
        apply(&ordinary, &full(&losing)).unwrap();
        assert_eq!(options(&ordinary).unwrap().1, Some(expected));
        assert_eq!(
            ApiError::from(external_options(&host, &full(&losing)).unwrap_err()).0,
            Code::FORBIDDEN
        );

        for key in ["prediction", "unknown"] {
            let peer = replica(draft::OPTIONS);
            let map = peer.get_or_insert_map("options");
            let delta = {
                let mut tx = peer.transact_mut();
                map.insert(&mut tx, key, "not visible");
                map.remove(&mut tx, key);
                tx.encode_update_v1()
            };
            assert_eq!(
                ApiError::from(external_options(&host, &delta).unwrap_err()).0,
                Code::FORBIDDEN
            );
        }
    }

    #[test]
    fn external_options_accepts_concurrent_mode_edits_and_historical_tombstone_replay() {
        let host = replica(draft::OPTIONS);
        set_prediction(&host, Some(&prediction()));
        set_prediction(&host, None);
        let a = load(draft::OPTIONS, &full(&host)).unwrap();
        let b = load(draft::OPTIONS, &full(&host)).unwrap();
        for (peer, value) in [(&a, "goal"), (&b, "normal")] {
            let map = peer.get_or_insert_map("options");
            map.insert(&mut peer.transact_mut(), "mode", value);
            external_options(&host, &full(peer)).unwrap();
        }
        let replacement = load(draft::OPTIONS, &full(&host)).unwrap();
        let map = replacement.get_or_insert_map("options");
        map.insert(&mut replacement.transact_mut(), "mode", "goal");
        external_options(&host, &full(&replacement)).unwrap();
        external_options(&host, &full(&replacement)).unwrap();
        map.remove(&mut replacement.transact_mut(), "mode");
        external_options(&host, &full(&replacement)).unwrap();
        assert_eq!(options(&host).unwrap(), (RunMode::Normal, None));
    }

    #[test]
    fn consumption_prunes_only_dormant_keys_and_replica_receives_the_combined_delta() {
        let doc = replica(draft::CONTENT);
        let text = doc.get_or_insert_text("text");
        let map = doc.get_or_insert_map("attachments");
        let key = |n| format!("inline-00000000-0000-0000-0000-{n:012x}");
        let token = |n| format!("{mark}{}{mark}", key(n), mark = draft::TOKEN_MARKER);
        let id = "att_11111111111111111111111111111111";
        {
            let mut tx = doc.transact_mut();
            for n in 0..64 {
                map.insert(&mut tx, key(n), "pending");
            }
            for n in [64, 65] {
                map.insert(&mut tx, key(n), id);
            }
            text.insert(&mut tx, 0, &format!("{}{}", token(64), token(65)));
        }
        let frozen = capture(
            DraftCapture {
                draft_id: "draft_11111111111111111111111111111111".into(),
                update_base64: STANDARD.encode(full(&doc)),
                options_update_base64: None,
            },
            &[json!({"attachment_id":id}), json!({"attachment_id":id})],
            None,
            false,
        )
        .unwrap();
        let peer = load(draft::CONTENT, &full(&doc)).unwrap();
        let concurrent = {
            let text = peer.get_or_insert_text("text");
            let mut tx = peer.transact_mut();
            let end = text.len(&tx);
            text.insert(&mut tx, end, &format!("🦉{}", token(65)));
            tx.encode_update_v1()
        };
        apply(&doc, &concurrent).unwrap();
        let delta = consume_content(&doc, &frozen.clear).unwrap();
        apply(&peer, &delta).unwrap();
        for doc in [&doc, &peer] {
            let projected = content(doc).unwrap();
            assert_eq!(projected.text, format!("🦉{}", token(65)));
            assert_eq!(projected.registry.len(), 65);
            assert!(!projected.registry.contains_key(&key(64)));
            assert_eq!(projected.registry[&key(65)], id);
        }
    }

    #[test]
    fn capture_requires_plain_text_covering_all_utf16_units() {
        let valid = replica(draft::CONTENT);
        let text = "before 🦉 after 🐣";
        valid
            .get_or_insert_text("text")
            .insert(&mut valid.transact_mut(), 0, text);
        let capture_from = |doc| DraftCapture {
            draft_id: "draft_11111111111111111111111111111111".into(),
            update_base64: STANDARD.encode(full(doc)),
            options_update_base64: None,
        };
        let frozen = capture(capture_from(&valid), &[json!(text)], None, false).unwrap();
        consume_content(&valid, &frozen.clear).unwrap();
        assert_eq!(content(&valid).unwrap().text, "");

        let peer = replica(draft::CONTENT);
        peer.get_or_insert_array("text")
            .push_back(&mut peer.transact_mut(), 42);
        let wrong = load(draft::CONTENT, &full(&peer)).unwrap();
        assert_eq!(
            ApiError::from(content(&wrong).err().unwrap()).0,
            Code::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            ApiError::from(
                capture(capture_from(&peer), &[], None, false)
                    .err()
                    .unwrap()
            )
            .0,
            Code::UNPROCESSABLE_ENTITY
        );
    }
}
