//! Validated projections and consumption of immutable Yjs v1 captures.
use crate::http::{fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_protocol::{DraftCapture, Prediction, RunMode, draft};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use yrs::{
    Any, Doc, GetString, Map, Observable, OffsetKind, Options, Out, ReadTxn, StateVector, Text,
    Transact, Update, updates::decoder::Decode,
};

pub(super) const EMPTY: &[u8] = &[0, 0];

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
    let text = text.get_string(&tx);
    require(
        !text.contains('\0') && text.chars().count() <= draft::MAX_CHARS,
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
            <= 64,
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
    let unsent = !text.is_empty();
    Ok(Content {
        text,
        registry,
        attachments,
        preview,
        count,
        unsent,
    })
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
            ("prediction", Out::Any(v)) => prediction = Some(prediction_value(v)?),
            _ => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
        }
    }
    Ok((mode, prediction))
}

pub(super) fn external_options(doc: &Doc, update: &[u8]) -> Result<Vec<u8>> {
    let (_, before) = options(doc)?;
    let changed = Arc::new(AtomicBool::new(false));
    let marker = changed.clone();
    let map = doc.get_or_insert_map("options");
    map.observe("validate_prediction", move |tx, event| {
        marker.store(event.keys(tx).contains_key("prediction"), Ordering::Relaxed);
    });
    let delta = apply(doc, update)?;
    let (_, after) = options(doc)?;
    require(
        before == after && !changed.load(Ordering::Relaxed),
        Code::FORBIDDEN,
    )?;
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
