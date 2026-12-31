//! The terminal owns two replicas; the client crate owns only the authenticated transport.
use super::composer::Composer;
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_client::{DraftMessage, DraftSocket};
use owlagent_protocol::{
    DraftCapture, Prediction, RunMode,
    draft::{self, CONTENT, DraftFrame, OPTIONS},
};
use serde_json::{Value, json};
use std::{collections::HashSet, ops::Range};
use unicode_segmentation::UnicodeSegmentation;
use yrs::{
    Any, Assoc, Doc, GetString, IndexedSequence, Map, OffsetKind, Options, Out, ReadTxn,
    StateVector, StickyIndex, Text, TextRef, Transact, UndoManager, Update,
    sync::{Message, SyncMessage},
    updates::{decoder::Decode, encoder::Encode},
};

const ORIGIN: &str = "terminal";
const EMPTY: &[u8] = &[0, 0];

fn replica() -> Doc {
    Doc::with_options(Options {
        offset_kind: OffsetKind::Utf16,
        ..Options::default()
    })
}

#[derive(Clone, PartialEq, Eq)]
pub struct RoomKey {
    scope: String,
    id: String,
}

pub struct DraftSession {
    pub scope: String,
    pub id: Option<String>,
    pub socket: Option<DraftSocket>,
    pub blocked: bool,
    content: Doc,
    text: TextRef,
    options: Doc,
    undo: UndoManager,
    next_seq: u32,
    pending: HashSet<u32>,
    received: HashSet<u8>,
    // Stays set through disconnection and until the differential replay commits.
    local_dirty: bool,
    uploaded: bool,
}

pub enum Notice {
    None,
    Promoted(String),
    Replaced,
    Rejected(String),
}

impl DraftSession {
    pub fn new(scope: String) -> Self {
        let content = replica();
        let text = content.get_or_insert_text("text");
        let attachments = content.get_or_insert_map("attachments");
        let options = replica();
        options.get_or_insert_map("options");
        let mut undo = UndoManager::new();
        undo.expand_scope(&content, &text);
        undo.expand_scope(&content, &attachments);
        undo.include_origin(ORIGIN);
        Self {
            scope,
            id: None,
            socket: None,
            blocked: false,
            content,
            text,
            options,
            undo,
            next_seq: 1,
            pending: HashSet::new(),
            received: HashSet::new(),
            local_dirty: false,
            uploaded: false,
        }
    }

    pub fn room_key(&self) -> Option<RoomKey> {
        Some(RoomKey {
            scope: self.scope.clone(),
            id: self.id.clone()?,
        })
    }

    pub fn disconnect(&mut self) {
        self.socket = None;
        self.pending.clear();
        self.received.clear();
        self.uploaded = false;
    }

    pub fn dirty(&self) -> bool {
        self.local_dirty
    }

    pub fn ready(&self) -> bool {
        self.socket.is_some()
            && self.received.len() == 2
            && self.pending.is_empty()
            && !self.blocked
    }

    fn doc(&self, kind: u8) -> Result<&Doc> {
        match kind {
            CONTENT => Ok(&self.content),
            OPTIONS => Ok(&self.options),
            _ => bail!("unknown draft document"),
        }
    }

    async fn send(&mut self, kind: u8, message: SyncMessage, ack: bool) -> Result<()> {
        let seq = self.next_seq;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .context("draft sequence exhausted")?;
        self.socket
            .as_mut()
            .context("draft offline")?
            .send(draft::pack(kind, seq, &Message::Sync(message).encode_v1()))
            .await?;
        if ack {
            self.pending.insert(seq);
        }
        Ok(())
    }

    pub async fn receive(
        &mut self,
        event: DraftMessage,
        composer: &mut Composer,
    ) -> Result<Notice> {
        match event {
            DraftMessage::Control(DraftFrame::Hello { draft_id, docs, .. }) => {
                ensure!(docs == [CONTENT, OPTIONS], "missing owner draft documents");
                if self.id.as_ref().is_some_and(|id| *id != draft_id) {
                    self.disconnect();
                    self.blocked = true;
                    return Ok(Notice::Replaced);
                }
                self.id = Some(draft_id);
            }
            DraftMessage::Control(DraftFrame::Ack { draft_id, seq }) => {
                ensure!(
                    self.id.as_ref() == Some(&draft_id) && self.pending.remove(&seq),
                    "unexpected draft acknowledgement"
                );
                if self.ready() {
                    self.local_dirty = false;
                }
            }
            DraftMessage::Control(DraftFrame::Reject { code, .. }) => {
                self.disconnect();
                self.blocked = true;
                return Ok(Notice::Rejected(code));
            }
            DraftMessage::Control(DraftFrame::Promoted {
                draft_id,
                thread_id,
            }) => {
                ensure!(
                    self.id.as_ref() == Some(&draft_id),
                    "unexpected draft promotion"
                );
                self.disconnect();
                return Ok(Notice::Promoted(thread_id));
            }
            DraftMessage::Control(_) => (),
            DraftMessage::Binary(bytes) => {
                ensure!(self.id.is_some(), "draft sync before hello");
                let (kind, _, body) = draft::unpack(&bytes).context("invalid draft frame")?;
                match Message::decode_v1(body)? {
                    Message::Sync(SyncMessage::SyncStep1(vector)) => {
                        let (mine, diff) = {
                            let doc = self.doc(kind)?.transact();
                            (doc.state_vector(), doc.encode_state_as_update_v1(&vector))
                        };
                        self.send(kind, SyncMessage::SyncStep1(mine), false).await?;
                        self.send(kind, SyncMessage::SyncStep2(diff), true).await?;
                        if kind == CONTENT {
                            self.uploaded = true;
                        }
                    }
                    Message::Sync(sync @ (SyncMessage::SyncStep2(_) | SyncMessage::Update(_))) => {
                        let initial = matches!(sync, SyncMessage::SyncStep2(_));
                        let (SyncMessage::SyncStep2(body) | SyncMessage::Update(body)) = sync
                        else {
                            unreachable!()
                        };
                        let document = self.doc(kind)?;
                        let anchors = (kind == CONTENT).then(|| self.anchors(composer));
                        document
                            .transact_mut()
                            .apply_update(Update::decode_v1(&body)?)?;
                        if let Some(anchors) = anchors {
                            self.reproject(composer, &anchors);
                        }
                        if initial {
                            self.received.insert(kind);
                        }
                        if self.ready() {
                            self.local_dirty = false;
                        }
                    }
                    _ => bail!("invalid draft sync message"),
                }
            }
        }
        Ok(Notice::None)
    }

    pub async fn edit(&mut self, composer: &mut Composer) -> Result<()> {
        let before = self.text.get_string(&self.content.transact());
        if before == composer.text() {
            composer.take_splice();
            return Ok(());
        }
        let exact = composer.take_splice();
        let (range, insert) = exact
            .and_then(|(range, insert)| {
                let prefix = before.get(..range.start)?;
                let suffix = before.get(range.end..)?;
                (composer.text().len() == prefix.len() + insert.len() + suffix.len()
                    && composer.text().starts_with(prefix)
                    && composer.text().ends_with(suffix)
                    && composer.text()[prefix.len()..][..insert.len()] == insert)
                    .then_some((range, insert))
            })
            .unwrap_or_else(|| {
                let (range, insert) = splice(&before, composer.text());
                (range, insert.to_owned())
            });
        let delta = {
            self.undo.reset();
            let mut tx = self.content.transact_mut_with(ORIGIN);
            let pos = units(&before[..range.start]);
            if !range.is_empty() {
                self.text.remove_range(&mut tx, pos, units(&before[range]));
            }
            if !insert.is_empty() {
                self.text.insert(&mut tx, pos, &insert);
            }
            tx.encode_update_v1()
        };
        self.changed(delta).await
    }

    pub async fn editor_edit(&mut self, composer: &mut Composer, edited: &str) -> Result<()> {
        let before = self.text.get_string(&self.content.transact());
        if before == edited {
            return Ok(());
        }
        ensure!(
            edited.chars().count() <= draft::MAX_CHARS && !edited.contains('\0'),
            "Invalid editor contents"
        );
        let diff = similar::TextDiff::configure()
            .timeout(std::time::Duration::from_millis(200))
            .diff_graphemes(before.as_str(), edited);
        let (old, new) = (diff.old_slices(), diff.new_slices());
        let anchors = self.anchors(composer);
        let delta = {
            self.undo.reset();
            let mut tx = self.content.transact_mut_with(ORIGIN);
            for op in diff
                .ops()
                .iter()
                .rev()
                .filter(|op| op.tag() != similar::DiffTag::Equal)
            {
                let range = op.old_range();
                let pos = old[..range.start].iter().map(|s| units(s)).sum();
                let remove: u32 = old[range].iter().map(|s| units(s)).sum();
                if remove > 0 {
                    self.text.remove_range(&mut tx, pos, remove);
                }
                let insert = new[op.new_range()].concat();
                if !insert.is_empty() {
                    self.text.insert(&mut tx, pos, &insert);
                }
            }
            tx.encode_update_v1()
        };
        self.reproject(composer, &anchors);
        self.changed(delta).await
    }

    pub async fn insert_attachment(
        &mut self,
        composer: &mut Composer,
        key: &str,
        value: &str,
    ) -> Result<()> {
        let anchors = self.anchors(composer);
        let token = format!("{}{key}{}", draft::TOKEN_MARKER, draft::TOKEN_MARKER);
        ensure!(
            draft::tokens(composer.text()).count() < 8,
            "At most eight inline attachments"
        );
        let start = composer.positions().0;
        let at = units(composer.before_cursor());
        let delta = {
            self.undo.reset();
            let mut tx = self.content.transact_mut_with(ORIGIN);
            let map = tx
                .get_map("attachments")
                .context("missing draft registry")?;
            map.insert(&mut tx, key, value);
            self.text.insert(&mut tx, at, &token);
            tx.encode_update_v1()
        };
        self.reproject(composer, &anchors);
        composer.add_fold(start..start + token.len());
        self.changed(delta).await
    }

    pub async fn attachment_uploaded(&mut self, key: &str, value: &str) -> Result<()> {
        let delta = {
            let mut tx = self.content.transact_mut();
            let map = tx
                .get_map("attachments")
                .context("missing draft registry")?;
            map.insert(&mut tx, key, value);
            tx.encode_update_v1()
        };
        self.changed(delta).await
    }

    pub async fn undo(&mut self, composer: &mut Composer) -> Result<()> {
        let anchors = self.anchors(composer);
        let vector = self.content.transact().state_vector();
        if self.undo.undo().await {
            self.reproject(composer, &anchors);
            let delta = self.content.transact().encode_state_as_update_v1(&vector);
            self.changed(delta).await?;
        }
        Ok(())
    }

    async fn changed(&mut self, delta: Vec<u8>) -> Result<()> {
        if delta == EMPTY {
            return Ok(());
        }
        self.local_dirty = true;
        // While synchronizing, send after the content Step2/ack. Changes made after
        // our Step2 are ordered behind it on the same socket.
        if self.uploaded && self.socket.is_some() && !self.blocked {
            self.send(CONTENT, SyncMessage::Update(delta), true).await?;
        }
        Ok(())
    }

    pub fn prediction(&self) -> Option<Prediction> {
        let tx = self.options.transact();
        let map = tx.get_map("options")?;
        let Out::Any(Any::Map(value)) = map.get(&tx, "prediction")? else {
            return None;
        };
        let (Any::String(id), Any::String(text)) =
            (value.get("continuation_id")?, value.get("text")?)
        else {
            return None;
        };
        Some(Prediction {
            continuation_id: id.to_string(),
            text: text.to_string(),
        })
    }

    pub async fn stage_mode(&mut self, mode: RunMode) -> Result<()> {
        ensure!(
            self.ready(),
            "Wait for the draft to sync before changing mode"
        );
        let value = match mode {
            RunMode::Normal => "normal",
            RunMode::Goal => "goal",
            RunMode::Worktree => "worktree",
        };
        let delta = {
            let mut txn = self.options.transact_mut();
            let options = txn.get_map("options").context("missing draft options")?;
            options.insert(&mut txn, "mode", value);
            txn.encode_update_v1()
        };
        self.local_dirty = true;
        self.send(OPTIONS, SyncMessage::Update(delta), true).await
    }

    pub fn mode(&self) -> RunMode {
        let options = self.options.transact();
        match options
            .get_map("options")
            .and_then(|map| map.get(&options, "mode"))
        {
            Some(Out::Any(Any::String(s))) if s.as_ref() == "goal" => RunMode::Goal,
            Some(Out::Any(Any::String(s))) if s.as_ref() == "worktree" => RunMode::Worktree,
            _ => RunMode::Normal,
        }
    }

    pub fn capture(&self, steer: bool) -> Result<(DraftCapture, Vec<Value>, Option<RunMode>)> {
        ensure!(self.ready(), "Wait for the draft to sync before sending");
        let content = self.content.transact();
        let text = self.text.get_string(&content);
        let map = content
            .get_map("attachments")
            .context("missing draft registry")?;
        let mut parts = vec![];
        let mut start = 0;
        for (range, key) in draft::tokens(&text) {
            if start < range.start {
                parts.push(json!(text[start..range.start]));
            }
            let Some(Out::Any(Any::String(id))) = map.get(&content, key) else {
                bail!("Attachment is not ready");
            };
            ensure!(
                !matches!(id.as_ref(), "pending" | "failed"),
                "Attachment is not ready"
            );
            parts.push(json!({"attachment_id": id.as_ref()}));
            start = range.end;
        }
        if start < text.len() {
            parts.push(json!(text[start..]));
        }
        let opts = self.options.transact();
        let mode = self.mode();
        Ok((
            DraftCapture {
                draft_id: self.id.clone().context("draft not attached")?,
                update_base64: STANDARD
                    .encode(content.encode_state_as_update_v1(&StateVector::default())),
                options_update_base64: (!steer).then(|| {
                    STANDARD.encode(opts.encode_state_as_update_v1(&StateVector::default()))
                }),
            },
            parts,
            (!steer).then_some(mode),
        ))
    }

    pub fn restore_projection(&self, composer: &mut Composer) {
        let text = self.text.get_string(&self.content.transact());
        let end = text.len();
        let folds = draft::tokens(&text).map(|(span, _)| span).collect();
        composer.project(text, end, folds);
    }

    fn anchors(&self, composer: &Composer) -> Anchors {
        let tx = self.content.transact();
        let text = composer.text();
        let at = |i, assoc| self.text.sticky_index(&tx, units(&text[..i]), assoc);
        let (cursor, folds) = composer.positions();
        Anchors {
            cursor: at(cursor, Assoc::Before),
            folds: folds
                .iter()
                .filter_map(|p| {
                    Some((
                        at(p.start, Assoc::After)?,
                        at(p.end, Assoc::Before)?,
                        text[p.clone()].to_owned(),
                    ))
                })
                .collect(),
        }
    }

    fn reproject(&self, composer: &mut Composer, anchors: &Anchors) {
        let tx = self.content.transact();
        let text = self.text.get_string(&tx);
        if composer.text() == text {
            return;
        }
        let resolve = |index: &StickyIndex| index.get_offset(&tx).map(|p| snap(&text, p.index));
        let cursor = anchors
            .cursor
            .as_ref()
            .and_then(resolve)
            .unwrap_or(text.len());
        let mut folds: Vec<_> = anchors
            .folds
            .iter()
            .filter_map(|(start, end, original)| {
                let span = resolve(start)?..resolve(end)?;
                (text.get(span.clone())? == original).then_some(span)
            })
            .collect();
        for (span, _) in draft::tokens(&text) {
            if !folds
                .iter()
                .any(|f| f.start < span.end && span.start < f.end)
            {
                folds.push(span);
            }
        }
        let cursor = folds
            .iter()
            .find(|f| f.start < cursor && cursor < f.end)
            .map_or(cursor, |f| f.end);
        composer.project(text, cursor, folds);
    }
}

struct Anchors {
    cursor: Option<StickyIndex>,
    folds: Vec<(StickyIndex, StickyIndex, String)>,
}

fn units(text: &str) -> u32 {
    u32::try_from(text.encode_utf16().count()).unwrap_or(u32::MAX)
}

fn snap(text: &str, offset: u32) -> usize {
    let mut remaining = offset;
    for (start, grapheme) in text.grapheme_indices(true) {
        let size = units(grapheme);
        if remaining < size {
            return start;
        }
        remaining -= size;
    }
    text.len()
}

pub fn splice<'a>(before: &str, after: &'a str) -> (Range<usize>, &'a str) {
    let prefix: usize = before
        .graphemes(true)
        .zip(after.graphemes(true))
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a.len())
        .sum();
    let suffix: usize = before[prefix..]
        .graphemes(true)
        .rev()
        .zip(after[prefix..].graphemes(true).rev())
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a.len())
        .sum();
    (
        prefix..before.len() - suffix,
        &after[prefix..after.len() - suffix],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use owlagent_client::Client;
    use owlagent_protocol::RuntimeFile;
    use std::time::Duration;

    async fn sync(session: &mut DraftSession, composer: &mut Composer) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !session.ready() {
                let frame = session.socket.as_mut().unwrap().recv().await.unwrap();
                assert!(matches!(
                    session.receive(frame, composer).await.unwrap(),
                    Notice::None
                ));
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn owner_replica_reconnects_with_offline_and_remote_utf16_edits() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("owlagent.yaml");
        let root = dir.path().join("data");
        std::fs::write(&config, "pricing: {auto_refresh: false}\n").unwrap();
        let (ready, started) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(owlagent_server::serve(owlagent_server::Options {
            root: root.clone(),
            config,
            child: false,
            bind: "127.0.0.1:0".parse().unwrap(),
            key: Some("draft-reconnect-fixture".into()),
            skip_permissions: false,
            share_computer: true,
            worker: owlagent_server::codeact::WorkerCommand {
                program: std::env::current_exe().unwrap(),
                args: vec![],
            },
            ready: Some(ready),
        }));
        tokio::time::timeout(Duration::from_secs(10), started)
            .await
            .unwrap()
            .unwrap();
        let runtime: RuntimeFile =
            serde_json::from_slice(&std::fs::read(root.join("runtime.json")).unwrap()).unwrap();
        let client = Client::remote(&runtime.url, runtime.api_key.clone())
            .await
            .unwrap();

        let mut first = DraftSession::new("new:".into());
        let mut left = Composer::default();
        first.socket = Some(client.draft_socket(&first.scope).await.unwrap());
        sync(&mut first, &mut left).await;
        left.insert("🦉 baseline");
        first.edit(&mut left).await.unwrap();
        assert!(first.dirty());
        sync(&mut first, &mut left).await;
        let original = first.id.clone();
        first.disconnect();
        left.insert(" local");
        first.edit(&mut left).await.unwrap();
        assert!(first.dirty());

        let mut second = DraftSession::new(first.scope.clone());
        let mut right = Composer::default();
        second.socket = Some(client.draft_socket(&second.scope).await.unwrap());
        sync(&mut second, &mut right).await;
        assert_eq!(right.text(), "🦉 baseline");
        second
            .editor_edit(&mut right, "🦉 remote baseline")
            .await
            .unwrap();
        sync(&mut second, &mut right).await;
        second.disconnect();

        first.socket = Some(client.draft_socket(&first.scope).await.unwrap());
        sync(&mut first, &mut left).await;
        assert_eq!(first.id, original);
        assert!(!first.dirty());
        assert_eq!(left.text(), "🦉 remote baseline local");
        first.disconnect();
        second.socket = Some(client.draft_socket(&second.scope).await.unwrap());
        sync(&mut second, &mut right).await;
        assert_eq!(right.text(), left.text());
        second.disconnect();

        reqwest::Client::new()
            .post(format!("{}/api/v1/daemon/shutdown", runtime.url))
            .bearer_auth(runtime.api_key)
            .json(&owlagent_protocol::Shutdown {
                expected_instance_id: runtime.instance_id,
                planned_restart: false,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    fn apply(from: &Doc, to: &Doc) {
        let vector = to.transact().state_vector();
        let bytes = from.transact().encode_state_as_update_v1(&vector);
        to.transact_mut()
            .apply_update(Update::decode_v1(&bytes).unwrap())
            .unwrap();
    }

    #[tokio::test]
    async fn editor_and_local_undo_preserve_remote_edits_with_utf16_offsets() {
        let mut draft = DraftSession::new("new:".into());
        let mut composer = Composer::default();
        let remote = replica();
        let remote_text = remote.get_or_insert_text("text");
        composer.insert("one 🦉 two");
        draft.edit(&mut composer).await.unwrap();
        apply(&draft.content, &remote);
        // The editor was launched before the other participant wrote after the emoji.
        remote_text.insert(&mut remote.transact_mut(), 6, " remote");
        draft
            .editor_edit(&mut composer, "One 🦉 Two")
            .await
            .unwrap();
        let anchors = draft.anchors(&composer);
        apply(&remote, &draft.content);
        draft.reproject(&mut composer, &anchors);
        assert_eq!(composer.text(), "One 🦉 remote Two");
        draft.undo(&mut composer).await.unwrap();
        assert_eq!(composer.text(), "one 🦉 remote two");
    }

    #[test]
    fn host_prediction_is_decoded_as_atomic_any_map() {
        let draft = DraftSession::new("new:".into());
        let options = draft.options.get_or_insert_map("options");
        options.insert(
            &mut draft.options.transact_mut(),
            "prediction",
            Any::Map(std::sync::Arc::new(std::collections::HashMap::from([
                ("continuation_id".to_owned(), Any::from("run-test")),
                ("text".to_owned(), Any::from("A literal \"quote\" and 🦉")),
            ]))),
        );
        assert_eq!(
            draft.prediction().unwrap().text,
            "A literal \"quote\" and 🦉"
        );
    }
}
