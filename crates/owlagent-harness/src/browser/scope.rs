use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use serde::Serialize;
use serde_json::{Value, json};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    BrowserError, BrowserRuntime, COMMAND_TIMEOUT, Dispatch,
    catalog::{CleanupMode, CommandTarget, DispatchScope},
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TabAccess {
    #[default]
    Owned,
    Global,
}

#[derive(Default)]
pub(super) struct Pages {
    targets: BTreeMap<Arc<str>, Arc<Page>>,
    sessions: BTreeMap<Arc<str>, Arc<Page>>,
    destroyed: BTreeMap<Arc<str>, Option<Uuid>>,
    destruction_order: VecDeque<Arc<str>>,
    downloads: BTreeMap<Uuid, Downloads>,
}

#[derive(Default)]
struct Downloads {
    records: BTreeMap<Arc<str>, Value>,
    omitted: usize,
}

pub(super) struct Page {
    pub id: Arc<str>,
    pub lane: tokio::sync::Mutex<()>,
    pub input_release: tokio::sync::Mutex<()>,
    destroyed: CancellationToken,
    state: Mutex<PageState>,
}

#[derive(Default)]
struct PageState {
    cleanup_owner: Option<Uuid>,
    reference_owner: Option<Uuid>,
    download_owner: Option<Uuid>,
    opener: Option<Arc<str>>,
    dead: bool,
    close_requested: bool,
    revision: u64,
    observations: u64,
    visual_revision: u64,
    main_frame: Option<Arc<str>>,
    frames: BTreeMap<Arc<str>, Frame>,
    session: Option<Arc<str>>,
    enabled_sessions: BTreeSet<Arc<str>>,
    dialog: Option<PendingDialog>,
    dialog_signal: CancellationToken,
    uncertain_input: Option<InputCleanup>,
    title: String,
    url: String,
}

struct Frame {
    parent: Option<Arc<str>>,
    context: Option<Arc<str>>,
    session: Option<Arc<str>>,
    document: Uuid,
    observations: u64,
    origin: Option<Arc<str>>,
}

impl Default for Frame {
    fn default() -> Self {
        Self {
            parent: None,
            context: None,
            session: None,
            document: Uuid::new_v4(),
            observations: 0,
            origin: None,
        }
    }
}

#[derive(Clone)]
pub(super) struct PendingDialog {
    pub id: Uuid,
    pub session: Arc<str>,
    pub details: Value,
}

#[derive(Clone)]
pub(super) struct InputCleanup {
    pub method: &'static str,
    pub params: Value,
    pub session: Arc<str>,
    pub frame: Option<FrameTarget>,
    pub sent: Arc<AtomicBool>,
}

#[derive(Clone, Eq, PartialEq)]
pub(super) struct FrameTarget {
    pub id: Arc<str>,
    pub session: Arc<str>,
    pub document: Uuid,
}

#[derive(Clone)]
pub(super) struct DocumentTarget {
    pub session: Arc<str>,
    pub revision: u64,
    pub origin: Option<String>,
    pub main_document: Option<Uuid>,
}

impl PageState {
    fn origin(&self) -> Option<String> {
        reqwest::Url::parse(&self.url)
            .ok()
            .map(|url| url.origin().ascii_serialization())
    }

    fn main_document(&self) -> Option<Uuid> {
        self.frames
            .get(self.main_frame.as_ref()?)
            .map(|frame| frame.document)
    }

    fn matches_document(&self, document: &DocumentTarget, require_revision: bool) -> bool {
        let unchanged = if require_revision || document.main_document.is_none() {
            self.revision == document.revision
        } else {
            self.main_document() == document.main_document
        };
        unchanged
            && self.session.as_ref() == Some(&document.session)
            && self.origin() == document.origin
    }

    fn frame_at(&self, index: usize) -> Option<&Arc<str>> {
        if index == 0 {
            self.main_frame.as_ref()
        } else {
            self.frames
                .keys()
                .filter(|key| Some(*key) != self.main_frame.as_ref())
                .nth(index - 1)
        }
    }

    fn session_for(&self, id: &str) -> Option<&Arc<str>> {
        let mut frame = self.frames.get(id)?;
        for _ in 0..self.frames.len() {
            if let Some(session) = &frame.session {
                return Some(session);
            }
            let Some(parent) = &frame.parent else {
                return self.session.as_ref();
            };
            frame = self.frames.get(parent)?;
        }
        None
    }

    fn matches_frame(&self, frame: &FrameTarget) -> bool {
        self.frames
            .get(&frame.id)
            .is_some_and(|current| current.document == frame.document)
            && self.session_for(&frame.id) == Some(&frame.session)
    }

    fn set_reference_owner(&mut self, owner: Uuid, scope: Uuid) {
        self.download_owner = Some(scope);
        if self.reference_owner.replace(owner) != Some(owner) {
            self.observations += 1;
        }
    }

    fn frame_origin(&self, frame: &FrameTarget) -> Option<String> {
        if !self.matches_frame(frame) {
            return None;
        }
        let origin = self.frames.get(&frame.id)?.origin.as_deref().or_else(|| {
            (self.main_frame.as_ref() == Some(&frame.id)).then_some(self.url.as_str())
        })?;
        let url = reqwest::Url::parse(origin).ok()?;
        matches!(url.scheme(), "http" | "https").then(|| url.origin().ascii_serialization())
    }

    fn expire_frame_observations(&mut self, id: &str) {
        for id in subtree(self, id) {
            if let Some(frame) = self.frames.get_mut(&id) {
                frame.observations += 1;
            }
        }
        self.visual_revision += 1;
    }

    fn frame_navigated(&mut self, session: Option<&str>, frame: &Value) {
        let Some(id) = field(frame, "id") else { return };
        let old = self.frames.remove(&id).unwrap_or_default();
        let parent_id = field(frame, "parentId");
        let is_main_session = session == self.session.as_deref();
        let in_own_session = parent_id.is_none() && !is_main_session;
        let parent = parent_id.or(old.parent);
        if parent.is_none() && is_main_session {
            self.main_frame = Some(id.clone());
            frame["url"]
                .as_str()
                .unwrap_or_default()
                .clone_into(&mut self.url);
            self.frames.clear();
            self.revision += 1;
            self.observations += 1;
        } else {
            clear_frame(self, &id);
        }
        self.frames.insert(
            id,
            Frame {
                parent,
                session: old
                    .session
                    .or_else(|| session.filter(|_| in_own_session).map(Arc::from)),
                origin: field(frame, "securityOrigin"),
                ..Frame::default()
            },
        );
        self.visual_revision += 1;
    }

    fn navigate_frame(&mut self, id: &str, clear_contexts: Option<&str>) {
        if self.main_frame.as_deref() == Some(id) {
            self.revision += 1;
            self.observations += 1;
        }
        for (id, session) in subtree_sessions(self, id) {
            if let Some(frame) = self.frames.get_mut(&id) {
                frame.document = Uuid::new_v4();
                if clear_contexts.is_some_and(|cleared| Some(cleared) == session.as_deref()) {
                    frame.context = None;
                }
            }
        }
        self.visual_revision += 1;
    }
}

impl Page {
    fn new(id: Arc<str>, owner: Option<Uuid>) -> Arc<Self> {
        Arc::new(Self {
            id,
            lane: tokio::sync::Mutex::new(()),
            input_release: tokio::sync::Mutex::new(()),
            destroyed: CancellationToken::new(),
            state: Mutex::new(PageState {
                cleanup_owner: owner,
                ..PageState::default()
            }),
        })
    }

    pub fn revision(&self) -> u64 {
        self.state.lock().expect("browser page lock").revision
    }
    pub fn observation_revisions(&self) -> (u64, u64) {
        let state = self.state.lock().expect("browser page lock");
        (state.revision, state.observations)
    }
    pub fn matches_observation(
        &self,
        document: u64,
        observations: u64,
        visual: Option<u64>,
        frame: Option<&(FrameTarget, u64)>,
    ) -> bool {
        let state = self.state.lock().expect("browser page lock");
        !state.dead
            && state.revision == document
            && state.observations == observations
            && visual.is_none_or(|visual| state.visual_revision == visual)
            && frame.is_none_or(|(frame, observed)| {
                state.matches_frame(frame) && state.frames[&frame.id].observations == *observed
            })
    }
    pub fn visual_revision(&self) -> u64 {
        self.state
            .lock()
            .expect("browser page lock")
            .visual_revision
    }
    pub fn frame_observations(&self, frame: &FrameTarget) -> Option<u64> {
        let state = self.state.lock().expect("browser page lock");
        state
            .matches_frame(frame)
            .then(|| state.frames[&frame.id].observations)
    }
    pub fn frame_origin(&self, frame: &FrameTarget) -> Option<String> {
        self.state
            .lock()
            .expect("browser page lock")
            .frame_origin(frame)
    }
    pub fn invalidate(&self) {
        self.state.lock().expect("browser page lock").observations += 1;
    }
    pub fn destroyed_signal(&self) -> CancellationToken {
        self.destroyed.clone()
    }

    pub fn dialog_signal(&self) -> CancellationToken {
        self.state
            .lock()
            .expect("browser page lock")
            .dialog_signal
            .clone()
    }
    pub fn dialog(&self) -> Option<PendingDialog> {
        self.state.lock().expect("browser page lock").dialog.clone()
    }
    pub fn origin(&self) -> Option<String> {
        self.state.lock().expect("browser page lock").origin()
    }
    pub fn document_target(&self, session: &Arc<str>) -> Result<DocumentTarget, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        if state.dead
            || !state.enabled_sessions.contains(session)
            || state.session.as_ref() != Some(session)
        {
            return Err(BrowserError::refused("reference_unavailable"));
        }
        Ok(DocumentTarget {
            session: session.clone(),
            revision: state.revision,
            origin: state.origin(),
            main_document: state.main_document(),
        })
    }
    pub fn matches_wait(&self, document: &DocumentTarget, frame: Option<&FrameTarget>) -> bool {
        let state = self.state.lock().expect("browser page lock");
        !state.dead
            && state.matches_document(document, frame.is_some())
            && frame.is_none_or(|frame| state.matches_frame(frame))
    }
    pub fn document_url_contains(
        &self,
        document: &DocumentTarget,
        needle: &str,
    ) -> Result<bool, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        if state.dead || !state.matches_document(document, false) {
            return Err(BrowserError::refused("reference_unavailable"));
        }
        Ok(state.url.contains(needle))
    }
    pub fn describe(&self) -> Value {
        let state = self.state.lock().expect("browser page lock");
        json!({"title": state.title, "url": state.url})
    }
    pub fn live(&self) -> bool {
        !self.state.lock().expect("browser page lock").dead
    }
    pub(super) fn inspect_dialog<T>(
        &self,
        owner: Uuid,
        revision: u64,
        session: &str,
        dialog: Option<Uuid>,
        inspect: impl FnOnce(Option<&PendingDialog>) -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        if state.dead
            || state.reference_owner != Some(owner)
            || state.revision != revision
            || state.session.as_deref() != Some(session)
            || state.dialog.as_ref().map(|dialog| dialog.id) != dialog
        {
            return Err(BrowserError::refused("browser_dialog_unavailable"));
        }
        inspect(state.dialog.as_ref())
    }

    pub fn take_reference_owner(&self, owner: Uuid, scope: Uuid) {
        self.state
            .lock()
            .expect("browser page lock")
            .set_reference_owner(owner, scope);
    }

    pub(super) fn select<T>(
        &self,
        scope: &BrowserScope,
        owner: Uuid,
        document: &DocumentTarget,
        select: impl FnOnce() -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        let mut state = self.state.lock().expect("browser page lock");
        if state.dead
            || !scope.visible_owner(&self.id, state.cleanup_owner)
            || !state.matches_document(document, true)
        {
            return Err(BrowserError::refused("tab_unavailable"));
        }
        let selected = select()?;
        state.set_reference_owner(owner, scope.id);
        Ok(selected)
    }
    pub fn input_cleanup(&self) -> Option<InputCleanup> {
        self.state
            .lock()
            .expect("browser page lock")
            .uncertain_input
            .clone()
    }
    pub(super) fn confirm_input_release(&self, sent: &Arc<AtomicBool>) {
        let mut state = self.state.lock().expect("browser page lock");
        if state
            .uncertain_input
            .as_ref()
            .is_some_and(|data| Arc::ptr_eq(&data.sent, sent))
        {
            state.uncertain_input = None;
        }
    }

    pub fn hold_input(&self, release: Option<InputCleanup>) {
        self.state
            .lock()
            .expect("browser page lock")
            .uncertain_input = release;
    }

    pub fn admit(
        &self,
        target: &CommandTarget,
        commit: impl FnOnce() -> Result<(), BrowserError>,
    ) -> Result<(), BrowserError> {
        let mut state = self.state.lock().expect("browser page lock");
        if state.dead {
            return Err(BrowserError::refused("tab_unavailable"));
        }
        if target
            .visual_revision
            .is_some_and(|revision| state.visual_revision != revision)
        {
            return Err(BrowserError::refused("screenshot_unavailable"));
        }
        let frame = target.frame.as_ref();
        if target
            .page_revision
            .is_some_and(|revision| state.revision != revision)
            || target
                .document
                .as_ref()
                .is_some_and(|document| !state.matches_document(document, true))
            || frame.is_some_and(|frame| !state.matches_frame(frame))
        {
            return Err(BrowserError::refused("reference_unavailable"));
        }
        if target.origin.as_deref().is_some_and(|origin| {
            frame.and_then(|frame| state.frame_origin(frame)).as_deref() != Some(origin)
        }) {
            return Err(BrowserError::refused("browser_upload_origin_unavailable"));
        }
        if target.dialog_reply != state.dialog.as_ref().map(|dialog| dialog.id) {
            return Err(BrowserError::refused(if target.dialog_reply.is_some() {
                "browser_dialog_unavailable"
            } else {
                "browser_dialog_pending"
            }));
        }
        if target.close_page && state.close_requested {
            return Err(BrowserError::refused("browser_tab_close_pending"));
        }
        let result = commit();
        if target.mutation
            && !matches!(result, Err(error) if error.dispatch == Dispatch::NotDispatched)
        {
            state.close_requested |= target.close_page;
            if let Some(frame) = frame.filter(|frame| state.main_frame.as_ref() != Some(&frame.id))
            {
                state.expire_frame_observations(&frame.id);
            } else {
                state.observations += 1;
            }
        }
        result
    }

    pub fn session(&self) -> Option<Arc<str>> {
        self.state
            .lock()
            .expect("browser page lock")
            .session
            .clone()
    }

    pub fn frame_target(&self, index: usize) -> Result<FrameTarget, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        state
            .frame_at(index)
            .and_then(|id| {
                Some(FrameTarget {
                    id: id.clone(),
                    session: state.session_for(id)?.clone(),
                    document: state.frames.get(id)?.document,
                })
            })
            .ok_or_else(|| BrowserError::refused("browser_frame_unavailable"))
    }

    pub fn frame_parent(&self, frame: &FrameTarget) -> Result<Option<FrameTarget>, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        let unavailable = || BrowserError::refused("browser_frame_unavailable");
        if !state.matches_frame(frame) {
            return Err(unavailable());
        }
        if state.main_frame.as_ref() == Some(&frame.id) {
            return Ok(None);
        }
        let id = state.frames[&frame.id]
            .parent
            .as_ref()
            .ok_or_else(unavailable)?;
        let document = state.frames.get(id).ok_or_else(unavailable)?.document;
        let session = state.session_for(id).ok_or_else(unavailable)?.clone();
        Ok(Some(FrameTarget {
            id: id.clone(),
            session,
            document,
        }))
    }

    pub fn child_frame(&self, parent: &FrameTarget, id: &str) -> Result<FrameTarget, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        let unavailable = || BrowserError::refused("browser_frame_unavailable");
        let (id, frame) = state.frames.get_key_value(id).ok_or_else(unavailable)?;
        if !state.matches_frame(parent) || frame.parent.as_deref() != Some(parent.id.as_ref()) {
            return Err(unavailable());
        }
        Ok(FrameTarget {
            id: id.clone(),
            session: state.session_for(id).ok_or_else(unavailable)?.clone(),
            document: frame.document,
        })
    }

    pub fn frame_context(&self, frame: &FrameTarget) -> Result<Arc<str>, BrowserError> {
        let state = self.state.lock().expect("browser page lock");
        state
            .matches_frame(frame)
            .then(|| state.frames[&frame.id].context.clone())
            .flatten()
            .ok_or_else(|| BrowserError::refused("browser_frame_unavailable"))
    }

    pub async fn attach(self: &Arc<Self>, call: &DispatchScope) -> Result<Arc<str>, BrowserError> {
        let session = self.attach_target(call).await?;
        self.enable_session(call, &session, true).await?;
        Ok(session)
    }

    pub async fn attach_dialog(
        self: &Arc<Self>,
        call: &DispatchScope,
    ) -> Result<Arc<str>, BrowserError> {
        let session = self.attach_target(call).await?;
        let need_events = {
            let state = self.state.lock().expect("browser page lock");
            state.dialog.is_none() && !state.enabled_sessions.contains(&session)
        };
        if need_events {
            let result = call
                .command(
                    "Page.enable",
                    json!({}),
                    CommandTarget {
                        session: Some(session.clone()),
                        page: Some(self.clone()),
                        ..CommandTarget::default()
                    },
                )
                .await;
            if self.dialog().is_none() {
                result?;
            }
        }
        Ok(session)
    }

    async fn attach_target(
        self: &Arc<Self>,
        call: &DispatchScope,
    ) -> Result<Arc<str>, BrowserError> {
        if self.session().is_none() {
            let pages = Arc::downgrade(&call.runtime.pages);
            let page = self.clone();
            call.command(
                "Target.attachToTarget",
                json!({"targetId":self.id,"flatten":true}),
                CommandTarget {
                    page: Some(self.clone()),
                    late: Some(Box::new(move |result| {
                        if let Ok(result) = result
                            && let Some(session) = field(result, "sessionId")
                            && let Some(pages) = pages.upgrade()
                        {
                            let mut pages = pages.lock().expect("browser pages lock");
                            let mut state = page.state.lock().expect("browser page lock");
                            if !state.dead && state.session.is_none() {
                                state.session = Some(session.clone());
                                pages.sessions.insert(session, page.clone());
                            }
                        }
                    })),
                    ..CommandTarget::default()
                },
            )
            .await?;
        }
        self.session()
            .ok_or_else(|| BrowserError::refused("browser_frame_unavailable"))
    }

    pub async fn enable_session(
        self: &Arc<Self>,
        call: &DispatchScope,
        session: &Arc<str>,
        main: bool,
    ) -> Result<(), BrowserError> {
        if self
            .state
            .lock()
            .expect("browser page lock")
            .enabled_sessions
            .contains(session)
        {
            return Ok(());
        }
        for method in ["Page.enable", "Runtime.enable", "DOM.enable"] {
            call.command(
                method,
                json!({}),
                CommandTarget {
                    session: Some(session.clone()),
                    page: Some(self.clone()),
                    ..CommandTarget::default()
                },
            )
            .await?;
        }
        let page = self.clone();
        let tree_session = session.clone();
        call.command(
            "Page.getFrameTree",
            json!({}),
            CommandTarget {
                session: Some(session.clone()),
                page: Some(self.clone()),
                late: Some(Box::new(move |result| {
                    if let Ok(tree) = result {
                        page.ingest_frame_tree(&tree_session, main, &tree["frameTree"]);
                    }
                })),
                ..CommandTarget::default()
            },
        )
        .await?;
        call.command(
            "Target.setAutoAttach",
            json!({"autoAttach":true,"waitForDebuggerOnStart":false,"flatten":true,"filter":[{"type":"iframe"}]}),
            CommandTarget { session: Some(session.clone()), page: Some(self.clone()), ..CommandTarget::default() },
        ).await?;
        let mut state = self.state.lock().expect("browser page lock");
        if session_frame(&state, session).is_none() || state.frames.len() > 4096 {
            return Err(BrowserError::refused("browser_frame_unavailable"));
        }
        state.enabled_sessions.insert(session.clone());
        Ok(())
    }

    fn ingest_frame_tree(&self, session: &str, main: bool, tree: &Value) {
        let mut state = self.state.lock().expect("browser page lock");
        if state.dead
            || (!main && session_frame(&state, session).is_none())
            || (main && state.session.as_deref() != Some(session))
        {
            return;
        }
        if main {
            state.main_frame = field(&tree["frame"], "id");
        }
        let mut frames = vec![(tree, None)];
        while let Some((item, parent)) = frames.pop() {
            if state.frames.len() > 4096 {
                break;
            }
            if let Some(id) = field(&item["frame"], "id") {
                let entry = state.frames.entry(id.clone()).or_default();
                entry.origin = field(&item["frame"], "securityOrigin");
                entry.parent = parent
                    .or_else(|| field(&item["frame"], "parentId"))
                    .or_else(|| entry.parent.clone());
                frames.extend(
                    item["childFrames"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|item| (item, Some(id.clone()))),
                );
            }
        }
    }
}

fn field(value: &Value, key: &str) -> Option<Arc<str>> {
    value[key].as_str().map(Arc::from)
}

impl Pages {
    pub fn confirm_input_reconciled(&self, target_id: &str) -> Result<(), BrowserError> {
        let page = self
            .targets
            .get(target_id)
            .filter(|page| page.live())
            .ok_or_else(|| BrowserError::refused("tab_unavailable"))?;
        page.hold_input(None);
        Ok(())
    }

    pub fn reconcile(&mut self, target_infos: &[Value]) {
        let surviving = target_infos
            .iter()
            .filter_map(|target| {
                (target["type"] == "page")
                    .then(|| target["targetId"].as_str())
                    .flatten()
            })
            .collect::<BTreeSet<_>>();
        self.sessions.clear();
        self.targets.retain(|id, page| {
            let mut state = page.state.lock().expect("browser page lock");
            if !surviving.contains(id.as_ref()) {
                state.dead = true;
                page.destroyed.cancel();
                return false;
            }
            state.session = None;
            state.frames.clear();
            state.main_frame = None;
            state.enabled_sessions.clear();
            state.dialog = None;
            state.dialog_signal = CancellationToken::new();
            state.revision += 1;
            state.visual_revision += 1;
            true
        });
        // Existing ownership survives by target ID. Discovery does not grant new ownership.
        for info in target_infos {
            if info["targetId"]
                .as_str()
                .is_some_and(|id| self.targets.contains_key(id))
            {
                self.ingest_target(info);
            }
        }
    }

    pub fn over_limit(&self, session: Option<&str>) -> bool {
        self.targets.len() > 4096
            || self.sessions.len() > 4096
            || session
                .and_then(|id| self.sessions.get(id))
                .is_some_and(|page| {
                    page.state.lock().expect("browser page lock").frames.len() > 4096
                })
    }

    fn record_creation(&mut self, id: Arc<str>, owner: Uuid) {
        if self.destroyed.contains_key(&id) {
            return;
        }
        let page = self
            .targets
            .entry(id.clone())
            .or_insert_with(|| Page::new(id.clone(), Some(owner)));
        page.state.lock().expect("browser page lock").cleanup_owner = Some(owner);
        self.inherit_popups(id, owner);
    }

    // Target events and snapshots can report descendants before their opener.
    fn inherit_popups(&self, id: Arc<str>, owner: Uuid) {
        let mut parents = vec![id];
        while let Some(parent) = parents.pop() {
            for child in self.targets.values() {
                let mut state = child.state.lock().expect("browser page lock");
                if state.opener.as_ref() == Some(&parent) && state.cleanup_owner.is_none() {
                    state.cleanup_owner = Some(owner);
                    parents.push(child.id.clone());
                }
            }
        }
    }

    pub fn ingest_target(&mut self, info: &Value) {
        if info["type"] != "page" {
            return;
        }
        let Some(id) = field(info, "targetId") else {
            return;
        };
        if self.destroyed.contains_key(&id) {
            return;
        }
        let opener = field(info, "openerId");
        let owner = opener.as_ref().and_then(|opener| {
            self.targets
                .get(opener)
                .and_then(|page| page.state.lock().expect("browser page lock").cleanup_owner)
                .or_else(|| self.destroyed.get(opener).copied().flatten())
        });
        let page = self
            .targets
            .entry(id.clone())
            .or_insert_with(|| Page::new(id.clone(), None));
        let mut state = page.state.lock().expect("browser page lock");
        let inherited = owner.filter(|_| state.cleanup_owner.is_none());
        if opener.is_some() {
            state.opener = opener;
            state.cleanup_owner = state.cleanup_owner.or(owner);
        }
        state.title = info["title"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(4096)
            .collect();
        state.url = info["url"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(8192)
            .collect();
        drop(state);
        if let Some(owner) = inherited {
            self.inherit_popups(id, owner);
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep ordered CDP state folding in one dispatcher"
    )]
    pub fn event(&mut self, session: Option<&str>, method: &str, args: &Value) {
        match method {
            "Page.downloadWillBegin" | "Browser.downloadWillBegin" => {
                self.download_started(session, args);
            }
            "Page.downloadProgress" | "Browser.downloadProgress" => {
                if let Some(id) = args["guid"].as_str()
                    && let Some(record) = self
                        .downloads
                        .values_mut()
                        .find_map(|bucket| bucket.records.get_mut(id))
                {
                    record["state"] = args["state"].clone();
                    record["received_bytes"] = args["receivedBytes"].clone();
                    record["total_bytes"] = args["totalBytes"].clone();
                }
            }
            "Target.targetCreated" | "Target.targetInfoChanged" => {
                self.ingest_target(&args["targetInfo"]);
            }
            "Target.targetDestroyed" => {
                if let Some(target) = field(args, "targetId") {
                    let owner = self.targets.remove(&target).and_then(|page| {
                        let mut state = page.state.lock().expect("browser page lock");
                        state.dead = true;
                        page.destroyed.cancel();
                        self.sessions.retain(|_, found| !Arc::ptr_eq(&page, found));
                        state.cleanup_owner
                    });
                    if !self.destroyed.contains_key(&target) {
                        if self.destruction_order.len() == 4096
                            && let Some(oldest) = self.destruction_order.pop_front()
                        {
                            self.destroyed.remove(&oldest);
                        }
                        self.destruction_order.push_back(target.clone());
                        self.destroyed.insert(target, owner);
                    }
                }
            }
            "Target.targetCrashed" => {
                if let Some(page) = args["targetId"]
                    .as_str()
                    .and_then(|id| self.targets.get(id))
                {
                    let mut state = page.state.lock().expect("browser page lock");
                    if let Some(main) = state.main_frame.clone() {
                        state.navigate_frame(&main, None);
                    } else {
                        state.revision += 1;
                    }
                }
            }
            "Target.attachedToTarget" => {
                if args["targetInfo"]["type"] == "iframe"
                    && let Some(page) = session
                        .and_then(|session| self.sessions.get(session))
                        .cloned()
                    && let Some(attached) = field(args, "sessionId")
                    && let Some(frame) = field(&args["targetInfo"], "targetId")
                {
                    page.state
                        .lock()
                        .expect("browser page lock")
                        .frames
                        .entry(frame)
                        .or_default()
                        .session = Some(attached.clone());
                    self.sessions.insert(attached, page);
                }
            }
            "Target.detachedFromTarget" => {
                if let Some(detached) = args["sessionId"].as_str()
                    && let Some(page) = self.sessions.remove(detached)
                {
                    let mut state = page.state.lock().expect("browser page lock");
                    state.enabled_sessions.remove(detached);
                    if state
                        .dialog
                        .as_ref()
                        .is_some_and(|dialog| dialog.session.as_ref() == detached)
                    {
                        state.dialog = None;
                        state.dialog_signal = CancellationToken::new();
                    }
                    if state.session.as_deref() == Some(detached) {
                        state.session = None;
                        state.frames.clear();
                        state.revision += 1;
                        state.observations += 1;
                    } else if let Some(id) = session_frame(&state, detached) {
                        clear_frame(&mut state, &id);
                        state.visual_revision += 1;
                    }
                }
            }
            _ => {
                if let Some(page) = session.and_then(|session| self.sessions.get(session)) {
                    Self::page_event(page, session, method, args);
                }
            }
        }
    }

    fn download_started(&mut self, session: Option<&str>, args: &Value) {
        let Some(id) = field(args, "guid").filter(|id| id.len() <= 128) else {
            return;
        };
        let owner = |page: &Arc<Page>| {
            let state = page.state.lock().expect("browser page lock");
            (!state.dead
                && args["frameId"]
                    .as_str()
                    .is_some_and(|id| state.frames.contains_key(id)))
            .then(|| state.download_owner.or(state.cleanup_owner))
            .flatten()
        };
        let owner = if let Some(session) = session {
            self.sessions.get(session).and_then(owner)
        } else {
            self.targets.values().find_map(owner)
        };
        let Some(owner) = owner else { return };
        let Some(bucket) = self.downloads.get_mut(&owner) else {
            return;
        };
        if bucket.records.contains_key(&id) {
            return;
        }
        if bucket.records.len() == 100 {
            bucket.omitted = bucket.omitted.saturating_add(1);
            return;
        }
        let filename = args["suggestedFilename"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(160)
            .collect::<String>();
        let url = args["url"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(384)
            .collect::<String>();
        bucket.records.insert(
            id.clone(),
            json!({"id":id,"filename":filename,"url":url,"state":"inProgress"}),
        );
    }

    fn page_event(page: &Page, session: Option<&str>, method: &str, args: &Value) {
        let mut state = page.state.lock().expect("browser page lock");
        match method {
            "Page.javascriptDialogOpening" => {
                if let Some(session) = session {
                    state.dialog = Some(PendingDialog {
                        id: Uuid::new_v4(),
                        session: session.into(),
                        details: json!({"type":args["type"],"message":args["message"],"default_prompt":args["defaultPrompt"]}),
                    });
                    state.dialog_signal.cancel();
                }
            }
            "Page.javascriptDialogClosed" => {
                if state
                    .dialog
                    .as_ref()
                    .is_some_and(|dialog| Some(dialog.session.as_ref()) == session)
                {
                    state.dialog = None;
                    state.dialog_signal = CancellationToken::new();
                }
            }
            "Page.frameNavigated" => state.frame_navigated(session, &args["frame"]),
            "Page.navigatedWithinDocument" => {
                if let Some(id) = args["frameId"].as_str() {
                    if state.main_frame.as_deref() == Some(id) {
                        if let Some(url) = args["url"].as_str() {
                            url.clone_into(&mut state.url);
                        }
                        state.revision += 1;
                        state.observations += 1;
                    }
                    state.expire_frame_observations(id);
                }
            }
            "DOM.documentUpdated" => {
                if let Some(id) = session.and_then(|session| session_frame(&state, session)) {
                    state.navigate_frame(&id, None);
                }
            }
            "Page.frameAttached" => {
                if let Some(id) = field(args, "frameId") {
                    state.frames.entry(id).or_default().parent = field(args, "parentFrameId");
                    state.visual_revision += 1;
                }
            }
            "Page.frameDetached" => {
                if let Some(id) = field(args, "frameId") {
                    if state.main_frame.as_ref() == Some(&id) {
                        state.revision += 1;
                        state.observations += 1;
                    }
                    clear_frame(&mut state, &id);
                    state.visual_revision += 1;
                }
            }
            "Runtime.executionContextCreated" => {
                let context = &args["context"];
                if context["auxData"]["isDefault"] == true
                    && let Some(frame) = field(&context["auxData"], "frameId")
                {
                    state.frames.entry(frame).or_default().context = field(context, "uniqueId");
                }
            }
            "Runtime.executionContextDestroyed" => {
                if let Some(removed) = args["executionContextUniqueId"].as_str()
                    && let Some(id) = state.frames.iter_mut().find_map(|(id, frame)| {
                        (frame.context.as_deref() == Some(removed)).then(|| {
                            frame.context = None;
                            id.clone()
                        })
                    })
                {
                    state.navigate_frame(&id, None);
                }
            }
            "Runtime.executionContextsCleared" => {
                if let Some(id) = session.and_then(|session| session_frame(&state, session)) {
                    state.navigate_frame(&id, session);
                }
            }
            _ => (),
        }
    }
}

fn session_frame(state: &PageState, session: &str) -> Option<Arc<str>> {
    if state.session.as_deref() == Some(session) {
        state.main_frame.clone()
    } else {
        state
            .frames
            .iter()
            .find_map(|(id, frame)| (frame.session.as_deref() == Some(session)).then(|| id.clone()))
    }
}

fn subtree(state: &PageState, id: &str) -> impl Iterator<Item = Arc<str>> + use<> {
    subtree_sessions(state, id).into_iter().map(|(id, _)| id)
}

fn subtree_sessions(state: &PageState, id: &str) -> Vec<(Arc<str>, Option<Arc<str>>)> {
    let mut children = BTreeMap::<&str, Vec<&Arc<str>>>::new();
    for (id, frame) in &state.frames {
        if let Some(parent) = frame.parent.as_deref() {
            children.entry(parent).or_default().push(id);
        }
    }
    let mut pending = vec![(Arc::<str>::from(id), state.session_for(id).cloned())];
    let mut visited = BTreeSet::new();
    let mut found = Vec::new();
    while let Some((id, session)) = pending.pop() {
        if visited.insert(id.clone()) {
            pending.extend(
                children
                    .get(id.as_ref())
                    .into_iter()
                    .flatten()
                    .map(|child| {
                        (
                            (*child).clone(),
                            state.frames[*child]
                                .session
                                .clone()
                                .or_else(|| session.clone()),
                        )
                    }),
            );
            found.push((id, session));
        }
    }
    found
}

fn clear_frame(state: &mut PageState, id: &str) {
    for id in subtree(state, id) {
        state.frames.remove(&id);
    }
}

/// Process-local observation for the Host; target IDs alone grant no authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BrowserScopeSnapshot {
    pub selected_target_id: Option<String>,
    pub owned_target_ids: BTreeSet<String>,
    pub access: TabAccess,
}

#[derive(Clone, Default)]
pub(super) enum SelectedPage {
    #[default]
    Unselected,
    Selected(Arc<Page>),
    Invalidated,
}

impl SelectedPage {
    pub(super) const fn page(&self) -> Option<&Arc<Page>> {
        match self {
            Self::Selected(page) => Some(page),
            Self::Unselected | Self::Invalidated => None,
        }
    }
}

#[derive(Default)]
pub(super) struct Selection(Mutex<SelectedPage>);

impl Selection {
    pub(super) fn snapshot(&self) -> SelectedPage {
        let snapshot = self.0.lock().expect("selection lock").clone();
        if let SelectedPage::Selected(page) = &snapshot
            && !page.live()
        {
            self.invalidate(page);
            return self.0.lock().expect("selection lock").clone();
        }
        snapshot
    }

    pub(super) fn is(&self, page: &Arc<Page>) -> bool {
        self.0
            .lock()
            .expect("selection lock")
            .page()
            .is_some_and(|current| Arc::ptr_eq(current, page))
    }

    pub(super) fn set(&self, page: Arc<Page>) -> Option<Arc<Page>> {
        let prior = std::mem::replace(
            &mut *self.0.lock().expect("selection lock"),
            SelectedPage::Selected(page),
        );
        if let SelectedPage::Selected(page) = prior {
            Some(page)
        } else {
            None
        }
    }

    pub(super) fn invalidate(&self, page: &Arc<Page>) {
        let mut selection = self.0.lock().expect("selection lock");
        if selection
            .page()
            .is_some_and(|current| Arc::ptr_eq(current, page))
        {
            *selection = SelectedPage::Invalidated;
        }
    }
}

/// A Host lifetime. Dropping a Run's catalog only drops its borrow of this scope.
pub struct BrowserScope {
    pub(super) runtime: Arc<BrowserRuntime>,
    pub(super) access: TabAccess,
    pub(super) id: Uuid,
    claims: Vec<String>,
    claimed: AtomicBool,
    selection: Mutex<Weak<Selection>>,
    delegated: Option<(Arc<Self>, BTreeSet<String>)>,
    pub(super) closed: CancellationToken,
    closing: tokio::sync::Mutex<()>,
    pub(super) activity: Arc<ScopeActivity>,
    pub(super) uploads: Arc<super::uploads::UploadLeases>,
}

pub(super) struct ScopeActivity {
    parent: Option<Arc<Self>>,
    closed: CancellationToken,
    active: Mutex<usize>,
    drained: Notify,
}

impl ScopeActivity {
    fn new(closed: CancellationToken, parent: Option<Arc<Self>>) -> Arc<Self> {
        Arc::new(Self {
            parent,
            closed,
            active: Mutex::default(),
            drained: Notify::new(),
        })
    }
}

impl BrowserScope {
    #[must_use]
    /// # Panics
    /// Panics if the runtime page index is poisoned.
    pub fn new(
        runtime: Arc<BrowserRuntime>,
        access: TabAccess,
        existing_targets: Vec<String>,
    ) -> Arc<Self> {
        let closed = CancellationToken::new();
        let id = Uuid::new_v4();
        runtime
            .pages
            .lock()
            .expect("browser pages lock")
            .downloads
            .entry(id)
            .or_default();
        Arc::new(Self {
            runtime,
            access,
            claimed: AtomicBool::new(existing_targets.is_empty() || access == TabAccess::Global),
            claims: existing_targets,
            delegated: None,
            selection: Mutex::default(),
            id,
            activity: ScopeActivity::new(closed.clone(), None),
            closed,
            closing: tokio::sync::Mutex::new(()),
            uploads: Arc::default(),
        })
    }

    /// The selection is the most recently selected target in a live Run binding.
    /// Borrowed and delegated targets do not appear in the owned set.
    ///
    /// # Panics
    /// Panics if the internal browser state locks are poisoned.
    #[must_use]
    pub fn snapshot(&self) -> BrowserScopeSnapshot {
        let selection = self
            .selection
            .lock()
            .expect("browser scope selection lock")
            .upgrade();
        let selected = selection.and_then(|selection| selection.snapshot().page().cloned());
        let selected_target_id = selected
            .filter(|page| !self.runtime.retired.is_cancelled() && self.visible(page))
            .map(|page| page.id.to_string());
        let owned_target_ids = self
            .runtime
            .pages
            .lock()
            .expect("browser pages lock")
            .targets
            .values()
            .filter_map(|page| {
                let state = page.state.lock().expect("browser page lock");
                (!state.dead && state.cleanup_owner == Some(self.id)).then(|| page.id.to_string())
            })
            .collect();
        BrowserScopeSnapshot {
            selected_target_id,
            owned_target_ids,
            access: self.access,
        }
    }

    pub(super) fn observe_selection(&self, selection: &Arc<Selection>) {
        *self.selection.lock().expect("browser scope selection lock") = Arc::downgrade(selection);
    }

    /// Borrow only the specified parent-visible targets under a new reference
    /// owner. Existing tabs keep their cleanup owner; new tabs belong to this scope.
    #[must_use]
    ///
    /// # Panics
    /// Panics if the runtime page index is poisoned.
    pub fn delegate(self: &Arc<Self>, targets: BTreeSet<String>) -> Arc<Self> {
        let closed = self.closed.child_token();
        let id = Uuid::new_v4();
        self.runtime
            .pages
            .lock()
            .expect("browser pages lock")
            .downloads
            .entry(id)
            .or_default();
        Arc::new(Self {
            runtime: self.runtime.clone(),
            access: TabAccess::Owned,
            id,
            claims: Vec::new(),
            claimed: AtomicBool::new(true),
            delegated: Some((self.clone(), targets)),
            selection: Mutex::default(),
            activity: ScopeActivity::new(closed.clone(), Some(self.activity.clone())),
            closed,
            closing: tokio::sync::Mutex::new(()),
            uploads: Arc::default(),
        })
    }
}

impl ScopeActivity {
    pub(super) fn local<T>(
        &self,
        work: impl FnOnce() -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        let mut work = Some(work);
        self.local_with_ancestors(&mut || work.take().expect("one local admission")())
    }

    fn local_with_ancestors<T>(
        &self,
        work: &mut dyn FnMut() -> Result<T, BrowserError>,
    ) -> Result<T, BrowserError> {
        let mut own = || {
            let _active = self.active.lock().expect("browser scope activity");
            if self.closed.is_cancelled() {
                Err(BrowserError::refused("browser_scope_closed"))
            } else {
                work()
            }
        };
        if let Some(parent) = &self.parent {
            parent.local_with_ancestors(&mut own)
        } else {
            own()
        }
    }

    pub(super) fn admit_send(
        &self,
        cleanup: CleanupMode,
        commit: &mut super::transport::Commit<'_>,
    ) -> Result<(), BrowserError> {
        let mut own = || {
            let mut active = self.active.lock().expect("browser scope activity");
            if cleanup == CleanupMode::None && self.closed.is_cancelled() {
                return Err(BrowserError::refused("browser_scope_closed"));
            }
            let result = commit();
            if !matches!(result, Err(error) if error.dispatch == Dispatch::NotDispatched) {
                *active += 1;
            }
            result
        };
        if cleanup == CleanupMode::None
            && let Some(parent) = &self.parent
        {
            parent.admit_send(cleanup, &mut own)
        } else {
            own()
        }
    }

    pub(super) fn finish_send(&self, cleanup: CleanupMode) {
        {
            let mut active = self.active.lock().expect("browser scope activity");
            *active -= 1;
            if *active == 0 {
                self.drained.notify_one();
            }
        }
        if cleanup == CleanupMode::None
            && let Some(parent) = &self.parent
        {
            parent.finish_send(cleanup);
        }
    }
}

impl BrowserScope {
    pub(super) fn visible(&self, page: &Page) -> bool {
        let state = page.state.lock().expect("browser page lock");
        !state.dead && self.visible_owner(&page.id, state.cleanup_owner)
    }

    fn visible_owner(&self, target: &str, owner: Option<Uuid>) -> bool {
        !self.closed.is_cancelled()
            && (self.access == TabAccess::Global
                || owner == Some(self.id)
                || self.delegated.as_ref().is_some_and(|(parent, targets)| {
                    targets.contains(target) && parent.visible_owner(target, owner)
                }))
    }

    async fn discover(&self, call: &DispatchScope) -> Result<(), BrowserError> {
        super::tools::bounded(
            call,
            self.runtime.discovery.get_or_try_init(|| async {
                call.command(
                    "Target.setDiscoverTargets",
                    json!({"discover":true,"filter":[{"type":"page"}]}),
                    CommandTarget::default(),
                )
                .await?;
                Ok(())
            }),
        )
        .await?
        .copied()
    }

    async fn list_targets(
        &self,
        call: &DispatchScope,
        cleanup: CleanupMode,
    ) -> Result<(), BrowserError> {
        let owner = Arc::downgrade(&self.runtime);
        call.command(
            "Target.getTargets",
            json!({}),
            CommandTarget {
                cleanup,
                late: Some(Box::new(move |result| {
                    if let Ok(result) = result
                        && let Some(runtime) = owner.upgrade()
                    {
                        let over_limit = {
                            let mut pages = runtime.pages.lock().expect("browser pages lock");
                            for target in result["targetInfos"].as_array().into_iter().flatten() {
                                pages.ingest_target(target);
                                if pages.over_limit(None) {
                                    break;
                                }
                            }
                            pages.over_limit(None)
                        };
                        if over_limit {
                            runtime.retire();
                        }
                    }
                })),
                ..CommandTarget::default()
            },
        )
        .await?;
        Ok(())
    }

    pub(super) async fn refresh(
        self: &Arc<Self>,
        call: &DispatchScope,
    ) -> Result<Vec<Arc<Page>>, BrowserError> {
        self.discover(call).await?;
        self.list_targets(call, CleanupMode::None).await?;
        if self.runtime.retired.is_cancelled() {
            return Err(BrowserError::refused("browser_disconnected"));
        }
        let pages = self.runtime.pages.lock().expect("browser pages lock");
        if self.closed.is_cancelled() {
            return Err(BrowserError::refused("browser_scope_closed"));
        }
        if !self.claimed.load(Ordering::Acquire) {
            for id in &self.claims {
                let page = pages
                    .targets
                    .get(id.as_str())
                    .ok_or_else(|| BrowserError::refused("tab_unavailable"))?;
                let state = page.state.lock().expect("browser page lock");
                if state.cleanup_owner.is_some_and(|owner| owner != self.id) {
                    return Err(BrowserError::refused("browser_tab_owned"));
                }
            }
            for id in &self.claims {
                pages.targets[id.as_str()]
                    .state
                    .lock()
                    .expect("browser page lock")
                    .cleanup_owner = Some(self.id);
            }
            self.claimed.store(true, Ordering::Release);
        }
        Ok(pages
            .targets
            .values()
            .filter(|page| self.visible(page))
            .cloned()
            .collect())
    }

    pub(super) async fn create(
        self: &Arc<Self>,
        call: &DispatchScope,
        url: &str,
    ) -> Result<Arc<Page>, BrowserError> {
        if self.claimed.load(Ordering::Acquire) {
            self.discover(call)
                .await
                .map_err(super::tools::tab_preflight)?;
        } else {
            self.refresh(call)
                .await
                .map_err(super::tools::tab_preflight)?;
        }
        let owner = self.id;
        let pages = Arc::downgrade(&self.runtime.pages);
        let result = call
            .command(
                "Target.createTarget",
                json!({"url":url}),
                CommandTarget {
                    mutation: true,
                    late: Some(Box::new(move |result| {
                        if let Ok(result) = result
                            && let Some(id) = field(result, "targetId")
                            && let Some(pages) = pages.upgrade()
                        {
                            pages
                                .lock()
                                .expect("browser pages lock")
                                .record_creation(id, owner);
                        }
                    })),
                    ..CommandTarget::default()
                },
            )
            .await?;
        let id = result["targetId"]
            .as_str()
            .ok_or_else(|| BrowserError::dispatched("browser_cdp_invalid_message"))?;
        self.runtime
            .pages
            .lock()
            .expect("browser pages lock")
            .targets
            .get(id)
            .cloned()
            .ok_or_else(|| BrowserError::dispatched("tab_unavailable"))
    }

    pub(super) async fn close_page(
        &self,
        call: &DispatchScope,
        page: &Arc<Page>,
        document: Option<&DocumentTarget>,
    ) -> Result<(), BrowserError> {
        Self::request_close(call, page, document, false).await?;
        Self::await_destruction(call, page, false).await
    }

    async fn request_close(
        call: &DispatchScope,
        page: &Arc<Page>,
        document: Option<&DocumentTarget>,
        cleanup: bool,
    ) -> Result<(), BrowserError> {
        let requested = page
            .state
            .lock()
            .expect("browser page lock")
            .close_requested;
        if !requested {
            let target = page.clone();
            let result = call
                .command(
                    "Target.closeTarget",
                    json!({"targetId":page.id}),
                    CommandTarget {
                        page: Some(page.clone()),
                        document: document.cloned(),
                        mutation: true,
                        close_page: true,
                        cleanup: if cleanup {
                            CleanupMode::Scope
                        } else {
                            CleanupMode::None
                        },
                        late: Some(Box::new(move |result| {
                            // A correlated refusal permits a fresh authorized
                            // close. A successful or uncertain send never does.
                            if matches!(result, Ok(body) if body["success"] == false)
                                || matches!(result, Err(error) if error.dispatch == Dispatch::NotDispatched)
                            {
                                target.state.lock().expect("browser page lock").close_requested = false;
                            }
                        })),
                        ..CommandTarget::default()
                    },
                )
                .await?;
            if result["success"] != true {
                return Err(BrowserError::dispatched("browser_tab_close_failed"));
            }
        } else if !cleanup {
            return Err(BrowserError::refused("browser_tab_close_pending"));
        }
        Ok(())
    }

    async fn await_destruction(
        call: &DispatchScope,
        page: &Page,
        cleanup: bool,
    ) -> Result<(), BrowserError> {
        let incomplete = || {
            if cleanup {
                BrowserError::unknown("browser_scope_close_incomplete")
            } else {
                BrowserError::dispatched("browser_tab_close_incomplete")
            }
        };
        tokio::select! {
            biased;
            () = page.destroyed.cancelled() => Ok(()),
            () = call.runtime.retired.cancelled() => Err(incomplete()),
            () = call.cancel.cancelled() => Err(incomplete()),
            () = tokio::time::sleep_until(call.deadline) => Err(incomplete()),
        }
    }

    pub(super) fn downloads(&self) -> Value {
        let pages = self.runtime.pages.lock().expect("browser pages lock");
        match pages.downloads.get(&self.id) {
            Some(bucket) => {
                json!({"downloads":bucket.records.values().collect::<Vec<_>>(),"omitted":bucket.omitted})
            }
            None => json!({"downloads":[],"omitted":0}),
        }
    }

    /// Host-confirmed consumption, release, or revocation of the staged lease.
    ///
    /// # Errors
    /// The Host could not confirm release. The lease remains tracked.
    pub async fn release_upload(&self, lease_id: &str) -> Result<(), BrowserError> {
        self.uploads.release_by_host_id(lease_id).await
    }

    /// Fence this scope, reconcile late creations, and close its owned targets.
    /// A failed close preserves remaining targets for a later authorized retry.
    ///
    /// # Errors
    /// Returns incomplete cleanup or a scoped refusal; the owner can retry.
    ///
    /// # Panics
    /// A previous panic poisoned the internal browser state lock.
    pub async fn close(self: &Arc<Self>) -> Result<(), BrowserError> {
        {
            let _activity = self.activity.active.lock().expect("browser scope activity");
            let _pages = self.runtime.pages.lock().expect("browser pages lock");
            self.closed.cancel();
        }
        let _closing = self.closing.lock().await;
        let deadline = Instant::now() + COMMAND_TIMEOUT;
        let cancel = CancellationToken::new();
        let call = self.runtime.dispatch_scope(self.clone(), deadline, cancel);
        let result = tokio::time::timeout_at(deadline, async {
            while *self.activity.active.lock().expect("browser scope activity") > 0 {
                self.activity.drained.notified().await;
            }
            let mut scanned = false;
            loop {
                let (owned, had_destroyed) = {
                    let pages = self.runtime.pages.lock().expect("browser pages lock");
                    let owned = pages
                        .targets
                        .values()
                        .filter(|page| {
                            page.state.lock().expect("browser page lock").cleanup_owner
                                == Some(self.id)
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    (
                        owned,
                        pages
                            .destroyed
                            .values()
                            .any(|owner| *owner == Some(self.id)),
                    )
                };
                if owned.is_empty() {
                    if scanned || !had_destroyed {
                        return Ok(());
                    }
                    // A post-destruction snapshot also catches popups that have
                    // not arrived through discovery yet.
                    self.list_targets(&call, CleanupMode::Scope)
                        .await
                        .map_err(|_| BrowserError::unknown("browser_scope_close_incomplete"))?;
                    scanned = true;
                    continue;
                }
                scanned = false;
                let mut result = Ok(());
                for page in &owned {
                    let _lane = page.lane.lock().await;
                    if page.live()
                        && let Err(error) = Self::request_close(&call, page, None, true).await
                    {
                        result = Err(error);
                    }
                }
                result?;
                for page in owned {
                    Self::await_destruction(&call, &page, true).await?;
                }
            }
        })
        .await
        .unwrap_or_else(|_| Err(BrowserError::unknown("browser_scope_close_incomplete")))
        .map_err(|error| {
            if error.reason == "browser_deadline" || error.dispatch == Dispatch::Unknown {
                BrowserError::unknown("browser_scope_close_incomplete")
            } else {
                error
            }
        });
        if result.is_ok() {
            self.uploads.release_all().await?;
            self.runtime
                .pages
                .lock()
                .expect("browser pages lock")
                .downloads
                .remove(&self.id);
        }
        result
    }
}

impl Drop for BrowserScope {
    fn drop(&mut self) {
        self.runtime
            .pages
            .lock()
            .expect("browser pages lock")
            .downloads
            .remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::browser::WebSocketBrowserSource;

    #[test]
    fn destruction_tombstones_keep_only_recent_targets() {
        let mut pages = Pages::default();
        for target in 0..=4096 {
            let id = target.to_string();
            pages.event(None, "Target.targetDestroyed", &json!({"targetId": id}));
        }
        assert_eq!(pages.destroyed.len(), 4096);
        assert!(!pages.destroyed.contains_key("0"));
        assert!(pages.destroyed.contains_key("1"));
        pages.event(
            None,
            "Target.targetCreated",
            &json!({"targetInfo":{"targetId":"4096","type":"page"}}),
        );
        assert!(!pages.targets.contains_key("4096"));
        pages.event(
            None,
            "Target.targetCreated",
            &json!({"targetInfo":{"targetId":"fresh","type":"page"}}),
        );
        assert!(pages.targets.contains_key("fresh"));
    }

    #[test]
    fn dropping_scope_reclaims_only_its_download_bucket() {
        let runtime = BrowserRuntime::new(Arc::new(WebSocketBrowserSource::new("ws://unused")));
        let first = BrowserScope::new(runtime.clone(), TabAccess::Owned, vec![]);
        let second = BrowserScope::new(runtime.clone(), TabAccess::Owned, vec![]);
        let id = first.id;
        assert!(runtime.pages.lock().unwrap().downloads.contains_key(&id));
        drop(first);
        let pages = runtime.pages.lock().unwrap();
        assert!(!pages.downloads.contains_key(&id));
        assert!(pages.downloads.contains_key(&second.id));
    }
}
