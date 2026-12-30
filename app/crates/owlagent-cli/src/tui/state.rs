use super::{
    composer::Composer,
    picker::{COMMANDS, Entry, Kind, Picker, title},
    transcript::{Delta, Transcript},
};
use anyhow::Result;
use crossterm::event::{KeyCode as Key, KeyEvent, KeyModifiers as Mod};
use owlagent_protocol::{
    AcpOptionValue, AgentRuntime, Decision, DisplayWindow, Frame, InteractionAction,
    InteractionResponse, McpPreview, McpServer, McpTrust, Position, Run, Selectors, SideEvent,
    Thread,
};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Default)]
pub struct Index {
    pub threads: Vec<Thread>,
    pub runs: HashMap<String, Run>,
    pub selectors: Selectors,
    pub unread_inbox: u64,
}
#[derive(Default)]
pub struct View {
    pub composer: Composer,
    pub log: Transcript,
    pub approvals: Vec<Value>,
    pub interactions: Vec<Value>,
    pub interaction_response: Composer,
    pub details: bool,
    pub pending: Option<String>,
    pub run: Option<Run>,
    last_closed: Option<String>,
    context_revision: u64,
    pub result: Option<String>,
}
impl View {
    pub fn running(&self) -> bool {
        self.run.as_ref().is_some_and(|r| r.status == "running")
    }
    pub fn waiting(&self) -> bool {
        self.run
            .as_ref()
            .is_some_and(|r| r.status == "waiting_approval")
    }
    pub fn question(&self) -> Option<&Value> {
        match self.approvals.as_slice() {
            [request] => request
                .pointer("/kind/external_result/arguments")
                .filter(|input| input["question"].is_string()),
            _ => None,
        }
    }
    fn status(&mut self, run: Option<Run>, approvals: Vec<Value>, interactions: Vec<Value>) {
        let previous_question = self
            .question()
            .map(|_| &self.approvals[0]["request_id"])
            .cloned();
        self.run = run;
        self.approvals = approvals;
        if previous_question.as_ref() != self.question().map(|_| &self.approvals[0]["request_id"])
            || self.interactions.first().map(|i| &i["interaction_id"])
                != interactions.first().map(|i| &i["interaction_id"])
        {
            self.interaction_response.take();
        }
        self.interactions = interactions;
        self.details = false;
        self.result = None;
    }
}

#[derive(Default)]
pub struct AppState {
    pub index: Index,
    pub project: Option<String>,
    pub current: Option<Thread>,
    pub view: View,
    cache: HashMap<String, View>,
    pub generation: u64,
    pub picker: Option<Picker>,
    pub mcp_review: Option<McpReview>,
    pub side: Option<SidePane>,
    next_side: u64,
    mcp_servers: Vec<McpServer>,
    pub sidebar: Sidebar,
    pub remote: bool,
    pub reconnecting: bool,
    pub toast: Option<String>,
    pub tick: usize,
    pub quit_armed: bool,
    pub viewport: Viewport,
}
pub struct McpReview {
    project: String,
    server: McpServer,
    pub text: String,
    pub scroll: u16,
}

pub struct SidePane {
    pub request: u64,
    pub question: String,
    pub answer: String,
    pub status: Option<String>,
}

#[derive(Default)]
pub struct Sidebar {
    pub hidden: bool,
    pub offset: Option<usize>,
    pub collapsed: std::collections::HashSet<String>,
}
#[derive(Default)]
pub struct Viewport {
    pub width: u16,
    pub top: usize,
    pub bottom: usize,
    pub height: usize,
    pub sidebar_width: u16,
    pub sidebar_top: usize,
    pub sidebar_bottom: usize,
    pub hits: Vec<(ratatui::layout::Rect, Hit)>,
}
#[derive(Clone)]
pub enum Hit {
    Thread(String),
    Project(String),
    Fold(String),
    Code(std::sync::Arc<str>),
    Pick(usize),
    Follow,
    Approval(char),
}
pub enum Action {
    Key(KeyEvent),
    Paste(String),
    Click(Hit),
    Scroll(i32),
    SidebarScroll(i32),
    Tick,
    Expire,
    Index(Index),
    Frame(Frame),
    Loaded(u64, DisplayWindow, bool),
    Created(u64, Thread),
    NewFailed(u64, String),
    LoadFailed(u64, String),
    Entries(u64, Kind, Vec<Entry>),
    McpRows(u64, Option<String>, Vec<McpServer>),
    Sent(String, Option<Run>),
    Updated(Thread, bool),
    Context(u64, u64, Option<u64>),
    Rejected(String, String, String),
    Toast(String),
    Side(u64, SideEvent),
}
pub enum Effect {
    Quit,
    Refresh,
    Focus(Option<String>),
    Load(String, Option<u64>),
    Context(String, u64),
    Files(String),
    Accounts,
    Models(Vec<String>, Vec<Entry>),
    AcpModels(String),
    McpList(Option<String>),
    McpSelect(Option<String>, McpServer),
    Webui,
    Copy(String, &'static str),
    New(Option<String>),
    NewConfigured(Option<String>, Kind, String),
    Fork(Thread),
    Clear(Thread),
    Configure(Thread, Kind, String),
    Send(String, Option<Run>, String),
    Cancel(Run),
    Decide(Run, Decision),
    Respond(String, String, InteractionResponse),
    Side(String, u64, String),
    CancelSide(String),
    Retry(String, String),
}
impl AppState {
    pub fn model(&self) -> &str {
        if let Some(thread) = self
            .current
            .as_ref()
            .filter(|t| t.config.agent_runtime == AgentRuntime::Acp)
        {
            return match thread.config.acp_options.get("model") {
                Some(AcpOptionValue::Select(model)) => model,
                _ => &thread.config.agent_id,
            };
        }
        let id = self
            .current
            .as_ref()
            .and_then(|t| {
                t.config.default_model_id.as_deref().or_else(|| {
                    self.index
                        .selectors
                        .agents
                        .iter()
                        .find(|agent| agent.id == t.config.agent_id)
                        .and_then(|agent| agent.default_model.as_deref())
                })
            })
            .or(self.index.selectors.default_model_id.as_deref())
            .unwrap_or("default");
        self.index
            .selectors
            .model_presets
            .iter()
            .find(|preset| preset.id == id)
            .map_or(id, |preset| &preset.name)
    }
    pub fn env(&self) -> &str {
        self.current
            .as_ref()
            .map(|t| t.config.environment_profile_id.as_str())
            .or(self
                .index
                .selectors
                .default_environment_profile_id
                .as_deref())
            .unwrap_or("default")
    }
    pub fn id(&self) -> Option<&str> {
        self.current.as_ref().map(|t| t.thread_id.as_str())
    }
    pub fn label(&self) -> &str {
        self.project.as_deref().unwrap_or("Personal")
    }
    pub fn badge(&self, id: &str) -> &'static str {
        match self.index.runs.get(id).map(|r| r.status.as_str()) {
            Some("waiting_approval") => "!",
            Some(_) => "●",
            None => "·",
        }
    }
    #[expect(
        clippy::too_many_lines,
        reason = "route each terminal action through one reducer"
    )]
    pub fn reduce(&mut self, action: Action) -> Result<Vec<Effect>> {
        let mut effects = Vec::new();
        match action {
            Action::Key(key) => self.key(key, &mut effects),
            Action::Click(hit) => self.click(hit, &mut effects),
            Action::Paste(_) if self.mcp_review.is_some() => (),
            Action::Paste(text) => {
                if let Some(p) = self.picker.as_mut().filter(|p| !p.inline) {
                    p.search(format!("{}{}", p.query, text.trim()));
                } else if self.view.question().is_some() {
                    self.view.interaction_response.paste(&text);
                } else if self.view.approvals.is_empty() && !self.view.interactions.is_empty() {
                    if self.view.interactions[0]["prompt"]["kind"] == "form" {
                        self.view.interaction_response.paste(&text);
                    }
                } else {
                    self.picker = None;
                    self.view.composer.paste(&text);
                }
            }
            Action::Scroll(delta) => {
                if let Some(review) = &mut self.mcp_review {
                    review.scroll = review.scroll.saturating_add_signed(
                        i16::try_from(delta).unwrap_or(if delta > 0 { i16::MAX } else { i16::MIN }),
                    );
                } else {
                    self.scroll(delta, &mut effects);
                }
            }
            Action::SidebarScroll(delta) => {
                self.sidebar.offset = Some(
                    self.viewport
                        .sidebar_top
                        .saturating_add_signed(delta as isize)
                        .min(self.viewport.sidebar_bottom),
                );
            }
            Action::Tick => self.tick = self.tick.wrapping_add(1),
            Action::Expire => {
                self.toast = None;
                self.quit_armed = false;
            }
            Action::Toast(text) => self.toast = Some(text),
            Action::Side(request, event) => {
                if let Some(pane) = self.side.as_mut().filter(|pane| pane.request == request) {
                    match event {
                        SideEvent::Text { delta } => {
                            let room = 128_000usize.saturating_sub(pane.answer.len());
                            pane.answer.push_str(
                                &delta[..delta.floor_char_boundary(room.min(delta.len()))],
                            );
                        }
                        SideEvent::Done => pane.status = Some(String::new()),
                        SideEvent::Cancelled => pane.status = Some("Cancelled".into()),
                        SideEvent::Failed { message } => pane.status = Some(message),
                    }
                }
            }
            Action::Frame(frame) => self.frame(frame, &mut effects)?,
            Action::Index(index) => self.update_index(index, &mut effects),
            Action::LoadFailed(g, message) if g == self.generation => {
                self.view.log.loading = None;
                self.toast = Some(message);
            }
            Action::NewFailed(g, message) if g == self.generation => {
                if let Some(text) = self.view.pending.take()
                    && self.view.composer.text().is_empty()
                {
                    self.view.composer.insert(&text);
                }
                self.toast = Some(message);
            }
            Action::Loaded(generation, window, older) if self.generation == generation => {
                let context = self.view.log.context;
                if self.view.log.install(window, older).is_err() {
                    self.resync(&mut effects);
                } else if self.view.context_revision != 0 {
                    self.view.log.context = context;
                }
            }
            Action::Context(g, rev, context)
                if g == self.generation && rev == self.view.context_revision =>
            {
                self.view.log.context = context;
            }
            Action::Created(generation, t) if generation == self.generation => {
                self.created(t, &mut effects);
            }
            Action::McpRows(generation, project, rows)
                if generation == self.generation && project == self.project =>
            {
                if let Some(p) = self.picker.as_mut().filter(|p| p.kind == Kind::Mcp) {
                    p.replace(
                        rows.iter()
                            .enumerate()
                            .map(|(i, s)| Entry {
                                id: i.to_string(),
                                label: s.name.as_ref().map_or_else(
                                    || s.id.clone(),
                                    |name| format!("{} · {name}", s.id),
                                ),
                                detail: match s.trust {
                                    McpTrust::Untrusted | McpTrust::UntrustedChanged => {
                                        let target = match &s.preview {
                                            Some(owlagent_protocol::McpPreview::Stdio {
                                                command,
                                                args,
                                                ..
                                            }) => format!("{command} {}", args.join(" ")),
                                            Some(owlagent_protocol::McpPreview::Http {
                                                url,
                                                ..
                                            }) => url.clone(),
                                            None => "Unknown target".into(),
                                        };
                                        format!("Trust · {target}")
                                    }
                                    McpTrust::Shadowed => "Shadowed by global server".into(),
                                    McpTrust::Trusted | McpTrust::Global => format!(
                                        "Probe · {}",
                                        s.protocol_version.as_deref().unwrap_or("not probed")
                                    ),
                                },
                            })
                            .collect(),
                    );
                    self.mcp_servers = rows;
                }
            }
            Action::Entries(generation, kind, entries) if generation == self.generation => {
                if let Some(p) = self.picker.as_mut().filter(|p| p.kind == kind) {
                    p.replace(entries);
                }
            }
            Action::Sent(id, run) => {
                let view = self.view_for(&id);
                view.pending = None;
                // A fast model can finish before the admission HTTP response arrives.
                if let Some(run) = run
                    && view.run.is_none()
                    && view.last_closed.as_ref() != Some(&run.run_id)
                {
                    view.run = Some(run);
                }
                effects.push(Effect::Refresh);
            }
            Action::Updated(thread, cleared) => {
                self.updated(thread, cleared);
                effects.push(Effect::Refresh);
            }
            Action::Rejected(id, text, message) => {
                let view = self.view_for(&id);
                view.pending = None;
                if view.composer.text().is_empty() {
                    view.composer.insert(&text);
                }
                self.toast = Some(message);
                effects.push(Effect::Refresh);
            }
            _ => (),
        }
        Ok(effects)
    }
    fn created(&mut self, thread: Thread, effects: &mut Vec<Effect>) {
        let draft = self.current.is_none().then(|| {
            (
                std::mem::take(&mut self.view.composer),
                self.view.pending.take(),
            )
        });
        self.switch(Some(thread), effects);
        // Discard any index fetch started before creation.
        effects.push(Effect::Refresh);
        if let Some((composer, pending)) = draft {
            self.view.composer = composer;
            if let Some(text) = pending {
                self.view.pending = Some(text.clone());
                effects.push(Effect::Send(self.id().unwrap().into(), None, text));
            }
        }
    }
    fn updated(&mut self, thread: Thread, cleared: bool) {
        if cleared {
            let view = self.view_for(&thread.thread_id);
            view.log.context = None;
            view.context_revision += 1;
        }
        if self.id() == Some(&thread.thread_id) {
            self.update_thread(thread);
            self.toast = Some(
                if cleared {
                    "Context cleared"
                } else {
                    "Updated"
                }
                .into(),
            );
        }
    }
    fn update_thread(&mut self, thread: Thread) {
        if self.current.as_ref().is_none_or(|t| {
            thread.config_version >= t.config_version
                && thread.metadata_version >= t.metadata_version
                && thread.writer_epoch >= t.writer_epoch
        }) {
            self.current = Some(thread);
        }
    }
    fn update_index(&mut self, index: Index, effects: &mut Vec<Effect>) {
        self.index = index;
        if let Some(id) = self.id().map(str::to_owned) {
            if let Some(t) = self.index.threads.iter().find(|t| t.thread_id == id) {
                self.update_thread(t.clone());
                // The summary query can predate focus.approval_state.
                if let Some(run) = &self.view.run {
                    self.index.runs.insert(id, run.clone());
                } else {
                    self.index.runs.remove(&id);
                }
            } else {
                self.switch(None, effects);
                self.cache.remove(&id);
            }
        }
    }
    fn resync(&mut self, out: &mut Vec<Effect>) {
        self.generation += 1;
        self.view.log.loading = None;
        self.view.log.scroll = None;
        self.view.status(None, vec![], vec![]);
        out.push(Effect::Focus(self.id().map(str::to_owned)));
    }
    fn view_for(&mut self, id: &str) -> &mut View {
        if self.id().unwrap_or_default() == id {
            &mut self.view
        } else {
            self.cache.entry(id.into()).or_default()
        }
    }
    fn frame(&mut self, frame: Frame, out: &mut Vec<Effect>) -> Result<()> {
        match frame {
            Frame::SummaryOpen { .. } => {
                out.push(Effect::Refresh);
                // A resumed suffix does not include a closed Run slot.
                if let Some(id) = self.id() {
                    out.push(Effect::Focus(Some(id.into())));
                }
            }
            Frame::Invalidation { .. } => out.push(Effect::Refresh),
            Frame::Snapshot {
                thread,
                active_run,
                pending_approvals,
                pending_interactions,
                ..
            } => {
                if Some(thread.thread_id.as_str()) != self.id() {
                    return Ok(());
                }
                self.view
                    .status(active_run, pending_approvals, pending_interactions);
                self.generation += 1;
                self.view.context_revision = 0;
                self.view.log.loading = Some(vec![]);
                out.push(Effect::Load(thread.thread_id.clone(), None));
                self.update_thread(*thread);
            }
            Frame::Event {
                run_id,
                position: Position::Durable(position),
                patch,
                ..
            } => {
                if self
                    .view
                    .log
                    .apply(Delta {
                        id: run_id,
                        position,
                        patch: patch.map(serde_json::from_value).transpose()?,
                    })
                    .is_err()
                {
                    self.resync(out);
                }
            }
            Frame::ApprovalState {
                run_id,
                status,
                latest_cut_id,
                approval_revision,
                pending_approvals,
                pending_interactions,
                ..
            } => {
                let Some(id) = self.id().map(str::to_owned) else {
                    return Ok(());
                };
                if status != "running" {
                    self.view.context_revision += 1;
                    out.push(Effect::Context(id.clone(), self.view.context_revision));
                }
                if matches!(status.as_str(), "running" | "waiting_approval") {
                    let run = Run {
                        thread_id: id.clone(),
                        run_id,
                        status,
                        latest_cut_id,
                        approval_revision,
                        goal: None,
                    };
                    self.index.runs.insert(id, run.clone());
                    self.view
                        .status(Some(run), pending_approvals, pending_interactions);
                } else {
                    self.index.runs.remove(&id);
                    self.view.last_closed = Some(run_id);
                    self.view.status(None, vec![], pending_interactions);
                    if status != "completed" {
                        self.view.result = Some(status);
                    }
                }
            }
            Frame::Reset { reason, .. } => {
                self.view.status(None, vec![], vec![]);
                self.generation += 1;
                self.view.log.loading = None;
                if reason != "cursor_unavailable" {
                    self.toast = Some(reason);
                }
                out.push(Effect::Refresh);
            }
            _ => (),
        }
        Ok(())
    }
    pub fn switch(&mut self, target: Option<Thread>, out: &mut Vec<Effect>) {
        self.dismiss_side(out);
        if let Some(old) = self.current.take() {
            self.cache
                .insert(old.thread_id, std::mem::take(&mut self.view));
        }
        self.view = View::default();
        if let Some(t) = &target {
            self.project.clone_from(&t.project_id);
            self.sidebar
                .collapsed
                .remove(t.project_id.as_deref().unwrap_or_default());
            self.view = self.cache.remove(&t.thread_id).unwrap_or_default();
            self.view
                .status(self.index.runs.get(&t.thread_id).cloned(), vec![], vec![]);
        }
        self.sidebar.offset = None;
        self.current = target;
        self.generation += 1;
        self.picker = None;
        out.push(Effect::Focus(self.id().map(str::to_owned)));
    }
    fn select_project(&mut self, id: String, out: &mut Vec<Effect>) {
        self.project = (!id.is_empty()).then_some(id);
        let thread = self
            .index
            .threads
            .iter()
            .find(|t| t.project_id == self.project)
            .cloned();
        self.switch(thread, out);
    }
    fn click(&mut self, hit: Hit, out: &mut Vec<Effect>) {
        match hit {
            Hit::Thread(id) => {
                if let Some(t) = self.index.threads.iter().find(|t| t.thread_id == id) {
                    self.switch(Some(t.clone()), out);
                }
            }
            Hit::Project(id) => {
                if !self.sidebar.collapsed.remove(&id) {
                    self.sidebar.collapsed.insert(id);
                }
            }
            Hit::Pick(i) => self.choose(i, out),
            Hit::Fold(id) => self.view.log.toggle(id),
            Hit::Code(code) => {
                out.push(Effect::Copy(code.to_string(), "Copied code"));
            }
            Hit::Follow => self.view.log.scroll = None,
            Hit::Approval('x') => {
                if let Some(run) = &self.view.run {
                    out.push(Effect::Cancel(run.clone()));
                }
            }
            Hit::Approval(c) => self.approval(c, out),
        }
    }
    fn scroll(&mut self, delta: i32, out: &mut Vec<Effect>) {
        if let Some(p) = &mut self.picker {
            p.step(delta > 0);
            return;
        }
        let next = self
            .viewport
            .top
            .saturating_add_signed(delta as isize)
            .min(self.viewport.bottom);
        if self.view.log.scroll.is_none() {
            self.view.log.unread = false;
        }
        self.view.log.scroll = (next < self.viewport.bottom).then_some(next);
        if delta < 0
            && next == 0
            && let Some(before) = self.view.log.before.take()
            && let Some(id) = self.id()
        {
            out.push(Effect::Load(id.into(), Some(before)));
        }
    }
    fn approval(&mut self, c: char, out: &mut Vec<Effect>) {
        let Some(run) = self
            .view
            .run
            .as_ref()
            .filter(|r| r.status == "waiting_approval")
        else {
            return;
        };
        if c == 'd' {
            self.view.details = !self.view.details;
            return;
        }
        if !self.view.approvals.is_empty() && self.view.question().is_none() {
            out.push(Effect::Decide(
                run.clone(),
                if c == 'y' {
                    Decision::Approve
                } else {
                    Decision::Deny
                },
            ));
        }
    }
    fn dismiss_side(&mut self, out: &mut Vec<Effect>) {
        if self.side.take().is_some_and(|pane| pane.status.is_none())
            && let Some(id) = self.id()
        {
            out.push(Effect::CancelSide(id.to_owned()));
        }
    }

    fn side_key(&mut self, key: KeyEvent, out: &mut Vec<Effect>) -> bool {
        let ctrl = key.modifiers.contains(Mod::CONTROL);
        if self.picker.is_none()
            && let Some(pane) = &self.side
        {
            if key.code == Key::Esc {
                self.dismiss_side(out);
                return true;
            }
            if ctrl && key.code == Key::Char('y') {
                if !pane.answer.is_empty() {
                    out.push(Effect::Copy(pane.answer.clone(), "Copied side reply"));
                }
                return true;
            }
        }
        if key.code == Key::Enter
            && key.modifiers.is_empty()
            && self.picker.as_ref().is_none_or(|p| p.inline)
            && let Some((command, question)) = self
                .view
                .composer
                .text()
                .trim()
                .split_once(char::is_whitespace)
            && command == "/btw"
            && !question.trim().is_empty()
        {
            let Some(id) = self.id().map(str::to_owned) else {
                self.toast = Some("Open a Thread before asking a side question".into());
                return true;
            };
            let question = question.trim().to_owned();
            self.view.composer.take();
            self.picker = None;
            self.dismiss_side(out);
            self.next_side += 1;
            self.side = Some(SidePane {
                request: self.next_side,
                question: question.clone(),
                answer: String::new(),
                status: None,
            });
            out.push(Effect::Side(id, self.next_side, question));
            return true;
        }
        false
    }

    fn mcp_review_key(&mut self, key: KeyEvent, out: &mut Vec<Effect>) -> bool {
        if let Some(review) = &mut self.mcp_review {
            match (key.code, key.modifiers) {
                (Key::Esc, _) | (Key::Char('c'), Mod::CONTROL) => self.mcp_review = None,
                (Key::Char('y'), Mod::NONE) => {
                    let review = self.mcp_review.take().unwrap();
                    out.push(Effect::McpSelect(Some(review.project), review.server));
                }
                (Key::Down, _) => review.scroll = review.scroll.saturating_add(1),
                (Key::Up, _) => review.scroll = review.scroll.saturating_sub(1),
                (Key::PageDown, _) => review.scroll = review.scroll.saturating_add(8),
                (Key::PageUp, _) => review.scroll = review.scroll.saturating_sub(8),
                (Key::Home, _) => review.scroll = 0,
                _ => (),
            }
            return true;
        }
        false
    }

    fn key(&mut self, key: KeyEvent, out: &mut Vec<Effect>) {
        if self.mcp_review_key(key, out) || self.side_key(key, out) {
            return;
        }
        let ctrl = key.modifiers.contains(Mod::CONTROL);
        if self.picker.as_ref().is_some_and(|p| !p.inline) {
            if ctrl && key.code == Key::Char('c') {
                self.picker = None;
            } else {
                self.picker_key(key, out);
            }
            return;
        }
        if ctrl && key.code == Key::Char('k') {
            self.open(Kind::Commands, false, out);
            return;
        }
        if ctrl && key.code == Key::Char('c') {
            self.picker = None;
            if self.view.question().is_some()
                || (self.view.approvals.is_empty() && !self.view.interactions.is_empty())
            {
                self.view.interaction_response.take();
                return;
            }
            if !self.view.composer.text().is_empty() {
                self.view.composer.take();
                self.quit_armed = false;
            } else if self.quit_armed {
                out.push(Effect::Quit);
            } else {
                self.toast = Some("Ctrl+C again to exit".into());
                self.quit_armed = true;
            }
            return;
        }
        self.quit_armed = false;
        if self.picker.is_some() && self.picker_key(key, out) {
            return;
        }
        if self.view.question().is_some() && self.question_key(key, out) {
            return;
        }
        if self.view.approvals.is_empty()
            && !self.view.interactions.is_empty()
            && self.interaction_key(key, out)
        {
            return;
        }
        let empty = self.view.composer.text().is_empty();
        let page = i32::try_from(self.viewport.height.max(2) - 1).unwrap_or(1);
        match key.code {
            Key::Char('b') if ctrl && self.viewport.width >= 120 => {
                self.sidebar.hidden = !self.sidebar.hidden;
            }
            Key::Char('b' | 't') if ctrl => self.open(Kind::Threads, false, out),
            Key::Char('p') if ctrl => self.open(Kind::Projects, false, out),
            Key::Char('o') if ctrl => self.view.log.toggle_latest(),
            Key::Char('u') if ctrl && empty => self.scroll(-page / 2, out),
            Key::Char('d') if ctrl && empty => self.scroll(page / 2, out),
            Key::PageUp => self.scroll(-page, out),
            Key::PageDown => self.scroll(page, out),
            Key::End if empty && self.view.log.scroll.is_some() => {
                self.view.log.scroll = None;
            }
            Key::Char(c @ ('y' | 'n' | 'd'))
                if key.modifiers.is_empty() && empty && !self.view.approvals.is_empty() =>
            {
                self.approval(c, out);
            }
            Key::Char('y') if ctrl => {
                if let Some(text) = self.view.log.copy() {
                    out.push(Effect::Copy(text, "Copied reply"));
                }
            }
            Key::Esc => {
                if let Some(run) = &self.view.run {
                    out.push(Effect::Cancel(run.clone()));
                }
            }
            Key::Enter if key.modifiers.is_empty() => self.submit(out),
            _ => {
                self.view.composer.edit(key);
                if self.view.composer.text() == "/" {
                    self.open(Kind::Commands, true, out);
                } else if key.code == Key::Char('@')
                    && self
                        .view
                        .composer
                        .before_cursor()
                        .strip_suffix('@')
                        .is_some_and(|prefix| {
                            prefix.is_empty() || prefix.ends_with(char::is_whitespace)
                        })
                {
                    self.open(Kind::Files, true, out);
                }
            }
        }
    }
    fn question_key(&mut self, key: KeyEvent, out: &mut Vec<Effect>) -> bool {
        match (key.code, key.modifiers) {
            (Key::Enter, Mod::NONE) => {
                let question = self.view.question().expect("pending question");
                let text = self.view.interaction_response.text().trim();
                let options = question["options"]
                    .as_array()
                    .map_or(&[][..], Vec::as_slice);
                let min = question["min_selections"].as_u64().unwrap_or(0);
                let max = question["max_selections"].as_u64().unwrap_or(1);
                let indexes = (!options.is_empty())
                    .then(|| {
                        text.split(',')
                            .map(|number| number.trim().parse::<usize>())
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .and_then(Result::ok);
                let value = if let Some(indexes) = indexes {
                    let choices = indexes
                        .iter()
                        .map(|i| i.checked_sub(1).and_then(|i| options.get(i)))
                        .collect::<Option<Vec<_>>>();
                    let unique = indexes
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        == indexes.len();
                    let count = u64::try_from(indexes.len()).unwrap_or(u64::MAX);
                    if let Some(choices) =
                        choices.filter(|_| unique && (min..=max).contains(&count))
                    {
                        serde_json::json!({"choices":choices})
                    } else {
                        self.toast = Some(format!("Select {min}–{max} distinct option numbers"));
                        return true;
                    }
                } else if min == 0
                    && question["allow_free_form"] == true
                    && !text.is_empty()
                    && text.chars().count() <= 4096
                {
                    serde_json::json!({"text":text})
                } else {
                    self.toast = Some("Enter a valid answer or press Esc to cancel".into());
                    return true;
                };
                if let Some(run) = &self.view.run {
                    out.push(Effect::Decide(run.clone(), Decision::Answer(value)));
                }
            }
            (Key::Esc | Key::PageUp | Key::PageDown, _) | (Key::Char('t' | 'p'), Mod::CONTROL) => {
                return false;
            }
            (Key::Char('d'), Mod::CONTROL) => self.approval('d', out),
            _ => self.view.interaction_response.edit(key),
        }
        true
    }

    fn interaction_key(&mut self, key: KeyEvent, out: &mut Vec<Effect>) -> bool {
        let interaction = &self.view.interactions[0];
        let prompt = &interaction["prompt"];
        let form = prompt["kind"] == "form";
        let action = match (key.code, key.modifiers) {
            (Key::Enter, Mod::NONE) => InteractionAction::Accept,
            (Key::Char('d'), Mod::CONTROL) => InteractionAction::Decline,
            (Key::Esc, _) => InteractionAction::Cancel,
            (Key::Char('y'), Mod::CONTROL) if !form => {
                if let Some(url) = prompt["url"].as_str() {
                    out.push(Effect::Copy(url.into(), "Copied verification URL"));
                }
                return true;
            }
            (Key::Char('t' | 'p'), Mod::CONTROL) | (Key::PageUp | Key::PageDown, _) => {
                return false;
            }
            _ => {
                if form {
                    self.view.interaction_response.edit(key);
                }
                return true;
            }
        };
        let content = if form && matches!(action, InteractionAction::Accept) {
            match serde_json::from_str::<Value>(self.view.interaction_response.text()) {
                Ok(value) if value.is_object() => Some(value),
                _ => {
                    self.toast = Some("Enter a JSON object for the requested fields".into());
                    return true;
                }
            }
        } else {
            None
        };
        if let (Some(thread), Some(id)) = (self.id(), interaction["interaction_id"].as_str()) {
            out.push(Effect::Respond(
                thread.into(),
                id.into(),
                InteractionResponse { action, content },
            ));
        }
        true
    }

    fn submit(&mut self, out: &mut Vec<Effect>) {
        if self.view.waiting()
            || self.view.composer.text().trim().is_empty()
            || self.view.pending.is_some()
        {
            return;
        }
        let text = self.view.composer.submit();
        self.view.pending = Some(text.clone());
        self.view.log.scroll = None;
        self.view.result = None;
        if let Some(id) = self.id() {
            out.push(Effect::Send(id.into(), self.view.run.clone(), text));
        } else {
            out.push(Effect::New(self.project.clone()));
        }
    }
    #[expect(
        clippy::too_many_lines,
        reason = "construct pickers consistently for both inline and modal launch"
    )]
    fn open(&mut self, kind: Kind, inline: bool, out: &mut Vec<Effect>) {
        let selectors = &self.index.selectors;
        let entries = match kind {
            Kind::Commands => COMMANDS
                .iter()
                .map(|(cmd, name)| Entry {
                    id: (*cmd).into(),
                    label: format!("/{cmd}"),
                    detail: (*name).into(),
                })
                .collect(),
            Kind::Threads => self
                .index
                .threads
                .iter()
                .map(|t| Entry {
                    id: t.thread_id.clone(),
                    label: format!("{}  {}", self.badge(&t.thread_id), title(t)),
                    detail: t.project_id.clone().unwrap_or_else(|| "Personal".into()),
                })
                .collect(),
            Kind::Projects => std::iter::once(Entry {
                id: String::new(),
                label: "Personal".into(),
                detail: String::new(),
            })
            .chain(
                selectors
                    .projects
                    .iter()
                    .map(|p| Entry::plain(&p.project_id)),
            )
            .collect(),
            Kind::Models => {
                let entries: Vec<_> = selectors
                    .model_presets
                    .iter()
                    .map(|model| Entry {
                        id: model.id.clone(),
                        label: model.name.clone(),
                        detail: model.route.clone(),
                    })
                    .collect();
                let ready = selectors
                    .providers
                    .iter()
                    .filter(|provider| provider.ready)
                    .map(|provider| provider.id.clone())
                    .collect();
                out.push(Effect::Models(ready, entries.clone()));
                entries
            }
            Kind::AcpModels => {
                let Some(id) = self.id() else {
                    return;
                };
                out.push(Effect::AcpModels(id.to_owned()));
                vec![]
            }
            Kind::Agents => selectors
                .agents
                .iter()
                .map(|agent| Entry {
                    id: agent.id.clone(),
                    label: agent.name.clone(),
                    detail: if agent.runtime == AgentRuntime::Acp {
                        "ACP"
                    } else {
                        "Native"
                    }
                    .into(),
                })
                .collect(),
            Kind::Mcp => {
                self.mcp_servers.clear();
                out.push(Effect::McpList(self.project.clone()));
                vec![]
            }
            Kind::Environments => selectors
                .environment_profiles
                .iter()
                .chain(&selectors.devices)
                .map(|s| Entry::plain(s))
                .collect(),
            Kind::Accounts => {
                out.push(Effect::Accounts);
                vec![]
            }
            Kind::Files => {
                if self.remote || !matches!(self.env(), "default" | "local") {
                    return;
                }
                let Some(root) = selectors
                    .projects
                    .iter()
                    .find(|p| Some(&p.project_id) == self.project.as_ref())
                    .and_then(|p| p.roots.first())
                else {
                    return;
                };
                out.push(Effect::Files(root.clone()));
                vec![]
            }
        };
        self.picker = Some(Picker::new(kind, entries, inline));
    }
    fn picker_key(&mut self, key: KeyEvent, out: &mut Vec<Effect>) -> bool {
        let p = self.picker.as_mut().unwrap();
        match key.code {
            Key::Esc => {
                self.picker = None;
            }
            Key::Up | Key::Down | Key::BackTab => p.step(key.code == Key::Down),
            Key::Char(c @ ('n' | 'p')) if !p.inline && key.modifiers.contains(Mod::CONTROL) => {
                p.step(c == 'n');
            }
            Key::Char('u' | 'w') if !p.inline && key.modifiers.contains(Mod::CONTROL) => {
                p.search(String::new());
            }
            Key::PageUp => p.selected = p.selected.saturating_sub(8),
            Key::PageDown => p.selected = (p.selected + 8).min(p.matches.len().saturating_sub(1)),
            Key::Enter | Key::Tab if key.modifiers.is_empty() => {
                let i = p.selected;
                if p.kind == Kind::Models
                    && p.query.split_once('/').is_some_and(|(provider, model)| {
                        !model.is_empty()
                            && !model.contains(char::is_whitespace)
                            && self
                                .index
                                .selectors
                                .providers
                                .iter()
                                .any(|p| p.id == provider)
                    })
                {
                    let id = p.query.clone();
                    self.picker = None;
                    self.select_configuration(Kind::Models, id, out);
                } else if p.at(i).is_some() {
                    self.choose(i, out);
                } else {
                    self.picker = None;
                }
            }
            Key::Char(_) | Key::Backspace
                if p.inline
                    && (key.code == Key::Backspace
                        || !key.modifiers.contains(Mod::CONTROL)
                        || matches!(key.code, Key::Char('u' | 'w' | 'd' | 'a' | 'e'))) =>
            {
                self.view.composer.edit(key);
                let text = self.view.composer.before_cursor();
                let query = if p.kind == Kind::Files {
                    text.rsplit_once('@').map(|(_, s)| s)
                } else {
                    text.strip_prefix('/')
                };
                if let Some(s) = query.filter(|s| !s.contains(char::is_whitespace)) {
                    p.search(s.into());
                } else {
                    self.picker = None;
                }
            }
            Key::Char(c) if !key.modifiers.intersects(Mod::CONTROL | Mod::ALT) => {
                p.search(format!("{}{c}", p.query));
            }
            Key::Backspace => {
                let mut query = p.query.clone();
                query.pop();
                p.search(query);
            }
            _ if !p.inline => (),
            _ => {
                self.picker = None;
                return false;
            }
        }
        true
    }
    fn choose(&mut self, i: usize, out: &mut Vec<Effect>) {
        let Some(p) = self.picker.take() else {
            return;
        };
        let Some(entry) = p.at(i) else {
            return;
        };
        let id = entry.id.clone();
        match p.kind {
            Kind::Commands => {
                if p.inline {
                    self.view.composer.take();
                }
                match id.as_str() {
                    "quit" => out.push(Effect::Quit),
                    "webui" => out.push(Effect::Webui),
                    "new" => out.push(Effect::New(self.project.clone())),
                    "threads" => self.open(Kind::Threads, false, out),
                    "projects" => self.open(Kind::Projects, false, out),
                    "model" => {
                        let acp = self
                            .current
                            .as_ref()
                            .is_some_and(|t| t.config.agent_runtime == AgentRuntime::Acp);
                        self.open(if acp { Kind::AcpModels } else { Kind::Models }, false, out);
                    }
                    "agent" => self.open(Kind::Agents, false, out),
                    "mcp" => self.open(Kind::Mcp, false, out),
                    "btw" => {
                        self.picker = None;
                        self.view.composer.take();
                        self.view.composer.insert("/btw ");
                    }
                    "retry" => {
                        if let Some(thread) = &self.current
                            && let Some(run) = &thread.retryable_run_id
                        {
                            out.push(Effect::Retry(thread.thread_id.clone(), run.clone()));
                        } else {
                            self.toast = Some("No pre-dispatch prompt to retry".into());
                        }
                    }
                    "env" => self.open(Kind::Environments, false, out),
                    "auth" => self.open(Kind::Accounts, false, out),
                    "fork" | "clear" => {
                        if let Some(t) = &self.current {
                            out.push(if id == "fork" {
                                Effect::Fork(t.clone())
                            } else {
                                Effect::Clear(t.clone())
                            });
                        } else {
                            self.toast = Some("Select a thread".into());
                        }
                    }
                    _ => (),
                }
            }
            Kind::Threads => self.click(Hit::Thread(id), out),
            Kind::Projects => self.select_project(id, out),
            Kind::Files => self.view.composer.complete_file(&id),
            Kind::Models | Kind::AcpModels | Kind::Agents | Kind::Environments => {
                self.select_configuration(p.kind, id, out);
            }
            Kind::Mcp => {
                if let Some(server) = id
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| self.mcp_servers.get(i))
                {
                    self.select_mcp(server.clone(), out);
                }
            }
            Kind::Accounts => (),
        }
    }

    fn select_mcp(&mut self, server: McpServer, out: &mut Vec<Effect>) {
        if !matches!(
            server.trust,
            McpTrust::Untrusted | McpTrust::UntrustedChanged
        ) {
            out.push(Effect::McpSelect(self.project.clone(), server));
            return;
        }
        let (Some(project), Some(preview)) = (&self.project, &server.preview) else {
            self.toast = Some("No Project MCP preview is available".into());
            return;
        };
        let target = match preview {
            McpPreview::Stdio {
                project_root,
                command,
                args,
                cwd,
            } => format!(
                "Project root: {project_root:?}\nCommand: {command:?}\nArguments: {args:?}\nWorking directory: {cwd:?}"
            ),
            McpPreview::Http { project_root, url } => {
                format!("Project root: {project_root:?}\nURL: {url:?}")
            }
        };
        self.mcp_review = Some(McpReview {
            project: project.clone(),
            text: format!(
                "Server: {:?}\n{target}\nSHA-256: {}",
                server.id, server.config_sha256
            ),
            server,
            scroll: 0,
        });
    }

    fn select_configuration(&self, kind: Kind, id: String, out: &mut Vec<Effect>) {
        if let Some(t) = &self.current {
            out.push(Effect::Configure(t.clone(), kind, id));
        } else {
            out.push(Effect::NewConfigured(self.project.clone(), kind, id));
        }
    }
}
