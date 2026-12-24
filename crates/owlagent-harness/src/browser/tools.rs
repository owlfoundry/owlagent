use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    BrowserBinding, BrowserCatalog, BrowserError, BrowserFilePolicy, COMMAND_TIMEOUT, ControlState,
    Dispatch, JPEG_BYTES, REQUEST_BYTES, RESULT_BYTES,
    catalog::{CleanupMode, CommandTarget, DispatchScope},
    scope::{DocumentTarget, FrameTarget, InputCleanup, Page, PendingDialog},
    uploads::absolute_path,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum BrowserTool {
    Observe,
    Read,
    Wait,
    Navigate,
    Act,
    Tabs,
    Dialog,
    Files,
    Screenshot,
    Resize,
    Js,
    Cdp,
}

impl BrowserTool {
    pub const ALL: [Self; 12] = [
        Self::Observe,
        Self::Read,
        Self::Wait,
        Self::Navigate,
        Self::Act,
        Self::Tabs,
        Self::Dialog,
        Self::Files,
        Self::Screenshot,
        Self::Resize,
        Self::Js,
        Self::Cdp,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Observe => "browser_observe",
            Self::Read => "browser_read",
            Self::Wait => "browser_wait",
            Self::Navigate => "browser_navigate",
            Self::Act => "browser_act",
            Self::Tabs => "browser_tabs",
            Self::Dialog => "browser_dialog",
            Self::Files => "browser_files",
            Self::Screenshot => "browser_screenshot",
            Self::Resize => "browser_resize",
            Self::Js => "browser_js",
            Self::Cdp => "browser_cdp",
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the advertised tool schemas share one closed field vocabulary"
    )]
    pub(crate) fn schema(self) -> Value {
        fn variants(tag: &str, variants: &[(&str, &[(&str, Kind)])]) -> Value {
            json!({"oneOf": variants.iter().map(|(variant, fields)| {
                let mut schema = shape(fields);
                schema["properties"][tag] = json!({"const":variant});
                schema["required"].as_array_mut().expect("required fields").push(json!(tag));
                schema
            }).collect::<Vec<_>>()})
        }
        let mut schema = match self {
            Self::Navigate => variants(
                "action",
                &[
                    ("goto", &[("url", Kind::String)]),
                    ("back", &[]),
                    ("forward", &[]),
                    ("reload", &[]),
                ],
            ),
            Self::Tabs => variants(
                "action",
                &[
                    ("list", &[("offset?", Kind::Nat), ("limit?", Kind::Pos)]),
                    ("new", &[("url?", Kind::String)]),
                    ("select", &[("tab", Kind::String)]),
                    ("close", &[("tab", Kind::String)]),
                ],
            ),
            Self::Dialog => variants(
                "action",
                &[
                    ("inspect", &[]),
                    ("accept", &[("text?", Kind::String)]),
                    ("dismiss", &[]),
                ],
            ),
            Self::Files => variants(
                "action",
                &[
                    ("downloads", &[]),
                    (
                        "upload",
                        &[
                            ("ref", Kind::String),
                            ("paths?", Kind::Strings),
                            ("objects?", Kind::Strings),
                        ],
                    ),
                ],
            ),
            Self::Act => {
                let mut outer = shape(&[("action", Kind::Object)]);
                let choices = variants(
                    "kind",
                    &[
                        (
                            "click",
                            &[
                                ("target", Kind::Object),
                                ("button?", Kind::String),
                                ("count?", Kind::Pos),
                            ],
                        ),
                        ("hover", &[("target", Kind::Object)]),
                        ("fill", &[("target", Kind::Object), ("text", Kind::String)]),
                        ("type", &[("target", Kind::Object), ("text", Kind::String)]),
                        ("press", &[("target?", Kind::Object), ("key", Kind::String)]),
                        (
                            "check",
                            &[("target", Kind::Object), ("checked?", Kind::Bool)],
                        ),
                        (
                            "select",
                            &[
                                ("target", Kind::Object),
                                ("by?", Kind::String),
                                ("values", Kind::Strings),
                            ],
                        ),
                        (
                            "scroll",
                            &[
                                ("target?", Kind::Object),
                                ("x?", Kind::Integer),
                                ("y?", Kind::Integer),
                            ],
                        ),
                    ],
                );
                outer["properties"]["action"] = choices;
                let target = variants(
                    "kind",
                    &[
                        ("ref", &[("ref", Kind::String)]),
                        (
                            "locator",
                            &[
                                ("role?", Kind::String),
                                ("name?", Kind::String),
                                ("text?", Kind::String),
                                ("frame_index?", Kind::Nat),
                            ],
                        ),
                        (
                            "visual",
                            &[
                                ("screenshot", Kind::String),
                                ("x", Kind::Fraction),
                                ("y", Kind::Fraction),
                            ],
                        ),
                    ],
                );
                for action in outer["properties"]["action"]["oneOf"]
                    .as_array_mut()
                    .expect("action variants")
                {
                    if action["properties"].get("target").is_some() {
                        action["properties"]["target"] = target.clone();
                    }
                }
                outer
            }
            Self::Wait => {
                let mut outer = shape(&[("condition", Kind::Object)]);
                outer["properties"]["condition"] = variants(
                    "kind",
                    &[
                        ("text", &[("text", Kind::String), ("present?", Kind::Bool)]),
                        ("url", &[("text", Kind::String)]),
                        ("load", &[("state?", Kind::String)]),
                        (
                            "element",
                            &[("target", Kind::Object), ("state?", Kind::String)],
                        ),
                    ],
                );
                outer["properties"]["condition"]["oneOf"][3]["properties"]["target"] = variants(
                    "kind",
                    &[
                        ("ref", &[("ref", Kind::String)]),
                        (
                            "locator",
                            &[
                                ("role?", Kind::String),
                                ("name?", Kind::String),
                                ("text?", Kind::String),
                                ("frame_index?", Kind::Nat),
                            ],
                        ),
                    ],
                );
                outer
            }
            Self::Observe => shape(&[
                ("frame_index?", Kind::Nat),
                ("role?", Kind::String),
                ("name?", Kind::String),
                ("text?", Kind::String),
                ("ref?", Kind::String),
                ("offset?", Kind::Nat),
                ("limit?", Kind::Pos),
            ]),
            Self::Read => shape(&[
                ("kind?", Kind::String),
                ("frame_index?", Kind::Nat),
                ("ref?", Kind::String),
                ("offset?", Kind::Nat),
                ("limit?", Kind::Pos),
            ]),
            Self::Screenshot => {
                let mut outer = shape(&[
                    ("full_page?", Kind::Bool),
                    ("clip?", Kind::Object),
                    ("visual_action?", Kind::Bool),
                ]);
                outer["properties"]["clip"] = shape(&[
                    ("x", Kind::Number),
                    ("y", Kind::Number),
                    ("width", Kind::Number),
                    ("height", Kind::Number),
                ]);
                outer
            }
            Self::Resize => shape(&[("width", Kind::Pos), ("height", Kind::Pos)]),
            Self::Js => shape(&[("expression", Kind::String)]),
            Self::Cdp => shape(&[("method", Kind::String), ("params?", Kind::Object)]),
        };
        let decorate = |schema: &mut Value| {
            schema["properties"]["browser"] = kind_schema(Kind::String);
            schema["properties"]["wait_for_handback"] = kind_schema(Kind::Bool);
            if matches!(self, Self::Navigate | Self::Wait) {
                schema["properties"]["timeout"] =
                    json!({"type":"number","exclusiveMinimum":0,"maximum":60});
            }
        };
        if let Some(variants) = schema["oneOf"].as_array_mut() {
            variants.iter_mut().for_each(decorate);
        } else {
            decorate(&mut schema);
        }
        schema
    }

    pub(crate) fn validate(self, args: &Value) -> Result<(), BrowserError> {
        if args.to_string().len() > REQUEST_BYTES {
            return Err(BrowserError::refused("browser_request_limit"));
        }
        if !valid(&self.schema(), args) {
            return Err(BrowserError::refused("browser_arguments_invalid"));
        }
        match self {
            Self::Cdp => raw_method(
                string(args, "method"),
                args.get("params").unwrap_or(&json!({})),
            ),
            Self::Act if args["action"]["kind"] == "press" => {
                key_events(string(&args["action"], "key")).map(|_| ())
            }
            Self::Resize
                if !matches!(args["width"].as_u64(), Some(320..=3840))
                    || !matches!(args["height"].as_u64(), Some(320..=2160)) =>
            {
                Err(BrowserError::refused("browser_arguments_invalid"))
            }
            Self::Screenshot
                if args["full_page"] == true
                    && (args.get("clip").is_some() || args["visual_action"] == true) =>
            {
                Err(BrowserError::refused("browser_arguments_invalid"))
            }
            Self::Files
                if args["action"] == "upload"
                    && (args.get("paths").is_some() == args.get("objects").is_some()) =>
            {
                Err(BrowserError::refused("browser_arguments_invalid"))
            }
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
enum Kind {
    String,
    Strings,
    Object,
    Integer,
    Nat,
    Pos,
    Number,
    Fraction,
    Bool,
}
fn kind_schema(kind: Kind) -> Value {
    match kind {
        Kind::String => json!({"type":"string"}),
        Kind::Strings => {
            json!({"type":"array","minItems":1,"maxItems":100,"items":{"type":"string"}})
        }
        Kind::Object => json!({"type":"object"}),
        Kind::Integer => json!({"type":"integer"}),
        Kind::Nat => json!({"type":"integer","minimum":0}),
        Kind::Pos => json!({"type":"integer","minimum":1}),
        Kind::Number => json!({"type":"number"}),
        Kind::Fraction => json!({"type":"number","minimum":0,"maximum":1}),
        Kind::Bool => json!({"type":"boolean"}),
    }
}
fn shape(fields: &[(&str, Kind)]) -> Value {
    let mut required = Vec::new();
    let mut properties = Map::new();
    for &(name, kind) in fields {
        let key = name.strip_suffix('?').unwrap_or(name);
        if key == name {
            required.push(key);
        }
        properties.insert(key.into(), kind_schema(kind));
    }
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}
fn valid(schema: &Value, value: &Value) -> bool {
    if let Some(variants) = schema["oneOf"].as_array() {
        return variants
            .iter()
            .filter(|schema| valid(schema, value))
            .count()
            == 1;
    }
    if let Some(expected) = schema.get("const") {
        return value == expected;
    }
    match schema["type"].as_str() {
        Some("object") => value.as_object().is_some_and(|object| {
            schema["required"]
                .as_array()
                .into_iter()
                .flatten()
                .all(|key| object.contains_key(key.as_str().expect("field name")))
                && object.iter().all(|(key, value)| {
                    schema["properties"]
                        .get(key)
                        .map_or(schema["additionalProperties"] != false, |schema| {
                            valid(schema, value)
                        })
                })
        }),
        Some("string") => value.is_string(),
        Some("boolean") => value.is_boolean(),
        Some("array") => value.as_array().is_some_and(|array| {
            (1..=100).contains(&array.len()) && array.iter().all(Value::is_string)
        }),
        Some("number" | "integer") => value.as_f64().is_some_and(|number| {
            (schema["type"] != "integer" || value.is_i64() || value.is_u64())
                && schema["minimum"].as_f64().is_none_or(|min| number >= min)
                && schema["maximum"].as_f64().is_none_or(|max| number <= max)
                && schema["exclusiveMinimum"]
                    .as_f64()
                    .is_none_or(|min| number > min)
        }),
        _ => false,
    }
}

fn string<'a>(args: &'a Value, key: &str) -> &'a str {
    args[key].as_str().unwrap_or_default()
}
fn index(args: &Value, key: &str, default: usize) -> usize {
    args[key]
        .as_u64()
        .and_then(|n| n.try_into().ok())
        .unwrap_or(default)
}
fn refused(reason: &'static str) -> BrowserError {
    BrowserError::refused(reason)
}

pub(crate) struct BrowserOutput {
    pub value: Value,
    pub jpeg: Option<Bytes>,
    pub dispatch: Dispatch,
}
impl BrowserOutput {
    fn ok(body: Value) -> Self {
        Self::new(body, Dispatch::Dispatched)
    }
    fn local(body: Value) -> Self {
        Self::new(body, Dispatch::NotDispatched)
    }
    fn new(body: Value, dispatch: Dispatch) -> Self {
        let mut value = body
            .as_object()
            .cloned()
            .unwrap_or_else(|| Map::from_iter([("value".into(), body)]));
        value.insert("dispatch".into(), json!(dispatch));
        value.entry("verification").or_insert(json!("unverified"));
        Self {
            value: Value::Object(value),
            jpeg: None,
            dispatch,
        }
    }
    pub(crate) fn failure(error: BrowserError) -> Self {
        Self::new(json!({"reason":error.reason}), error.dispatch)
    }
}

struct Handle<T> {
    value: T,
    pending: bool,
}
struct RefStore {
    prefix: String,
    next: u64,
    tabs: HashMap<String, Handle<(Arc<Page>, u64)>>,
    elements: HashMap<String, Handle<Element>>,
    screenshots: HashMap<String, Handle<Screenshot>>,
}

impl Default for RefStore {
    fn default() -> Self {
        Self {
            prefix: Uuid::new_v4().simple().to_string(),
            next: 0,
            tabs: HashMap::new(),
            elements: HashMap::new(),
            screenshots: HashMap::new(),
        }
    }
}

impl RefStore {
    fn issue(&mut self, kind: char) -> String {
        self.next += 1;
        format!("{kind}{}-{}", self.prefix, self.next)
    }
    fn attempt(&mut self) {
        fn promote<V>(map: &mut HashMap<String, Handle<V>>) {
            map.retain(|_, handle| std::mem::take(&mut handle.pending));
        }
        promote(&mut self.tabs);
        promote(&mut self.elements);
        promote(&mut self.screenshots);
    }
    fn tab(&mut self, page: Arc<Page>, epoch: u64) -> String {
        let key = self.issue('t');
        self.tabs.insert(
            key.clone(),
            Handle {
                value: (page, epoch),
                pending: true,
            },
        );
        key
    }
    fn element(&mut self, element: Element) -> String {
        let key = self.issue('e');
        self.elements.insert(
            key.clone(),
            Handle {
                value: element,
                pending: true,
            },
        );
        key
    }
    fn screenshot(&mut self, screenshot: Screenshot) -> String {
        self.screenshots.clear();
        let key = self.issue('s');
        self.screenshots.insert(
            key.clone(),
            Handle {
                value: screenshot,
                pending: true,
            },
        );
        key
    }
}

#[derive(Clone)]
struct Stamp {
    page: Arc<Page>,
    document: u64,
    observations: u64,
    frame: Option<(FrameTarget, u64)>,
    visual: Option<u64>,
    epoch: u64,
}
impl Stamp {
    fn new(page: Arc<Page>, epoch: u64) -> Self {
        Self {
            document: page.revision(),
            observations: page.observations(),
            frame: None,
            visual: None,
            page,
            epoch,
        }
    }
    fn in_frame(mut self, frame: FrameTarget) -> Result<Self, BrowserError> {
        let observed = self
            .page
            .frame_observations(&frame)
            .ok_or_else(|| refused("reference_unavailable"))?;
        self.frame = Some((frame, observed));
        Ok(self)
    }

    fn visual(mut self) -> Self {
        self.visual = Some(self.page.visual_revision());
        self
    }

    fn matches(&self, page: &Arc<Page>, epoch: u64) -> bool {
        self.epoch == epoch
            && Arc::ptr_eq(&self.page, page)
            && page.live()
            && self.document == page.revision()
            && self.observations == page.observations()
            && self
                .visual
                .is_none_or(|revision| page.visual_revision() == revision)
            && self
                .frame
                .as_ref()
                .is_none_or(|(frame, observed)| page.frame_observations(frame) == Some(*observed))
    }
}

#[derive(Clone)]
struct Element {
    stamp: Stamp,
    node: i64,
    frame: usize,
}

impl Element {
    fn frame_target(&self) -> &FrameTarget {
        &self.stamp.frame.as_ref().expect("element has a frame").0
    }
}
#[derive(Clone)]
struct Screenshot {
    stamp: Stamp,
    clip: Rect,
    viewport: VisualViewport,
    visual: bool,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
struct Rect {
    x: f64,
    y: f64,
    width: f64,
    height: f64,
}
impl Rect {
    fn parse(value: &Value) -> Option<Self> {
        Some(Self {
            x: value["x"].as_f64()?,
            y: value["y"].as_f64()?,
            width: value["width"].as_f64()?,
            height: value["height"].as_f64()?,
        })
        .filter(|r| r.width > 0. && r.height > 0.)
    }
    fn contains(self, other: Self) -> bool {
        other.x >= self.x
            && other.y >= self.y
            && other.x + other.width <= self.x + self.width
            && other.y + other.height <= self.y + self.height
    }
}

struct Lane {
    owner: Uuid,
    refs: Mutex<RefStore>,
    selected: Mutex<Option<Arc<Page>>>,
    serial: tokio::sync::Mutex<()>,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            owner: Uuid::new_v4(),
            refs: Mutex::default(),
            selected: Mutex::default(),
            serial: tokio::sync::Mutex::new(()),
        }
    }
}

pub(crate) struct BrowserRun {
    catalog: Arc<BrowserCatalog>,
    thread: String,
    bindings: Mutex<BTreeMap<String, Arc<Lane>>>,
}

#[derive(Clone, Copy)]
pub(crate) enum WaitPhase {
    Waiting,
    Resumed,
    Yielded,
}

pub(crate) trait BrowserWait: Send + Sync {
    fn observe(&self, key: &str, phase: WaitPhase);
    fn yield_token(&self) -> CancellationToken;
    fn observation(&self) -> Box<dyn BrowserObservation>;
    fn yielded_check(&self) -> Current;
}

pub(crate) trait BrowserObservation: Send {
    /// Restore the blocker only if immediate steering has not already won.
    fn resume(self: Box<Self>) -> bool;
}

pub(crate) type Approve =
    dyn Fn(BrowserTool, Value, Value) -> BoxFuture<'static, bool> + Send + Sync;
pub(crate) type Current = Arc<dyn Fn() -> bool + Send + Sync>;
pub(crate) type Load = Box<
    dyn FnOnce(Current) -> BoxFuture<'static, Result<Vec<super::UploadObject>, BrowserError>>
        + Send,
>;
pub(crate) type PlanObjects = dyn Fn(Vec<String>, String) -> BoxFuture<'static, Result<PreparedObjects, BrowserError>>
    + Send
    + Sync;

pub(crate) struct EffectPlan {
    pub arguments: Value,
    pub target: Value,
    pub approved: bool,
}

pub(crate) type BeginEffect =
    Arc<dyn Fn(EffectPlan) -> BoxFuture<'static, Result<EffectFence, BrowserError>> + Send + Sync>;

pub(crate) struct EffectFence {
    pub check: Current,
    pub start: Current,
}

impl EffectFence {
    pub(super) fn require(&self, start: bool) -> Result<(), BrowserError> {
        let check = if start { &self.start } else { &self.check };
        if check() {
            Ok(())
        } else {
            Err(refused("browser_effect_not_authorized"))
        }
    }
}

pub(crate) struct PreparedObjects {
    pub evidence: Value,
    pub current: Current,
    pub load: Load,
}

#[derive(Default)]
pub(crate) struct CallPolicy {
    pub authorize: Option<Current>,
    pub approve: Option<Arc<Approve>>,
    pub plan_objects: Option<Arc<PlanObjects>>,
    pub begin_effect: Option<BeginEffect>,
}

struct SelectedCall<'a> {
    binding: &'a Arc<BrowserBinding>,
    lane: &'a Lane,
    kind: BrowserTool,
    args: &'a Value,
    wait: Option<&'a dyn BrowserWait>,
    policy: &'a CallPolicy,
    expected: &'a mut Option<(Arc<Page>, u64, Option<String>)>,
    prior_wait: &'a mut Option<WaitTarget>,
    frontier_started: &'a mut bool,
}

#[derive(Clone)]
struct WaitTarget {
    page: Arc<Page>,
    document: DocumentTarget,
    frame: Option<FrameTarget>,
}

impl WaitTarget {
    fn check(&self, page: &Arc<Page>) -> Result<(), BrowserError> {
        if !Arc::ptr_eq(page, &self.page)
            || !page.matches_document(&self.document, self.frame.is_some())
            || self
                .frame
                .as_ref()
                .is_some_and(|frame| page.frame_observations(frame).is_none())
        {
            return Err(refused("reference_unavailable"));
        }
        Ok(())
    }
}

enum ReadyControl {
    Automated(u64),
    Paused(u64),
}

async fn handback(
    binding: &BrowserBinding,
    kind: BrowserTool,
    args: &Value,
    deadline: Instant,
    cancel: &CancellationToken,
    wait: Option<&dyn BrowserWait>,
) -> Result<ReadyControl, BrowserError> {
    let scope = &binding.scope;
    let mut watch = scope.runtime.control.subscribe();
    let mut observation = None;
    let mut yielded = CancellationToken::new();
    let interrupted = || {
        if let Some(wait) = wait {
            wait.observe(&binding.browser_key, WaitPhase::Yielded);
        }
        refused(if kind == BrowserTool::Wait {
            "steering"
        } else {
            "human_control_interrupted_by_steering"
        })
    };
    loop {
        if Instant::now() >= deadline {
            return Err(refused("browser_deadline"));
        }
        if cancel.is_cancelled() {
            return Err(refused("browser_cancelled"));
        }
        if scope.closed.is_cancelled() {
            return Err(refused("browser_scope_closed"));
        }
        let snapshot = *watch.borrow_and_update();
        match snapshot.state {
            ControlState::Automated => {
                if let Some(observation) = observation {
                    if !crate::browser::BrowserObservation::resume(observation) {
                        return Err(interrupted());
                    }
                    if let Some(wait) = wait {
                        wait.observe(&binding.browser_key, WaitPhase::Resumed);
                    }
                }
                return Ok(ReadyControl::Automated(snapshot.epoch));
            }
            ControlState::Retired => return Err(refused("browser_disconnected")),
            _ if args["wait_for_handback"] == true && binding.human_control.max_wait.is_some() => {
                if observation.is_none()
                    && let Some(wait) = wait
                {
                    observation = Some(wait.observation());
                    yielded = wait.yield_token();
                    wait.observe(&binding.browser_key, WaitPhase::Waiting);
                }
                tokio::select! {
                    biased;
                    () = yielded.cancelled() => return Err(interrupted()),
                    () = cancel.cancelled() => return Err(refused("browser_cancelled")),
                    () = scope.closed.cancelled() => return Err(refused("browser_scope_closed")),
                    () = tokio::time::sleep_until(deadline) => return Err(refused("browser_deadline")),
                    _ = watch.changed() => (),
                }
            }
            _ => return Ok(ReadyControl::Paused(snapshot.epoch)),
        }
    }
}

impl BrowserRun {
    pub(crate) fn new(catalog: Arc<BrowserCatalog>, thread: String) -> Self {
        Self {
            catalog,
            thread,
            bindings: Mutex::default(),
        }
    }

    pub(crate) fn enter_attempt(&self) {
        for lane in self.bindings.lock().expect("browser run lock").values() {
            lane.refs.lock().expect("browser refs lock").attempt();
        }
    }

    fn lane(&self, binding: &BrowserBinding) -> Arc<Lane> {
        self.bindings
            .lock()
            .expect("browser run lock")
            .entry(binding.browser_key.clone())
            .or_default()
            .clone()
    }

    pub(crate) async fn execute(
        &self,
        kind: BrowserTool,
        args: Value,
        cancel: CancellationToken,
        wait: Option<&dyn BrowserWait>,
        policy: CallPolicy,
    ) -> BrowserOutput {
        let outcome = self.invoke(kind, &args, cancel, wait, policy).await;
        let result = outcome.unwrap_or_else(BrowserOutput::failure);
        if result.value.to_string().len() > RESULT_BYTES {
            return BrowserOutput::failure(BrowserError {
                reason: "browser_result_limit",
                dispatch: result.dispatch,
            });
        }
        result
    }

    async fn invoke(
        &self,
        kind: BrowserTool,
        args: &Value,
        cancel: CancellationToken,
        wait: Option<&dyn BrowserWait>,
        policy: CallPolicy,
    ) -> Result<BrowserOutput, BrowserError> {
        kind.validate(args)?;
        let binding = self.catalog.select(args["browser"].as_str())?;
        if !binding.supports(kind, false) {
            return Err(refused("browser_tool_unavailable"));
        }
        let scope = &binding.scope;
        let runtime = &scope.runtime;
        let lane = self.lane(&binding);
        let budget = Duration::from_secs_f64(args["timeout"].as_f64().unwrap_or(
            if kind == BrowserTool::Wait {
                10.
            } else {
                COMMAND_TIMEOUT.as_secs_f64()
            },
        ));
        let mut deadline = Instant::now() + budget;
        if args["wait_for_handback"] == true
            && let Some(max) = binding.human_control.max_wait
        {
            deadline = deadline.min(Instant::now() + max);
        }
        let mut expected = lane
            .selected
            .lock()
            .expect("selection lock")
            .clone()
            .map(|page| (page.clone(), page.revision(), page.origin()));
        let mut prior_wait = None;
        loop {
            let epoch = match handback(&binding, kind, args, deadline, &cancel, wait).await? {
                ReadyControl::Automated(epoch) => epoch,
                ReadyControl::Paused(epoch) => {
                    if let Some(notify) = &binding.human_control.notify {
                        runtime.control.register(&self.thread, epoch, notify);
                    }
                    return Ok(BrowserOutput::local(
                        json!({"reason":"human_control","guidance":binding.human_control.guidance.as_deref().unwrap_or("Observe again after the Host hands back control.")}),
                    ));
                }
            };
            let mut frontier_started = false;
            let mut invocation = SelectedCall {
                binding: &binding,
                lane: &lane,
                kind,
                args,
                wait,
                policy: &policy,
                expected: &mut expected,
                prior_wait: &mut prior_wait,
                frontier_started: &mut frontier_started,
            };
            let mut call = runtime.dispatch_scope(scope.clone(), deadline, cancel.clone());
            call.epoch = epoch;
            let result = self.invoke_selected(&mut invocation, call).await;
            if !frontier_started
                && matches!(&result, Err(error)
                if error.reason == "human_control" && error.dispatch == Dispatch::NotDispatched)
            {
                continue;
            }
            return result;
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one ordered browser preparation and dispatch path"
    )]
    async fn invoke_selected(
        &self,
        invocation: &mut SelectedCall<'_>,
        mut call: DispatchScope,
    ) -> Result<BrowserOutput, BrowserError> {
        let SelectedCall {
            binding,
            lane,
            kind,
            args,
            wait,
            policy,
            expected,
            prior_wait,
            frontier_started,
        } = invocation;
        let kind = *kind;
        let scope = &binding.scope;
        let runtime = &scope.runtime;
        let binding_lane = lock_in_epoch(&lane.serial, &call).await?;
        if kind == BrowserTool::Wait {
            call.yielded = wait.map(BrowserWait::yielded_check);
        }
        let live_binding = (*binding).clone();
        let authorize = policy.authorize.clone();
        call.authorize = Some(Arc::new(move || {
            live_binding.supports(kind, true)
                && authorize.as_ref().is_none_or(|authorize| authorize())
        }));
        let ensure_live = || async {
            runtime.ready(call.deadline, &call.cancel).await?;
            if !binding.supports(kind, true) {
                return Err(refused("browser_tool_unavailable"));
            }
            Ok(())
        };
        let chosen = lane.selected.lock().expect("selection lock").clone();
        if prior_wait.as_ref().is_some_and(|prior| {
            chosen
                .as_ref()
                .is_none_or(|page| !Arc::ptr_eq(page, &prior.page))
        }) {
            return Err(refused("tab_unavailable"));
        }
        if prior_wait.is_none()
            && let Some((prior, document, origin)) = expected
        {
            if chosen.as_ref().is_none_or(|page| !Arc::ptr_eq(page, prior)) {
                return Err(refused("tab_unavailable"));
            }
            if prior.revision() != *document || prior.origin() != *origin {
                return Err(refused("reference_unavailable"));
            }
        }
        if kind == BrowserTool::Tabs {
            let mut fingerprint = json!({"runtime":runtime.id.to_string(),"scope":scope.id.to_string(),"control_epoch":call.epoch});
            let target = if let Some(handle) = args["tab"].as_str() {
                let page = tab_page(lane, &call, handle)?;
                let _page = lock_in_epoch(&page.lane, &call).await?;
                ensure_live().await?;
                let session = page.attach(&call).await?;
                let document = page.document_target(&session)?;
                fingerprint["tab"] = json!(page.id);
                fingerprint["page_session"] = json!(document.session);
                fingerprint["document"] = json!(document.revision);
                fingerprint["origin"] = json!(document.origin);
                Some((page.clone(), document))
            } else {
                ensure_live().await?;
                None
            };
            drop(binding_lane);
            call.effect =
                begin_effect(&call, policy, kind, args, fingerprint, frontier_started).await?;
            call.consume_reads = args["action"] == "list";
            let _binding = lock_in_epoch(&lane.serial, &call).await?;
            return tabs(&call, lane, args, target.as_ref()).await;
        }
        // Reject invalid handles without activating a source or acquiring another page.
        if let Some(reference) = args["ref"]
            .as_str()
            .or(args.pointer("/action/target/ref").and_then(Value::as_str))
            .or(args
                .pointer("/condition/target/ref")
                .and_then(Value::as_str))
        {
            let refs = lane.refs.lock().expect("browser refs lock");
            if chosen.as_ref().is_none_or(|page| {
                refs.elements
                    .get(reference)
                    .is_none_or(|entry| !entry.value.stamp.matches(page, call.epoch))
            }) {
                return Err(refused("reference_unavailable"));
            }
        }
        if let Some(reference) = args
            .pointer("/action/target/screenshot")
            .and_then(Value::as_str)
        {
            let refs = lane.refs.lock().expect("browser refs lock");
            if chosen.as_ref().is_none_or(|page| {
                refs.screenshots
                    .get(reference)
                    .is_none_or(|entry| !entry.value.stamp.matches(page, call.epoch))
            }) {
                return Err(refused("screenshot_unavailable"));
            }
        }
        ensure_live().await?;
        if kind == BrowserTool::Files && args["action"] == "downloads" {
            let target = json!({"runtime":runtime.id.to_string(),"scope":scope.id.to_string(),"control_epoch":call.epoch});
            drop(binding_lane);
            call.effect = begin_effect(&call, policy, kind, args, target, frontier_started).await?;
            let _binding = lock_in_epoch(&lane.serial, &call).await?;
            return call.local(|| {
                call.check_effect(true)?;
                Ok(BrowserOutput::local(scope.downloads()))
            });
        }
        let page = if let Some(page) = chosen {
            page
        } else {
            let page = scope
                .refresh(&call)
                .await?
                .into_iter()
                .next()
                .ok_or_else(|| refused("tab_unavailable"))?;
            lane.selected
                .lock()
                .expect("selection lock")
                .replace(page.clone());
            page
        };
        let page_lane = lock_in_epoch(&page.lane, &call).await?;
        if let Some(prior) = prior_wait.as_ref() {
            prior.check(&page)?;
        }
        if !scope.visible(&page) {
            return Err(refused("tab_unavailable"));
        }
        page.take_reference_owner(lane.owner, scope.id);
        let uses_dialog = kind == BrowserTool::Dialog
            || kind == BrowserTool::Cdp && args["method"] == "Page.handleJavaScriptDialog";
        if page.input_cleanup().is_some() && kind == BrowserTool::Observe {
            reconcile_input(&call, &page, false).await?;
        } else if page.input_cleanup().is_some()
            && !uses_dialog
            && matches!(
                kind,
                BrowserTool::Navigate
                    | BrowserTool::Act
                    | BrowserTool::Files
                    | BrowserTool::Resize
                    | BrowserTool::Js
                    | BrowserTool::Cdp
            )
        {
            return Err(refused("browser_input_cleanup_required"));
        }
        let session = if uses_dialog {
            page.attach_dialog(&call).await?
        } else {
            if page.dialog().is_some() {
                return Err(refused("browser_dialog_pending"));
            }
            page.attach(&call).await?
        };
        let pending_dialog = if uses_dialog { page.dialog() } else { None };
        let inspecting_dialog = kind == BrowserTool::Dialog && args["action"] == "inspect";
        if uses_dialog && !inspecting_dialog && pending_dialog.is_none() {
            return Err(refused("browser_dialog_unavailable"));
        }
        let document = page.revision();
        expected.get_or_insert_with(|| (page.clone(), document, page.origin()));
        let page_call = PageCall {
            call: &call,
            page: page.clone(),
            session: session.clone(),
            document,
            bound_document: None,
            bound_frame: None,
        };
        if kind == BrowserTool::Wait {
            if prior_wait.is_none() {
                let document = page.document_target(&session)?;
                let frame = match args["condition"]["kind"].as_str() {
                    Some("url") => None,
                    Some("element") if args["condition"]["target"]["kind"] == "ref" => Some(
                        page_call
                            .element(lane, &args["condition"]["target"])
                            .await?
                            .frame_target()
                            .clone(),
                    ),
                    _ => Some(page.frame_target(index(
                        &args["condition"]["target"],
                        "frame_index",
                        0,
                    ))?),
                };
                **prior_wait = Some(WaitTarget {
                    page: page.clone(),
                    document,
                    frame,
                });
            }
            let target = prior_wait.as_ref().expect("prepared wait");
            target.check(&page)?;
            let WaitTarget {
                document, frame, ..
            } = target.clone();
            let target = json!({"runtime":runtime.id.to_string(),"scope":scope.id.to_string(),"control_epoch":call.epoch,
                "page":page.id,"page_session":document.session,"document":document.revision,"origin":document.origin,
                "main_document":document.main_document.map(|document| document.to_string()),
                "frame":frame.as_ref().map(|frame| &frame.id), "frame_session":frame.as_ref().map(|frame| &frame.session),
                "frame_document":frame.as_ref().map(|frame| frame.document.to_string())});
            drop((page_lane, binding_lane));
            call.effect = begin_effect(&call, policy, kind, args, target, frontier_started).await?;
            call.consume_reads = true;
            let _binding = lock_in_epoch(&lane.serial, &call).await?;
            let _page = lock_in_epoch(&page.lane, &call).await?;
            let page_call = PageCall {
                call: &call,
                page: page.clone(),
                session,
                document: document.revision,
                bound_document: Some(document),
                bound_frame: frame,
            };
            return poll(page_call, lane, args, *wait).await;
        }
        let mut normalized = args.clone();
        let focus_only = kind == BrowserTool::Act
            && args["action"]["kind"] == "press"
            && args["action"]["target"].is_null();
        let mut staged = None;
        let mut bound_frame = None;
        let mut _approved_binding = None;
        let mut _approved_page = None;
        if policy.approve.is_some()
            || policy.begin_effect.is_some()
            || kind == BrowserTool::Files && args.get("objects").is_some()
        {
            let stamp = Stamp::new(page.clone(), call.epoch);
            let action_target = args.pointer("/action/target");
            let fixed_element = if focus_only {
                Some(focused_element(&page_call).await?)
            } else if let Some(target) = action_target.filter(|target| target["kind"] != "visual") {
                Some(page_call.element(lane, target).await?)
            } else if let Some(reference) = args["ref"].as_str() {
                Some(
                    page_call
                        .element(lane, &json!({"kind":"ref","ref":reference}))
                        .await?,
                )
            } else {
                None
            };
            let mut stamp = fixed_element.as_ref().map_or_else(
                || {
                    if matches!(
                        kind,
                        BrowserTool::Observe | BrowserTool::Read | BrowserTool::Js
                    ) {
                        let frame = page.frame_target(index(args, "frame_index", 0))?;
                        bound_frame = Some(frame.clone());
                        stamp.in_frame(frame)
                    } else {
                        Ok(stamp)
                    }
                },
                |element| Ok(element.stamp.clone()),
            )?;
            let frame = stamp.frame.as_ref().map(|(frame, _)| frame);
            let frame_origin = frame.cloned();
            let current_origin = || match &frame_origin {
                Some(frame) => page.frame_origin(frame),
                None => page.origin(),
            };
            let origin = current_origin();
            let mut target = json!({
                "runtime":runtime.id.to_string(), "scope":scope.id.to_string(), "control_epoch":call.epoch,
                "page":page.id, "page_session":session, "document":stamp.document, "origin":origin,
                "node":fixed_element.as_ref().map(|element| element.node), "frame":frame.map(|frame| &frame.id),
                "frame_session":frame.map(|frame| &frame.session), "frame_document":frame.map(|frame| frame.document.to_string()),
                "dialog":pending_dialog.as_ref().map(|dialog| dialog.id.to_string()),
            });
            if let Some(visual) = action_target.filter(|target| target["kind"] == "visual") {
                let screenshot = lane
                    .refs
                    .lock()
                    .expect("browser refs lock")
                    .screenshots
                    .get(string(visual, "screenshot"))
                    .map(|entry| entry.value.clone())
                    .ok_or_else(|| refused("screenshot_unavailable"))?;
                stamp = screenshot.stamp;
                target["geometry"] = json!({"viewport":screenshot.viewport,"clip":screenshot.clip,"visual_revision":stamp.visual});
            }
            if kind == BrowserTool::Files {
                let element = fixed_element
                    .as_ref()
                    .ok_or_else(|| refused("browser_file_input_unavailable"))?;
                if node_state(&page_call, element).await?["file_input"] != true {
                    return Err(refused("browser_file_input_unavailable"));
                }
            }
            drop(page_lane);
            drop(binding_lane);
            let origin = origin.unwrap_or_default();
            let same_origin = || current_origin().unwrap_or_default() == origin;
            let objects = args["objects"].as_array().map(|objects| {
                objects
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            });
            let mut plan = None;
            if let Some(objects) = &objects {
                let BrowserFilePolicy::StagedObjects(adapter) = &binding.files else {
                    return Err(refused("browser_upload_source_invalid"));
                };
                let planner = policy
                    .plan_objects
                    .as_ref()
                    .filter(|_| {
                        !origin.is_empty() && origin != "null" && adapter.allows(&origin, objects)
                    })
                    .ok_or_else(|| refused("browser_upload_denied"))?;
                let prepared = bounded(&call, planner(objects.clone(), origin.clone())).await??;
                target["objects"] = prepared.evidence.clone();
                plan = Some(prepared);
            } else if kind == BrowserTool::Files {
                host_paths(&binding.files, args, &origin)?;
            }
            call.effect = begin_effect(&call, policy, kind, args, target, frontier_started).await?;
            if let Some(plan) = plan {
                let BrowserFilePolicy::StagedObjects(adapter) = &binding.files else {
                    unreachable!("planned staged upload");
                };
                let check: Current = {
                    let stamp = stamp.clone();
                    let page = page.clone();
                    let call = call.clone();
                    let origin = origin.clone();
                    let frame = frame_origin.clone();
                    let adapter = adapter.clone();
                    let objects = objects.expect("planned staged sources");
                    let source_current = plan.current.clone();
                    Arc::new(move || {
                        let control = call.runtime.control.current();
                        !call.cancel.is_cancelled()
                            && Instant::now() < call.deadline
                            && control.state == ControlState::Automated
                            && stamp.matches(&page, control.epoch)
                            && call.scope.visible(&page)
                            && frame
                                .as_ref()
                                .map_or_else(|| page.origin(), |frame| page.frame_origin(frame))
                                .as_deref()
                                == Some(origin.as_str())
                            && call.authorize.as_ref().is_none_or(|authorize| authorize())
                            && source_current()
                            && adapter.allows(&origin, &objects)
                            && call.check_effect(false).is_ok()
                    })
                };
                if !check() {
                    return Err(refused("browser_upload_denied"));
                }
                let bytes = bounded(&call, (plan.load)(check.clone())).await??;
                for object in &bytes {
                    object.validate()?;
                }
                let count = bytes.len();
                let adapter = adapter.clone();
                let leases = scope.uploads.clone();
                let (tx, rx) = tokio::sync::oneshot::channel();
                // Staging can finish after the caller leaves. Transfer cleanup to
                // the Host scope before handing any result back to the waiter.
                tokio::spawn(async move {
                    if !check() {
                        let _ = tx.send(Err(refused("browser_upload_denied")));
                        return;
                    }
                    let result = adapter.stage(bytes).await.map(|staged| {
                        let paths = staged.browser_host_paths.clone();
                        let id = leases.retain(staged);
                        Staged {
                            id,
                            paths,
                            current: plan.current,
                            leases,
                            possibly_sent: Arc::default(),
                        }
                    });
                    let _ = tx.send(result);
                });
                staged = Some(
                    bounded(&call, rx)
                        .await?
                        .map_err(|_| refused("browser_staging_unavailable"))??,
                );
                if staged.as_ref().is_some_and(|lease| {
                    lease.paths.len() != count
                        || lease.paths.iter().any(|path| !absolute_path(path))
                }) {
                    return Err(refused("browser_staging_invalid"));
                }
            }
            _approved_binding = Some(lock_in_epoch(&lane.serial, &call).await?);
            _approved_page = Some(lock_in_epoch(&page.lane, &call).await?);
            if !stamp.matches(&page, runtime.control.current().epoch)
                || !same_origin()
                || !scope.visible(&page)
                || lane
                    .selected
                    .lock()
                    .expect("selection lock")
                    .as_ref()
                    .is_none_or(|selected| !Arc::ptr_eq(selected, &page))
            {
                return Err(refused("reference_unavailable"));
            }
            if let Some(element) = fixed_element.filter(|_| action_target.is_some() || focus_only) {
                let reference = lane
                    .refs
                    .lock()
                    .expect("browser refs lock")
                    .element(element);
                normalized["action"]["target"] = json!({"kind":"ref","ref":reference});
            }
        }
        call.consume_reads = matches!(
            kind,
            BrowserTool::Observe | BrowserTool::Read | BrowserTool::Wait | BrowserTool::Screenshot
        );
        let page_call = PageCall {
            call: &call,
            page: page.clone(),
            session,
            document,
            bound_document: None,
            bound_frame,
        };
        let args = &normalized;
        match kind {
            BrowserTool::Observe | BrowserTool::Read => inspect(&page_call, lane, kind, args).await,
            BrowserTool::Wait => unreachable!("polling has its own bound effect"),
            BrowserTool::Act => act(&page_call, lane, &args["action"], focus_only).await,
            BrowserTool::Navigate => navigate(&page_call, args).await,
            BrowserTool::Dialog if inspecting_dialog => page_call.call.local(|| {
                if !scope.visible(&page) {
                    return Err(refused("browser_dialog_unavailable"));
                }
                page.inspect_dialog(
                    lane.owner,
                    page_call.document,
                    &page_call.session,
                    pending_dialog.as_ref().map(|dialog| dialog.id),
                    |found| {
                        call.check_effect(true)?;
                        Ok(BrowserOutput::local(
                            json!({"dialog":found.map(|dialog| &dialog.details)}),
                        ))
                    },
                )
            }),
            BrowserTool::Dialog => dialog(&page_call, args, pending_dialog.as_ref()).await,
            BrowserTool::Screenshot => screenshot(&page_call, lane, args).await,
            BrowserTool::Resize => resize(&page_call, args).await,
            BrowserTool::Files => {
                upload(&page_call, lane, &binding.files, args, staged.as_ref()).await
            }
            BrowserTool::Js => page_call
                .evaluate(0, string(args, "expression"), true)
                .await
                .map(|value| BrowserOutput::ok(json!({"value":value}))),
            BrowserTool::Cdp => raw(&page_call, args, pending_dialog.as_ref()).await,
            BrowserTool::Tabs => unreachable!("tabs handled before page selection"),
        }
    }
}

async fn begin_effect(
    call: &DispatchScope,
    policy: &CallPolicy,
    kind: BrowserTool,
    arguments: &Value,
    target: Value,
    frontier_started: &mut bool,
) -> Result<Option<Arc<EffectFence>>, BrowserError> {
    if let Some(approve) = &policy.approve {
        let mut control = call.runtime.control.subscribe();
        tokio::select! {
            biased;
            error = epoch_changed(call, &mut control) => return Err(error),
            reviewed = review(call, approve, kind, arguments.clone(), target.clone()) => reviewed?,
        }
    }
    call.local(|| Ok(()))?;
    *frontier_started = true;
    let Some(begin) = &policy.begin_effect else {
        return Ok(None);
    };
    bounded(
        call,
        begin(EffectPlan {
            arguments: arguments.clone(),
            target,
            approved: policy.approve.is_some(),
        }),
    )
    .await?
    .map(|effect| Some(Arc::new(effect)))
}

async fn bounded<T>(
    call: &DispatchScope,
    work: impl std::future::Future<Output = T>,
) -> Result<T, BrowserError> {
    tokio::select! {
        biased;
        () = call.cancel.cancelled() => Err(refused("browser_cancelled")),
        () = call.scope.closed.cancelled() => Err(refused("browser_scope_closed")),
        () = tokio::time::sleep_until(call.deadline) => Err(refused("browser_deadline")),
        result = work => Ok(result),
    }
}

async fn review(
    call: &DispatchScope,
    approve: &Arc<Approve>,
    kind: BrowserTool,
    args: Value,
    target: Value,
) -> Result<(), BrowserError> {
    if bounded(call, approve(kind, args, target)).await? {
        Ok(())
    } else {
        Err(refused("browser_approval_denied"))
    }
}

struct Staged {
    id: Uuid,
    paths: Vec<String>,
    current: Current,
    leases: Arc<super::uploads::UploadLeases>,
    possibly_sent: Arc<AtomicBool>,
}
impl Drop for Staged {
    fn drop(&mut self) {
        if !self.possibly_sent.load(Ordering::Acquire) {
            let leases = self.leases.clone();
            let id = self.id;
            tokio::spawn(async move {
                let _ = leases.release(id).await;
            });
        }
    }
}

async fn epoch_changed(
    call: &DispatchScope,
    control: &mut tokio::sync::watch::Receiver<super::human_control::ControlSnapshot>,
) -> BrowserError {
    let _ = control
        .wait_for(|current| current.state != ControlState::Automated || current.epoch != call.epoch)
        .await;
    refused(if call.runtime.control_state() == ControlState::Retired {
        "browser_disconnected"
    } else {
        "human_control"
    })
}

async fn lock_in_epoch<'a>(
    lane: &'a tokio::sync::Mutex<()>,
    call: &DispatchScope,
) -> Result<tokio::sync::MutexGuard<'a, ()>, BrowserError> {
    let mut control = call.runtime.control.subscribe();
    tokio::select! {
        biased;
        error = epoch_changed(call, &mut control) => Err(error),
        result = lock(lane, call.deadline, &call.cancel, &call.scope.closed) => result,
    }
}

async fn lock<'a>(
    lane: &'a tokio::sync::Mutex<()>,
    deadline: Instant,
    cancel: &CancellationToken,
    closed: &CancellationToken,
) -> Result<tokio::sync::MutexGuard<'a, ()>, BrowserError> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(refused("browser_cancelled")),
        () = closed.cancelled() => Err(refused("browser_scope_closed")),
        () = tokio::time::sleep_until(deadline) => Err(refused("browser_deadline")),
        lane = lane.lock() => Ok(lane),
    }
}

async fn tabs(
    call: &DispatchScope,
    lane: &Lane,
    args: &Value,
    target: Option<&(Arc<Page>, DocumentTarget)>,
) -> Result<BrowserOutput, BrowserError> {
    let owner = lane.owner;
    let scope = &call.scope;
    match string(args, "action") {
        "list" => {
            let pages = scope.refresh(call).await?;
            let offset = index(args, "offset", 0).min(pages.len());
            let end = offset
                .saturating_add(index(args, "limit", 100).min(200))
                .min(pages.len());
            let selected = lane.selected.lock().expect("selection lock").clone();
            let mut handles = lane.refs.lock().expect("browser refs lock");
            let tabs = pages[offset..end]
                .iter()
                .map(|page| {
                    let mut body = page.describe();
                    body["tab"] = json!(handles.tab(page.clone(), call.epoch));
                    body["selected"] = json!(
                        selected
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(page, current))
                    );
                    body
                })
                .collect::<Vec<_>>();
            Ok(BrowserOutput::ok(
                json!({"tabs":tabs,"omitted":pages.len()-end,"next":(end < pages.len()).then_some(end)}),
            ))
        }
        "new" => {
            let url = args["url"].as_str().unwrap_or("about:blank");
            allowed_url(url)?;
            let page = scope.create(call, url).await?;
            let tab = lane
                .refs
                .lock()
                .expect("browser refs lock")
                .tab(page.clone(), call.epoch);
            if let Some(old) = lane
                .selected
                .lock()
                .expect("selection lock")
                .replace(page.clone())
            {
                old.invalidate();
            }
            page.take_reference_owner(owner, scope.id);
            Ok(BrowserOutput::ok(
                json!({"tab":tab,"verification":"verified"}),
            ))
        }
        "select" | "close" => {
            let (page, document) = target.expect("prepared tab target");
            let _page_lane = lock_in_epoch(&page.lane, call).await?;
            if !Arc::ptr_eq(page, &tab_page(lane, call, string(args, "tab"))?) {
                return Err(refused("tab_unavailable"));
            }
            if !scope.visible(page) {
                return Err(refused("tab_unavailable"));
            }
            if args["action"] == "close" {
                scope.close_page(call, page, Some(document)).await?;
                let mut selection = lane.selected.lock().expect("selection lock");
                if selection
                    .as_ref()
                    .is_some_and(|selected| Arc::ptr_eq(selected, page))
                {
                    *selection = None;
                }
                Ok(BrowserOutput::ok(json!({"verification":"verified"})))
            } else {
                call.local(|| {
                    let previous = page.select(scope, owner, document, || {
                        call.check_effect(true)?;
                        Ok(lane
                            .selected
                            .lock()
                            .expect("selection lock")
                            .replace(page.clone()))
                    })?;
                    if let Some(old) = previous.filter(|old| !Arc::ptr_eq(old, page)) {
                        old.invalidate();
                    }
                    Ok(BrowserOutput::local(
                        json!({"tab":args["tab"],"verification":"verified"}),
                    ))
                })
            }
        }
        _ => unreachable!("validated tab operation"),
    }
}

fn tab_page(lane: &Lane, call: &DispatchScope, handle: &str) -> Result<Arc<Page>, BrowserError> {
    lane.refs
        .lock()
        .expect("browser refs lock")
        .tabs
        .get(handle)
        .filter(|entry| entry.value.1 == call.epoch && call.scope.visible(&entry.value.0))
        .map(|entry| entry.value.0.clone())
        .ok_or_else(|| refused("tab_unavailable"))
}

struct PageCall<'a> {
    call: &'a DispatchScope,
    page: Arc<Page>,
    session: Arc<str>,
    document: u64,
    bound_document: Option<DocumentTarget>,
    bound_frame: Option<FrameTarget>,
}
impl PageCall<'_> {
    async fn send(&self, method: &str, params: Value, mutate: bool) -> Result<Value, BrowserError> {
        self.send_to(None, method, params, mutate).await
    }

    async fn send_to(
        &self,
        frame: Option<&FrameTarget>,
        method: &str,
        params: Value,
        mutate: bool,
    ) -> Result<Value, BrowserError> {
        self.call
            .command(
                method,
                params,
                CommandTarget {
                    session: Some(
                        frame.map_or_else(|| self.session.clone(), |frame| frame.session.clone()),
                    ),
                    page: Some(self.page.clone()),
                    page_revision: Some(self.document),
                    document: self.bound_document.clone(),
                    frame: frame.cloned(),
                    mutation: mutate,
                    ..CommandTarget::default()
                },
            )
            .await
    }

    async fn send_input(
        &self,
        method: &str,
        params: Value,
        frame: Option<&FrameTarget>,
        visual_revision: Option<u64>,
    ) -> Result<Value, BrowserError> {
        self.call
            .command(
                method,
                params,
                CommandTarget {
                    session: Some(self.session.clone()),
                    page: Some(self.page.clone()),
                    page_revision: Some(self.document),
                    document: self.bound_document.clone(),
                    frame: frame.cloned(),
                    visual_revision,
                    mutation: true,
                    ..CommandTarget::default()
                },
            )
            .await
    }

    async fn frame_target(&self, frame: usize) -> Result<FrameTarget, BrowserError> {
        let target = self.page.frame_target(frame)?;
        if self
            .bound_frame
            .as_ref()
            .is_some_and(|bound| *bound != target)
        {
            return Err(refused("reference_unavailable"));
        }
        if target.session != self.session {
            self.page
                .enable_session(self.call, &target.session, false)
                .await?;
        }
        let current = self.page.frame_target(frame)?;
        if self.document != self.page.revision()
            || self.bound_frame.as_ref().map_or_else(
                || target.id != current.id || target.session != current.session,
                |bound| *bound != current,
            )
        {
            return Err(refused("reference_unavailable"));
        }
        Ok(current)
    }

    async fn isolated_world(&self, frame: &FrameTarget) -> Result<i64, BrowserError> {
        let world = self
            .send_to(
                Some(frame),
                "Page.createIsolatedWorld",
                json!({"frameId":frame.id,"worldName":"owlagent-inspection"}),
                false,
            )
            .await?;
        world["executionContextId"]
            .as_i64()
            .ok_or_else(|| refused("browser_frame_unavailable"))
    }

    async fn evaluate(
        &self,
        frame: usize,
        expression: &str,
        mutate: bool,
    ) -> Result<Value, BrowserError> {
        let mut params = json!({"expression":expression,"awaitPromise":true,"returnByValue":true,"timeout":10000,"disableBreaks":true});
        let target = self.frame_target(frame).await?;
        if mutate {
            params["uniqueContextId"] = json!(self.page.frame_context(&target)?);
            params["serializationOptions"] = json!({"serialization":"deep","maxDepth":32});
        } else {
            params["contextId"] = json!(self.isolated_world(&target).await?);
        }
        let response = self
            .send_to(Some(&target), "Runtime.evaluate", params, mutate)
            .await?;
        if !mutate || response.get("exceptionDetails").is_some() {
            return runtime_value(&response);
        }
        let remote = &response["result"];
        let parsed = strict_json(&remote["deepSerializedValue"], 32)
            .ok_or_else(|| BrowserError::dispatched("browser_non_json_result"));
        if let Some(id) = remote["objectId"].as_str() {
            let _ = self
                .send_to(
                    Some(&target),
                    "Runtime.releaseObject",
                    json!({"objectId":id}),
                    false,
                )
                .await;
        }
        parsed
    }

    async fn ax(&self, frame: &FrameTarget) -> Result<Vec<Value>, BrowserError> {
        let result = self
            .send_to(
                Some(frame),
                "Accessibility.getFullAXTree",
                json!({"frameId":frame.id}),
                false,
            )
            .await?;
        result
            .get("nodes")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| BrowserError::dispatched("browser_cdp_invalid_message"))
    }

    async fn element(&self, lane: &Lane, target: &Value) -> Result<Element, BrowserError> {
        match string(target, "kind") {
            "ref" => {
                let refs = lane.refs.lock().expect("browser refs lock");
                refs.elements
                    .get(string(target, "ref"))
                    .filter(|handle| handle.value.stamp.matches(&self.page, self.call.epoch))
                    .map(|handle| handle.value.clone())
                    .ok_or_else(|| refused("reference_unavailable"))
            }
            "locator" => {
                if ["role", "name", "text"]
                    .into_iter()
                    .all(|key| string(target, key).is_empty())
                {
                    return Err(refused("browser_locator_required"));
                }
                let frame = index(target, "frame_index", 0);
                let frame_target = self.frame_target(frame).await?;
                let stamp = Stamp::new(self.page.clone(), self.call.epoch)
                    .in_frame(frame_target.clone())?;
                let nodes = self.ax(&frame_target).await?;
                let mut matches = nodes
                    .iter()
                    .filter(|node| matches_ax(node, target))
                    .filter_map(|node| node["backendDOMNodeId"].as_i64());
                let node = matches
                    .next()
                    .ok_or_else(|| refused("reference_unavailable"))?;
                if matches.any(|other| other != node) {
                    return Err(refused("browser_locator_ambiguous"));
                }
                if !stamp.matches(&self.page, self.call.epoch) {
                    return Err(refused("reference_unavailable"));
                }
                Ok(Element { stamp, node, frame })
            }
            _ => Err(refused("reference_unavailable")),
        }
    }

    async fn node_js(
        &self,
        element: &Element,
        function: &str,
        args: Vec<Value>,
        mutate: bool,
    ) -> Result<Value, BrowserError> {
        let frame = element.frame_target();
        let context = self.isolated_world(frame).await?;
        let result = self
            .send_to(
                Some(frame),
                "DOM.resolveNode",
                json!({"backendNodeId":element.node,"executionContextId":context}),
                false,
            )
            .await?;
        let object = result
            .pointer("/object/objectId")
            .and_then(Value::as_str)
            .ok_or_else(|| refused("reference_unavailable"))?;
        let parameters = args
            .into_iter()
            .map(|value| json!({"value":value}))
            .collect::<Vec<_>>();
        let result = self.send_to(Some(frame), "Runtime.callFunctionOn", json!({"objectId":object,"functionDeclaration":function,"arguments":parameters,"returnByValue":true,"awaitPromise":false}), mutate).await;
        let _ = self
            .send_to(
                Some(frame),
                "Runtime.releaseObject",
                json!({"objectId":object}),
                false,
            )
            .await;
        runtime_value(&result?)
    }
}

fn runtime_value(result: &Value) -> Result<Value, BrowserError> {
    if result.get("exceptionDetails").is_some() {
        return Err(BrowserError::dispatched("browser_js_failed"));
    }
    let remote = &result["result"];
    if remote.get("unserializableValue").is_some() {
        return Err(BrowserError::dispatched("browser_non_json_result"));
    }
    remote
        .get("value")
        .cloned()
        .ok_or_else(|| BrowserError::dispatched("browser_non_json_result"))
}

fn strict_json(node: &Value, depth: usize) -> Option<Value> {
    let value = &node["value"];
    Some(match node["type"].as_str()? {
        "null" => Value::Null,
        "number" if value.is_number() => value.clone(),
        "boolean" if value.is_boolean() => value.clone(),
        "string" if value.is_string() => value.clone(),
        "array" if depth > 0 => Value::Array(
            value
                .as_array()?
                .iter()
                .map(|node| strict_json(node, depth - 1))
                .collect::<Option<_>>()?,
        ),
        "object" if depth > 0 => {
            let mut out = Map::new();
            for pair in value.as_array()? {
                let [key, node] = pair.as_array()?.as_slice() else {
                    return None;
                };
                if out
                    .insert(key.as_str()?.to_owned(), strict_json(node, depth - 1)?)
                    .is_some()
                {
                    return None;
                }
            }
            Value::Object(out)
        }
        _ => return None,
    })
}

fn matches_ax(node: &Value, filters: &Value) -> bool {
    let role = node["role"]["value"].as_str().unwrap_or_default();
    let name = node["name"]["value"].as_str().unwrap_or_default();
    node["ignored"] != true
        && filters["role"].as_str().is_none_or(|filter| role == filter)
        && filters["name"].as_str().is_none_or(|filter| name == filter)
        && filters["text"]
            .as_str()
            .is_none_or(|filter| name.contains(filter))
}

fn capped(value: &Value, max: usize) -> String {
    value
        .as_str()
        .unwrap_or_default()
        .chars()
        .take(max)
        .collect()
}

async fn inspect(
    call: &PageCall<'_>,
    lane: &Lane,
    kind: BrowserTool,
    args: &Value,
) -> Result<BrowserOutput, BrowserError> {
    let requested_frame = index(args, "frame_index", 0);
    let stamp = Stamp::new(call.page.clone(), call.call.epoch);
    let page = call.page.describe();
    let offset = index(args, "offset", 0);
    let limit = index(args, "limit", 100).min(200);
    let subtree = if let Some(reference) = args["ref"].as_str() {
        Some(
            call.element(lane, &json!({"kind":"ref","ref":reference}))
                .await?,
        )
    } else {
        None
    };
    let frame = subtree
        .as_ref()
        .map_or(requested_frame, |element| element.frame);
    let frame_target = if let Some(element) = &subtree {
        let target = element.frame_target();
        if args.get("frame_index").is_some() && call.page.frame_target(requested_frame)? != *target
        {
            return Err(refused("reference_unavailable"));
        }
        target.clone()
    } else {
        call.frame_target(frame).await?
    };
    let stamp = stamp.in_frame(frame_target.clone())?;
    if kind == BrowserTool::Read {
        let slice = ReadSlice {
            frame,
            offset,
            limit: limit.min(40),
            kind: args["kind"].as_str().unwrap_or("text"),
        };
        return read_rendered(call, lane, slice, subtree.as_ref(), stamp).await;
    }
    let nodes = if let Some(element) = subtree {
        call.send_to(
            Some(&frame_target),
            "Accessibility.getPartialAXTree",
            json!({"backendNodeId":element.node,"fetchRelatives":true}),
            false,
        )
        .await?["nodes"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    } else {
        call.ax(&frame_target).await?
    };
    let viewport = viewport(call).await?;
    if !stamp.matches(&call.page, call.call.epoch) {
        return Err(refused("reference_unavailable"));
    }
    let mut handles = lane.refs.lock().expect("browser refs lock");
    if offset == 0 {
        handles.elements.clear();
    }
    let matches: Vec<_> = nodes.iter().filter(|node| matches_ax(node, args)).collect();
    let end = offset.saturating_add(limit).min(matches.len());
    let rows = matches[offset.min(end)..end].iter().map(|node| {
        let role = capped(&node["role"]["value"], 100);
        let protected = role == "textbox" || role == "searchbox";
        let states = node["properties"].as_array().into_iter().flatten().filter_map(|property| {
            let name = property["name"].as_str()?;
            matches!(name,"disabled" | "checked" | "focused" | "expanded" | "selected" | "editable" | "required" | "readonly").then(|| (name.to_owned(), property["value"]["value"].clone()))
        }).collect::<Map<_,_>>();
        let reference = node["backendDOMNodeId"].as_i64().map(|node| handles.element(Element { stamp: stamp.clone(), node, frame }));
        json!({"ref":reference,"role":role,"name":capped(&node["name"]["value"],512),"value":if protected { None } else { node["value"]["value"].as_str().map(|s| s.chars().take(256).collect::<String>()) },"states":states,"frame_index":frame})
    }).collect::<Vec<_>>();
    Ok(BrowserOutput::ok(
        json!({"elements":rows,"viewport":viewport,"page":page,"frame_index":frame,"omitted":matches.len()-end,"next":(end<matches.len()).then_some(end)}),
    ))
}

struct ReadSlice<'a> {
    frame: usize,
    offset: usize,
    limit: usize,
    kind: &'a str,
}

const READ_RENDERED: &str = r"function(root, kind, offset, limit) {
    if (root.nodeType === 9) root = root.body;
    if (!root || !root.isConnected) return null;
    const range = (length) => { const end = Math.min(offset + limit, length); return {omitted:length-end,next:end < length ? end : null}; };
    if (kind === 'text') {
        const lines = (root.innerText || '').slice(0, 200000).split('\n').filter(Boolean);
        const result = [];
        result.data = {...range(lines.length), items:lines.slice(offset, offset+limit).map(text => ({text:text.slice(0,1200)}))};
        return result;
    }
    const selector = {links:'a[href]',tables:'tr',forms:'input,textarea,select,button'}[kind];
    const candidates = root.querySelectorAll(selector);
    const nodes = [];
    let count = 0;
    for (let i = 0; i < Math.min(candidates.length,5000); i++) {
        const el = candidates[i];
        if (!el.getClientRects().length || getComputedStyle(el).visibility !== 'visible') continue;
        if (count >= offset && nodes.length < limit) nodes.push(el);
        count++;
    }
    nodes.data = {...range(count), scan_limited:candidates.length > 5000, items:nodes.map(el => {
        if (kind === 'links') return {text:el.innerText.slice(0,512),url:el.href.slice(0,512)};
        if (kind === 'tables') return {cells:Array.from(el.cells).slice(0,20).map(cell => ({header:cell.tagName === 'TH',text:cell.innerText.slice(0,60)}))};
        return {name:(el.name || '').slice(0,120), type:el.type, value:el.type === 'password' || el.type === 'file' ? null : String(el.value || '').slice(0,1000), disabled:!!el.disabled, checked:!!el.checked};
    })};
    return nodes;
}";

async fn read_rendered(
    call: &PageCall<'_>,
    lane: &Lane,
    slice: ReadSlice<'_>,
    subtree: Option<&Element>,
    stamp: Stamp,
) -> Result<BrowserOutput, BrowserError> {
    if !matches!(slice.kind, "text" | "links" | "tables" | "forms") {
        return Err(refused("browser_arguments_invalid"));
    }
    let frame = &stamp.frame.as_ref().expect("read is scoped to a frame").0;
    let context = call.isolated_world(frame).await?;
    let group = format!("owlagent-read-{}", Uuid::new_v4());
    let result = read_remote(call, frame, context, &group, &slice, subtree).await;
    let _ = call
        .send_to(
            Some(frame),
            "Runtime.releaseObjectGroup",
            json!({"objectGroup":group}),
            false,
        )
        .await;
    let (mut data, nodes) = result?;
    if !stamp.matches(&call.page, call.call.epoch) {
        return Err(refused("reference_unavailable"));
    }
    let mut handles = lane.refs.lock().expect("browser refs lock");
    if let Some(items) = data["items"].as_array_mut() {
        for (index, node) in nodes {
            if let Some(row) = items.get_mut(index) {
                row["ref"] = json!(handles.element(Element {
                    stamp: stamp.clone(),
                    node,
                    frame: slice.frame
                }));
            }
        }
    }
    data["frame_index"] = json!(slice.frame);
    Ok(BrowserOutput::ok(data))
}

async fn read_remote(
    call: &PageCall<'_>,
    frame: &FrameTarget,
    context: i64,
    group: &str,
    slice: &ReadSlice<'_>,
    subtree: Option<&Element>,
) -> Result<(Value, BTreeMap<usize, i64>), BrowserError> {
    let function = format!(
        "function(kind,offset,limit) {{ return ({READ_RENDERED})(this,kind,offset,limit); }}"
    );
    let result = if let Some(element) = subtree {
        let remote = call.send_to(Some(frame), "DOM.resolveNode", json!({"backendNodeId":element.node,"executionContextId":context,"objectGroup":group}), false).await?;
        let object = remote_object(&remote["object"])?;
        call.send_to(Some(frame), "Runtime.callFunctionOn", json!({"objectId":object,"functionDeclaration":function,"arguments":[{"value":slice.kind},{"value":slice.offset},{"value":slice.limit}],"objectGroup":group}), false).await?
    } else {
        let expression = format!(
            "({function}).call(document,{},{},{})",
            json!(slice.kind),
            slice.offset,
            slice.limit
        );
        call.send_to(Some(frame), "Runtime.evaluate", json!({"expression":expression,"contextId":context,"objectGroup":group,"timeout":10000}), false).await?
    };
    let object = remote_object(&result["result"])?;
    let props = call
        .send_to(
            Some(frame),
            "Runtime.getProperties",
            json!({"objectId":object,"ownProperties":true}),
            false,
        )
        .await?;
    let props = props["result"]
        .as_array()
        .ok_or_else(|| refused("reference_unavailable"))?;
    let data = props
        .iter()
        .find(|prop| prop["name"] == "data")
        .ok_or_else(|| refused("reference_unavailable"))?;
    let object = remote_object(&data["value"])?;
    let data = runtime_value(&call.send_to(Some(frame), "Runtime.callFunctionOn", json!({"objectId":object,"functionDeclaration":"function() { return this; }","returnByValue":true}), false).await?)?;
    let nodes = futures_util::future::try_join_all(props.iter().filter_map(|prop| {
        let index = prop["name"]
            .as_str()?
            .parse::<usize>()
            .ok()
            .filter(|index| *index < slice.limit)?;
        Some(async move {
            let object = remote_object(&prop["value"])?;
            let node = call
                .send_to(
                    Some(frame),
                    "DOM.describeNode",
                    json!({"objectId":object}),
                    false,
                )
                .await?;
            let backend = node["node"]["backendNodeId"]
                .as_i64()
                .ok_or_else(|| refused("reference_unavailable"))?;
            Ok::<_, BrowserError>((index, backend))
        })
    }))
    .await?;
    Ok((data, nodes.into_iter().collect()))
}

fn remote_object(value: &Value) -> Result<&str, BrowserError> {
    value["objectId"]
        .as_str()
        .ok_or_else(|| refused("reference_unavailable"))
}

fn recheck_wait(call: &PageCall<'_>, lane: &Lane) -> Result<(), BrowserError> {
    if !call.page.matches_document(
        call.bound_document.as_ref().expect("wait document"),
        call.bound_frame.is_some(),
    ) || !call.call.scope.visible(&call.page)
        || call
            .bound_frame
            .as_ref()
            .is_some_and(|frame| call.page.frame_observations(frame).is_none())
        || lane
            .selected
            .lock()
            .expect("selection lock")
            .as_ref()
            .is_none_or(|page| !Arc::ptr_eq(page, &call.page))
    {
        return Err(refused("reference_unavailable"));
    }
    call.call.check_yield()?;
    call.call.check_effect(false)
}

async fn poll_condition(
    call: &PageCall<'_>,
    lane: &Lane,
    condition: &Value,
) -> Result<bool, BrowserError> {
    Ok(match string(condition, "kind") {
        "url" => call.call.local(|| {
            call.call.check_effect(true)?;
            call.page.document_url_contains(
                call.bound_document.as_ref().expect("wait document"),
                string(condition, "text"),
            )
        })?,
        "load" => {
            let wanted = condition["state"].as_str().unwrap_or("complete");
            let state = call.evaluate(0, "document.readyState", false).await?;
            wanted == state || wanted == "interactive" && state == "complete"
        }
        "text" => {
            let needle = &condition["text"];
            let found = call
                .evaluate(
                    0,
                    &format!("(document.body?.innerText ?? '').includes({needle})"),
                    false,
                )
                .await?
                == true;
            found == condition["present"].as_bool().unwrap_or(true)
        }
        "element" => {
            let state = condition["state"].as_str().unwrap_or("visible");
            match call.element(lane, &condition["target"]).await {
                Ok(element) => {
                    let status = node_state(call, &element).await?;
                    match state {
                        "visible" => status["visible"] == true,
                        "hidden" => status["visible"] != true,
                        "enabled" => status["disabled"] != true,
                        "disabled" => status["disabled"] == true,
                        "checked" => status["checked"] == true,
                        "unchecked" => status["checked"] == false,
                        _ => return Err(refused("browser_arguments_invalid")),
                    }
                }
                Err(error)
                    if error == refused("reference_unavailable")
                        && condition["target"]["kind"] == "locator" =>
                {
                    state == "hidden"
                }
                Err(error) => return Err(error),
            }
        }
        _ => unreachable!("validated condition"),
    })
}

async fn poll(
    page: PageCall<'_>,
    lane: &Lane,
    args: &Value,
    wait: Option<&dyn BrowserWait>,
) -> Result<BrowserOutput, BrowserError> {
    let observation = wait.map(BrowserWait::observation);
    let yielded = wait.map_or_else(CancellationToken::new, BrowserWait::yield_token);
    let condition = &args["condition"];
    let mut control = page.call.runtime.control.subscribe();
    let mut dispatch = page.call.clone();
    dispatch.cancel = page.call.cancel.child_token();
    let evidence = Arc::new(Mutex::new(Dispatch::NotDispatched));
    dispatch.evidence = Some(evidence.clone());
    let call = PageCall {
        call: &dispatch,
        ..page
    };
    let (result, interrupted) = {
        let mut condition_met = std::pin::pin!(async {
            loop {
                if Instant::now() >= dispatch.deadline {
                    return Err(refused("browser_deadline"));
                }
                dispatch.local(|| recheck_wait(&call, lane))?;
                let found = poll_condition(&call, lane, condition).await?;
                dispatch.local(|| recheck_wait(&call, lane))?;
                if found {
                    return Ok(());
                }
                tokio::select! {
                    biased;
                    () = dispatch.cancel.cancelled() => return Err(refused("browser_cancelled")),
                    () = tokio::time::sleep_until((Instant::now() + Duration::from_millis(100)).min(dispatch.deadline)) => {},
                }
            }
        });
        let stop = tokio::select! {
            biased;
            () = yielded.cancelled() => Err("steering"),
            () = page.call.cancel.cancelled() => Err("browser_cancelled"),
            () = dispatch.scope.closed.cancelled() => Err("browser_scope_closed"),
            error = epoch_changed(&dispatch, &mut control) => Err(error.reason),
            result = &mut condition_met => Ok(result),
        };
        match stop {
            Ok(result) => (result, None),
            Err(reason) => {
                // Let CDP atomically withdraw an unsent command or report the
                // uncertainty of a send that already won. Dropping the poll
                // here would erase that evidence.
                dispatch.cancel.cancel();
                (condition_met.await, Some(reason))
            }
        }
    };
    let interrupted = if observation.is_some_and(|observation| !observation.resume()) {
        Some("steering")
    } else {
        interrupted
    };
    let completed = *evidence.lock().expect("browser wait evidence");
    let result = match (result, interrupted) {
        (Err(error), Some(reason)) => Err(BrowserError {
            dispatch: error.dispatch,
            reason,
        }),
        (Ok(()), Some(reason)) => Err(refused(reason)),
        (result, None) => result,
    };
    match result {
        Ok(()) => Ok(BrowserOutput::new(
            json!({"matched":true,"verification":"verified"}),
            completed,
        )),
        Err(error) => {
            let dispatch = if error.dispatch == Dispatch::Unknown || completed == Dispatch::Unknown
            {
                Dispatch::Unknown
            } else if error.dispatch == Dispatch::Dispatched || completed == Dispatch::Dispatched {
                Dispatch::Dispatched
            } else {
                Dispatch::NotDispatched
            };
            if error.reason == "browser_deadline" {
                Ok(BrowserOutput::new(
                    json!({"matched":false,"reason":error.reason}),
                    dispatch,
                ))
            } else {
                Err(BrowserError {
                    reason: error.reason,
                    dispatch,
                })
            }
        }
    }
}

fn allowed_url(url: &str) -> Result<(), BrowserError> {
    if url == "about:blank" {
        return Ok(());
    }
    let parsed = reqwest::Url::parse(url).map_err(|_| refused("browser_url_invalid"))?;
    if matches!(parsed.scheme(), "http" | "https")
        && parsed.host().is_some()
        && parsed.username().is_empty()
        && parsed.password().is_none()
    {
        Ok(())
    } else {
        Err(refused("browser_url_invalid"))
    }
}

async fn navigate(call: &PageCall<'_>, args: &Value) -> Result<BrowserOutput, BrowserError> {
    let result = match string(args, "action") {
        "goto" => {
            let url = string(args, "url");
            allowed_url(url)?;
            call.send("Page.navigate", json!({"url":url}), true).await?
        }
        "reload" => call.send("Page.reload", json!({}), true).await?,
        direction => {
            let history = call
                .send("Page.getNavigationHistory", json!({}), false)
                .await?;
            let current = history["currentIndex"]
                .as_i64()
                .ok_or_else(|| refused("browser_history_unavailable"))?;
            let adjacent = usize::try_from(if direction == "back" {
                current - 1
            } else {
                current + 1
            })
            .ok();
            let entry = adjacent
                .and_then(|i| history["entries"].get(i))
                .and_then(|entry| entry["id"].as_i64())
                .ok_or_else(|| refused("browser_history_unavailable"))?;
            call.send(
                "Page.navigateToHistoryEntry",
                json!({"entryId":entry}),
                true,
            )
            .await?
        }
    };
    if result.get("errorText").is_some() {
        return Err(BrowserError::dispatched("browser_navigation_failed"));
    }
    let deadline = call.call.deadline;
    let mut verified = false;
    while Instant::now() < deadline && !call.call.cancel.is_cancelled() {
        let current = PageCall {
            call: call.call,
            page: call.page.clone(),
            session: call.session.clone(),
            document: call.page.revision(),
            bound_document: None,
            bound_frame: None,
        };
        if current.document != call.document
            && let Ok(state) = current.evaluate(0, "document.readyState", false).await
            && state == "complete"
        {
            verified = true;
            break;
        }
        if call.call.runtime.control_state() != ControlState::Automated
            || call.page.dialog().is_some()
        {
            break;
        }
        tokio::time::sleep_until((Instant::now() + Duration::from_millis(100)).min(deadline)).await;
    }
    let mut body = call.page.describe();
    body["load"] = json!(if verified { "complete" } else { "unverified" });
    body["verification"] = json!(if verified { "verified" } else { "unverified" });
    Ok(BrowserOutput::ok(body))
}

async fn dialog(
    call: &PageCall<'_>,
    args: &Value,
    pending: Option<&PendingDialog>,
) -> Result<BrowserOutput, BrowserError> {
    let mut params = json!({"accept":args["action"] == "accept"});
    if let Some(text) = args.get("text") {
        params["promptText"] = text.clone();
    }
    reply_dialog(call, pending, params).await?;
    Ok(BrowserOutput::ok(json!({})))
}

#[derive(Clone, Copy, PartialEq, Serialize)]
struct VisualViewport {
    rect: Rect,
    page_x: f64,
    page_y: f64,
    scale: f64,
    zoom: f64,
}

async fn visual_viewport(call: &PageCall<'_>) -> Result<VisualViewport, BrowserError> {
    let metrics = call.send("Page.getLayoutMetrics", json!({}), false).await?;
    let view = &metrics["cssVisualViewport"];
    let rect = Rect::parse(
        &json!({"x":0,"y":0,"width":view["clientWidth"],"height":view["clientHeight"]}),
    )
    .ok_or_else(|| BrowserError::dispatched("browser_viewport_unavailable"))?;
    Ok(VisualViewport {
        rect,
        page_x: view["pageX"].as_f64().unwrap_or_default(),
        page_y: view["pageY"].as_f64().unwrap_or_default(),
        scale: view["scale"].as_f64().unwrap_or(1.),
        zoom: view["zoom"].as_f64().unwrap_or(1.),
    })
}

async fn viewport(call: &PageCall<'_>) -> Result<Rect, BrowserError> {
    Ok(visual_viewport(call).await?.rect)
}

async fn screenshot(
    call: &PageCall<'_>,
    lane: &Lane,
    args: &Value,
) -> Result<BrowserOutput, BrowserError> {
    let stamp = Stamp::new(call.page.clone(), call.call.epoch).visual();
    let geometry = visual_viewport(call).await?;
    let view = geometry.rect;
    let full = args["full_page"] == true;
    let clip = if let Some(clip) = args.get("clip") {
        Rect::parse(clip)
            .filter(|clip| view.contains(*clip))
            .ok_or_else(|| refused("browser_clip_invalid"))?
    } else {
        view
    };
    let mut params =
        json!({"format":"jpeg","quality":80,"fromSurface":true,"captureBeyondViewport":full});
    if full {
        let metrics = call.send("Page.getLayoutMetrics", json!({}), false).await?;
        let content = &metrics["cssContentSize"];
        let Some(rect) = Rect::parse(content) else {
            return Err(refused("browser_clip_invalid"));
        };
        if rect.width * rect.height > 32_000_000. {
            return Err(refused("browser_screenshot_limit"));
        }
        params["clip"] =
            json!({"x":rect.x,"y":rect.y,"width":rect.width,"height":rect.height,"scale":1});
    } else if args.get("clip").is_some() {
        params["clip"] = json!({"x":clip.x + geometry.page_x,"y":clip.y + geometry.page_y,"width":clip.width,"height":clip.height,"scale":1});
    }
    let capture = call.send("Page.captureScreenshot", params, false).await?;
    let base64 = capture["data"]
        .as_str()
        .filter(|data| data.len() <= JPEG_BYTES.div_ceil(3) * 4)
        .ok_or_else(|| BrowserError::dispatched("browser_screenshot_limit"))?;
    let jpeg = STANDARD
        .decode(base64)
        .ok()
        .filter(|data| data.len() <= JPEG_BYTES && data.starts_with(&[0xff, 0xd8, 0xff]))
        .ok_or_else(|| BrowserError::dispatched("browser_screenshot_invalid"))?;
    if !stamp.matches(&call.page, call.call.epoch)
        || geometry != visual_viewport(call).await.map_err(after_dispatch)?
    {
        return Err(BrowserError::dispatched("browser_screenshot_changed"));
    }
    let visual = !full && args["visual_action"] == true;
    let reference = lane
        .refs
        .lock()
        .expect("browser refs lock")
        .screenshot(Screenshot {
            stamp,
            clip,
            viewport: geometry,
            visual,
        });
    let mut output = BrowserOutput::ok(
        json!({"screenshot":reference,"clip":clip,"viewport":view,"visual_action":visual}),
    );
    output.jpeg = Some(jpeg.into());
    Ok(output)
}

async fn resize(call: &PageCall<'_>, args: &Value) -> Result<BrowserOutput, BrowserError> {
    // Native window bounds are accepted only with a Host-backed exclusive window
    // assertion. Verify the window still contains precisely the selected tab.
    if !call.call.scope.runtime.exclusive_resize(&call.page.id) {
        return Ok(BrowserOutput::local(
            json!({"status":"unsupported","viewport":viewport(call).await?}),
        ));
    }
    let window = call
        .call
        .command(
            "Browser.getWindowForTarget",
            json!({"targetId":call.page.id}),
            CommandTarget::default(),
        )
        .await?;
    let id = window["windowId"]
        .as_i64()
        .ok_or_else(|| refused("browser_resize_unsupported"))?;
    let current = viewport(call).await?;
    let w = args["width"].as_f64().expect("validated size");
    let h = args["height"].as_f64().expect("validated size");
    let outer = &window["bounds"];
    #[expect(
        clippy::cast_possible_truncation,
        reason = "rounded and clamped to CDP bounds"
    )]
    let bounds = |outer: &Value, desired: f64, current: f64| {
        (outer.as_f64().unwrap_or(current) + desired - current)
            .round()
            .clamp(320., f64::from(i32::MAX)) as i32
    };
    let width = bounds(&outer["width"], w, current.width);
    let height = bounds(&outer["height"], h, current.height);
    let runtime = call.call.runtime.clone();
    let target = call.page.id.clone();
    let resized = call
        .call
        .command(
            "Browser.setWindowBounds",
            json!({"windowId":id,"bounds":{"width":width,"height":height}}),
            CommandTarget {
                page: Some(call.page.clone()),
                page_revision: Some(call.document),
                mutation: true,
                permit: Some(Box::new(move |send| {
                    if runtime.exclusive_resize(&target) {
                        send()
                    } else {
                        Err(refused("browser_resize_unsupported"))
                    }
                })),
                ..CommandTarget::default()
            },
        )
        .await;
    if let Err(error) = resized {
        if error.dispatch == Dispatch::NotDispatched {
            return Ok(BrowserOutput::local(
                json!({"status":"unsupported","viewport":current}),
            ));
        }
        return Err(error);
    }
    let view = viewport(call).await.map_err(after_dispatch)?;
    let status = if (view.width - w).abs() < 0.5 && (view.height - h).abs() < 0.5 {
        "ok"
    } else if view != current {
        "clamped"
    } else {
        "cannot_fit"
    };
    Ok(BrowserOutput::ok(
        json!({"status":status,"viewport":view,"verification":"verified"}),
    ))
}

fn after_dispatch(error: BrowserError) -> BrowserError {
    if error.dispatch == Dispatch::NotDispatched {
        BrowserError::dispatched(error.reason)
    } else {
        error
    }
}

fn key_events(chord: &str) -> Result<(Value, Value), BrowserError> {
    let unsupported = || refused("browser_key_unsupported");
    let (modifiers, key) = if chord == "+" {
        ("", chord)
    } else {
        chord.rsplit_once('+').unwrap_or(("", chord))
    };
    if key.is_empty() || key.chars().count() > 32 || chord.starts_with('+') && chord != "+" {
        return Err(unsupported());
    }
    let mut mask = 0;
    for modifier in modifiers.split('+').filter(|_| !modifiers.is_empty()) {
        let flag = match modifier {
            "Alt" => 1,
            "Control" | "Ctrl" => 2,
            "Meta" => 4,
            "Shift" => 8,
            _ => return Err(unsupported()),
        };
        if mask & flag != 0 {
            return Err(unsupported());
        }
        mask |= flag;
    }
    let mut down = json!({"type":"keyDown","key":key,"modifiers":mask});
    let mut up = json!({"type":"keyUp","key":key,"modifiers":mask});
    let native = match key {
        "Backspace" => Some((key, 8)),
        "Tab" => Some((key, 9)),
        "Enter" => Some((key, 13)),
        "Escape" => Some((key, 27)),
        "PageUp" => Some((key, 33)),
        "PageDown" => Some((key, 34)),
        "End" => Some((key, 35)),
        "Home" => Some((key, 36)),
        "ArrowLeft" => Some((key, 37)),
        "ArrowUp" => Some((key, 38)),
        "ArrowRight" => Some((key, 39)),
        "ArrowDown" => Some((key, 40)),
        "Delete" => Some((key, 46)),
        " " => Some(("Space", 32)),
        _ => None,
    };
    let native = native.map(|(code, vk)| (code.to_owned(), vk)).or_else(|| {
        let byte = *key.as_bytes().first()?;
        if key.len() == 1 && byte.is_ascii_alphanumeric() {
            let ch = byte.to_ascii_uppercase();
            Some((
                format!(
                    "{}{}",
                    if ch.is_ascii_digit() { "Digit" } else { "Key" },
                    char::from(ch)
                ),
                i32::from(ch),
            ))
        } else {
            None
        }
    });
    if let Some((code, vk)) = native {
        down["code"] = json!(code);
        up["code"] = json!(code);
        down["windowsVirtualKeyCode"] = json!(vk);
        up["windowsVirtualKeyCode"] = json!(vk);
    }
    if matches!(mask, 0 | 8) && key.chars().count() == 1 {
        down["text"] = json!(key);
    }
    Ok((down, up))
}

async fn node_state(call: &PageCall<'_>, element: &Element) -> Result<Value, BrowserError> {
    call.node_js(element,r"function() {
        if (this.ownerDocument !== document || !this.isConnected) return {connected:false};
        const view = document.defaultView;
        const rect = this.getBoundingClientRect();
        const x = Math.max(rect.left,0) + (Math.min(rect.right,view.innerWidth)-Math.max(rect.left,0))/2;
        const y = Math.max(rect.top,0) + (Math.min(rect.bottom,view.innerHeight)-Math.max(rect.top,0))/2;
        const hit = this.ownerDocument.elementFromPoint(x,y);
        return {connected:this.isConnected,visible:!!this.getClientRects().length && view.getComputedStyle(this).visibility === 'visible',
            focused:document.hasFocus() && document.activeElement === this, editable:!this.readOnly && (this.isContentEditable || ['textarea','input'].includes(this.localName) && !['file','checkbox','radio','button','submit','reset','hidden'].includes(this.type)),
            disabled:!!this.disabled,checked:typeof this.checked === 'boolean' ? this.checked : null,file_input:this.localName === 'input' && this.type === 'file',
            x,y, hit:!!hit && (hit === this || this.contains(hit))};
    }",Vec::new(),false).await
}

async fn focused_element(call: &PageCall<'_>) -> Result<Element, BrowserError> {
    let refused_focus = || refused("browser_focus_unverified");
    let mut frame = call.frame_target(0).await?;
    for _ in 0..64 {
        let context = call.isolated_world(&frame).await?;
        let active = call.send_to(Some(&frame), "Runtime.evaluate", json!({
            "expression":"document.hasFocus() ? document.activeElement : null", "contextId":context,
        }), false).await?;
        let object = remote_object(&active["result"]).map_err(|_| refused_focus())?;
        let described = call
            .send_to(
                Some(&frame),
                "DOM.describeNode",
                json!({"objectId":object}),
                false,
            )
            .await;
        let _ = call
            .send_to(
                Some(&frame),
                "Runtime.releaseObject",
                json!({"objectId":object}),
                false,
            )
            .await;
        let described = described?;
        let node = &described["node"];
        if matches!(node["nodeName"].as_str(), Some("IFRAME" | "FRAME")) {
            frame = call
                .page
                .child_frame(&frame, node["frameId"].as_str().ok_or_else(refused_focus)?)?;
            if frame.session != call.session {
                call.page
                    .enable_session(call.call, &frame.session, false)
                    .await?;
            }
        } else {
            if node["shadowRoots"]
                .as_array()
                .is_some_and(|roots| !roots.is_empty())
            {
                return Err(refused_focus());
            }
            return Ok(Element {
                stamp: Stamp::new(call.page.clone(), call.call.epoch).in_frame(frame)?,
                node: node["backendNodeId"].as_i64().ok_or_else(refused_focus)?,
                frame: 0,
            });
        }
    }
    Err(refused_focus())
}

async fn verify_focus(
    call: &PageCall<'_>,
    element: &Element,
    editable: bool,
) -> Result<u64, BrowserError> {
    let refused_focus = || refused("browser_focus_unverified");
    let visual_revision = call.page.visual_revision();
    let mut frame = element.frame_target().clone();
    for _ in 0..64 {
        let Some(parent) = call.page.frame_parent(&frame)? else {
            let status = node_state(call, element).await?;
            return if status["connected"] == true
                && status["focused"] == true
                && status["disabled"] != true
                && (!editable || status["editable"] == true)
            {
                Ok(visual_revision)
            } else {
                Err(refused_focus())
            };
        };
        let response = call
            .send_to(
                Some(&parent),
                "DOM.getFrameOwner",
                json!({"frameId":frame.id}),
                false,
            )
            .await?;
        let owner = Element {
            stamp: Stamp::new(call.page.clone(), call.call.epoch).in_frame(parent.clone())?,
            node: response["backendNodeId"]
                .as_i64()
                .ok_or_else(refused_focus)?,
            frame: 0,
        };
        if node_state(call, &owner).await?["focused"] != true {
            return Err(refused_focus());
        }
        frame = parent;
    }
    Err(refused_focus())
}

async fn pointer_location(
    call: &PageCall<'_>,
    element: &Element,
    status: &Value,
) -> Result<(f64, f64), BrowserError> {
    let failed = || refused("browser_hit_test_failed");
    if status["hit"] != true || status["connected"] != true || status["visible"] != true {
        return Err(failed());
    }
    let mut x = status["x"].as_f64().ok_or_else(failed)?;
    let mut y = status["y"].as_f64().ok_or_else(failed)?;
    let mut frame = element.frame_target().clone();
    for _ in 0..64 {
        let Some(parent) = call.page.frame_parent(&frame)? else {
            return Ok((x, y));
        };
        let response = call
            .send_to(
                Some(&parent),
                "DOM.getFrameOwner",
                json!({"frameId":frame.id}),
                false,
            )
            .await?;
        let node = response["backendNodeId"].as_i64().ok_or_else(failed)?;
        let owner = Element {
            stamp: Stamp::new(call.page.clone(), call.call.epoch).in_frame(parent.clone())?,
            node,
            frame: 0,
        };
        let translated = call.node_js(&owner, r"function(x, y) {
            if (this.ownerDocument !== document || !this.isConnected) return null;
            const rect = this.getBoundingClientRect();
            for (let el = this; el; el = el.parentElement) {
                const style = getComputedStyle(el);
                if (style.transform !== 'none' || style.perspective !== 'none' || style.zoom !== '1') return null;
            }
            if (x < 0 || y < 0 || x >= this.clientWidth || y >= this.clientHeight) return null;
            const style = getComputedStyle(this);
            x += rect.left + this.clientLeft + parseFloat(style.paddingLeft);
            y += rect.top + this.clientTop + parseFloat(style.paddingTop);
            return document.elementFromPoint(x, y) === this ? {x,y} : null;
        }", vec![json!(x), json!(y)], false).await?;
        x = translated["x"].as_f64().ok_or_else(failed)?;
        y = translated["y"].as_f64().ok_or_else(failed)?;
        frame = parent;
    }
    Err(failed())
}

async fn reconcile_input(
    call: &DispatchScope,
    page: &Arc<Page>,
    draining: bool,
) -> Result<(), BrowserError> {
    let _serial = tokio::time::timeout_at(call.deadline, page.input_release.lock())
        .await
        .map_err(|_| refused("browser_input_cleanup_incomplete"))?;
    let Some(data) = page.input_cleanup() else {
        return Ok(());
    };
    if page.session().as_ref() != Some(&data.session) {
        return Err(refused("browser_input_cleanup_incomplete"));
    }
    call.command(
        data.method,
        data.params,
        CommandTarget {
            session: Some(data.session),
            page: Some(page.clone()),
            frame: data
                .frame
                .filter(|frame| page.frame_observations(frame).is_some()),
            mutation: true,
            cleanup: if draining {
                CleanupMode::Input
            } else {
                CleanupMode::None
            },
            ..CommandTarget::default()
        },
    )
    .await?;
    page.hold_input(None);
    Ok(())
}

struct InputRelease {
    page: Arc<Page>,
    runtime: Arc<super::BrowserRuntime>,
    scope: Arc<super::BrowserScope>,
    epoch: u64,
    hold: Option<super::human_control::InputHold>,
    sent: Arc<AtomicBool>,
}

impl InputRelease {
    fn finish(&mut self) -> Option<tokio::task::JoinHandle<Result<(), BrowserError>>> {
        let hold = self.hold.take()?;
        if !self.sent.load(Ordering::Acquire) {
            self.page.hold_input(None);
            return None;
        }
        let page = self.page.clone();
        let call = DispatchScope {
            runtime: self.runtime.clone(),
            scope: self.scope.clone(),
            epoch: self.epoch,
            deadline: Instant::now() + Duration::from_secs(1),
            cancel: CancellationToken::new(),
            authorize: None,
            effect: None,
            consume_reads: false,
            evidence: None,
            yielded: None,
        };
        Some(tokio::spawn(async move {
            let _hold = hold;
            reconcile_input(&call, &page, true).await
        }))
    }
}

impl Drop for InputRelease {
    fn drop(&mut self) {
        drop(self.finish());
    }
}

async fn press_release(
    call: &PageCall<'_>,
    method: &'static str,
    down: Value,
    up: Value,
    frame: Option<&FrameTarget>,
    visual_revision: Option<u64>,
) -> Result<(), BrowserError> {
    // Keep the takeover fence closed across the down/release pair. Cancellation
    // drops the waiter, not the exact-target release or its bounded hold.
    let hold = call.call.runtime.control.hold(call.call.epoch)?;
    call.page.hold_input(Some(InputCleanup {
        method,
        params: up,
        session: call.session.clone(),
        frame: frame.cloned(),
    }));
    let mut release = InputRelease {
        page: call.page.clone(),
        runtime: call.call.runtime.clone(),
        scope: call.call.scope.clone(),
        epoch: call.call.epoch,
        hold: Some(hold),
        sent: Arc::default(),
    };
    let sent = release.sent.clone();
    let pressed = call
        .call
        .command(
            method,
            down,
            CommandTarget {
                session: Some(call.session.clone()),
                page: Some(call.page.clone()),
                page_revision: Some(call.document),
                frame: frame.cloned(),
                visual_revision,
                mutation: true,
                permit: Some(Box::new(move |send| {
                    let result = send();
                    sent.store(
                        !matches!(result, Err(error) if error.dispatch == Dispatch::NotDispatched),
                        Ordering::Release,
                    );
                    result
                })),
                ..CommandTarget::default()
            },
        )
        .await;
    if matches!(pressed, Err(error) if error.dispatch == Dispatch::NotDispatched) {
        release.sent.store(false, Ordering::Release);
    }
    if let Some(released) = release.finish()
        && !matches!(released.await, Ok(Ok(())))
    {
        return Err(BrowserError::unknown("browser_input_cleanup_incomplete"));
    }
    pressed.map(|_| ())
}

async fn pointer(
    call: &PageCall<'_>,
    x: f64,
    y: f64,
    button: &str,
    count: u64,
    frame: Option<&FrameTarget>,
    visual_revision: Option<u64>,
) -> Result<(), BrowserError> {
    press_release(
        call,
        "Input.dispatchMouseEvent",
        json!({"type":"mousePressed","x":x,"y":y,"button":button,"clickCount":count}),
        json!({"type":"mouseReleased","x":x,"y":y,"button":button,"clickCount":count}),
        frame,
        visual_revision,
    )
    .await
}

#[expect(
    clippy::too_many_lines,
    reason = "typed input actions share target and partial-effect checks"
)]
async fn act(
    call: &PageCall<'_>,
    lane: &Lane,
    args: &Value,
    focus_only: bool,
) -> Result<BrowserOutput, BrowserError> {
    let action = string(args, "kind");
    let target = &args["target"];
    let button = args["button"].as_str().unwrap_or("left");
    let count = args["count"].as_u64().unwrap_or(1);
    if !matches!(button, "left" | "right" | "middle") || !(1..=2).contains(&count) {
        return Err(refused("browser_arguments_invalid"));
    }
    let mut steps = 0;
    if target["kind"] == "visual" {
        if !matches!(action, "click" | "hover") || count > 1 {
            return Err(refused("browser_arguments_invalid"));
        }
        let shot = lane
            .refs
            .lock()
            .expect("browser refs lock")
            .screenshots
            .get(string(target, "screenshot"))
            .map(|handle| handle.value.clone())
            .ok_or_else(|| refused("screenshot_unavailable"))?;
        if !shot.visual
            || !shot.stamp.matches(&call.page, call.call.epoch)
            || shot.viewport != visual_viewport(call).await?
        {
            return Err(refused("screenshot_unavailable"));
        }
        let x = shot.clip.x
            + shot
                .clip
                .width
                .mul_add(target["x"].as_f64().unwrap_or_default(), 0.)
                .min(shot.clip.width * (1. - f64::EPSILON));
        let y = shot.clip.y
            + shot
                .clip
                .height
                .mul_add(target["y"].as_f64().unwrap_or_default(), 0.)
                .min(shot.clip.height * (1. - f64::EPSILON));
        #[expect(
            clippy::cast_possible_truncation,
            reason = "bounded CSS coordinates for CDP integer fields"
        )]
        let coordinate = |v: f64| v.floor().clamp(0., f64::from(i32::MAX)) as i32;
        let node = call
            .send(
                "DOM.getNodeForLocation",
                json!({"x":coordinate(x),"y":coordinate(y)}),
                false,
            )
            .await?;
        if node["backendNodeId"].as_i64().is_none() {
            return Err(refused("browser_hit_test_failed"));
        }
        if action == "click" {
            pointer(call, x, y, button, 1, None, shot.stamp.visual).await?;
        } else {
            call.send_input(
                "Input.dispatchMouseEvent",
                json!({"type":"mouseMoved","x":x,"y":y}),
                None,
                shot.stamp.visual,
            )
            .await?;
        }
        return Ok(BrowserOutput::ok(json!({"completed_steps":1})));
    }
    let element = if target.is_null() && focus_only {
        Some(focused_element(call).await?)
    } else if target.is_null() {
        None
    } else {
        Some(call.element(lane, target).await?)
    };
    let status = if let Some(element) = &element {
        node_state(call, element).await?
    } else {
        Value::Null
    };
    if element.is_some()
        && (status["connected"] != true || status["visible"] != true || status["disabled"] == true)
    {
        return Err(refused("browser_target_not_actionable"));
    }
    match action {
        "click" | "hover" | "check" => {
            let element = element
                .as_ref()
                .ok_or_else(|| refused("reference_unavailable"))?;
            if action == "check" && status["checked"] == args["checked"].as_bool().unwrap_or(true) {
                return Ok(BrowserOutput::local(json!({"verification":"verified"})));
            }
            if action == "check" && !status["checked"].is_boolean() {
                return Err(refused("browser_target_not_actionable"));
            }
            for number in 1..=count {
                let tested = if number == 1 {
                    Ok(status.clone())
                } else {
                    node_state(call, element).await
                };
                let result = async {
                    let tested = tested?;
                    let (x, y) = pointer_location(call, element, &tested).await?;
                    let frame = Some(element.frame_target());
                    if action == "hover" {
                        call.send_input(
                            "Input.dispatchMouseEvent",
                            json!({"type":"mouseMoved","x":x,"y":y}),
                            frame,
                            None,
                        )
                        .await?;
                    } else {
                        pointer(call, x, y, button, number, frame, None).await?;
                    }
                    Ok::<_, BrowserError>(())
                }
                .await;
                if let Err(error) = result {
                    if steps > 0 {
                        return Ok(BrowserOutput::new(
                            json!({"reason":error.reason,"completed_steps":steps,"cleanup_pending":call.page.input_cleanup().is_some()}),
                            if error.dispatch == Dispatch::Unknown {
                                Dispatch::Unknown
                            } else {
                                Dispatch::Dispatched
                            },
                        ));
                    }
                    return Err(error);
                }
                steps += 1;
            }
            if action == "check" {
                let verified = node_state(call, element).await.is_ok_and(|status| {
                    status["checked"] == args["checked"].as_bool().unwrap_or(true)
                });
                return Ok(BrowserOutput::ok(
                    json!({"completed_steps":steps,"verification":if verified { "verified" } else { "unverified" }}),
                ));
            }
        }
        "fill" | "type" | "press" => {
            if let Some(element) = element.as_ref().filter(|_| !focus_only) {
                call.send_to(
                    Some(element.frame_target()),
                    "DOM.focus",
                    json!({"backendNodeId":element.node}),
                    true,
                )
                .await?;
            }
            let transform_error = |error| {
                if focus_only {
                    error
                } else {
                    after_dispatch(error)
                }
            };
            let element = element
                .as_ref()
                .ok_or_else(|| refused("browser_focus_unverified"))?;
            let mut proof = verify_focus(call, element, action != "press")
                .await
                .map_err(transform_error)?;
            if action == "press" {
                let (down, up) = key_events(string(args, "key"))?;
                press_release(
                    call,
                    "Input.dispatchKeyEvent",
                    down,
                    up,
                    Some(element.frame_target()),
                    Some(proof),
                )
                .await
                .map_err(transform_error)?;
            } else {
                if action == "fill" {
                    let selected = call.node_js(element,"function(){if (this.isContentEditable) {const r=this.ownerDocument.createRange();r.selectNodeContents(this);const s=this.ownerDocument.getSelection();s.removeAllRanges();s.addRange(r);} else this.select();return true;}",vec![],true).await.map_err(after_dispatch)?;
                    if selected != true {
                        return Err(BrowserError::dispatched("browser_focus_unverified"));
                    }
                    proof = verify_focus(call, element, true)
                        .await
                        .map_err(after_dispatch)?;
                }
                if action == "fill" && string(args, "text").is_empty() {
                    let (down, up) = key_events("Backspace")?;
                    press_release(
                        call,
                        "Input.dispatchKeyEvent",
                        down,
                        up,
                        Some(element.frame_target()),
                        Some(proof),
                    )
                    .await
                    .map_err(after_dispatch)?;
                } else {
                    call.send_input(
                        "Input.insertText",
                        json!({"text":args["text"]}),
                        Some(element.frame_target()),
                        Some(proof),
                    )
                    .await
                    .map_err(after_dispatch)?;
                }
            }
            steps += 1;
        }
        "select" => {
            let element = element.ok_or_else(|| refused("reference_unavailable"))?;
            let by = args["by"].as_str().unwrap_or("value");
            if !matches!(by, "value" | "label") {
                return Err(refused("browser_arguments_invalid"));
            }
            let changed = call.node_js(&element,r"function(by,values){if(this.localName!=='select'||this.disabled||!this.isConnected)return false;const options=[...this.options];const matches=values.map(v=>options.filter(o=>!o.disabled&&o[by]===v));if(matches.some(m=>m.length!==1)||!this.multiple&&values.length>1)return false;const wanted=new Set(matches.flat());for(const item of options)item.selected=wanted.has(item);this.dispatchEvent(new Event('input',{bubbles:true}));this.dispatchEvent(new Event('change',{bubbles:true}));return true;}",vec![json!(by),args["values"].clone()],true).await?;
            if changed != true {
                return Err(BrowserError::dispatched("browser_select_unverified"));
            }
            steps += 1;
        }
        "scroll" => {
            let (x, y) = if let Some(element) = &element {
                pointer_location(call, element, &status).await?
            } else {
                let view = viewport(call).await?;
                (view.width / 2., view.height / 2.)
            };
            call.send_input("Input.dispatchMouseEvent",json!({"type":"mouseWheel","x":x,"y":y,"deltaX":args["x"].as_i64().unwrap_or(0).clamp(-10000,10000),"deltaY":args["y"].as_i64().unwrap_or(600).clamp(-10000,10000)}), element.as_ref().map(Element::frame_target), None).await?;
            steps += 1;
        }
        _ => unreachable!("validated browser action"),
    }
    Ok(BrowserOutput::ok(json!({"completed_steps":steps})))
}

fn host_paths(
    policy: &BrowserFilePolicy,
    args: &Value,
    origin: &str,
) -> Result<(Arc<dyn super::BrowserHostFileAccess>, Vec<String>), BrowserError> {
    let BrowserFilePolicy::BrowserHostPaths(Some(access)) = policy else {
        return Err(refused("browser_upload_source_invalid"));
    };
    let paths = args["paths"]
        .as_array()
        .ok_or_else(|| refused("browser_upload_source_invalid"))?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if origin.is_empty()
        || origin == "null"
        || paths.iter().any(|path| !absolute_path(path))
        || !access.allows(origin, &paths)
    {
        return Err(refused("browser_upload_denied"));
    }
    Ok((access.clone(), paths))
}

async fn upload(
    call: &PageCall<'_>,
    lane: &Lane,
    policy: &BrowserFilePolicy,
    args: &Value,
    staged: Option<&Staged>,
) -> Result<BrowserOutput, BrowserError> {
    let element = call
        .element(lane, &json!({"kind":"ref","ref":args["ref"]}))
        .await?;
    if node_state(call, &element).await?["file_input"] != true {
        return Err(refused("browser_file_input_unavailable"));
    }
    let origin = call
        .page
        .frame_origin(element.frame_target())
        .ok_or_else(|| refused("browser_upload_origin_unavailable"))?;
    let expected_origin = origin.clone();
    let (paths, permit): (_, super::cdp::Admission) = if let Some(staged) = staged {
        let leases = staged.leases.clone();
        let lease_id = staged.id;
        let current = staged.current.clone();
        let sent = staged.possibly_sent.clone();
        let BrowserFilePolicy::StagedObjects(adapter) = policy else {
            return Err(refused("browser_upload_source_invalid"));
        };
        let adapter = adapter.clone();
        let objects = args["objects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        (
            staged.paths.clone(),
            Box::new(move |send| {
                if !current() || !adapter.allows(&origin, &objects) {
                    return Err(refused("browser_upload_denied"));
                }
                leases.commit(lease_id, || {
                    sent.store(true, Ordering::Release);
                    send()
                })
            }),
        )
    } else {
        let (access, paths) = host_paths(policy, args, &origin)?;
        let check = paths.clone();
        (
            paths,
            Box::new(move |send| {
                if access.allows(&origin, &check) {
                    send()
                } else {
                    Err(refused("browser_upload_denied"))
                }
            }),
        )
    };
    let result = call
        .call
        .command(
            "DOM.setFileInputFiles",
            json!({"files":paths,"backendNodeId":element.node}),
            CommandTarget {
                session: Some(element.frame_target().session.clone()),
                page: Some(call.page.clone()),
                page_revision: Some(call.document),
                frame: Some(element.frame_target().clone()),
                origin: Some(expected_origin),
                mutation: true,
                permit: Some(permit),
                ..CommandTarget::default()
            },
        )
        .await;
    if matches!(result,Err(error) if error.dispatch==Dispatch::NotDispatched)
        && let Some(staged) = staged
    {
        staged.possibly_sent.store(false, Ordering::Release);
    }
    result?;
    Ok(BrowserOutput::ok(json!({})))
}

fn raw_method(method: &str, params: &Value) -> Result<(), BrowserError> {
    let fields: &[(&str, Kind)] = match method {
        "Accessibility.getFullAXTree" => &[("depth?", Kind::Nat)],
        "DOM.getDocument" => &[("depth?", Kind::Integer), ("pierce?", Kind::Bool)],
        "DOM.describeNode" => &[
            ("nodeId?", Kind::Pos),
            ("backendNodeId?", Kind::Pos),
            ("depth?", Kind::Integer),
            ("pierce?", Kind::Bool),
        ],
        "DOM.getBoxModel" => &[("nodeId?", Kind::Pos), ("backendNodeId?", Kind::Pos)],
        "DOMDebugger.getEventListeners" => &[
            ("objectId", Kind::String),
            ("depth?", Kind::Integer),
            ("pierce?", Kind::Bool),
        ],
        "DOMSnapshot.captureSnapshot" => &[
            ("computedStyles", Kind::Strings),
            ("includePaintOrder?", Kind::Bool),
            ("includeDOMRects?", Kind::Bool),
        ],
        "Debugger.getScriptSource" => &[("scriptId", Kind::String)],
        "Emulation.setEmulatedMedia" => &[("media?", Kind::String)],
        "Input.dispatchDragEvent" => &[
            ("type", Kind::String),
            ("x", Kind::Number),
            ("y", Kind::Number),
            ("modifiers?", Kind::Nat),
            ("data", Kind::Object),
        ],
        "Animation.getPlaybackRate"
        | "CSS.getMediaQueries"
        | "Log.clear"
        | "Network.enable"
        | "Overlay.hideHighlight"
        | "Page.getLayoutMetrics"
        | "Page.getNavigationHistory"
        | "Page.getFrameTree"
        | "Performance.getMetrics"
        | "Runtime.getIsolateId"
        | "Runtime.getHeapUsage" => &[],
        "Page.handleJavaScriptDialog" => &[("accept", Kind::Bool), ("promptText?", Kind::String)],
        _ => return Err(refused("browser_cdp_method_denied")),
    };
    if !valid(&shape(fields), params) {
        return Err(refused("browser_cdp_parameters_denied"));
    }
    if method == "Input.dispatchDragEvent" {
        let data = &params["data"];
        if !matches!(
            string(params, "type"),
            "dragEnter" | "dragOver" | "drop" | "dragCancel"
        ) || !data["dragOperationsMask"].is_u64()
            || data.as_object().is_none_or(|data| data.len() != 2)
            || !data["items"].as_array().is_some_and(|items| {
                items.len() <= 16
                    && items.iter().all(|item| {
                        valid(
                            &shape(&[("mimeType", Kind::String), ("data", Kind::String)]),
                            item,
                        ) && matches!(string(item, "mimeType"), "text/plain" | "text/html")
                    })
            })
        {
            return Err(refused("browser_cdp_parameters_denied"));
        }
    }
    Ok(())
}

async fn reply_dialog(
    call: &PageCall<'_>,
    dialog: Option<&PendingDialog>,
    params: Value,
) -> Result<Value, BrowserError> {
    let dialog = dialog.ok_or_else(|| refused("browser_dialog_unavailable"))?;
    call.call
        .command(
            "Page.handleJavaScriptDialog",
            params,
            CommandTarget {
                session: Some(dialog.session.clone()),
                page: Some(call.page.clone()),
                page_revision: Some(call.document),
                dialog_reply: Some(dialog.id),
                mutation: true,
                ..CommandTarget::default()
            },
        )
        .await
}

async fn raw(
    call: &PageCall<'_>,
    args: &Value,
    dialog: Option<&PendingDialog>,
) -> Result<BrowserOutput, BrowserError> {
    let method = string(args, "method");
    let params = args.get("params").cloned().unwrap_or_else(|| json!({}));
    raw_method(method, &params)?;
    let result = if method == "Page.handleJavaScriptDialog" {
        reply_dialog(call, dialog, params).await?
    } else {
        call.send(method, params, true).await?
    };
    Ok(BrowserOutput::ok(json!({"result":result})))
}
