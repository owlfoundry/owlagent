//! Model projection of the closed EIP v1 accessibility facet.
//!
//! `contracts.json` describes the request fields in Agent Foundation `a54dd07dc`'s
//! EIP v1 schema and replaces provider references with view-local tokens. Service
//! operation names and wire handles are never taken directly from model arguments.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, LazyLock, Mutex, Weak},
    time::Duration,
};

use owlagent_core::SafeFailure;
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;

use crate::tools::{Tool, ToolDeclaration, ToolSource};

use super::{
    Action, EnvironmentError, MountId, Result,
    catalog::Pinned,
    desktop::{ComputerAnchor, CoordinateSpace, Point},
    readiness::Ready,
};

static CONTRACTS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("accessibility/contracts.json"))
        .expect("valid EIP v1 accessibility contracts")
});

const MAX_REFERENCES: usize = 2_048;
const TTL: Duration = Duration::from_secs(120);
const MAX_RESULT: usize = 1_048_576;
const DEFAULT_RESULT: usize = 262_144;

#[derive(Clone, Copy)]
pub(crate) enum Facet {
    Read(Action),
    Ax,
    Uia,
    Atspi,
}

impl Facet {
    fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Read(Action::ComputerA11YDescribe) => (
                "computer_accessibility_describe",
                "Describe native accessibility capabilities and limits.",
            ),
            Self::Read(Action::ComputerA11YRoots) => (
                "computer_accessibility_roots",
                "Return roots or an element at a point without changing selection.",
            ),
            Self::Read(Action::ComputerA11YInspect) => (
                "computer_accessibility_inspect",
                "Inspect a retained native accessibility node.",
            ),
            Self::Read(Action::ComputerA11YFind) => (
                "computer_accessibility_find",
                "Find native nodes by bounded conjunction.",
            ),
            Self::Read(Action::ComputerA11YRead) => (
                "computer_accessibility_read",
                "Read bounded content from a native accessibility node.",
            ),
            Self::Read(Action::ComputerA11YRange) => (
                "computer_accessibility_range",
                "Acquire or derive a native text range without changing selection.",
            ),
            Self::Read(Action::ComputerA11YRangeRead) => (
                "computer_accessibility_range_read",
                "Read or compare retained native ranges.",
            ),
            Self::Read(_) => unreachable!("registered accessibility read"),
            Self::Ax => ("computer_ax", "Execute one authorized macOS AX operation."),
            Self::Uia => (
                "computer_uia",
                "Execute one authorized Windows UIA operation.",
            ),
            Self::Atspi => (
                "computer_atspi",
                "Execute one authorized Linux AT-SPI operation.",
            ),
        }
    }

    fn backend(self) -> Option<&'static str> {
        match self {
            Self::Read(_) => None,
            Self::Ax => Some("ax"),
            Self::Uia => Some("uia"),
            Self::Atspi => Some("atspi"),
        }
    }

    fn matches(self, action: Action) -> bool {
        match self {
            Self::Read(read) => action == read,
            _ => action
                .accessibility_method()
                .and_then(|method| method.strip_prefix("computer.")?.split_once('_'))
                .is_some_and(|(backend, _)| self.backend() == Some(backend)),
        }
    }

    pub(crate) fn actions(self) -> impl Iterator<Item = Action> {
        Action::ACCESSIBILITY
            .iter()
            .copied()
            .filter(move |action| self.matches(*action))
    }
}

pub(super) fn registered(
    visible: &BTreeSet<Action>,
    coordinates: CoordinateSpace,
) -> impl Iterator<Item = Tool<()>> + '_ {
    let reads = Action::ACCESSIBILITY
        .iter()
        .copied()
        .filter(|a| !a.is_computer_mutation())
        .map(Facet::Read);
    reads.chain([Facet::Ax, Facet::Uia, Facet::Atspi]).filter_map(move |facet| {
        let variants: Vec<_> = facet.actions().filter(|action| visible.contains(action)
            && supplemental_actions(*action, false).all(|required| visible.contains(&required)))
            .map(|action| CONTRACTS["requests"][action.name()].clone()).collect();
        if variants.is_empty() { return None; }
        let (name, description) = facet.names();
        let mut schema = if let Facet::Read(_) = facet {
            variants.into_iter().next().expect("one read shape")
        } else {
            let requests: Vec<_> = variants.into_iter().map(|variant| variant["properties"]["request"].clone()).collect();
            json!({"type":"object","additionalProperties":false,"required":["ref","request"],"properties":{
                "ref":{"$ref":"#/$defs/AccessibilityNodeReference"}, "readback":{"type":"boolean","default":false}, "request":{"oneOf":requests}
            }})
        };
        let mut definitions = serde_json::Map::new();
        collect_definitions(&schema, &mut definitions);
        if !definitions.is_empty() {
            schema["$defs"] = Value::Object(definitions);
        }
        let mut declaration = ToolDeclaration::new(name, schema);
        declaration.description = Some(description.into());
        declaration.source = ToolSource::Named("computer".into());
        declaration.version = "1".into();
        declaration.retry_limit = 0;
        declaration.max_result_bytes = MAX_RESULT;
        #[cfg(feature = "codeact")]
        {
            declaration.codeact = crate::capability::codeact::CodeActToolPolicy::Inline;
        }
        Some(Tool::adapted(
            declaration,
            crate::tools::adapter::Transport::Accessibility { facet, coordinates },
        ))
    })
}

fn collect_definitions(schema: &Value, definitions: &mut serde_json::Map<String, Value>) {
    if let Some(name) = definition(schema) {
        if !definitions.contains_key(name) {
            let rule = CONTRACTS["$defs"]
                .get(name)
                .expect("known local definition");
            definitions.insert(name.into(), rule.clone());
            collect_definitions(rule, definitions);
        }
    } else if let Some(properties) = schema.as_object() {
        for child in properties.values() {
            collect_definitions(child, definitions);
        }
    } else if let Some(items) = schema.as_array() {
        for child in items {
            collect_definitions(child, definitions);
        }
    }
}

// The caller already validated this exact backend op against its closed variant. Preserve
// the operation and non-value operands; only project fields that carry text or values.
pub(super) fn review_request(value: &Value) -> Value {
    let mut projected = value.clone();
    if let Some(fields) = projected.as_object_mut() {
        for field in ["text", "value"] {
            if let Some(value) = fields.get_mut(field) {
                *value = json!({"bytes": value.as_str().map_or_else(|| value.to_string().len(), str::len)});
            }
        }
    }
    projected
}

fn supplemental_actions(action: Action, readback: bool) -> impl Iterator<Item = Action> {
    let clipboard = match action {
        Action::ComputerAtspiTextCopy | Action::ComputerAtspiTextCut => {
            Some(Action::ComputerWriteClipboard)
        }
        Action::ComputerAtspiTextPaste => Some(Action::ComputerReadClipboard),
        _ => None,
    };
    clipboard
        .into_iter()
        .chain(readback.then_some(Action::ComputerA11YInspect))
}

#[derive(Clone, Default)]
pub(super) struct References(Arc<Mutex<VecDeque<Reference>>>);

#[derive(Clone)]
struct Reference {
    id: String,
    kind: ReferenceKind,
    native: Value,
    mount: MountId,
    alias: String,
    ready: Weak<Ready>,
    expires: Instant,
    #[cfg(feature = "realtime")]
    stamp: Option<crate::realtime::desktop::Stamp>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReferenceKind {
    Node,
    Range,
    Action,
    Cursor,
}

impl ReferenceKind {
    fn definition(name: &str) -> Option<Self> {
        match name {
            "AccessibilityNodeReference" => Some(Self::Node),
            "AccessibilityRangeReference" => Some(Self::Range),
            "AccessibilityActionReference" => Some(Self::Action),
            "AccessibilityCursor" => Some(Self::Cursor),
            _ => None,
        }
    }

    fn value(value: &Value) -> Option<Self> {
        let map = value.as_object()?;
        for (handle, kind) in [
            ("node_handle", Self::Node),
            ("range_handle", Self::Range),
            ("action_handle", Self::Action),
            ("cursor_handle", Self::Cursor),
        ] {
            if map.contains_key(handle) {
                return Some(kind);
            }
        }
        None
    }
}

impl Reference {
    fn current(&self, pin: &Pinned) -> bool {
        self.expires > Instant::now()
            && self.mount == pin.route.mount.id
            && self
                .ready
                .upgrade()
                .is_some_and(|ready| Arc::ptr_eq(&ready, &pin.lease.ready))
    }

    fn valid(&self) -> bool {
        let node = self.node();
        let node_valid = node.as_object().is_some_and(|map| map.len() == 3)
            && matches!(node["backend"].as_str(), Some("ax" | "uia" | "atspi"))
            && valid_handle(&node["backend_epoch"])
            && valid_handle(&node["node_handle"]);
        node_valid
            && match self.kind {
                ReferenceKind::Node => true,
                ReferenceKind::Range => {
                    valid_handle(&self.native["range_handle"])
                        && self.native["unit"].is_string()
                        && self.native.as_object().is_some_and(|map| map.len() == 3)
                }
                ReferenceKind::Action => {
                    valid_handle(&self.native["action_handle"])
                        && self.native["native_identifier"]
                            .as_str()
                            .is_some_and(|id| !id.is_empty() && id.len() <= 1024)
                        && self.native.as_object().is_some_and(|map| map.len() == 3)
                }
                ReferenceKind::Cursor => {
                    valid_handle(&self.native["cursor_handle"])
                        && self.native.as_object().is_some_and(|map| map.len() == 2)
                }
            }
    }

    fn node(&self) -> &Value {
        match self.kind {
            ReferenceKind::Node => &self.native,
            ReferenceKind::Range | ReferenceKind::Action => &self.native["node"],
            ReferenceKind::Cursor => &self.native["root"],
        }
    }
}

impl References {
    fn get(&self, id: &str, kind: ReferenceKind) -> Result<Reference> {
        self.0
            .lock()
            .expect("accessibility references")
            .iter()
            .find(|reference| {
                reference.id == id && reference.kind == kind && reference.expires > Instant::now()
            })
            .cloned()
            .ok_or(EnvironmentError::Stale)
    }

    pub(super) fn project(
        &self,
        result: &mut Value,
        pin: &Pinned,
        projection: Option<(&str, &str)>,
        #[cfg(feature = "realtime")] stamp: Option<crate::realtime::desktop::Stamp>,
    ) -> Result<()> {
        let mut additions = BTreeMap::new();
        let template = Reference {
            id: String::new(),
            kind: ReferenceKind::Node,
            native: Value::Null,
            mount: pin.route.mount.id,
            alias: pin.route.mount.config.alias.clone(),
            ready: Arc::downgrade(&pin.lease.ready),
            expires: Instant::now() + TTL,
            #[cfg(feature = "realtime")]
            stamp,
        };
        project_result(result, &mut additions, &template, projection)?;
        let mut refs = self.0.lock().expect("accessibility references");
        let excess = refs
            .len()
            .saturating_add(additions.len())
            .saturating_sub(MAX_REFERENCES);
        refs.drain(..excess);
        refs.extend(additions.into_values());
        Ok(())
    }
}

fn project_result(
    value: &mut Value,
    additions: &mut BTreeMap<String, Reference>,
    template: &Reference,
    projection: Option<(&str, &str)>,
) -> Result<()> {
    if let Some(kind) = ReferenceKind::value(value) {
        let mut native = std::mem::take(value);
        native.sort_all_objects();
        let key = native.to_string();
        if let Some(reference) = additions.get(&key) {
            *value = json!(reference.id);
        } else {
            if additions.len() >= MAX_REFERENCES {
                return Err(EnvironmentError::Limit);
            }
            let reference = Reference {
                id: Uuid::new_v4().to_string(),
                kind,
                native,
                ..template.clone()
            };
            if !reference.valid() {
                return Err(EnvironmentError::Io);
            }
            *value = json!(reference.id);
            additions.insert(key, reference);
        }
    } else if let Some(list) = value.as_array_mut() {
        for child in list {
            project_result(child, additions, template, projection)?;
        }
    } else if let Some(map) = value.as_object_mut() {
        if let Some(source) = map.get_mut("source_observation_id") {
            let (native, public) = projection.ok_or(EnvironmentError::Io)?;
            if source.as_str() != Some(native) {
                return Err(EnvironmentError::Io);
            }
            *source = json!(public);
        }
        for child in map.values_mut() {
            project_result(child, additions, template, projection)?;
        }
    }
    Ok(())
}

fn valid_handle(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|s| !s.is_empty() && s.len() <= 128)
}

/// One exact method and its provider-native, closed request. The SDK only constructs
/// requests from a verified accessibility reference or an authorized root selector.
pub struct AccessibilityRequest {
    action: Action,
    arguments: Value,
}

impl AccessibilityRequest {
    #[must_use]
    pub const fn action(&self) -> Action {
        self.action
    }

    #[must_use]
    pub const fn arguments(&self) -> &Value {
        &self.arguments
    }
}

/// Original provider evidence for one accessibility mutation. Dispatch completion
/// is separate from an application outcome and from physical-input cleanup.
pub struct AccessibilityMutationResult {
    pub receipt: super::desktop::ComputerReceipt,
    pub effect: super::desktop::ComputerEffect,
    pub dispatch_complete: bool,
    pub content: Value,
}

pub(super) struct Prepared {
    request: AccessibilityRequest,
    references: Vec<Reference>,
    pub alias: Option<String>,
    pub mount: Option<MountId>,
    pub observation: Option<String>,
    pub required: Vec<Action>,
    pub max_result: usize,
}

impl Prepared {
    pub(super) fn action(&self) -> Action {
        self.request.action
    }

    pub(super) fn guard(
        &self,
        #[cfg(feature = "realtime")] stamp: Option<crate::realtime::desktop::Stamp>,
    ) -> impl Fn(&Pinned) -> Result<()> + Clone + Send + Sync + use<> {
        let references = self.references.clone();
        move |pin| {
            if references.iter().any(|reference| {
                #[cfg(feature = "realtime")]
                if reference.stamp != stamp {
                    return true;
                }
                !reference.current(pin)
            }) {
                return Err(EnvironmentError::Stale);
            }
            Ok(())
        }
    }

    pub(super) fn wire(
        mut self,
        anchor: Option<&ComputerAnchor>,
        coordinates: CoordinateSpace,
    ) -> Result<AccessibilityRequest> {
        if let Some(anchor) = anchor {
            if self.request.action == Action::ComputerA11YRoots {
                let scope = &self.request.arguments["scope"];
                let point: Point = serde_json::from_value(scope["point"].clone())
                    .map_err(|_| EnvironmentError::InvalidArguments)?;
                let point = coordinates.point(point, anchor.image_size)?;
                self.request.arguments["scope"] = json!({"kind":"screenshot_point","observation_id":anchor.id,"image_point":point});
            } else if self.request.action == Action::ComputerA11YInspect {
                self.request.arguments["projection_observation_id"] = json!(anchor.id);
            }
        } else if self.observation.is_some() {
            return Err(EnvironmentError::Stale);
        }
        Ok(self.request)
    }
}

pub(super) fn prepare(
    facet: Facet,
    raw: &Value,
    aliases: &References,
) -> std::result::Result<Prepared, SafeFailure> {
    let op = raw["request"]["op"].as_str();
    let action = facet
        .actions()
        .find(|action| {
            if let Some(backend) = facet.backend() {
                return action.accessibility_method().and_then(|method| {
                    method
                        .strip_prefix("computer.")?
                        .strip_prefix(backend)?
                        .strip_prefix('_')
                }) == op
                    && op.is_some();
            }
            true
        })
        .ok_or_else(|| EnvironmentError::InvalidArguments.safe())?;
    let schema = &CONTRACTS["requests"][action.name()];
    if !schema_matches(schema, raw) {
        return Err(EnvironmentError::InvalidArguments.safe());
    }
    let alias = raw["alias"].as_str().map(str::to_owned);
    let observation = raw["scope"]["observation_id"]
        .as_str()
        .or_else(|| raw["projection_observation_id"].as_str())
        .map(str::to_owned);
    let mut refs = Vec::new();
    let mut arguments = expand(schema, raw, aliases, &mut refs).map_err(|error| error.safe())?;
    let root = refs.first();
    if root.is_some_and(|root| {
        refs.iter().any(|reference| {
            reference.mount != root.mount
                || !Weak::ptr_eq(&reference.ready, &root.ready)
                || reference.node()["backend_epoch"] != root.node()["backend_epoch"]
                || reference.node()["backend"] != root.node()["backend"]
        })
    }) || facet
        .backend()
        .is_some_and(|backend| root.is_none_or(|root| root.node()["backend"] != backend))
    {
        return Err(EnvironmentError::Stale.safe());
    }
    let alias = root.map(|root| root.alias.clone()).or(alias);
    let mount = root.map(|root| root.mount);
    let object = arguments
        .as_object_mut()
        .expect("accessibility request object");
    object.remove("alias");
    for (field, wire) in [
        ("ref", "node"),
        ("range_ref", "reference"),
        ("continuation_ref", "cursor"),
    ] {
        if let Some(value) = object.remove(field) {
            object.insert(wire.into(), value);
        }
    }
    if action == Action::ComputerA11YRoots && !object.contains_key("scope") {
        object.insert("scope".into(), json!({"kind":"windows"}));
    }
    let readback = arguments["readback"].as_bool() == Some(true);
    let required = supplemental_actions(action, readback).collect();
    let max_result = arguments["limits"]["max_result_bytes"]
        .as_u64()
        .and_then(|bytes| usize::try_from(bytes).ok())
        .unwrap_or(DEFAULT_RESULT);
    Ok(Prepared {
        request: AccessibilityRequest { action, arguments },
        references: refs,
        alias,
        mount,
        observation,
        required,
        max_result,
    })
}

fn definition(schema: &Value) -> Option<&str> {
    schema["$ref"].as_str()?.strip_prefix("#/$defs/")
}

fn expand(
    schema: &Value,
    value: &Value,
    references: &References,
    retained: &mut Vec<Reference>,
) -> Result<Value> {
    if let Some(name) = definition(schema) {
        if let Some(kind) = ReferenceKind::definition(name) {
            let reference = references.get(
                value.as_str().ok_or(EnvironmentError::InvalidArguments)?,
                kind,
            )?;
            let native = reference.native.clone();
            retained.push(reference);
            return Ok(native);
        }
        return expand(&CONTRACTS["$defs"][name], value, references, retained);
    }
    if let Some(branches) = schema["oneOf"].as_array().or(schema["anyOf"].as_array()) {
        let branch = branches
            .iter()
            .find(|branch| schema_matches(branch, value))
            .ok_or(EnvironmentError::InvalidArguments)?;
        return expand(branch, value, references, retained);
    }
    match value {
        Value::Object(map) => {
            let mut fields = serde_json::Map::new();
            for (key, field) in map {
                let rule = schema["properties"]
                    .get(key)
                    .unwrap_or(&schema["additionalProperties"]);
                let required = schema["required"]
                    .as_array()
                    .is_some_and(|keys| keys.iter().any(|name| name.as_str() == Some(key)));
                // EIP verifies receipts against typed operands. Match its serde default
                // omission, while retaining discriminators and required empty collections.
                if !required
                    && rule.get("const").is_none()
                    && (rule.get("default") == Some(field)
                        || field.as_array().is_some_and(Vec::is_empty)
                        || (rule["additionalProperties"].is_object()
                            && field.as_object().is_some_and(serde_json::Map::is_empty)))
                {
                    continue;
                }
                fields.insert(key.clone(), expand(rule, field, references, retained)?);
            }
            Ok(Value::Object(fields))
        }
        Value::Array(list) => list
            .iter()
            .map(|item| expand(&schema["items"], item, references, retained))
            .collect(),
        Value::Number(number) if schema["type"] == "number" => {
            let double = number.as_f64().ok_or(EnvironmentError::InvalidArguments)?;
            Ok(json!(double))
        }
        _ => Ok(value.clone()),
    }
}

// Checks the finite keyword set used by the pinned input contract. No runtime schemas or
// external references are accepted; the provider also validates its platform-specific rules.
fn schema_matches(schema: &Value, value: &Value) -> bool {
    if let Some(name) = definition(schema) {
        return schema_matches(&CONTRACTS["$defs"][name], value);
    }
    if let Some(choices) = schema["oneOf"].as_array() {
        return choices
            .iter()
            .filter(|choice| schema_matches(choice, value))
            .count()
            == 1;
    }
    if let Some(choices) = schema["anyOf"].as_array() {
        return choices.iter().any(|choice| schema_matches(choice, value));
    }
    if schema
        .get("const")
        .is_some_and(|expected| expected != value)
        || schema["enum"]
            .as_array()
            .is_some_and(|choices| !choices.contains(value))
    {
        return false;
    }
    let length_ok = |len: usize, min: &str, max: &str| {
        schema[min].as_u64().is_none_or(|min| len as u64 >= min)
            && schema[max].as_u64().is_none_or(|max| len as u64 <= max)
    };
    let number_ok = |v: f64| {
        schema["minimum"].as_f64().is_none_or(|min| v >= min)
            && schema["exclusiveMinimum"]
                .as_f64()
                .is_none_or(|min| v > min)
            && schema["maximum"].as_f64().is_none_or(|max| v <= max)
    };
    match schema["type"].as_str() {
        None => schema.is_null() || schema == true,
        Some("object") => value.as_object().is_some_and(|map| {
            length_ok(map.len(), "minProperties", "maxProperties")
                && schema["required"].as_array().is_none_or(|required| {
                    required
                        .iter()
                        .all(|key| map.contains_key(key.as_str().expect("required field")))
                })
                && map.iter().all(|(key, field)| {
                    if let Some(rule) = schema["properties"].get(key) {
                        schema_matches(rule, field)
                    } else {
                        schema["additionalProperties"] != false
                            && schema_matches(&schema["additionalProperties"], field)
                    }
                })
        }),
        Some("string") => value.as_str().is_some_and(|text| {
            length_ok(text.chars().count(), "minLength", "maxLength")
                && length_ok(text.len(), "x-min-utf8-bytes", "x-max-utf8-bytes")
                && schema["pattern"]
                    .as_str()
                    .is_none_or(|pattern| pattern == r"^[^\x00]*$" && !text.contains('\0'))
        }),
        Some("array") => value.as_array().is_some_and(|list| {
            length_ok(list.len(), "minItems", "maxItems")
                && list
                    .iter()
                    .all(|item| schema_matches(&schema["items"], item))
        }),
        Some("number") => value.as_f64().is_some_and(number_ok),
        Some("integer") => {
            (value.is_i64() || value.is_u64()) && value.as_f64().is_some_and(number_ok)
        }
        Some("null") => value.is_null(),
        Some("boolean") => value.is_boolean(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_native_actions_match_their_exact_wire_methods() {
        let mut seen = BTreeSet::new();
        for facet in [Facet::Ax, Facet::Uia, Facet::Atspi] {
            let backend = facet.backend().unwrap();
            for action in facet.actions() {
                assert!(seen.insert(action));
                let variant = &CONTRACTS["requests"][action.name()]["properties"]["request"];
                let rule = &CONTRACTS["$defs"][definition(variant).unwrap()];
                let op = rule["properties"]["op"]["const"].as_str().unwrap();
                assert_eq!(
                    action.accessibility_method(),
                    Some(format!("computer.{backend}_{op}").as_str())
                );
                assert_eq!(rule["additionalProperties"], false);
            }
        }
        assert_eq!(seen.len(), Action::ACCESSIBILITY.len() - 7);
    }

    #[test]
    fn atspi_publication_requires_exact_clipboard_rights_and_prunes_other_variants() {
        let mut visible = BTreeSet::from([
            Action::ComputerAtspiTextCopy,
            Action::ComputerAtspiTextPaste,
        ]);
        assert_eq!(registered(&visible, CoordinateSpace::Pixels).count(), 0);
        visible.insert(Action::ComputerWriteClipboard);
        let tools: Vec<_> = registered(&visible, CoordinateSpace::Pixels).collect();
        assert_eq!(tools.len(), 1);
        let tool = &tools[0].erased.declaration;
        assert_eq!(tool.name, "computer_atspi");
        let schema = &tool.schema;
        assert_eq!(
            schema["properties"]["request"]["oneOf"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert!(schema["$defs"].get("AtspiTextRangeTextCopy").is_some());
        assert!(schema["$defs"].get("AtspiTextPositionTextPaste").is_none());
        assert_eq!(
            supplemental_actions(Action::ComputerAtspiTextCopy, true).collect::<Vec<_>>(),
            [Action::ComputerWriteClipboard, Action::ComputerA11YInspect]
        );
        assert_eq!(
            supplemental_actions(Action::ComputerAtspiTextPaste, false).collect::<Vec<_>>(),
            [Action::ComputerReadClipboard]
        );
    }

    fn reference_template() -> (Reference, MountId) {
        use crate::environment::{
            EnvironmentBinding, EnvironmentMount, EnvironmentSource, MountCatalog,
            direct_local::LocalEnvironmentSource,
        };
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().to_str().unwrap();
        let source = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
        let descriptor = source.descriptor();
        let config = EnvironmentMount {
            alias: "primary".into(),
            working_directory: None,
            ceiling: descriptor.actions,
            binding: EnvironmentBinding {
                target: descriptor.target,
                configuration_revision: "cfg".into(),
                authority_revision: "grant".into(),
                authority: Arc::new(|_| true),
            },
            source,
        };
        let catalog = MountCatalog::new(
            [
                config.clone(),
                EnvironmentMount {
                    alias: "secondary".into(),
                    ..config
                },
            ],
            None,
        )
        .unwrap();
        let (owner, _) = catalog.bind();
        let outline = owner.view().outline();
        let mount_id = |alias: &str| {
            outline
                .mounts
                .iter()
                .find(|mount| mount.alias == alias)
                .unwrap()
                .id
        };
        let reference = Reference {
            id: String::new(),
            kind: ReferenceKind::Node,
            native: Value::Null,
            mount: mount_id("primary"),
            alias: "primary".into(),
            ready: Weak::new(),
            expires: Instant::now() + TTL,
            #[cfg(feature = "realtime")]
            stamp: None,
        };
        (reference, mount_id("secondary"))
    }

    #[test]
    fn projection_preserves_graph_identity_and_rebases_the_observation() {
        let (template, _) = reference_template();
        let node =
            json!({"backend":"ax","backend_epoch":"native-epoch","node_handle":"native-node"});
        let mut result = json!({"root":node,"nodes":[{"reference":node,"image_projection":{"source_observation_id":"native-frame"}}]});
        let mut additions = BTreeMap::new();
        project_result(
            &mut result,
            &mut additions,
            &template,
            Some(("native-frame", "live")),
        )
        .unwrap();
        assert_eq!(additions.len(), 1);
        assert_eq!(result["nodes"][0]["reference"], result["root"]);
        assert_eq!(
            result["nodes"][0]["image_projection"]["source_observation_id"],
            "live"
        );
        assert!(!result.to_string().contains("native-"));
        assert!(
            project_result(
                &mut json!({"source_observation_id":"unexpected"}),
                &mut additions,
                &template,
                Some(("native-frame", "live"))
            )
            .is_err()
        );
        assert!(
            project_result(
                &mut json!({"node_handle":"malformed"}),
                &mut additions,
                &template,
                None
            )
            .is_err()
        );
    }

    #[test]
    fn a11y_prepares_typed_operands_without_cross_mount_or_epoch_handles() {
        let (template, secondary) = reference_template();
        let root = Reference {
            id: Uuid::new_v4().to_string(),
            native: json!({"backend":"ax","backend_epoch":"epoch-one","node_handle":"native-root"}),
            ..template.clone()
        };
        let child = Reference {
            id: Uuid::new_v4().to_string(),
            native: json!({"backend":"ax","backend_epoch":"epoch-one","node_handle":"native-child"}),
            ..template.clone()
        };
        let refs = References::default();
        refs.0.lock().unwrap().extend([root.clone(), child.clone()]);
        let raw =
            json!({"ref":root.id,"request":{"op":"position_set","x":1,"y":2},"readback":false});
        let ready = prepare(Facet::Ax, &raw, &refs).unwrap();
        assert_eq!(ready.action(), Action::ComputerAxPositionSet);
        assert_eq!(ready.alias.as_deref(), Some("primary"));
        assert_eq!(ready.request.arguments()["node"], root.native);
        assert_eq!(
            ready.request.arguments()["request"].to_string(),
            r#"{"op":"position_set","x":1.0,"y":2.0}"#
        );
        assert!(ready.request.arguments().get("readback").is_none());
        let request = json!({"ref":root.id,"request":{"op":"selected_children_set","children":[child.id]},"readback":true});
        assert_eq!(
            prepare(Facet::Ax, &request, &refs).unwrap().required,
            [Action::ComputerA11YInspect]
        );
        refs.0.lock().unwrap()[1].mount = secondary;
        assert!(prepare(Facet::Ax, &request, &refs).is_err());
        let mut entries = refs.0.lock().unwrap();
        entries[1].mount = root.mount;
        entries[1].native["backend_epoch"] = json!("epoch-two");
        drop(entries);
        assert!(prepare(Facet::Ax, &request, &refs).is_err());
    }

    #[test]
    fn screenshot_scope_uses_closed_points_and_only_opaque_references() {
        let refs = References::default();
        let facet = Facet::Read(Action::ComputerA11YRoots);
        let mut raw = json!({"scope":{"kind":"screenshot_point","observation_id":"live","point":{"x":1000,"y":500}}});
        let prepared = prepare(facet, &raw, &refs).unwrap();
        assert_eq!(prepared.observation.as_deref(), Some("live"));
        let anchor = ComputerAnchor {
            id: "provider-observation".into(),
            target_id: "target".into(),
            image_size: [20, 10],
            native: None,
        };
        let request = prepared
            .wire(Some(&anchor), CoordinateSpace::Normalized1000)
            .unwrap();
        assert_eq!(
            request.arguments()["scope"],
            json!({"kind":"screenshot_point","observation_id":"provider-observation","image_point":{"x":19,"y":5}})
        );
        raw["scope"]["point"]["extra"] = json!(9);
        assert!(prepare(facet, &raw, &refs).is_err());
        let inspect = Facet::Read(Action::ComputerA11YInspect);
        assert!(
            prepare(
                inspect,
                &json!({"ref":{"backend":"ax","backend_epoch":"native","node_handle":"private"}}),
                &refs
            )
            .is_err()
        );
        assert!(prepare(inspect, &json!({"ref":Uuid::new_v4().to_string()}), &refs).is_err());
        assert!(
            prepare(
                Facet::Ax,
                &json!({"ref":Uuid::new_v4().to_string(),"request":{"op":"computer.ax_focus"}}),
                &refs
            )
            .is_err()
        );
    }
}
