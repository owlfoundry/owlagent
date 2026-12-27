use std::collections::{BTreeMap, BTreeSet};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent_core::{CallArguments, ErrorKind, SafeFailure};
use owlagent_model::{Strictness, ToolDefinition};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use crate::failure;

const PAGE_BYTES: usize = 32 * 1024;
const PAGE_LIMIT: usize = 100;
pub(crate) const INSTRUCTION: &str = "Use the tool directory controls to discover grouped tools. Inspect a definition with describe_tool, following JSON Pointers and reusing scope with next_offset for subsequent pages. Invoke a discovered tool with call_tool using its group, local name, and arguments.";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Control {
    Groups,
    List,
    Discover,
    Describe,
    Call,
}

impl Control {
    pub(crate) const ALL: [Self; 5] = [
        Self::Groups,
        Self::List,
        Self::Discover,
        Self::Describe,
        Self::Call,
    ];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Groups => "list_tool_groups",
            Self::List => "list_tools",
            Self::Discover => "discover_tools",
            Self::Describe => "describe_tool",
            Self::Call => "call_tool",
        }
    }

    pub(crate) fn projection(self) -> ToolDefinition {
        let mut props = serde_json::Map::new();
        let mut add = |key: &str, schema| {
            props.insert(key.into(), schema);
        };
        if matches!(
            self,
            Self::List | Self::Discover | Self::Describe | Self::Call
        ) {
            add("group", json!({"type":"string"}));
        }
        if matches!(self, Self::Groups | Self::List | Self::Discover) {
            add("cursor", json!({"type":"string"}));
            add(
                "limit",
                json!({"type":"integer","minimum":1,"maximum":PAGE_LIMIT}),
            );
        }
        if matches!(self, Self::List | Self::Discover) {
            add("representation", json!({"enum":["summary", "definition"]}));
        }
        if self == Self::Discover {
            add("query", json!({"type":"string"}));
        }
        if matches!(self, Self::Describe | Self::Call) {
            add("name", json!({"type":"string"}));
        }
        if self == Self::Describe {
            add(
                "pointer",
                json!({"type":"string","description":"Physical JSON Pointer; empty selects the whole definition."}),
            );
            add("offset", json!({"type":"integer","minimum":0}));
            add(
                "scope",
                json!({"type":"string","description":"Scope returned by the preceding page."}),
            );
        }
        if self == Self::Call {
            add("arguments", json!({"type":"object"}));
        }
        let (description, required): (&str, &[&str]) = match self {
            Self::Groups => ("List tool directory groups.", &[]),
            Self::List => ("List tools in the directory.", &[]),
            Self::Discover => ("Search the current tool directory.", &["query"]),
            Self::Describe => (
                "Inspect a directory definition, an indexed section, or a page of long text.",
                &["group", "name"],
            ),
            Self::Call => (
                "Invoke a directory member by group and local name.",
                &["group", "name", "arguments"],
            ),
        };
        ToolDefinition::Function {
            name: self.name().into(),
            description: Some(description.into()),
            strict: Strictness::Auto,
            defer_loading: false,
            input_schema: json!({ "type":"object", "properties": props, "required": required, "additionalProperties": false }),
        }
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct DirectoryEntry {
    pub(crate) description: Option<String>,
    pub(crate) identity: String,
    pub(crate) owner: String,
    pub(crate) group: String,
    pub(crate) local: String,
    pub(crate) canonical: String,
    pub(crate) version: String,
    pub(crate) definition: Value,
    pub(crate) guidance: Option<String>,
}

#[derive(Default)]
pub(crate) struct Directory {
    fingerprint: String,
    groups: BTreeMap<String, Group>,
    entries: Vec<DirectoryEntry>,
}

#[derive(Serialize)]
struct Group {
    description: String,
    count: usize,
}

#[derive(Clone, Copy, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Representation {
    #[default]
    Summary,
    Definition,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Groups {
    cursor: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct List {
    group: Option<String>,
    cursor: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    representation: Representation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Discover {
    query: String,
    group: Option<String>,
    cursor: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    representation: Representation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Describe {
    group: String,
    name: String,
    #[serde(default)]
    pointer: String,
    #[serde(default)]
    offset: usize,
    scope: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Forward {
    pub(crate) group: String,
    pub(crate) name: String,
    pub(crate) arguments: serde_json::Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    scope: String,
    offset: usize,
}

#[derive(Debug)]
pub(crate) enum SearchError {
    Invalid,
    TooLarge,
}

impl SearchError {
    pub(crate) fn failure(self) -> SafeFailure {
        match self {
            Self::Invalid => failure(
                ErrorKind::ToolOrExecution,
                "invalid_tool_search",
                "The ToolSearch arguments or cursor are invalid. Start a new query after the directory changes.",
            ),
            Self::TooLarge => failure(
                ErrorKind::ToolOrExecution,
                "tool_search_size_exceeded",
                "The directory result cannot make progress within the page byte limit.",
            ),
        }
    }
}

pub(crate) fn decode<T: DeserializeOwned>(
    arguments: Option<&CallArguments>,
) -> Result<T, SearchError> {
    match arguments {
        None => T::deserialize(Value::Object(serde_json::Map::new())),
        Some(CallArguments::Json(value @ Value::Object(_))) => T::deserialize(value),
        _ => return Err(SearchError::Invalid),
    }
    .map_err(|_| SearchError::Invalid)
}

impl Directory {
    pub(crate) fn new(
        mut entries: Vec<DirectoryEntry>,
        descriptions: BTreeMap<String, String>,
    ) -> Self {
        entries.sort_unstable_by(|a, b| a.canonical.cmp(&b.canonical));
        let mut groups: BTreeMap<_, _> = descriptions
            .into_iter()
            .map(|(name, description)| {
                (
                    name,
                    Group {
                        description: redact_bearer(&description),
                        count: 0,
                    },
                )
            })
            .collect();
        for entry in &mut entries {
            groups.get_mut(&entry.group).expect("prepared group").count += 1;
            redact_definition(&mut entry.definition);
            entry.description = entry.description.as_deref().map(redact_bearer);
            entry.guidance = entry.guidance.as_deref().map(redact_bearer);
        }
        let fingerprint = digest(&(&entries, &groups, INSTRUCTION));
        Self {
            fingerprint,
            groups,
            entries,
        }
    }

    pub(super) fn entry(&self, canonical: &str) -> Option<&DirectoryEntry> {
        self.entries
            .binary_search_by(|e| e.canonical.as_str().cmp(canonical))
            .ok()
            .map(|i| &self.entries[i])
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn query(
        &self,
        control: Control,
        arguments: Option<&CallArguments>,
        budget: usize,
    ) -> Result<Value, SearchError> {
        let budget = budget.min(PAGE_BYTES);
        match control {
            Control::Groups => {
                let args: Groups = decode(arguments)?;
                let scope = digest(&(&self.fingerprint, control.name()));
                let mut groups = self.groups.iter().enumerate();
                page(
                    &scope,
                    args.cursor.as_deref(),
                    args.limit,
                    self.groups.len(),
                    budget,
                    |offset| {
                        let (_, (name, data)) = groups
                            .find(|(index, _)| *index == offset)
                            .expect("page item");
                        json!({"group":name,"description":data.description,"count":data.count})
                    },
                )
            }
            Control::List => {
                let args: List = decode(arguments)?;
                self.search(
                    control,
                    &Discover {
                        query: String::new(),
                        group: args.group,
                        cursor: args.cursor,
                        limit: args.limit,
                        representation: args.representation,
                    },
                    budget,
                )
            }
            Control::Discover => self.search(control, &decode(arguments)?, budget),
            Control::Describe => {
                let args: Describe = decode(arguments)?;
                if args.group.is_empty() || args.name.is_empty() {
                    return Err(SearchError::Invalid);
                }
                let Some(entry) = self
                    .entries
                    .iter()
                    .find(|entry| entry.group == args.group && entry.local == args.name)
                else {
                    if args.scope.is_some() || args.offset != 0 {
                        return Err(SearchError::Invalid);
                    }
                    return fit(miss(), budget);
                };
                describe(
                    &render(entry, Representation::Definition),
                    &self.fingerprint,
                    &args,
                    budget,
                )
            }
            Control::Call => unreachable!("forwarding does not query the directory"),
        }
    }

    fn search(
        &self,
        control: Control,
        args: &Discover,
        budget: usize,
    ) -> Result<Value, SearchError> {
        let query = args.query.trim();
        let words: Vec<_> = query
            .split_whitespace()
            .map(str::to_ascii_lowercase)
            .collect();
        let mut exact = Vec::new();
        let mut matches = Vec::new();
        for entry in &self.entries {
            if args
                .group
                .as_ref()
                .is_some_and(|group| *group != entry.group)
            {
                continue;
            }
            if query == entry.local || query == entry.canonical {
                exact.push(entry);
            } else if words.is_empty() || keywords(entry, &words) {
                matches.push(entry);
            }
        }
        exact.extend(matches);
        let scope = digest(&(
            &self.fingerprint,
            control.name(),
            query,
            &args.group,
            args.representation,
        ));
        let mut result = page(
            &scope,
            args.cursor.as_deref(),
            args.limit,
            exact.len(),
            budget,
            |offset| render(exact[offset], args.representation),
        )?;
        if exact.is_empty() {
            result["message"] = miss()["message"].clone();
        }
        fit(result, budget)
    }
}

fn describe(
    root: &Value,
    fingerprint: &str,
    args: &Describe,
    budget: usize,
) -> Result<Value, SearchError> {
    let value = select(root, &args.pointer)?;
    if args.scope.is_none() {
        if args.offset != 0 {
            return Err(SearchError::Invalid);
        }
        if fits(value, budget) {
            return Ok(value.clone());
        }
    }
    let kind = match value {
        Value::String(_) => "text",
        Value::Object(_) | Value::Array(_) => "index",
        _ if args.scope.is_none() => return Err(SearchError::TooLarge),
        _ => return Err(SearchError::Invalid),
    };
    let scope = digest(&(fingerprint, &args.group, &args.name, &args.pointer, kind));
    if args.scope.as_ref().is_some_and(|given| *given != scope) {
        return Err(SearchError::Invalid);
    }
    let header = json!({"detail":kind,"pointer":args.pointer,"scope":scope,"offset":args.offset,"next_offset":null});
    match value {
        Value::String(text) => text_page(text, args.offset, &header, budget),
        Value::Object(map) => {
            let keys = map
                .keys()
                .map(|key| key.replace('~', "~0").replace('/', "~1"));
            index_page(keys, map.len(), args, header, budget)
        }
        Value::Array(items) => {
            let keys = (0..items.len()).map(|index| index.to_string());
            index_page(keys, items.len(), args, header, budget)
        }
        _ => unreachable!(),
    }
}

fn select<'a>(mut value: &'a Value, pointer: &str) -> Result<&'a Value, SearchError> {
    if pointer.is_empty() {
        return Ok(value);
    }
    for segment in pointer
        .strip_prefix('/')
        .ok_or(SearchError::Invalid)?
        .split('/')
    {
        let mut key = String::new();
        let mut chars = segment.chars();
        while let Some(ch) = chars.next() {
            key.push(match ch {
                '~' => match chars.next() {
                    Some('0') => '~',
                    Some('1') => '/',
                    _ => return Err(SearchError::Invalid),
                },
                ch => ch,
            });
        }
        value = match value {
            Value::Object(map) => map.get(&key),
            Value::Array(items)
                if key == "0"
                    || (!key.starts_with('0') && key.bytes().all(|b| b.is_ascii_digit())) =>
            {
                key.parse::<usize>().ok().and_then(|index| items.get(index))
            }
            _ => None,
        }
        .ok_or(SearchError::Invalid)?;
    }
    Ok(value)
}

fn text_page(
    text: &str,
    offset: usize,
    header: &Value,
    budget: usize,
) -> Result<Value, SearchError> {
    let start = text
        .char_indices()
        .nth(offset)
        .ok_or(SearchError::Invalid)?
        .0;
    let remaining = &text[start..];
    let ends: Vec<_> = remaining
        .char_indices()
        .skip(1)
        .map(|(byte, _)| byte)
        .chain([remaining.len()])
        .take(budget)
        .collect();
    let chunk = |count: usize| {
        let end = ends[count - 1];
        let mut page = header.clone();
        page["text"] = json!(&remaining[..end]);
        if end != remaining.len() {
            page["next_offset"] = json!(offset + count);
        }
        page
    };
    // The last page has a null next_offset; test it separately before monotone search.
    let mut high = ends.len();
    if ends.last() == Some(&remaining.len()) {
        let final_page = chunk(high);
        if fits(&final_page, budget) {
            return Ok(final_page);
        }
        high -= 1;
    }
    let mut low = 0;
    while low < high {
        let count = low + (high - low).div_ceil(2);
        if fits(&chunk(count), budget) {
            low = count;
        } else {
            high = count - 1;
        }
    }
    if low == 0 {
        return Err(SearchError::TooLarge);
    }
    Ok(chunk(low))
}

fn index_page(
    keys: impl Iterator<Item = String>,
    total: usize,
    args: &Describe,
    mut page: Value,
    budget: usize,
) -> Result<Value, SearchError> {
    if args.offset >= total {
        return Err(if total == 0 && args.scope.is_none() {
            SearchError::TooLarge
        } else {
            SearchError::Invalid
        });
    }
    let mut items = Vec::new();
    for (index, key) in keys.enumerate().skip(args.offset).take(PAGE_LIMIT) {
        items.push(format!("{}/{key}", args.pointer));
        let next = (index + 1 < total).then_some(index + 1);
        page["items"] = json!(items);
        page["next_offset"] = json!(next);
        if !fits(&page, budget) {
            items.pop();
            if items.is_empty() {
                return Err(SearchError::TooLarge);
            }
            page["items"] = json!(items);
            page["next_offset"] = json!(index);
            return fit(page, budget);
        }
    }
    Ok(page)
}

const REDACTED: &str = "[REDACTED]";

fn sensitive(key: &str, value: &Value) -> bool {
    if key == "credential_configured" && value.is_boolean() {
        return false;
    }
    let mut normalized = String::with_capacity(key.len());
    let mut previous = '\0';
    let mut characters = key.chars().peekable();
    while let Some(ch) = characters.next() {
        if ch.is_ascii_uppercase()
            && (previous.is_ascii_lowercase()
                || previous.is_ascii_digit()
                || previous.is_ascii_uppercase()
                    && characters.peek().is_some_and(char::is_ascii_lowercase))
        {
            normalized.push('_');
        }
        normalized.push(if matches!(ch, '-' | '.') {
            '_'
        } else {
            ch.to_ascii_lowercase()
        });
        previous = ch;
    }
    let key = normalized.as_str();
    key.contains("api_key")
        || key == "apikey"
        || key.split('_').any(|word| {
            matches!(
                word,
                "authorization"
                    | "credential"
                    | "credentials"
                    | "grant"
                    | "grants"
                    | "password"
                    | "passwd"
                    | "secret"
                    | "token"
            )
        })
}

fn schema_map(key: &str) -> bool {
    matches!(
        key,
        "properties"
            | "patternProperties"
            | "$defs"
            | "definitions"
            | "dependentSchemas"
            | "dependencies"
    )
}

fn schema_child(key: &str) -> bool {
    matches!(
        key,
        "items"
            | "additionalItems"
            | "additionalProperties"
            | "contains"
            | "propertyNames"
            | "unevaluatedItems"
            | "unevaluatedProperties"
            | "not"
            | "if"
            | "then"
            | "else"
            | "allOf"
            | "anyOf"
            | "oneOf"
            | "prefixItems"
            | "contentSchema"
    )
}

fn redact_definition(schema: &mut Value) {
    let mut pending = Vec::new();
    let mut sensitive_targets = BTreeSet::new();
    let mut locations = BTreeMap::new();
    let mut references = SchemaReferences::new();
    walk_schema(schema, "", false, &mut |node, pointer, sensitive| {
        locations.insert(pointer.to_owned(), node);
        references.register(node, pointer);
        if sensitive && let Some(reference) = node["$ref"].as_str() {
            pending.push((pointer.to_owned(), reference));
        }
    });
    while let Some((source, reference)) = pending.pop() {
        for pointer in references.targets(&source, reference) {
            // Match actual schema nodes, not arbitrary JSON values such as examples.
            if let Some(&target) = locations.get(&pointer)
                && sensitive_targets.insert(pointer.clone())
            {
                walk_schema(target, &pointer, true, &mut |node, pointer, _| {
                    if let Some(reference) = node["$ref"].as_str() {
                        pending.push((pointer.to_owned(), reference));
                    }
                });
            }
        }
    }
    for pointer in sensitive_targets {
        if let Some(target) = schema.pointer_mut(&pointer) {
            redact(target, Some(true));
        }
    }
    redact(schema, Some(false));
}

/// Index only resources supplied in the document. Relative identifiers can share an
/// anonymous base for comparison, but no URI (resolved or otherwise) is retrieved.
struct SchemaReferences {
    bases: BTreeMap<String, Option<Url>>,
    resources: BTreeMap<String, BTreeSet<String>>,
    anchors: BTreeMap<String, BTreeMap<String, Vec<String>>>,
}

impl SchemaReferences {
    fn new() -> Self {
        Self {
            bases: BTreeMap::from([(
                String::new(),
                Some(Url::parse("owlagent-schema:/").expect("anonymous schema base")),
            )]),
            resources: BTreeMap::new(),
            anchors: BTreeMap::new(),
        }
    }

    fn register(&mut self, node: &Value, pointer: &str) {
        let identifier = node["$id"].as_str().unwrap_or_default();
        let (id, _) = identifier.split_once('#').unwrap_or((identifier, ""));
        if !id.is_empty() {
            let base = self.resolve(self.resource(pointer), id);
            for id in [Some(id), base.as_ref().map(Url::as_str)]
                .into_iter()
                .flatten()
            {
                self.resources
                    .entry(id.to_owned())
                    .or_default()
                    .insert(pointer.to_owned());
            }
            self.bases.insert(pointer.to_owned(), base);
        }
        if let Some(anchor) = node["$anchor"]
            .as_str()
            .or_else(|| identifier.strip_prefix('#'))
        {
            self.anchors
                .entry(self.resource(pointer).to_owned())
                .or_default()
                .entry(anchor.to_owned())
                .or_default()
                .push(pointer.to_owned());
        }
    }

    fn resource<'a>(&self, mut pointer: &'a str) -> &'a str {
        while let Some((parent, _)) = pointer.rsplit_once('/') {
            if self.bases.contains_key(pointer) {
                return pointer;
            }
            pointer = parent;
        }
        ""
    }

    fn resolve(&self, root: &str, id: &str) -> Option<Url> {
        Url::options()
            .base_url(self.bases[root].as_ref())
            .parse(id)
            .ok()
    }

    fn targets(&self, source: &str, reference: &str) -> Vec<String> {
        let (id, fragment) = reference.split_once('#').unwrap_or((reference, ""));
        let Some(fragment) = decode_ref_fragment(fragment) else {
            return Vec::new();
        };
        let source_root = self.resource(source);
        let resolved = if id.is_empty() {
            None
        } else {
            self.resolve(source_root, id)
        };
        let canonical = if id.is_empty() {
            self.bases[source_root].as_ref()
        } else {
            resolved.as_ref()
        };
        let mut roots: BTreeSet<_> = [Some(id), canonical.map(Url::as_str)]
            .into_iter()
            .flatten()
            .filter_map(|id| self.resources.get(id))
            .flatten()
            .map(String::as_str)
            .collect();
        if id.is_empty() {
            roots.insert(source_root);
        }
        let mut targets = Vec::new();
        for root in roots {
            if fragment.is_empty() || fragment.starts_with('/') {
                targets.push(format!("{root}{fragment}"));
            } else if let Some(anchors) = self.anchors.get(root).and_then(|map| map.get(&fragment))
            {
                targets.extend(anchors.iter().cloned());
            }
        }
        targets
    }
}

fn walk_schema<'a>(
    node: &'a Value,
    pointer: &str,
    inherited: bool,
    visit: &mut impl FnMut(&'a Value, &str, bool),
) {
    match node {
        Value::Object(map) => {
            visit(node, pointer, inherited);
            for (key, child) in map {
                if schema_map(key)
                    && let Some(children) = child.as_object()
                {
                    for (name, member) in children {
                        if !member.is_object() {
                            continue;
                        }
                        let name_segment = name.replace('~', "~0").replace('/', "~1");
                        walk_schema(
                            member,
                            &format!("{pointer}/{key}/{name_segment}"),
                            inherited || sensitive(name, member),
                            visit,
                        );
                    }
                } else if schema_child(key) {
                    walk_schema(child, &format!("{pointer}/{key}"), inherited, visit);
                }
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                walk_schema(item, &format!("{pointer}/{index}"), inherited, visit);
            }
        }
        _ => (),
    }
}

fn decode_ref_fragment(fragment: &str) -> Option<String> {
    let mut input = fragment.bytes();
    let mut decoded = Vec::with_capacity(fragment.len());
    while let Some(byte) = input.next() {
        decoded.push(if byte == b'%' {
            let high = char::from(input.next()?).to_digit(16)?;
            let low = char::from(input.next()?).to_digit(16)?;
            u8::try_from(high * 16 + low).ok()?
        } else {
            byte
        });
    }
    String::from_utf8(decoded).ok()
}

// Some marks a physical schema node and whether it is inside an authority-bearing field.
fn redact(value: &mut Value, schema: Option<bool>) {
    match value {
        Value::String(text) => *text = redact_bearer(text),
        Value::Array(items) => items.iter_mut().for_each(|item| redact(item, schema)),
        Value::Object(map) => {
            for (key, child) in map {
                if schema == Some(true)
                    && matches!(
                        key.as_str(),
                        "default" | "const" | "example" | "examples" | "enum"
                    )
                {
                    *child = if matches!(key.as_str(), "examples" | "enum") {
                        json!([REDACTED])
                    } else {
                        json!(REDACTED)
                    };
                } else if let Some(inherited) = schema
                    && schema_map(key)
                    && let Value::Object(names) = child
                {
                    for (name, node) in names {
                        if node.is_object() || node.is_boolean() {
                            redact(node, Some(inherited || sensitive(name, node)));
                        } else if key == "dependencies" && node.is_array() {
                            redact(node, None);
                        } else {
                            *node = json!(REDACTED);
                        }
                    }
                } else if sensitive(key, child) {
                    *child = json!(REDACTED);
                } else {
                    redact(child, if schema_child(key) { schema } else { None });
                }
            }
        }
        _ => {}
    }
}

fn redact_bearer(text: &str) -> String {
    let mut result = String::new();
    let mut tail = text;
    while let Some((start, end)) =
        tail.as_bytes()
            .windows(6)
            .enumerate()
            .find_map(|(index, bytes)| {
                if !bytes.eq_ignore_ascii_case(b"bearer")
                    || tail[..index]
                        .chars()
                        .next_back()
                        .is_some_and(|ch| ch.is_alphanumeric() || ch == '_')
                {
                    return None;
                }
                let after = &tail[index + 6..];
                let token = after.trim_start();
                let bytes = token
                    .bytes()
                    .take_while(|b| b.is_ascii_alphanumeric() || b"._~+/=-".contains(b))
                    .count();
                (after.len() != token.len() && bytes > 0)
                    .then_some((index, tail.len() - token.len() + bytes))
            })
    {
        result.push_str(&tail[..start]);
        result.push_str("Bearer [REDACTED]");
        tail = &tail[end..];
    }
    result.push_str(tail);
    result
}

fn keywords(entry: &DirectoryEntry, words: &[String]) -> bool {
    let local = entry.local.to_ascii_lowercase();
    let canonical = entry.canonical.to_ascii_lowercase();
    let description = entry
        .description
        .as_deref()
        .unwrap_or_default()
        .to_ascii_lowercase();
    words
        .iter()
        .all(|word| local.contains(word) || canonical.contains(word) || description.contains(word))
}

fn render(entry: &DirectoryEntry, representation: Representation) -> Value {
    let mut item = json!({"group":entry.group,"name":entry.local,"canonical_name":entry.canonical,"description":entry.description});
    if representation == Representation::Definition {
        item["schema"] = entry.definition.clone();
        item["guidance"] = json!(entry.guidance.as_slice());
    }
    item
}

pub(crate) fn miss() -> Value {
    json!({"message":"No tool matches in the current scope. Rediscover tools before trying again."})
}

fn digest(value: &impl Serialize) -> String {
    hex::encode(Sha256::digest(
        serde_json::to_vec(value).expect("directory values are serializable"),
    ))
}

fn fits(value: &Value, budget: usize) -> bool {
    crate::json_size::compact_bytes(value, budget).is_some()
}

fn fit(value: Value, budget: usize) -> Result<Value, SearchError> {
    if !fits(&value, budget) {
        return Err(SearchError::TooLarge);
    }
    Ok(value)
}

fn page(
    scope: &str,
    cursor: Option<&str>,
    limit: Option<usize>,
    total: usize,
    budget: usize,
    mut item: impl FnMut(usize) -> Value,
) -> Result<Value, SearchError> {
    let limit = limit.unwrap_or(20);
    if !(1..=PAGE_LIMIT).contains(&limit) {
        return Err(SearchError::Invalid);
    }
    let offset = if let Some(cursor) = cursor {
        if cursor.len() > 256 {
            return Err(SearchError::Invalid);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(cursor)
            .map_err(|_| SearchError::Invalid)?;
        let cursor: Cursor = serde_json::from_slice(&bytes).map_err(|_| SearchError::Invalid)?;
        if cursor.scope != scope || cursor.offset > total {
            return Err(SearchError::Invalid);
        }
        cursor.offset
    } else {
        0
    };
    let next = |offset| {
        (offset < total).then(|| {
            URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&Cursor {
                    scope: scope.into(),
                    offset,
                })
                .expect("cursor is serializable"),
            )
        })
    };
    let mut page = json!({"total":total,"items":[],"next":null});
    let mut size =
        crate::json_size::compact_bytes(&page, budget).ok_or(SearchError::TooLarge)? - "null".len();
    let mut cursor = next(offset);
    let items = page["items"].as_array_mut().expect("items array");
    for index in offset..total.min(offset.saturating_add(limit)) {
        let item = item(index);
        let following = next(index + 1);
        // Base64url needs no JSON escaping. A subsequent item adds one comma.
        let next_size = following
            .as_ref()
            .map_or("null".len(), |value| value.len() + 2);
        let separator = usize::from(!items.is_empty());
        let available = budget.saturating_sub(size + separator + next_size);
        let Some(item_bytes) = crate::json_size::compact_bytes(&item, available) else {
            if items.is_empty() {
                return Err(SearchError::TooLarge);
            }
            break;
        };
        size += separator + item_bytes;
        cursor = following;
        items.push(item);
    }
    page["next"] = json!(cursor);
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(group: &str, name: &str, description: &str) -> DirectoryEntry {
        DirectoryEntry {
            identity: format!("tool/{group}/{name}"),
            owner: "test".into(),
            group: group.into(),
            local: name.into(),
            canonical: format!("{group}__{name}"),
            version: "active".into(),
            description: Some(description.into()),
            definition: json!({"type": "object", "description": description}),
            guidance: None,
        }
    }

    fn directory(description: &str) -> Directory {
        Directory::new(
            vec![
                entry("beta", "find", "Text archive"),
                entry("alpha", "zed", description),
                entry("alpha", "find", "Text index"),
                entry("alpha", "bar", "Find TEXT"),
            ],
            [
                ("alpha".into(), "First".into()),
                ("beta".into(), "Second".into()),
            ]
            .into(),
        )
    }

    fn discover(directory: &Directory, arguments: Value) -> Result<Value, SearchError> {
        directory.query(
            Control::Discover,
            Some(&CallArguments::Json(arguments)),
            PAGE_BYTES,
        )
    }

    #[test]
    fn directory_filters_ranks_and_binds_cursors_to_content_and_query() {
        let dir = directory("find text details");
        let first = discover(&dir, json!({"query":"  find ","group":"alpha","limit":1})).unwrap();
        assert_eq!(first["total"], 3);
        assert_eq!(first["items"][0]["name"], "find");
        let cursor = &first["next"];
        let args = json!({"query":"find","group":"alpha","cursor":cursor});
        let resumed = discover(&directory("find text details"), args.clone()).unwrap();
        assert_eq!(resumed["items"][0]["name"], "bar");
        assert_eq!(resumed["items"][1]["name"], "zed");
        assert!(resumed["next"].is_null());
        assert!(matches!(
            discover(&directory("find text elsewhere"), args.clone()),
            Err(SearchError::Invalid)
        ));
        for (key, value) in [
            ("group", json!("beta")),
            ("query", json!("text")),
            ("representation", json!("definition")),
        ] {
            let mut changed = args.clone();
            changed[key] = value;
            assert!(matches!(discover(&dir, changed), Err(SearchError::Invalid)));
        }
        let keywords = discover(&dir, json!({"query":"FIND TEXT","group":"alpha"})).unwrap();
        assert_eq!(keywords["total"], 3);
        assert_eq!(keywords["items"][0]["name"], "bar");
        let exact = discover(&dir, json!({"query":"beta__find"})).unwrap();
        assert_eq!(exact["items"][0]["group"], "beta");
    }

    fn inspect(dir: &Directory, extra: Value, budget: usize) -> Result<Value, SearchError> {
        let mut args = json!({"group":"alpha","name":"zed"});
        let Value::Object(extra) = extra else {
            panic!("description arguments must be an object");
        };
        args.as_object_mut().unwrap().extend(extra);
        dir.query(Control::Describe, Some(&CallArguments::Json(args)), budget)
    }

    #[test]
    fn description_pages_count_unicode_scalars_and_meter_json_escapes() {
        let text = "雪🙂\"\\\n".repeat(200);
        let dir = directory(&text);
        let mut args = json!({"pointer":"/description"});
        let budget = 225;
        let mut collected = String::new();
        loop {
            let page = inspect(&dir, args.clone(), budget).unwrap();
            assert!(fits(&page, budget));
            assert_eq!(page["offset"], collected.chars().count());
            collected.push_str(page["text"].as_str().unwrap());
            if page["next_offset"].is_null() {
                break;
            }
            args["offset"] = page["next_offset"].clone();
            args["scope"] = page["scope"].clone();
            assert!(matches!(
                inspect(&directory("changed"), args.clone(), budget),
                Err(SearchError::Invalid)
            ));
            let mut bad = args.clone();
            bad["pointer"] = json!("/schema/description");
            assert!(matches!(
                inspect(&dir, bad, budget),
                Err(SearchError::Invalid)
            ));
        }
        assert_eq!(collected, text);
        assert!(matches!(
            inspect(&dir, json!({"pointer":"/description"}), 8),
            Err(SearchError::TooLarge)
        ));
        let index = inspect(&dir, json!({}), budget).unwrap();
        assert_eq!(index["detail"], "index");
        assert!(
            index["items"]
                .as_array()
                .unwrap()
                .contains(&json!("/description"))
        );
    }

    #[test]
    fn local_definition_references_inherit_sensitive_literals_without_resolving_queries() {
        let mut e = entry("alpha", "zed", "fixture");
        e.definition = json!({
            "type":"object",
            "properties":{
                "api_key":{"$ref":"#/$defs/Value"},
                "password":{"$ref":"#/definitions/escaped~1%20name"},
                "secret":{"$ref":"https://invalid.schema.example#/$defs/Public"},
                "public":{"$ref":"#/$defs/Public"}
            },
            "$defs":{
                "Value":{"allOf":[{"$ref":"#/definitions/Leaf"}],"default":"hidden-default"},
                "Public":{"default":"public-default"}
            },
            "definitions":{
                "Leaf":{"$ref":"#/$defs/Value","const":"hidden-const","example":"hidden-example","examples":["hidden-examples"],"enum":["hidden-enum"]},
                "escaped/ name":{"default":"hidden-escaped"}
            }
        });
        let dir = Directory::new(vec![e], [("alpha".into(), "Group".into())].into());
        let whole = inspect(&dir, json!({}), PAGE_BYTES).unwrap();
        assert!(!whole.to_string().contains("hidden-"));
        assert_eq!(
            whole["schema"]["$defs"]["Public"]["default"],
            "public-default"
        );
        assert_eq!(
            whole["schema"]["properties"]["api_key"]["$ref"],
            "#/$defs/Value"
        );
        for pointer in [
            "/schema/$defs/Value/default",
            "/schema/definitions/Leaf/const",
            "/schema/definitions/Leaf/example",
            "/schema/definitions/Leaf/examples/0",
            "/schema/definitions/Leaf/enum/0",
            "/schema/definitions/escaped~1 name/default",
        ] {
            assert_eq!(
                inspect(&dir, json!({"pointer":pointer}), PAGE_BYTES).unwrap(),
                REDACTED
            );
        }
        assert!(matches!(
            inspect(
                &dir,
                json!({"pointer":"/schema/properties/api_key/default"}),
                PAGE_BYTES
            ),
            Err(SearchError::Invalid)
        ));
    }

    #[test]
    fn local_definition_references_follow_schema_dependencies_and_nested_resource_roots() {
        let mut e = entry("alpha", "zed", "fixture");
        e.definition = json!({
            "dependencies":{
                "trigger":{"properties":{"password":{"$ref":"#/definitions/Outer"}}},
                "toggle":["name", "api_key"]
            },
            "definitions":{
                "Outer":{"dependencies":{"toggle":{"const":"hidden-dependency"}}}
            },
            "$defs":{
                "Value":{"$anchor":"leaf","default":"public-root"},
                "payload/test":{
                    "$id":"urn:fixture:payload",
                    "properties":{"token":{"$ref":"#/$defs/Value"}},
                    "$defs":{
                        "Value":{"$ref":"#leaf","default":"hidden-nested"},
                        "Leaf":{"$anchor":"leaf","example":"hidden-transitive-nested"}
                    }
                }
            }
        });
        let dir = Directory::new(vec![e], [("alpha".into(), "Group".into())].into());
        let whole = inspect(&dir, json!({}), PAGE_BYTES).unwrap();
        let schema = &whole["schema"];
        assert!(!schema.to_string().contains("hidden-"));
        assert_eq!(schema["$defs"]["Value"]["default"], "public-root");
        assert_eq!(schema["dependencies"]["toggle"], json!(["name", "api_key"]));
        for pointer in [
            "/schema/definitions/Outer/dependencies/toggle/const",
            "/schema/$defs/payload~1test/$defs/Value/default",
            "/schema/$defs/payload~1test/$defs/Leaf/example",
        ] {
            assert_eq!(
                inspect(&dir, json!({"pointer":pointer}), PAGE_BYTES).unwrap(),
                REDACTED
            );
        }
    }

    #[test]
    fn cross_resource_references_redact_urns_pointers_and_anchors() {
        for (reference, pointer) in [
            ("urn:fixture:payload", "/schema/$defs/Value/default"),
            (
                "urn:fixture:payload#/$defs/Leaf",
                "/schema/$defs/Value/$defs/Leaf/default",
            ),
            (
                "urn:fixture:payload#safe%2Dleaf",
                "/schema/$defs/Value/$defs/Leaf/default",
            ),
        ] {
            let mut e = entry("alpha", "zed", "fixture");
            e.definition = json!({
                "type":"object",
                "properties":{"api_key":{"$ref":reference}},
                "$defs":{"Value":{
                    "$id":"urn:fixture:payload", "type":"string",
                    "$defs":{"Leaf":{"$anchor":"safe-leaf","type":"string"}}
                }}
            });
            let path = pointer.strip_prefix("/schema").unwrap();
            let (parent, _) = path.rsplit_once('/').unwrap();
            e.definition.pointer_mut(parent).unwrap()["default"] = json!("hidden-fixture");
            let dir = Directory::new(vec![e], [("alpha".into(), "Group".into())].into());
            let whole = inspect(&dir, json!({}), PAGE_BYTES).unwrap();
            assert_eq!(
                whole.pointer(pointer),
                Some(&json!(REDACTED)),
                "{reference}"
            );
            assert_eq!(whole["schema"]["properties"]["api_key"]["$ref"], reference);
            assert_eq!(
                inspect(&dir, json!({"pointer":pointer}), PAGE_BYTES).unwrap(),
                REDACTED,
                "{reference}"
            );
        }
    }

    #[test]
    fn cross_resource_references_resolve_scoped_relative_ids_and_redact_duplicate_matches() {
        let mut e = entry("alpha", "zed", "fixture");
        e.definition = json!({
            "$id":"https://schema.example/catalog/main.json",
            "type":"object",
            "properties":{
                "api_key":{"$ref":"./nested/payload.json#root"},
                "password":{"$ref":"https://schema.example/catalog/nested/payload.json#root"},
                "secret":{"$ref":"https://unmatched.example/catalog/nested/public.json"}
            },
            "$defs":{
                "One":{"$id":"nested/payload.json","$anchor":"root","default":"hidden-first",
                       "$ref":"../shared.json#/$defs/Leaf"},
                "Two":{"$id":"https://schema.example/catalog/nested/payload.json","$anchor":"root",
                       "default":"hidden-duplicate"},
                "Shared":{"$id":"shared.json","$defs":{"Leaf":{"const":"hidden-transitive"}}},
                "Public":{"$id":"nested/public.json","default":"public-default"}
            }
        });
        let dir = Directory::new(vec![e], [("alpha".into(), "Group".into())].into());
        let whole = inspect(&dir, json!({}), PAGE_BYTES).unwrap();
        assert!(!whole.to_string().contains("hidden-"));
        assert_eq!(
            whole["schema"]["$defs"]["Public"]["default"],
            "public-default"
        );
        for pointer in [
            "/schema/$defs/One/default",
            "/schema/$defs/Two/default",
            "/schema/$defs/Shared/$defs/Leaf/const",
        ] {
            assert_eq!(
                inspect(&dir, json!({"pointer":pointer}), PAGE_BYTES).unwrap(),
                REDACTED
            );
        }
    }

    #[test]
    fn cross_resource_references_cover_embedded_resources_outside_definitions() {
        let mut e = entry("alpha", "zed", "fixture");
        e.definition = json!({
            "type":"object",
            "properties":{"api_key":{"$ref":"./payload#entry"}},
            "allOf":[
                {"$id":"payload","$anchor":"entry","$ref":"#leaf","default":"hidden-entry",
                 "properties":{"member":{"$anchor":"leaf","default":"hidden-leaf"}}},
                {"$id":"./payload",
                 "properties":{"member":{"$anchor":"leaf","default":"hidden-duplicate-leaf"}}}
            ]
        });
        let dir = Directory::new(vec![e], [("alpha".into(), "Group".into())].into());
        let whole = inspect(&dir, json!({}), PAGE_BYTES).unwrap();
        assert!(!whole.to_string().contains("hidden-"));
        for pointer in [
            "/schema/allOf/0/default",
            "/schema/allOf/0/properties/member/default",
            "/schema/allOf/1/properties/member/default",
        ] {
            assert_eq!(
                inspect(&dir, json!({"pointer":pointer}), PAGE_BYTES).unwrap(),
                REDACTED
            );
        }
    }

    #[test]
    fn description_pointers_see_only_the_frozen_safe_definition() {
        let mut e = entry("alpha", "zed", "bEaReR raw-description");
        e.guidance = Some("Bearer\nraw-guidance".into());
        e.definition["properties"] = json!({
            "clientSecret": {"default":"raw-secret"},
            "apiKey": {"default":"raw-api-key"},
            "accessToken": {"default":"raw-token"},
            "api_key": {"anyOf":[{"items":{"default":"raw-default","const":"raw-const","examples":["raw-example"],"enum":["raw-enum"]}}]},
            "slash/~": {"description":"Bearer raw-property", "$ref":"https://invalid.schema.example"}
        });
        e.definition["$defs"] = json!({"token":{"default":"raw-token"}});
        let dir = Directory::new(vec![e], [("alpha".into(), "Group".into())].into());
        let get = |pointer: &str| inspect(&dir, json!({"pointer":pointer}), PAGE_BYTES);
        assert_eq!(get("/guidance/0").unwrap(), "Bearer [REDACTED]");
        assert_eq!(
            get("/schema/properties/slash~1~0/description").unwrap(),
            "Bearer [REDACTED]"
        );
        assert_eq!(
            get("/schema/properties/api_key/anyOf/0/items/default").unwrap(),
            REDACTED
        );
        assert_eq!(get("/schema/$defs/token/default").unwrap(), REDACTED);
        for key in ["clientSecret", "apiKey", "accessToken"] {
            assert_eq!(
                get(&format!("/schema/properties/{key}/default")).unwrap(),
                REDACTED
            );
        }
        for invalid in [
            "#/schema",
            "/guidance/-",
            "/guidance/01",
            "/guidance/-1",
            "/guidance/1",
            "/guidance/",
            "/schema/properties/slash~1~2",
            "/schema/properties/~",
            "/schema/properties/slash~1~0/$ref/type",
        ] {
            assert!(
                matches!(get(invalid), Err(SearchError::Invalid)),
                "{invalid}"
            );
        }
        let full = get("").unwrap();
        assert!(!full.to_string().contains("raw-"));
        for control in [Control::List, Control::Discover] {
            let args = if control == Control::Discover {
                json!({"query":"zed","representation":"definition"})
            } else {
                json!({"representation":"definition"})
            };
            let value = dir
                .query(control, Some(&CallArguments::Json(args)), PAGE_BYTES)
                .unwrap();
            assert_eq!(value["items"][0], full);
        }
    }

    #[test]
    fn page_rejects_bad_offsets_and_never_splits_definitions() {
        let cursor =
            |offset| URL_SAFE_NO_PAD.encode(json!({"scope":"test","offset":offset}).to_string());
        let end = page("test", Some(&cursor(2)), Some(1), 2, PAGE_BYTES, |_| {
            panic!("end page")
        })
        .unwrap();
        assert_eq!(end, json!({"total":2,"items":[],"next":null}));
        for offset in [-1, 3] {
            assert!(matches!(
                page(
                    "test",
                    Some(&cursor(offset)),
                    Some(1),
                    2,
                    PAGE_BYTES,
                    |_| Value::Null
                ),
                Err(SearchError::Invalid)
            ));
        }
        let dir = directory(&"x".repeat(PAGE_BYTES));
        assert!(matches!(
            discover(&dir, json!({"query":"zed","representation":"definition"})),
            Err(SearchError::TooLarge)
        ));
        let full = page("test", None, None, 2, PAGE_BYTES, |index| {
            json!("x".repeat(if index == 0 { 5 } else { PAGE_BYTES }))
        })
        .unwrap();
        assert_eq!(full["items"], json!(["xxxxx"]));
        assert!(full["next"].is_string());
    }
}
