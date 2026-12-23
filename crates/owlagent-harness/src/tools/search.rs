use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent_core::{CallArguments, ErrorKind, SafeFailure};
use owlagent_model::{ToolKind, ToolSchemaSpec};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::failure;

const PAGE_BYTES: usize = 32 * 1024;
const PAGE_LIMIT: usize = 100;
pub(crate) const INSTRUCTION: &str = "Use the tool directory controls to discover grouped tools. Invoke a discovered tool with call_tool using its group, local name, and arguments.";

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

    pub(crate) fn projection(self) -> ToolSchemaSpec {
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
        if self == Self::Call {
            add("arguments", json!({"type":"object"}));
        }
        let (description, required): (&str, &[&str]) = match self {
            Self::Groups => ("List tool directory groups.", &[]),
            Self::List => ("List tools in the directory.", &[]),
            Self::Discover => ("Search the current tool directory.", &["query"]),
            Self::Describe => (
                "Retrieve a complete directory definition.",
                &["group", "name"],
            ),
            Self::Call => (
                "Invoke a directory member by group and local name.",
                &["group", "name", "arguments"],
            ),
        };
        ToolSchemaSpec {
            name: self.name().into(),
            kind: ToolKind::Proxy,
            schema: json!({ "type":"object", "description":description, "properties": props, "required": required, "additionalProperties": false }),
        }
    }
}

#[derive(Serialize)]
pub(crate) struct DirectoryEntry {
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
                "A complete directory entry exceeds the page byte limit.",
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
                        description,
                        count: 0,
                    },
                )
            })
            .collect();
        for entry in &entries {
            groups.get_mut(&entry.group).expect("prepared group").count += 1;
        }
        let fingerprint = digest(&(&entries, &groups, INSTRUCTION));
        Self {
            fingerprint,
            groups,
            entries,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn query(
        &self,
        control: Control,
        arguments: Option<&CallArguments>,
    ) -> Result<Value, SearchError> {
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
                )
            }
            Control::Discover => self.search(control, &decode(arguments)?),
            Control::Describe => {
                let args: Describe = decode(arguments)?;
                if args.group.is_empty() || args.name.is_empty() {
                    return Err(SearchError::Invalid);
                }
                self.entries
                    .iter()
                    .find(|entry| entry.group == args.group && entry.local == args.name)
                    .map_or_else(
                        || Ok(miss()),
                        |entry| fit(render(entry, Representation::Definition)),
                    )
            }
            Control::Call => unreachable!("forwarding does not query the directory"),
        }
    }

    fn search(&self, control: Control, args: &Discover) -> Result<Value, SearchError> {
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
            |offset| render(exact[offset], args.representation),
        )?;
        if exact.is_empty() {
            result["message"] = miss()["message"].clone();
        }
        Ok(result)
    }
}

fn keywords(entry: &DirectoryEntry, words: &[String]) -> bool {
    let local = entry.local.to_ascii_lowercase();
    let canonical = entry.canonical.to_ascii_lowercase();
    let description = entry.definition["description"]
        .as_str()
        .unwrap_or_default()
        .to_ascii_lowercase();
    words
        .iter()
        .all(|word| local.contains(word) || canonical.contains(word) || description.contains(word))
}

fn render(entry: &DirectoryEntry, representation: Representation) -> Value {
    let mut item = json!({"group":entry.group,"name":entry.local,"canonical_name":entry.canonical,"description":entry.definition["description"]});
    if representation == Representation::Definition {
        item["schema"] = entry.definition.clone();
        item["guidance"] = json!(entry.guidance);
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

fn fit(value: Value) -> Result<Value, SearchError> {
    if compact_len(&value) > PAGE_BYTES {
        return Err(SearchError::TooLarge);
    }
    Ok(value)
}

fn compact_len(value: &impl Serialize) -> usize {
    #[derive(Default)]
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count::default();
    serde_json::to_writer(&mut count, value).expect("JSON is serializable");
    count.0
}

fn page(
    scope: &str,
    cursor: Option<&str>,
    limit: Option<usize>,
    total: usize,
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
    let mut size = compact_len(&page) - "null".len();
    let mut cursor = next(offset);
    let items = page["items"].as_array_mut().expect("items array");
    for index in offset..total.min(offset.saturating_add(limit)) {
        let item = item(index);
        let following = next(index + 1);
        // Base64url needs no JSON escaping. A subsequent item adds one comma.
        let next_size = following
            .as_ref()
            .map_or("null".len(), |value| value.len() + 2);
        let candidate_size = size
            .saturating_add(compact_len(&item))
            .saturating_add(usize::from(!items.is_empty()));
        if candidate_size.saturating_add(next_size) > PAGE_BYTES {
            if items.is_empty() {
                return Err(SearchError::TooLarge);
            }
            break;
        }
        size = candidate_size;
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
        directory.query(Control::Discover, Some(&CallArguments::Json(arguments)))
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

    #[test]
    fn page_rejects_bad_offsets_and_never_splits_definitions() {
        let cursor =
            |offset| URL_SAFE_NO_PAD.encode(json!({"scope":"test","offset":offset}).to_string());
        let end = page("test", Some(&cursor(2)), Some(1), 2, |_| panic!("end page")).unwrap();
        assert_eq!(end, json!({"total":2,"items":[],"next":null}));
        for offset in [-1, 3] {
            assert!(matches!(
                page("test", Some(&cursor(offset)), Some(1), 2, |_| Value::Null),
                Err(SearchError::Invalid)
            ));
        }
        let dir = directory(&"x".repeat(PAGE_BYTES));
        assert!(matches!(
            discover(&dir, json!({"query":"zed","representation":"definition"})),
            Err(SearchError::TooLarge)
        ));
        let full = page("test", None, None, 2, |index| {
            json!("x".repeat(if index == 0 { 5 } else { PAGE_BYTES }))
        })
        .unwrap();
        assert_eq!(full["items"], json!(["xxxxx"]));
        assert!(full["next"].is_string());
    }
}
