use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{ContentRef, DisplayError};
use crate::wire::Timestamp;

pub const FIELD_CHARS: usize = 262_144;
pub const OBSERVATION_BYTES: usize = 32_768;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemKind {
    TextMessage,
    ReasoningMessage,
    ToolCall,
    Observation,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemId {
    pub kind: ItemKind,
    pub id: String,
}

impl ItemId {
    pub(super) fn new(kind: ItemKind, id: &str) -> Self {
        Self {
            kind,
            id: id.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemStatus {
    InProgress,
    Completed,
    Failed,
    Waiting,
    Interrupted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ItemValue {
    Inline(String),
    Json(Value),
    Reference(ContentRef),
    Omitted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Item {
    pub id: ItemId,
    pub ordinal: u64,
    pub created_position: u64,
    pub position: u64,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
    pub owner: Option<String>,
    pub request: Option<String>,
    pub status: ItemStatus,
    pub shape: ItemShape,
    pub data: BTreeMap<String, ItemValue>,
}

impl Item {
    /// A message removed by a conversation snapshot keeps its stable slot and ordinal.
    #[must_use]
    pub fn is_visible(&self) -> bool {
        self.data.get("visible") != Some(&ItemValue::Json(Value::Bool(false)))
    }
}

/// Identity attributes established by the opener. A sealed tool can bind a previously
/// unknown parent once; established attributes never change.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemShape {
    pub role: Option<String>,
    pub name: Option<String>,
    pub parent_message_id: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemFields {
    pub position: Option<u64>,
    pub updated_at: Option<Timestamp>,
    pub status: Option<ItemStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_parent_message_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemChange {
    Create {
        item: Item,
    },
    Update {
        id: ItemId,
        fields: ItemFields,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        set: BTreeMap<String, ItemValue>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unset: Vec<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        append: BTreeMap<String, String>,
    },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPatch {
    pub changes: Vec<ItemChange>,
}

impl ItemPatch {
    /// Apply the entire ordered patch to a replica. Appending to a referenced or omitted
    /// field preserves it until a later explicit replacement.
    ///
    /// # Errors
    /// Invalid changes, identity/position conflicts and budget violations publish nothing.
    pub fn apply(&self, items: &mut ItemList) -> Result<(), DisplayError> {
        items.validate(self)?;
        items.commit(self);
        Ok(())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FieldKind {
    String,
    Json,
    External,
}

#[derive(Clone, Copy)]
struct Size {
    kind: FieldKind,
    chars: usize,
    bytes: usize,
}

impl Size {
    fn measure(value: &ItemValue) -> Self {
        match value {
            ItemValue::Inline(text) => Self {
                kind: FieldKind::String,
                chars: text.chars().count(),
                bytes: escaped_bytes(text),
            },
            ItemValue::Json(json) => {
                let encoded = json.to_string();
                Self {
                    kind: FieldKind::Json,
                    chars: encoded.chars().count(),
                    bytes: encoded.len(),
                }
            }
            // The descriptor is budgeted separately from an inline payload.
            ItemValue::Reference(_) | ItemValue::Omitted => Self {
                kind: FieldKind::External,
                chars: 0,
                bytes: 0,
            },
        }
    }
}

fn escaped_bytes(text: &str) -> usize {
    text.chars()
        .map(|c| match c {
            '"' | '\\' | '\u{8}' | '\u{9}' | '\n' | '\u{c}' | '\r' => 2,
            '\u{0}'..='\u{1f}' => 6,
            _ => c.len_utf8(),
        })
        .sum()
}

#[derive(Default)]
struct ItemSizes {
    fields: HashMap<String, Size>,
    bytes: usize,
}

/// Indexed replica of the ordered display items.
#[derive(Default)]
pub struct ItemList {
    items: Vec<Item>,
    index: HashMap<ItemId, usize>,
    sizes: Vec<ItemSizes>,
}

#[derive(Default)]
struct Shadow<'a> {
    position: u64,
    bytes: usize,
    parent_bound: bool,
    args_sealed: bool,
    fields: HashMap<&'a str, Option<Size>>,
}

impl<'a> Shadow<'a> {
    fn new(item: &Item, sizes: &ItemSizes, fields: HashMap<&'a str, Option<Size>>) -> Self {
        Self {
            position: item.position,
            bytes: sizes.bytes,
            parent_bound: item.shape.parent_message_id.is_some(),
            args_sealed: item.data.get("args_complete")
                == Some(&ItemValue::Json(Value::Bool(true))),
            fields,
        }
    }

    fn advance(&mut self, kind: ItemKind, fields: &ItemFields) -> Result<(), DisplayError> {
        if let Some(position) = fields.position {
            if position < self.position {
                return Err(DisplayError::Patch("item position went backwards"));
            }
            self.position = position;
        }
        if let Some(parent) = &fields.bind_parent_message_id {
            if kind != ItemKind::ToolCall
                || self.parent_bound
                || !self.args_sealed
                || parent.is_empty()
                || parent.len() > 4096
            {
                return Err(DisplayError::Patch("invalid tool parent binding"));
            }
            self.parent_bound = true;
        }
        Ok(())
    }

    fn replace(&mut self, key: &'a str, old: Option<Size>, size: Option<Size>) {
        self.bytes -= old.map_or(0, |size| size.bytes);
        self.bytes = self.bytes.saturating_add(size.map_or(0, |size| size.bytes));
        self.fields.insert(key, size);
    }
}

impl ItemList {
    #[must_use]
    pub fn items(&self) -> &[Item] {
        &self.items
    }

    #[must_use]
    pub fn get(&self, id: &ItemId) -> Option<&Item> {
        self.index.get(id).map(|index| &self.items[*index])
    }

    pub(super) fn inline_chars(&self, id: &ItemId, field: &str) -> Option<usize> {
        let size = self.sizes[*self.index.get(id)?].fields.get(field)?;
        (size.kind == FieldKind::String).then_some(size.chars)
    }

    /// Rebuild a patch replica from detached items.
    /// # Errors
    /// Rejects invalid IDs, positions, ordinals or field budgets.
    pub fn from_items(items: Vec<Item>) -> Result<Self, DisplayError> {
        let mut list = Self::default();
        for item in items {
            let sizes = Self::validate_create(&item, list.items.len())?;
            if list.index.contains_key(&item.id) {
                return Err(DisplayError::Patch("duplicate item ID"));
            }
            list.push(item, sizes);
        }
        Ok(list)
    }

    fn validate_create(item: &Item, index: usize) -> Result<ItemSizes, DisplayError> {
        if item.id.id.is_empty()
            || item.id.id.len() > 4096
            || item.ordinal != index as u64 + 1
            || item.created_position == 0
            || item.position < item.created_position
            || item
                .owner
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 4096)
            || item
                .request
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 4096)
        {
            return Err(DisplayError::Patch(
                "invalid item identity, position or ordinal",
            ));
        }
        let mut sizes = ItemSizes::default();
        for (key, value) in &item.data {
            check_value(key, value)?;
            let size = Size::measure(value);
            check_size(item.id.kind, size, sizes.bytes.saturating_add(size.bytes))?;
            sizes.bytes += size.bytes;
            sizes.fields.insert(key.clone(), size);
        }
        Ok(sizes)
    }

    // The overlay records field sizes and transition cursors, without cloning existing strings,
    // including when several changes in one patch touch the same growing argument field.
    pub(super) fn validate(&self, patch: &ItemPatch) -> Result<(), DisplayError> {
        let mut written = HashMap::<&ItemId, Shadow<'_>>::new();
        let mut next = self.items.len();
        for change in &patch.changes {
            match change {
                ItemChange::Create { item } => {
                    if self.index.contains_key(&item.id) || written.contains_key(&item.id) {
                        return Err(DisplayError::Patch("duplicate item ID"));
                    }
                    let sizes = Self::validate_create(item, next)?;
                    let fields = item
                        .data
                        .keys()
                        .map(|key| (key.as_str(), Some(sizes.fields[key])))
                        .collect();
                    written.insert(&item.id, Shadow::new(item, &sizes, fields));
                    next += 1;
                }
                ItemChange::Update {
                    id,
                    fields,
                    set,
                    unset,
                    append,
                } => {
                    let old = self
                        .index
                        .get(id)
                        .map(|index| (&self.items[*index], &self.sizes[*index]));
                    if old.is_none() && !written.contains_key(id) {
                        return Err(DisplayError::Patch("unknown update target"));
                    }
                    let view = written.entry(id).or_insert_with(|| {
                        let (item, sizes) = old.expect("existing item");
                        Shadow::new(item, sizes, HashMap::new())
                    });
                    view.advance(id.kind, fields)?;
                    let prior = |view: &Shadow<'_>, key: &str| {
                        view.fields.get(key).copied().unwrap_or_else(|| {
                            old.and_then(|(_, sizes)| sizes.fields.get(key).copied())
                        })
                    };
                    for (key, value) in set {
                        check_value(key, value)?;
                        let size = Size::measure(value);
                        check_size(id.kind, size, 0)?;
                        view.replace(key, prior(view, key), Some(size));
                        if key == "args_complete" {
                            view.args_sealed = *value == ItemValue::Json(Value::Bool(true));
                        }
                    }
                    for key in unset {
                        check_key(key)?;
                        view.replace(key, prior(view, key), None);
                        if key == "args_complete" {
                            view.args_sealed = false;
                        }
                    }
                    for (key, delta) in append {
                        check_key(key)?;
                        let mut size =
                            prior(view, key).ok_or(DisplayError::Patch("absent append target"))?;
                        match size.kind {
                            FieldKind::External => continue,
                            FieldKind::Json => {
                                return Err(DisplayError::Patch(
                                    "append target is not an inline string",
                                ));
                            }
                            FieldKind::String => (),
                        }
                        size.chars += delta.chars().count();
                        size.bytes += escaped_bytes(delta);
                        check_size(id.kind, size, 0)?;
                        view.replace(key, prior(view, key), Some(size));
                    }
                    if id.kind == ItemKind::Observation && view.bytes > OBSERVATION_BYTES {
                        return Err(DisplayError::Patch("observation exceeds its byte budget"));
                    }
                }
            }
        }
        Ok(())
    }

    fn push(&mut self, item: Item, sizes: ItemSizes) {
        self.index.insert(item.id.clone(), self.items.len());
        self.items.push(item);
        self.sizes.push(sizes);
    }

    pub(super) fn commit(&mut self, patch: &ItemPatch) {
        for change in &patch.changes {
            match change {
                ItemChange::Create { item } => {
                    let sizes =
                        Self::validate_create(item, self.items.len()).expect("validated creation");
                    self.push(item.clone(), sizes);
                }
                ItemChange::Update {
                    id,
                    fields,
                    set,
                    unset,
                    append,
                } => {
                    let index = self.index[id];
                    let (item, sizes) = (&mut self.items[index], &mut self.sizes[index]);
                    item.position = fields.position.unwrap_or(item.position);
                    item.updated_at = fields.updated_at.or(item.updated_at);
                    item.status = fields.status.unwrap_or(item.status);
                    if let Some(parent) = &fields.bind_parent_message_id {
                        item.shape.parent_message_id = Some(parent.clone());
                    }
                    for (key, value) in set {
                        let size = Size::measure(value);
                        sizes.bytes += size.bytes;
                        sizes.bytes -= sizes
                            .fields
                            .insert(key.clone(), size)
                            .map_or(0, |old| old.bytes);
                        item.data.insert(key.clone(), value.clone());
                    }
                    for key in unset {
                        sizes.bytes -= sizes.fields.remove(key).map_or(0, |old| old.bytes);
                        item.data.remove(key);
                    }
                    for (key, delta) in append {
                        if let Some(ItemValue::Inline(value)) = item.data.get_mut(key) {
                            value.push_str(delta);
                            let size = sizes.fields.get_mut(key).expect("indexed field");
                            size.chars += delta.chars().count();
                            let bytes = escaped_bytes(delta);
                            size.bytes += bytes;
                            sizes.bytes += bytes;
                        }
                    }
                }
            }
        }
    }
}

fn check_size(kind: ItemKind, size: Size, total: usize) -> Result<(), DisplayError> {
    if size.chars > FIELD_CHARS || kind == ItemKind::Observation && total > OBSERVATION_BYTES {
        return Err(DisplayError::Patch(
            "inline field or observation exceeds its budget",
        ));
    }
    Ok(())
}

fn check_key(key: &str) -> Result<(), DisplayError> {
    if key.is_empty()
        || key.len() > 128
        || matches!(
            key,
            "id" | "kind"
                | "ordinal"
                | "owner"
                | "request"
                | "created_at"
                | "created_position"
                | "position"
                | "updated_at"
                | "status"
                | "shape"
                | "role"
                | "name"
                | "parent_message_id"
        )
    {
        return Err(DisplayError::Patch("invalid or immutable item field"));
    }
    Ok(())
}

fn check_value(key: &str, value: &ItemValue) -> Result<(), DisplayError> {
    check_key(key)?;
    if let ItemValue::Reference(reference) = value {
        reference.validate()?;
    }
    Ok(())
}
