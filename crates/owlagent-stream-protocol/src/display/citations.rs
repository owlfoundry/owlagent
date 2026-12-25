use serde::Deserialize;
use serde_json::Value;

use crate::extension::{CitationTarget, TextCitation, extend_citations};

use super::{Item, ItemValue};

pub(super) const fn field_name(field: CitationTarget) -> &'static str {
    match field {
        CitationTarget::Content => "content",
        CitationTarget::Marker => "marker",
    }
}

pub(super) fn merge(
    old: Option<&ItemValue>,
    incoming: &[Value],
    replace: bool,
    lengths: impl Fn(CitationTarget) -> Option<usize>,
) -> Value {
    let prior = match old {
        Some(ItemValue::Json(Value::Array(prior))) if !replace => prior.as_slice(),
        _ => &[],
    };
    let mut kept = Vec::new();
    extend_citations(
        &mut kept,
        prior
            .iter()
            .chain(incoming)
            .filter_map(|value| TextCitation::deserialize(value).ok()),
        lengths,
    );
    serde_json::to_value(kept).expect("citations are serializable")
}

pub(super) fn valid_item(item: &Item) -> bool {
    let Some(citations) = item.data.get("citations") else {
        return true;
    };
    let ItemValue::Json(Value::Array(entries)) = citations else {
        return false;
    };
    let lengths = |field| match item.data.get(field_name(field)) {
        Some(ItemValue::Inline(s)) => Some(s.chars().count()),
        _ => None,
    };
    *entries
        == merge(None, entries, true, lengths)
            .as_array()
            .expect("citation array")[..]
}
