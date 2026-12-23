//! Validation and projection for the exact vocabulary of the pinned EIP schema.

use std::sync::LazyLock;

use serde_json::{Map, Value};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

static SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../assets/eip-v1/schema.json"))
        .expect("checked-in EIP schema is JSON")
});

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Request,
    Response,
}

pub(crate) fn validate(name: &str, value: &mut Value, mode: Mode) -> bool {
    SCHEMA["$defs"]
        .get(name)
        .is_some_and(|schema| matches(schema, value, mode))
}

fn reference(name: &str) -> Option<&'static Value> {
    SCHEMA["$defs"].get(name.strip_prefix("#/$defs/")?)
}

fn matches(schema: &Value, value: &mut Value, mode: Mode) -> bool {
    if let Some(name) = schema["$ref"].as_str() {
        return reference(name).is_some_and(|rule| matches(rule, value, mode));
    }
    if let Some(tag) = schema["discriminator"]["propertyName"].as_str() {
        return value[tag]
            .as_str()
            .and_then(|variant| schema["discriminator"]["mapping"][variant].as_str())
            .and_then(reference)
            .is_some_and(|rule| matches(rule, value, mode));
    }
    if let Some(alternatives) = schema["anyOf"].as_array() {
        if let [left, right] = alternatives.as_slice() {
            let plain_null = |rule: &Value| {
                rule.as_object()
                    .is_some_and(|fields| fields.len() == 1 && rule["type"] == "null")
            };
            let other = if plain_null(right) {
                Some(left)
            } else if plain_null(left) {
                Some(right)
            } else {
                None
            };
            if let Some(other) = other {
                // There is no fallback for non-null input. As with other failed
                // object checks, callers discard the value if validation fails.
                return value.is_null() || matches(other, value, mode);
            }
        }
        for rule in alternatives {
            let mut candidate = value.clone();
            if matches(rule, &mut candidate, mode) {
                *value = candidate;
                return true;
            }
        }
        return false;
    }
    if schema
        .get("const")
        .is_some_and(|expected| expected != value)
        || schema["enum"]
            .as_array()
            .is_some_and(|items| !items.contains(value))
    {
        return false;
    }
    match (schema["type"].as_str(), value) {
        (Some("object"), Value::Object(fields)) => object(schema, fields, mode),
        (Some("array"), Value::Array(items)) => {
            within(schema, "minItems", "maxItems", items.len())
                && items
                    .iter_mut()
                    .all(|item| matches(&schema["items"], item, mode))
        }
        (Some("string"), Value::String(s)) => string(schema, s),
        (Some("integer"), Value::Number(n)) => integer(schema, n),
        (Some("number"), Value::Number(n)) => n.as_f64().is_some_and(|number| {
            number.is_finite()
                && schema["minimum"].as_f64().is_none_or(|min| number >= min)
                && schema["exclusiveMinimum"]
                    .as_f64()
                    .is_none_or(|min| number > min)
                && schema["maximum"].as_f64().is_none_or(|max| number <= max)
        }),
        (Some("null"), Value::Null) | (Some("boolean"), Value::Bool(_)) | (None, _) => true,
        _ => false,
    }
}

fn object(schema: &Value, fields: &mut Map<String, Value>, mode: Mode) -> bool {
    if !within(schema, "minProperties", "maxProperties", fields.len())
        || schema["required"].as_array().is_some_and(|keys| {
            keys.iter()
                .any(|key| !fields.contains_key(key.as_str().expect("schema property name")))
        })
    {
        return false;
    }
    let mut valid = true;
    fields.retain(|key, value| {
        if let Some(rule) = schema["properties"].get(key) {
            valid &= matches(rule, value, mode);
        } else if schema["additionalProperties"].is_object() {
            valid &= matches(&schema["additionalProperties"], value, mode);
        } else if mode == Mode::Response {
            return false;
        } else {
            valid = false;
        }
        true
    });
    valid
}

fn within(schema: &Value, min: &str, max: &str, count: usize) -> bool {
    schema[min]
        .as_u64()
        .is_none_or(|n| (count as u128) >= u128::from(n))
        && schema[max]
            .as_u64()
            .is_none_or(|n| (count as u128) <= u128::from(n))
}

fn integer(schema: &Value, number: &serde_json::Number) -> bool {
    fn int(value: &serde_json::Number) -> Option<i128> {
        value
            .as_i64()
            .map(i128::from)
            .or_else(|| value.as_u64().map(i128::from))
    }
    int(number).is_some_and(|n| {
        schema["minimum"]
            .as_number()
            .and_then(int)
            .is_none_or(|min| n >= min)
            && schema["maximum"]
                .as_number()
                .and_then(int)
                .is_none_or(|max| n <= max)
    })
}

fn string(schema: &Value, text: &str) -> bool {
    within(schema, "minLength", "maxLength", text.chars().count())
        && schema["x-max-utf8-bytes"]
            .as_u64()
            .is_none_or(|n| (text.len() as u128) <= u128::from(n))
        && match schema["pattern"].as_str() {
            Some("^[0-9a-f]{64}$") => {
                text.len() == 64
                    && text
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }
            Some(r"^[^\x00]*$") => !text.contains('\0'),
            None => true,
            Some(_) => false,
        }
        && match schema["format"].as_str() {
            Some("date-time") => OffsetDateTime::parse(text, &Rfc3339).is_ok(),
            Some("eip-absolute-path") => {
                !text.contains('\0')
                    && (text.starts_with('/')
                        || text.starts_with("\\\\")
                        || text.as_bytes().get(..3).is_some_and(|prefix| {
                            prefix[0].is_ascii_alphabetic()
                                && prefix[1] == b':'
                                && matches!(prefix[2], b'/' | b'\\')
                        }))
            }
            Some("eip-base64-unpadded") => crate::protocol::EncodedBytes::decode(text).is_ok(),
            None => true,
            Some(_) => false,
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_json_golden_types_and_invalid_unions() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/eip-v1/golden.json")).unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let name = case["type"].as_str().unwrap();
            let mode = if name.ends_with("Params") {
                Mode::Request
            } else {
                Mode::Response
            };
            let mut data = case["value"].clone();
            assert!(validate(name, &mut data, mode), "golden {name}: {data}");
            assert_eq!(data, case["value"], "canonical fields changed: {name}");
        }
        for query in fixture["invalid_accessibility_range_queries"]
            .as_array()
            .unwrap()
        {
            assert!(!validate(
                "AccessibilityRangeQuery",
                &mut query.clone(),
                Mode::Request
            ));
        }
    }
}
