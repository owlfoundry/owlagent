use std::{cell::Cell, cmp::Ordering};

use serde_json::{Map, Value, json};
use thiserror::Error;

const DEPTH: usize = 32;
const SIZE: usize = 4096;
const WORK: usize = 32 * SIZE;
const TEXT_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum SchemaFixtureError {
    #[error("unsupported schema keyword or form: {0}")]
    Unsupported(String),
    #[error("invalid schema keyword value: {0}")]
    Invalid(String),
    #[error("remote or unresolved schema reference")]
    Reference,
    #[error("cyclic schema reference")]
    Cycle,
    #[error("schema or fixture exceeds the generation bounds")]
    Bound,
    #[error("no valid fixture for the supported constraints")]
    NoFixture,
}

use SchemaFixtureError as Error;

type Schema = Map<String, Value>;
type Result<T> = std::result::Result<T, Error>;

/// Produces a bounded, deterministic example for a supported subset of JSON Schema.
/// Supported assertions include local references, types (including nullable unions), constants,
/// enums, required properties, additional properties, item/length/numeric bounds, and unions.
///
/// # Errors
/// Rejects unknown validation keywords, invalid/cyclic/remote references, exceeded bounds,
/// and constraints for which the bounded generator cannot produce a valid witness.
pub fn generate_schema_value(schema: &Value, seed: u64) -> Result<Value> {
    let fixture = Fixture {
        root: schema,
        work: Cell::new(WORK),
    };
    bounded(schema)?;
    fixture.inspect(schema, &mut Vec::new(), 0)?;
    let value = fixture.make(schema, seed, 0)?.ok_or(Error::NoFixture)?;
    bounded(&value)?;
    Ok(value)
}

struct Fixture<'a> {
    root: &'a Value,
    work: Cell<usize>,
}

impl<'a> Fixture<'a> {
    fn visit(&self, depth: usize) -> Result<()> {
        if depth > DEPTH {
            return Err(Error::Bound);
        }
        self.work
            .set(self.work.get().checked_sub(1).ok_or(Error::Bound)?);
        Ok(())
    }

    fn resolve(&self, uri: &str) -> Result<&'a Value> {
        uri.strip_prefix('#')
            .filter(|s| s.is_empty() || s.starts_with('/'))
            .and_then(|path| self.root.pointer(path))
            .ok_or(Error::Reference)
    }

    fn inspect(&self, value: &Value, refs: &mut Vec<String>, depth: usize) -> Result<()> {
        self.visit(depth)?;
        let map = match value {
            Value::Object(map) => map,
            Value::Bool(_) => return Ok(()),
            _ => return Err(invalid("schema")),
        };
        for (key, value) in map {
            match key.as_str() {
                "const" | "title" | "description" | "$comment" | "examples" | "default"
                | "deprecated" | "readOnly" | "writeOnly" => (),
                "$ref" => {
                    let uri = value.as_str().ok_or_else(|| invalid(key))?;
                    if refs.iter().any(|seen| seen == uri) {
                        return Err(Error::Cycle);
                    }
                    refs.push(uri.to_owned());
                    self.inspect(self.resolve(uri)?, refs, depth + 1)?;
                    refs.pop();
                }
                "$defs" | "properties" => {
                    for child in value.as_object().ok_or_else(|| invalid(key))?.values() {
                        self.inspect(child, refs, depth + 1)?;
                    }
                }
                "items" | "additionalProperties" => self.inspect(value, refs, depth + 1)?,
                "oneOf" | "anyOf" => {
                    for child in nonempty_array(value, key)? {
                        self.inspect(child, refs, depth + 1)?;
                    }
                }
                "enum" => {
                    nonempty_array(value, key)?;
                }
                "required" => {
                    let keys = value.as_array().ok_or_else(|| invalid(key))?;
                    if keys.iter().any(|key| !key.is_string()) {
                        return Err(invalid(key));
                    }
                }
                "type" => {
                    let valid_type = |v: &Value| v.as_str().is_some_and(|t| TYPES.contains(&t));
                    if !valid_type(value)
                        && !value
                            .as_array()
                            .is_some_and(|types| !types.is_empty() && types.iter().all(valid_type))
                    {
                        return Err(invalid(key));
                    }
                }
                "minLength" | "maxLength" | "minItems" | "maxItems" => {
                    length(value, key)?;
                }
                "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => {
                    number(value, key)?;
                }
                "nullable" if value.is_boolean() => (),
                _ => return Err(Error::Unsupported(key.clone())),
            }
        }
        Ok(())
    }

    fn make(&self, schema: &Value, seed: u64, depth: usize) -> Result<Option<Value>> {
        self.visit(depth)?;
        let map = match schema {
            Value::Bool(true) => return Ok(Some(Value::Null)),
            Value::Object(map) => map,
            _ => return Ok(None),
        };
        if let Some(value) = map.get("const") {
            return Ok(self.matches(schema, value, depth)?.then(|| value.clone()));
        }
        if let Some(values) = map.get("enum").and_then(Value::as_array) {
            for value in rotated(values, seed) {
                if self.matches(schema, value, depth)? {
                    return Ok(Some(value.clone()));
                }
            }
            return Ok(None);
        }
        for candidate in self.branch_candidates(map, seed, depth)? {
            if self.matches(schema, &candidate, depth)? {
                return Ok(Some(candidate));
            }
        }
        for kind in type_candidates(map, seed) {
            for variant in 0..3 {
                let Some(candidate) =
                    self.make_type(map, kind, mix(seed, variant), variant, depth)?
                else {
                    continue;
                };
                if self.matches(schema, &candidate, depth)? {
                    return Ok(Some(candidate));
                }
            }
        }
        Ok(None)
    }

    fn branch_candidates(&self, map: &Schema, seed: u64, depth: usize) -> Result<Vec<Value>> {
        let mut result = Vec::new();
        if let Some(uri) = map.get("$ref").and_then(Value::as_str)
            && let Some(value) = self.make(self.resolve(uri)?, seed, depth + 1)?
        {
            result.push(value);
        }
        for key in ["oneOf", "anyOf"] {
            if let Some(branches) = map.get(key).and_then(Value::as_array) {
                for branch in rotated(branches, seed) {
                    // Branch constraints supplement compatible sibling assertions.
                    let mut combined = map.clone();
                    combined.remove(key);
                    if let Some(branch) = branch.as_object() {
                        for (key, value) in branch {
                            combined.insert(key.clone(), value.clone());
                        }
                        if let Some(value) = self.make(&Value::Object(combined), seed, depth + 1)? {
                            result.push(value);
                        }
                    }
                }
            }
        }
        Ok(result)
    }

    fn make_type(
        &self,
        map: &Schema,
        kind: &str,
        seed: u64,
        variant: u64,
        depth: usize,
    ) -> Result<Option<Value>> {
        match kind {
            "object" => self.make_object(map, seed, variant, depth),
            "array" => self.make_array(map, seed, variant, depth),
            "string" => {
                let min = limit(map, "minLength", 0);
                let max = limit(map, "maxLength", 16.max(min));
                if min > max {
                    return Ok(None);
                }
                let len = min + seed_index(seed, (max - min).min(16) + 1);
                let text: String = (0..len)
                    .map(|i| char::from(b'a' + (mix(seed, i as u64) % 26).to_le_bytes()[0]))
                    .collect();
                Ok(Some(Value::String(text)))
            }
            "integer" | "number" => Ok(numeric_fixture(map, kind == "integer", variant)),
            "boolean" => Ok(Some(Value::Bool(seed % 2 == 1))),
            "null" => Ok(Some(Value::Null)),
            _ => Err(invalid("type")),
        }
    }

    fn make_object(
        &self,
        map: &Schema,
        seed: u64,
        variant: u64,
        depth: usize,
    ) -> Result<Option<Value>> {
        let properties = map.get("properties").and_then(Value::as_object);
        let required = map
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str);
        let mut values = Map::new();
        for name in required {
            let schema = properties
                .and_then(|properties| properties.get(name))
                .or_else(|| map.get("additionalProperties"));
            let value = match schema {
                Some(schema) => self.make(schema, mix(seed, values.len() as u64), depth + 1)?,
                None => Some(Value::Null),
            };
            let Some(value) = value else {
                return Ok(None);
            };
            values.insert(name.to_owned(), value);
        }
        if variant > 0 {
            for (name, schema) in properties.into_iter().flatten() {
                if !values.contains_key(name)
                    && (variant == 2 || values.len().is_multiple_of(2))
                    && let Some(value) =
                        self.make(schema, mix(seed, values.len() as u64), depth + 1)?
                {
                    values.insert(name.clone(), value);
                }
            }
        }
        Ok(Some(Value::Object(values)))
    }

    fn make_array(
        &self,
        map: &Schema,
        seed: u64,
        variant: u64,
        depth: usize,
    ) -> Result<Option<Value>> {
        let min = limit(map, "minItems", 0);
        let max = limit(map, "maxItems", min.saturating_add(2));
        if min > max {
            return Ok(None);
        }
        if min > SIZE {
            return Err(Error::Bound);
        }
        let len = min
            .saturating_add(usize::try_from(variant).unwrap_or_default())
            .min(max)
            .min(SIZE);
        let mut values = Vec::with_capacity(len);
        for i in 0..len {
            let value = match map.get("items") {
                Some(schema) => self.make(schema, mix(seed, i as u64), depth + 1)?,
                None => Some(Value::Null),
            };
            let Some(value) = value else {
                return Ok(None);
            };
            values.push(value);
        }
        Ok(Some(Value::Array(values)))
    }

    fn matches(&self, schema: &Value, value: &Value, depth: usize) -> Result<bool> {
        self.visit(depth)?;
        let map = match schema {
            Value::Object(map) => map,
            Value::Bool(value) => return Ok(*value),
            _ => return Ok(false),
        };
        if map
            .get("const")
            .is_some_and(|constant| !json_equal(value, constant))
            || map
                .get("enum")
                .and_then(Value::as_array)
                .is_some_and(|values| !values.iter().any(|candidate| json_equal(candidate, value)))
            || !matches_type(map, value)
        {
            return Ok(false);
        }
        if let Some(uri) = map.get("$ref").and_then(Value::as_str)
            && !self.matches(self.resolve(uri)?, value, depth + 1)?
        {
            return Ok(false);
        }
        if !self.matches_children(map, value, depth)? {
            return Ok(false);
        }
        for key in ["oneOf", "anyOf"] {
            if let Some(branches) = map.get(key).and_then(Value::as_array) {
                let mut matches = 0;
                for branch in branches {
                    if self.matches(branch, value, depth + 1)? {
                        matches += 1;
                    }
                }
                if matches == 0 || (key == "oneOf" && matches != 1) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn matches_children(&self, map: &Schema, value: &Value, depth: usize) -> Result<bool> {
        match value {
            Value::Object(values) => {
                if map
                    .get("required")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .any(|name| !values.contains_key(name))
                {
                    return Ok(false);
                }
                let properties = map.get("properties").and_then(Value::as_object);
                for (name, value) in values {
                    let schema = properties
                        .and_then(|props| props.get(name))
                        .or_else(|| map.get("additionalProperties"));
                    if let Some(schema) = schema
                        && !self.matches(schema, value, depth + 1)?
                    {
                        return Ok(false);
                    }
                }
            }
            Value::Array(values) => {
                if values.len() < limit(map, "minItems", 0)
                    || values.len() > limit(map, "maxItems", usize::MAX)
                {
                    return Ok(false);
                }
                if let Some(schema) = map.get("items") {
                    for value in values {
                        if !self.matches(schema, value, depth + 1)? {
                            return Ok(false);
                        }
                    }
                }
            }
            Value::String(text) => {
                let count = text.chars().count();
                return Ok(count >= limit(map, "minLength", 0)
                    && count <= limit(map, "maxLength", usize::MAX));
            }
            Value::Number(value) => {
                for (key, test) in NUMERIC {
                    if let Some(demand) = map.get(key).and_then(Value::as_number)
                        && !test(
                            decimal_cmp(&value.to_string(), &demand.to_string())
                                .ok_or(Error::Bound)?,
                        )
                    {
                        return Ok(false);
                    }
                }
            }
            _ => (),
        }
        Ok(true)
    }
}

const TYPES: [&str; 7] = [
    "object", "array", "string", "integer", "number", "boolean", "null",
];
type Comparison = fn(Ordering) -> bool;
const NUMERIC: [(&str, Comparison); 4] = [
    ("minimum", |order| !order.is_lt()),
    ("maximum", |order| !order.is_gt()),
    ("exclusiveMinimum", Ordering::is_gt),
    ("exclusiveMaximum", Ordering::is_lt),
];

fn type_candidates(map: &Schema, seed: u64) -> Vec<&str> {
    let declared = map.get("type");
    if let Some(declared) = declared {
        let mut kinds: Vec<_> = declared.as_array().map_or_else(
            || declared.as_str().into_iter().collect(),
            |kinds| rotated(kinds, seed).filter_map(Value::as_str).collect(),
        );
        if map.get("nullable") == Some(&Value::Bool(true)) && !kinds.contains(&"null") {
            kinds.push("null");
        }
        return kinds;
    }
    let mut candidates = Vec::new();
    for (keyword, kind) in [
        ("properties", "object"),
        ("required", "object"),
        ("items", "array"),
        ("minItems", "array"),
        ("minLength", "string"),
        ("maximum", "number"),
        ("minimum", "number"),
        ("exclusiveMinimum", "number"),
        ("exclusiveMaximum", "number"),
    ] {
        if map.contains_key(keyword) && !candidates.contains(&kind) {
            candidates.push(kind);
        }
    }
    if candidates.is_empty() {
        candidates.push("object");
    }
    for &t in &TYPES {
        if !candidates.contains(&t) {
            candidates.push(t);
        }
    }
    candidates
}

fn matches_type(map: &Schema, value: &Value) -> bool {
    if value.is_null() && map.get("nullable") == Some(&Value::Bool(true)) {
        return true;
    }
    let matches = |kind| match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => value
            .as_number()
            .and_then(|n| decimal_parts(&n.to_string()))
            .is_some_and(|(_, exponent, digits)| {
                digits.is_empty() || i64::try_from(digits.len()).is_ok_and(|len| exponent >= len)
            }),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    };
    match map.get("type") {
        None => true,
        Some(Value::String(kind)) => matches(kind.as_str()),
        Some(Value::Array(kinds)) => kinds.iter().filter_map(Value::as_str).any(matches),
        _ => false,
    }
}

fn numeric_fixture(map: &Schema, integer: bool, variant: u64) -> Option<Value> {
    let bound = |key| map.get(key).and_then(Value::as_f64);
    let mut low = bound("minimum").unwrap_or(f64::NEG_INFINITY);
    let mut high = bound("maximum").unwrap_or(f64::INFINITY);
    if let Some(exclusive) = bound("exclusiveMinimum") {
        low = low.max(exclusive.next_up());
    }
    if let Some(exclusive) = bound("exclusiveMaximum") {
        high = high.min(exclusive.next_down());
    }
    if integer {
        low = low.ceil();
        high = high.floor();
    }
    if low > high {
        return None;
    }
    let mid = 0.0_f64.clamp(low, high);
    let value = match variant {
        1 if low.is_finite() => low,
        2 if high.is_finite() => high,
        _ => mid,
    };
    if !value.is_finite() {
        return None;
    }
    if integer {
        serde_json::from_str(&format!("{value:.0}")).ok()
    } else {
        Some(json!(value))
    }
}

fn bounded(value: &Value) -> Result<()> {
    let mut nodes = 0;
    let mut text = 0usize;
    let mut stack = vec![(value, 0)];
    while let Some((value, depth)) = stack.pop() {
        nodes += 1;
        if nodes > SIZE || depth > DEPTH {
            return Err(Error::Bound);
        }
        match value {
            Value::Object(properties) => {
                if properties.len() > SIZE {
                    return Err(Error::Bound);
                }
                stack.extend(properties.values().map(|value| (value, depth + 1)));
                for name in properties.keys() {
                    text = text.saturating_add(name.len());
                }
            }
            Value::Array(values) => {
                if values.len() > SIZE {
                    return Err(Error::Bound);
                }
                stack.extend(values.iter().map(|value| (value, depth + 1)));
            }
            Value::String(value) => text = text.saturating_add(value.len()),
            Value::Number(value) => text = text.saturating_add(value.to_string().len()),
            _ => (),
        }
        if text > TEXT_BYTES {
            return Err(Error::Bound);
        }
    }
    Ok(())
}

fn json_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            a == b || decimal_cmp(&a.to_string(), &b.to_string()) == Some(Ordering::Equal)
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| json_equal(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, a)| b.get(key).is_some_and(|b| json_equal(a, b)))
        }
        _ => a == b,
    }
}

// Compare the represented JSON numbers without rounding large integers to f64.
// The exponent is the position of the decimal point relative to the first significant digit.
fn decimal_parts(source: &str) -> Option<(i8, i64, String)> {
    let (sign, source) = source
        .strip_prefix('-')
        .map_or((1, source), |value| (-1, value));
    let (mantissa, exponent) = if let Some((mantissa, exponent)) = source.split_once(['e', 'E']) {
        (mantissa, exponent.parse::<i64>().ok()?)
    } else {
        (source, 0)
    };
    let (whole, fractional) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fractional}");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some((0, 0, String::new()));
    }
    let leading = i64::try_from(digits.len() - significant.len()).ok()?;
    let exponent = exponent
        .checked_add(i64::try_from(whole.len()).ok()?)?
        .checked_sub(leading)?;
    Some((sign, exponent, significant.trim_end_matches('0').to_owned()))
}

fn decimal_cmp(a: &str, b: &str) -> Option<Ordering> {
    let (sign_a, exponent_a, digits_a) = decimal_parts(a)?;
    let (sign_b, exponent_b, digits_b) = decimal_parts(b)?;
    Some(sign_a.cmp(&sign_b).then_with(|| {
        let magnitude = (exponent_a, digits_a).cmp(&(exponent_b, digits_b));
        if sign_a < 0 {
            magnitude.reverse()
        } else {
            magnitude
        }
    }))
}

fn nonempty_array<'a>(value: &'a Value, key: &str) -> Result<&'a [Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(key))
}

fn limit(map: &Schema, key: &str, default: usize) -> usize {
    map.get(key)
        .and_then(Value::as_u64)
        .map_or(default, |n| usize::try_from(n).unwrap_or(usize::MAX))
}

fn length(value: &Value, key: &str) -> Result<usize> {
    let n = value.as_u64().ok_or_else(|| invalid(key))?;
    if n > SIZE as u64 {
        return Err(Error::Bound);
    }
    usize::try_from(n).map_err(|_| Error::Bound)
}

fn number(value: &Value, key: &str) -> Result<f64> {
    value
        .as_f64()
        .filter(|n| n.abs() < 1e15)
        .ok_or_else(|| invalid(key))
}

fn invalid(key: &str) -> Error {
    Error::Invalid(key.to_owned())
}

fn rotated<T>(values: &[T], seed: u64) -> impl Iterator<Item = &T> {
    let index = seed_index(seed, values.len());
    values[index..].iter().chain(&values[..index])
}

fn seed_index(seed: u64, len: usize) -> usize {
    usize::try_from(seed % len.max(1) as u64).unwrap_or_default()
}

fn mix(seed: u64, index: u64) -> u64 {
    let mut value = seed.wrapping_add(index).wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}
