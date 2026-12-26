//! Offline schema compilation for SDK contracts and trusted Host extensions.

use std::sync::Arc;

use serde_json::Value;
use sha2::{Digest, Sha256};

/// A compiled validator for the exact transmitted JSON Schema. Validation must not mutate
/// the value, resolve network references, or disclose the schema or arguments in diagnostics.
pub type SchemaValidator = Arc<dyn Fn(&Value) -> bool + Send + Sync>;

pub trait SchemaCompiler: Send + Sync {
    /// Return `None` for unsupported dialects, unresolved references or invalid schemas.
    /// The Host may reuse compiled validators by fingerprint. Compilation is offline.
    fn compile(&self, fingerprint: &str, schema: &Value) -> Option<SchemaValidator>;
}

pub(crate) fn fingerprint(value: &Value) -> String {
    hex::encode(Sha256::digest(value.to_string().as_bytes()))
}

pub(crate) fn self_contained(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().all(|(key, value)| {
            if matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef") {
                value
                    .as_str()
                    .is_some_and(|reference| reference.starts_with('#'))
            } else {
                self_contained(value)
            }
        }),
        Value::Array(values) => values.iter().all(self_contained),
        _ => true,
    }
}

/// Compile local authored contracts without retrieving schemas from disk or the network.
pub(crate) fn compile_local(schema: &Value) -> Option<SchemaValidator> {
    let validator = jsonschema::options().offline().build(schema).ok()?;
    Some(Arc::new(move |value| validator.is_valid(value)))
}

pub(crate) fn for_type<T: schemars::JsonSchema>() -> Value {
    schemars::generate::SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value()
}
