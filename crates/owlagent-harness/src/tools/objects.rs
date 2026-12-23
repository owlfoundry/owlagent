use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use owlagent_core::{ErrorKind, ObjectRef, OperationId, SafeFailure};
use owlagent_storage::object::{ObjectInfo, ObjectStore, ObjectUri};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::failure;

use super::{ObjectFields, ToolSource};

/// Owner-scoped export binding. A URI must be explicitly associated with its original catalog.
#[derive(Clone)]
pub struct ObjectExport {
    pub store: Arc<dyn ObjectStore>,
    pub resolve: Arc<ObjectExportResolver>,
    pub max_dispatch_bytes: usize,
    pub rules: ObjectRefTools,
    pub authorize: Arc<ObjectExportAuthority>,
}

impl ObjectExport {
    /// Bind a fixed catalog mapping. Use `resolve` directly for objects added during a Run.
    #[must_use]
    pub fn from_references(
        store: Arc<dyn ObjectStore>,
        references: HashMap<ObjectUri, ObjectRef>,
        max_dispatch_bytes: usize,
        authorize: Arc<ObjectExportAuthority>,
    ) -> Self {
        Self {
            store,
            resolve: Arc::new(move |uri| references.get(uri).cloned()),
            max_dispatch_bytes,
            rules: ObjectRefTools::default(),
            authorize,
        }
    }
}

pub type ObjectExportResolver = dyn Fn(&ObjectUri) -> Option<ObjectRef> + Send + Sync;
pub type ObjectExportAuthority = dyn Fn(&ObjectRef, &str, &OperationId) -> bool + Send + Sync;

#[derive(Clone, Debug, Default)]
pub struct ObjectRefTools {
    /// Native source ("native" if unnamed) and unprefixed name pattern.
    pub native: BTreeMap<(String, String), bool>,
    /// Full encoded MCP identity patterns. Applies only to local MCP targets.
    pub mcp: BTreeMap<String, bool>,
}

impl ObjectRefTools {
    pub(crate) fn allows(
        &self,
        source: &ToolSource,
        name: &str,
        identity: &str,
        trusted: bool,
    ) -> bool {
        if matches!(source, ToolSource::Mcp(_)) {
            choose(
                self.mcp
                    .iter()
                    .filter(|(key, _)| key.starts_with("mcp/"))
                    .map(|(key, value)| (key.as_str(), *value)),
                identity,
            )
        } else {
            let id = match source {
                ToolSource::Named(id) => id.as_str(),
                _ => "native",
            };
            choose(
                self.native
                    .iter()
                    .filter(|((scope, _), _)| scope == id)
                    .map(|((_, pattern), value)| (pattern.as_str(), *value)),
                name,
            )
        }
        .unwrap_or(trusted)
    }
}

fn choose<'a>(rules: impl Iterator<Item = (&'a str, bool)>, value: &str) -> Option<bool> {
    let mut best = None;
    for (rule, allow) in rules {
        if rule == value {
            return Some(allow);
        }
        if !rule.contains('*') || !glob(rule, value) {
            continue;
        }
        let count = rule.chars().filter(|character| *character != '*').count();
        best = match best {
            Some((n, old)) if n > count => Some((n, old)),
            Some((n, _)) if n == count => Some((n, false)),
            _ => Some((count, allow)),
        };
    }
    best.map(|(_, allow)| allow)
}

fn glob(pattern: &str, value: &str) -> bool {
    let mut parts = pattern.split('*');
    let Some(mut rest) = value.strip_prefix(parts.next().expect("a pattern has a first part"))
    else {
        return false;
    };
    let mut parts = parts.peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            return rest.ends_with(part);
        }
        let Some(index) = rest.find(part) else {
            return false;
        };
        rest = &rest[index + part.len()..];
    }
    rest.is_empty()
}

pub(crate) struct ObjectPlan {
    export: Option<Arc<ObjectExport>>,
    target: String,
    operation: OperationId,
    objects: HashMap<ObjectRef, ObjectInfo>,
    uris: HashMap<String, ObjectRef>,
    cap: usize,
    slots: usize,
}

impl ObjectPlan {
    pub(crate) async fn build(
        export: Option<&Arc<ObjectExport>>,
        enabled: bool,
        target: &str,
        operation: &OperationId,
        limit: Option<usize>,
        effective: &Value,
        references: &[String],
    ) -> Result<Self, SafeFailure> {
        let mut plan = Self {
            export: None,
            target: target.into(),
            operation: operation.clone(),
            objects: HashMap::new(),
            uris: HashMap::new(),
            cap: limit.unwrap_or(usize::MAX),
            slots: references.len(),
        };
        if references.is_empty() {
            if let Some(limit) = limit
                && compact_len(effective)? > limit
            {
                return Err(size_error());
            }
            return Ok(plan);
        }
        if !enabled {
            return Err(object_error("object_refs_disabled"));
        }
        let export = export.ok_or_else(|| object_error("object_refs_not_supported"))?;
        plan.cap = plan.cap.min(export.max_dispatch_bytes);
        plan.export = Some(export.clone());
        let mut occurrences = HashMap::<&str, usize>::new();
        for uri in references {
            *occurrences.entry(uri).or_default() += 1;
        }
        match_slots(effective, &mut occurrences);
        if occurrences.values().any(|remaining| *remaining != 0) {
            return Err(object_error("object_refs_not_supported"));
        }
        let mut original = compact_len(effective)?;
        let mut expanded = 0_usize;
        for uri in references {
            let reference = if let Some(reference) = plan.uris.get(uri) {
                reference.clone()
            } else {
                let locator: ObjectUri = uri
                    .parse()
                    .map_err(|_| object_error("object_ref_invalid"))?;
                let reference = (export.resolve)(&locator)
                    .filter(|reference| reference.object_id == locator.object_id())
                    .ok_or_else(|| object_error("object_ref_unavailable"))?;
                if !plan.objects.contains_key(&reference) {
                    if !(export.authorize)(&reference, target, operation) {
                        return Err(object_error("object_export_denied"));
                    }
                    let info = export
                        .store
                        .info(&reference)
                        .await
                        .map_err(|_| object_error("object_ref_unavailable"))?;
                    if info.reference != reference || !valid_digest(&info.sha256) {
                        return Err(object_error("object_integrity_failed"));
                    }
                    plan.objects.insert(reference.clone(), info);
                }
                plan.uris.insert(uri.clone(), reference.clone());
                reference
            };
            let length =
                usize::try_from(plan.objects[&reference].byte_size).map_err(|_| size_error())?;
            let length = length.div_ceil(3).checked_mul(4).ok_or_else(size_error)?;
            original = original.checked_sub(uri.len()).ok_or_else(size_error)?;
            expanded = expanded.checked_add(length).ok_or_else(size_error)?;
        }
        if original
            .checked_add(expanded)
            .is_none_or(|size| size > plan.cap)
        {
            return Err(size_error());
        }
        Ok(plan)
    }

    pub(crate) fn evidence(&self) -> BTreeMap<&str, &ObjectInfo> {
        self.uris
            .iter()
            .map(|(uri, reference)| (uri.as_str(), &self.objects[reference]))
            .collect()
    }

    pub(crate) fn dispatch_check(&self) -> Option<impl Fn() -> bool + Send + Sync + 'static> {
        let export = self.export.clone()?;
        let references: Vec<_> = self.objects.keys().cloned().collect();
        let target = self.target.clone();
        let operation = self.operation.clone();
        Some(move || {
            references
                .iter()
                .all(|reference| (export.authorize)(reference, &target, &operation))
        })
    }

    /// Runs in the operation owner after a permit, before its synchronous dispatch fence.
    pub(crate) async fn materialize(self) -> Result<EncodedObjects, SafeFailure> {
        let mut replacements = HashMap::with_capacity(self.uris.len());
        if let Some(export) = self.export {
            let mut cache = HashMap::with_capacity(self.objects.len());
            for (reference, info) in self.objects {
                if !(export.authorize)(&reference, &self.target, &self.operation) {
                    return Err(object_error("object_export_denied"));
                }
                let bytes = export
                    .store
                    .read(&reference)
                    .await
                    .map_err(|_| object_error("object_read_failed"))?;
                if u64::try_from(bytes.len()) != Ok(info.byte_size)
                    || hex::encode(Sha256::digest(&bytes)) != info.sha256
                {
                    return Err(object_error("object_integrity_failed"));
                }
                cache.insert(reference, Arc::<str>::from(STANDARD.encode(bytes)));
            }
            for (uri, reference) in self.uris {
                replacements.insert(uri, cache[&reference].clone());
            }
        }
        Ok(EncodedObjects {
            replacements,
            cap: self.cap,
            slots: self.slots,
        })
    }
}

/// Verify each visited string has a corresponding JSON value; only values can contribute.
fn match_slots(value: &Value, slots: &mut HashMap<&str, usize>) {
    match value {
        Value::String(value) => {
            if let Some(count) = slots.get_mut(value.as_str()) {
                *count = count.saturating_sub(1);
            }
        }
        Value::Object(map) => {
            for value in map.values() {
                match_slots(value, slots);
            }
        }
        Value::Array(array) => {
            for value in array {
                match_slots(value, slots);
            }
        }
        _ => {}
    }
}

fn valid_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) struct EncodedObjects {
    replacements: HashMap<String, Arc<str>>,
    cap: usize,
    slots: usize,
}

impl EncodedObjects {
    pub(crate) fn permits_disclosure(&self, value: &impl Serialize) -> bool {
        if self.replacements.is_empty() {
            return true;
        }
        serde_json::to_string(value).is_ok_and(|wire| {
            self.replacements
                .values()
                .all(|encoded| encoded.is_empty() || !wire.contains(encoded.as_ref()))
        })
    }

    pub(crate) fn replace<A: Serialize>(
        &self,
        typed: &mut A,
        fields: ObjectFields<A>,
    ) -> Result<(), SafeFailure> {
        if self.slots == 0 {
            return Ok(());
        }
        let mut replaced = 0;
        fields(typed, &mut |value| {
            if let Some(encoded) = self.replacements.get(value) {
                value.clear();
                value.push_str(encoded);
                replaced += 1;
            }
        });
        if replaced != self.slots {
            return Err(object_error("object_refs_not_supported"));
        }
        if compact_len(typed)? > self.cap {
            return Err(size_error());
        }
        Ok(())
    }
}

fn compact_len(value: &impl Serialize) -> Result<usize, SafeFailure> {
    #[derive(Default)]
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or(std::io::Error::other("size overflow"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count::default();
    serde_json::to_writer(&mut count, value).map_err(|_| size_error())?;
    Ok(count.0)
}

fn object_error(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        code,
        "The effective object export was not admitted.",
    )
}

fn size_error() -> SafeFailure {
    object_error("object_dispatch_size_exceeded")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_and_deny_ties_and_mcp_scope() {
        let mut rules = ObjectRefTools::default();
        rules.native.insert(("native".into(), "a*".into()), true);
        rules.native.insert(("native".into(), "*a".into()), false);
        assert!(!rules.allows(&ToolSource::Native, "a", "tool/native/a", true));
        rules.native.insert(("native".into(), "a".into()), true);
        assert!(rules.allows(&ToolSource::Native, "a", "tool/native/a", false));
        assert!(!rules.allows(&ToolSource::Mcp("x".into()), "a", "mcp/x/a", false));
        rules.mcp.insert("mcp/x/a".into(), true);
        assert!(rules.allows(&ToolSource::Mcp("x".into()), "a", "mcp/x/a", false));
        assert!(!rules.allows(&ToolSource::Mcp("y".into()), "a", "mcp/y/a", false));
        assert!(glob("a*b*c", "abc"));
    }
}
