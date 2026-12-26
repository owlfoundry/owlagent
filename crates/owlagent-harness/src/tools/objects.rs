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

use super::ToolSource;

/// Owner-scoped export binding. A URI must be explicitly associated with its original catalog.
#[derive(Clone)]
pub struct ObjectExport {
    pub store: Arc<dyn ObjectStore>,
    pub resolve: Arc<ObjectExportResolver>,
    pub max_dispatch_bytes: usize,
    pub rules: ObjectRefTools,
    pub authorize: Arc<ObjectExportAuthority>,
    pub publish: Option<Arc<ObjectReferencePublisher>>,
}

impl ObjectExport {
    /// Bind an already scoped store and remember only references explicitly published by it.
    /// The store still authorizes every read. Native tool substitution remains opt-in.
    #[must_use]
    pub fn direct(store: Arc<dyn ObjectStore>) -> Self {
        let references = Arc::new(std::sync::Mutex::new(HashMap::<ObjectUri, ObjectRef>::new()));
        let published = references.clone();
        Self {
            store,
            resolve: Arc::new(move |uri| references.lock().ok()?.get(uri).cloned()),
            max_dispatch_bytes: 64 * 1024,
            rules: ObjectRefTools::default(),
            authorize: Arc::new(|_, _, _| true),
            publish: Some(Arc::new(move |uri, reference| {
                published.lock().is_ok_and(|mut index| {
                    index
                        .entry(uri.clone())
                        .or_insert_with(|| reference.clone())
                        == reference
                })
            })),
        }
    }

    /// Bind Host-maintained reference associations for newly visible objects. Publishing
    /// must reject a conflicting association without replacing the original catalog identity.
    #[must_use]
    pub fn with_reference_publisher(mut self, publish: Arc<ObjectReferencePublisher>) -> Self {
        self.publish = Some(publish);
        self
    }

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
            publish: None,
        }
    }
}

pub type ObjectReferencePublisher = dyn Fn(&ObjectUri, &ObjectRef) -> bool + Send + Sync;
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
                && crate::json_size::compact_bytes(effective, limit).is_none()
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
        // A short payload can replace a longer URI. Bound the input accounting by
        // the actual dispatch cap plus the slots we are about to remove.
        let removed = references
            .iter()
            .fold(0_usize, |total, uri| total.saturating_add(uri.len()));
        let original = crate::json_size::compact_bytes(effective, plan.cap.saturating_add(removed))
            .and_then(|bytes| bytes.checked_sub(removed))
            .ok_or_else(size_error)?;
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
                cache.insert(reference, Arc::new(STANDARD.encode(bytes)));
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
    replacements: HashMap<String, Arc<String>>,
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
                .all(|encoded| encoded.is_empty() || !wire.contains(encoded.as_str()))
        })
    }

    pub(crate) fn replace<A: Serialize>(
        &self,
        typed: &mut A,
        fields: impl FnOnce(&mut A, &mut dyn FnMut(&mut String)),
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
        if crate::json_size::compact_bytes(typed, self.cap).is_none() {
            return Err(size_error());
        }
        Ok(())
    }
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
