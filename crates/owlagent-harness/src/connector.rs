//! Host-bound account setup, versioned tool catalogs and authenticated event delivery.

use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{ErrorKind, SafeFailure};
use owlagent_model::ModelFuture;
use serde_json::Value;

use crate::{
    failure, json_size,
    schema::{self, SchemaCompiler, SchemaValidator},
    web::Untrusted,
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum CredentialUse {
    Required,
    Optional,
    Forbidden,
}

pub struct AuthenticationRule {
    pub pointer: String,
    pub equals: Value,
    pub credentials: CredentialUse,
}

pub struct ConnectorDefinition {
    pub provider_type: String,
    pub display_name: String,
    pub version: String,
    pub configuration_schema: Value,
    pub credential_schema: Value,
    pub default_credentials: CredentialUse,
    pub authentication: Vec<AuthenticationRule>,
}

#[derive(Clone, Eq, PartialEq)]
pub struct SetupScope {
    pub principal: String,
    pub provider_type: String,
    pub version: String,
    pub instance: String,
    pub attempt: String,
    pub configuration: Value,
    /// Opaque Host reference, not the credential payload.
    pub credential_selection: Option<String>,
}

pub struct SetupStarted {
    pub expected_metadata: BTreeMap<String, String>,
}

/// Retain with the Host's current attempt. Never include these inputs in logs.
pub struct PendingSetup {
    scope: SetupScope,
    expected_metadata: BTreeMap<String, String>,
}

pub struct InspectedAccount {
    pub scope: SetupScope,
    pub safe_metadata: BTreeMap<String, String>,
}

pub struct CatalogPage {
    pub version: String,
    pub tools: Vec<CatalogEntry>,
    pub next_cursor: Option<String>,
}

pub struct CatalogEntry {
    pub name: String,
    pub schema: Option<Value>,
}

pub struct ToolDetail {
    pub version: String,
    pub name: String,
    pub schema: Value,
}

pub struct ToolCatalog {
    scope: SetupScope,
    version: String,
    tools: BTreeMap<String, (Value, SchemaValidator)>,
}

impl ToolCatalog {
    pub fn tools(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.tools
            .iter()
            .map(|(name, (schema, _))| (name.as_str(), schema))
    }

    #[must_use]
    pub fn version(&self) -> &str {
        &self.version
    }
}

pub struct VerifiedEvent {
    pub id: String,
    pub version: String,
    pub data: Value,
}

pub trait ConnectorProvider: Send + Sync {
    fn definition(&self) -> &ConnectorDefinition;
    fn start_setup<'a>(
        &'a self,
        scope: &'a SetupScope,
        credentials: Option<&'a Value>,
    ) -> ModelFuture<'a, Result<SetupStarted, SafeFailure>>;
    fn inspect_setup<'a>(
        &'a self,
        scope: &'a SetupScope,
        callback: &'a Value,
    ) -> ModelFuture<'a, Result<InspectedAccount, SafeFailure>>;
    fn catalog_page<'a>(
        &'a self,
        scope: &'a SetupScope,
        pinned_version: Option<&'a str>,
        cursor: Option<&'a str>,
    ) -> ModelFuture<'a, Result<CatalogPage, SafeFailure>>;
    fn tool_detail<'a>(
        &'a self,
        scope: &'a SetupScope,
        version: &'a str,
        name: &'a str,
    ) -> ModelFuture<'a, Result<ToolDetail, SafeFailure>>;
    fn dispatch<'a>(
        &'a self,
        scope: &'a SetupScope,
        version: &'a str,
        tool: &'a str,
        arguments: Value,
    ) -> ModelFuture<'a, Result<Value, SafeFailure>>;
    /// Verify against the connection's credentials and the exact received bytes before decoding.
    fn verify_event<'a>(
        &'a self,
        connection: &'a SetupScope,
        payload: &'a [u8],
        signature: &'a [u8],
    ) -> ModelFuture<'a, Result<VerifiedEvent, SafeFailure>>;
    fn event_schema(&self, version: &str) -> Option<&Value>;
    /// # Errors
    /// Rejects an authenticated event unsupported by the declared event schema and routing.
    fn normalize_event(&self, verified: VerifiedEvent) -> Result<Value, SafeFailure>;
}

pub enum ConnectorUse<'a> {
    Setup(&'a SetupScope),
    Catalog(&'a SetupScope),
    Dispatch {
        scope: &'a SetupScope,
        version: &'a str,
        tool: &'a str,
    },
    Event(&'a SetupScope),
}

pub trait ConnectorHost: Send + Sync {
    /// Recheck the current principal, account, credentials and applicable grant on each use.
    fn allows(&self, use_: ConnectorUse<'_>) -> bool;
    fn current_setup(&self, scope: &SetupScope) -> bool;
    /// Atomically compare the current attempt and activate this account, or refuse.
    fn activate<'a>(
        &'a self,
        account: &'a InspectedAccount,
    ) -> ModelFuture<'a, Result<(), SafeFailure>>;
    /// Atomically deduplicate within the authenticated connection. `false` is a duplicate.
    fn deliver_once<'a>(
        &'a self,
        connection: &'a SetupScope,
        event_id: &'a str,
        result: Untrusted<Value>,
    ) -> ModelFuture<'a, Result<bool, SafeFailure>>;
}

pub struct Connector<'a> {
    provider: &'a dyn ConnectorProvider,
    host: &'a dyn ConnectorHost,
    compiler: &'a dyn SchemaCompiler,
    definition: &'a ConnectorDefinition,
    configuration: SchemaValidator,
    credentials: SchemaValidator,
}

impl<'a> Connector<'a> {
    /// # Errors
    /// Rejects an invalid definition or an unavailable offline schema compiler.
    pub fn new(
        provider: &'a dyn ConnectorProvider,
        host: &'a dyn ConnectorHost,
        compiler: &'a dyn SchemaCompiler,
    ) -> Result<Self, SafeFailure> {
        let d = provider.definition();
        let t = d.provider_type.as_bytes();
        if !(1..=64).contains(&t.len())
            || !t[0].is_ascii_lowercase()
            || !t
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
            || d.display_name.trim().is_empty()
            || d.display_name.chars().count() > 128
            || d.version.is_empty()
            || d.authentication
                .iter()
                .any(|rule| !rule.pointer.starts_with('/') || !scalar(&rule.equals))
            || ambiguous(&d.authentication)
        {
            return Err(binding());
        }
        Ok(Self {
            provider,
            host,
            compiler,
            definition: d,
            configuration: compile(compiler, &d.configuration_schema)?,
            credentials: compile(compiler, &d.credential_schema)?,
        })
    }

    fn scoped(&self, scope: &SetupScope) -> bool {
        !scope.principal.is_empty()
            && !scope.instance.is_empty()
            && !scope.attempt.is_empty()
            && scope.provider_type == self.definition.provider_type
            && scope.version == self.definition.version
    }

    /// # Errors
    /// Rejects a stale attempt, unauthorized scope or incompatible configuration/credentials.
    pub async fn start_setup(
        &self,
        scope: SetupScope,
        credentials: Option<&Value>,
    ) -> Result<PendingSetup, SafeFailure> {
        if !self.scoped(&scope)
            || !(self.configuration)(&scope.configuration)
            || credentials.is_some() != scope.credential_selection.is_some()
            || !self.host.current_setup(&scope)
            || !self.host.allows(ConnectorUse::Setup(&scope))
        {
            return Err(binding());
        }
        let policy = self
            .definition
            .authentication
            .iter()
            .find(|rule| scope.configuration.pointer(&rule.pointer) == Some(&rule.equals))
            .map_or(self.definition.default_credentials, |r| r.credentials);
        match (policy, credentials) {
            (CredentialUse::Required, None) | (CredentialUse::Forbidden, Some(_)) => {
                return Err(binding());
            }
            (_, Some(value)) if !(self.credentials)(value) => return Err(binding()),
            _ => (),
        }
        let started = self
            .provider
            .start_setup(&scope, credentials)
            .await
            .map_err(|_| unavailable())?;
        if !self.host.current_setup(&scope) {
            return Err(binding());
        }
        Ok(PendingSetup {
            scope,
            expected_metadata: started.expected_metadata,
        })
    }

    /// # Errors
    /// Refuses a replaced attempt, mismatched scope or unmet exact metadata predicates.
    pub async fn complete_setup(
        &self,
        pending: &PendingSetup,
        callback: &Value,
    ) -> Result<(), SafeFailure> {
        let scope = &pending.scope;
        let allowed = || {
            self.scoped(scope)
                && self.host.current_setup(scope)
                && self.host.allows(ConnectorUse::Setup(scope))
        };
        if !allowed() {
            return Err(binding());
        }
        let inspected = self
            .provider
            .inspect_setup(scope, callback)
            .await
            .map_err(|_| unavailable())?;
        if inspected.scope != *scope
            || !pending
                .expected_metadata
                .iter()
                .all(|(k, v)| inspected.safe_metadata.get(k) == Some(v))
            || !allowed()
        {
            return Err(binding());
        }
        self.host
            .activate(&inspected)
            .await
            .map_err(|_| unavailable())
    }

    /// # Errors
    /// Rejects partial discovery, duplicate entries, version drift, or lost account access.
    pub async fn tool_catalog(&self, scope: &SetupScope) -> Result<ToolCatalog, SafeFailure> {
        let allowed = || self.scoped(scope) && self.host.allows(ConnectorUse::Catalog(scope));
        let mut pinned = None::<String>;
        let mut cursor = None::<String>;
        let mut seen = BTreeSet::new();
        let mut tools = BTreeMap::new();
        for _ in 0..16 {
            if !allowed() {
                return Err(binding());
            }
            let page = self
                .provider
                .catalog_page(scope, pinned.as_deref(), cursor.as_deref())
                .await
                .map_err(|_| unavailable())?;
            if page.version.is_empty()
                || pinned.as_ref().is_some_and(|v| v != &page.version)
                || page.tools.len() > 256 - tools.len()
            {
                return Err(binding());
            }
            let version = pinned.get_or_insert(page.version);
            for entry in page.tools {
                if entry.name.is_empty()
                    || entry.name.len() > 256
                    || tools.contains_key(&entry.name)
                {
                    return Err(binding());
                }
                let schema = if let Some(schema) = entry.schema {
                    schema
                } else {
                    if !allowed() {
                        return Err(binding());
                    }
                    let detail = self
                        .provider
                        .tool_detail(scope, version, &entry.name)
                        .await
                        .map_err(|_| unavailable())?;
                    if detail.version != *version || detail.name != entry.name {
                        return Err(binding());
                    }
                    detail.schema
                };
                let validator = compile(self.compiler, &schema)?;
                tools.insert(entry.name, (schema, validator));
            }
            let Some(next) = page.next_cursor else {
                if !allowed() {
                    return Err(binding());
                }
                return Ok(ToolCatalog {
                    scope: scope.clone(),
                    version: version.clone(),
                    tools,
                });
            };
            if next.is_empty() || next.len() > 1024 || !seen.insert(next.clone()) {
                return Err(binding());
            }
            cursor = Some(next);
        }
        Err(binding())
    }

    /// # Errors
    /// Refuses arguments outside the pinned tool schema or a stale/unauthorized grant.
    pub async fn dispatch(
        &self,
        catalog: &ToolCatalog,
        tool: &str,
        arguments: Value,
    ) -> Result<Untrusted<Value>, SafeFailure> {
        let scope = &catalog.scope;
        let (_, validate) = catalog.tools.get(tool).ok_or_else(binding)?;
        if !(validate)(&arguments)
            || !self.scoped(scope)
            || !self.host.allows(ConnectorUse::Dispatch {
                scope,
                version: &catalog.version,
                tool,
            })
        {
            return Err(binding());
        }
        let result = self
            .provider
            .dispatch(scope, &catalog.version, tool, arguments)
            .await
            .map_err(|_| unavailable())?;
        Ok(Untrusted::new(scope.provider_type.clone(), result))
    }

    /// # Errors
    /// Rejects an unauthorized connection, invalid signature, schema or normalized event.
    pub async fn verify_event(
        &self,
        connection: &SetupScope,
        payload: &[u8],
        signature: &[u8],
    ) -> Result<bool, SafeFailure> {
        let allowed =
            || self.scoped(connection) && self.host.allows(ConnectorUse::Event(connection));
        if !allowed() || payload.len() > 1024 * 1024 || signature.len() > 8192 {
            return Err(binding());
        }
        let verified = self
            .provider
            .verify_event(connection, payload, signature)
            .await
            .map_err(|_| unavailable())?;
        let schema = self
            .provider
            .event_schema(&verified.version)
            .ok_or_else(binding)?;
        if verified.id.is_empty()
            || verified.id.len() > 256
            || !compile(self.compiler, schema)?(&verified.data)
        {
            return Err(binding());
        }
        let id = verified.id.clone();
        let data = self
            .provider
            .normalize_event(verified)
            .map_err(|_| unavailable())?;
        if !allowed() {
            return Err(binding());
        }
        self.host
            .deliver_once(
                connection,
                &id,
                Untrusted::new(connection.provider_type.clone(), data),
            )
            .await
            .map_err(|_| unavailable())
    }
}

fn compile(compiler: &dyn SchemaCompiler, value: &Value) -> Result<SchemaValidator, SafeFailure> {
    if !value.is_object()
        || json_size::compact_bytes(value, 64 * 1024).is_none()
        || !schema::self_contained(value)
    {
        return Err(binding());
    }
    compiler
        .compile(&schema::fingerprint(value), value)
        .ok_or_else(binding)
}

fn scalar(value: &Value) -> bool {
    !value.is_object() && !value.is_array()
}

fn ambiguous(rules: &[AuthenticationRule]) -> bool {
    rules.iter().enumerate().any(|(i, a)| {
        rules[..i].iter().any(|b| {
            a.credentials != b.credentials && (a.pointer != b.pointer || a.equals == b.equals)
        })
    })
}

fn binding() -> SafeFailure {
    failure(
        ErrorKind::InputOrBinding,
        "connector_binding_denied",
        "The connector inputs do not match the active binding.",
    )
}
fn unavailable() -> SafeFailure {
    failure(
        ErrorKind::ToolOrExecution,
        "connector_unavailable",
        "The connector operation did not return accepted evidence.",
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use serde_json::json;

    use super::*;

    struct Fixture {
        definition: ConnectorDefinition,
        current: AtomicBool,
        activations: AtomicUsize,
        inspections: AtomicUsize,
        normalized: AtomicUsize,
        delivered: Mutex<BTreeSet<(String, String)>>,
    }

    const SIGNED_BYTES: &[u8] = br#"{ "status" : true }"#;

    impl SchemaCompiler for Fixture {
        fn compile(&self, _: &str, schema: &Value) -> Option<SchemaValidator> {
            (schema == &json!({"type":"object"}))
                .then(|| Arc::new(Value::is_object) as SchemaValidator)
        }
    }

    impl ConnectorHost for Fixture {
        fn allows(&self, _: ConnectorUse<'_>) -> bool {
            true
        }
        fn current_setup(&self, scope: &SetupScope) -> bool {
            self.current.load(Ordering::SeqCst) && scope.attempt == "current"
        }
        fn activate<'a>(
            &'a self,
            account: &'a InspectedAccount,
        ) -> ModelFuture<'a, Result<(), SafeFailure>> {
            Box::pin(async move {
                assert!(self.current_setup(&account.scope));
                self.activations.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
        fn deliver_once<'a>(
            &'a self,
            scope: &'a SetupScope,
            event: &'a str,
            result: Untrusted<Value>,
        ) -> ModelFuture<'a, Result<bool, SafeFailure>> {
            Box::pin(async move {
                assert!(result.untrusted && result.source == scope.provider_type);
                Ok(self
                    .delivered
                    .lock()
                    .unwrap()
                    .insert((scope.instance.clone(), event.into())))
            })
        }
    }

    impl ConnectorProvider for Fixture {
        fn definition(&self) -> &ConnectorDefinition {
            &self.definition
        }
        fn start_setup<'a>(
            &'a self,
            _: &'a SetupScope,
            _: Option<&'a Value>,
        ) -> ModelFuture<'a, Result<SetupStarted, SafeFailure>> {
            Box::pin(async {
                Ok(SetupStarted {
                    expected_metadata: BTreeMap::from([("tenant".into(), "exact".into())]),
                })
            })
        }
        fn inspect_setup<'a>(
            &'a self,
            scope: &'a SetupScope,
            callback: &'a Value,
        ) -> ModelFuture<'a, Result<InspectedAccount, SafeFailure>> {
            Box::pin(async move {
                self.inspections.fetch_add(1, Ordering::SeqCst);
                Ok(InspectedAccount {
                    scope: scope.clone(),
                    safe_metadata: BTreeMap::from([(
                        "tenant".into(),
                        callback.as_str().unwrap().into(),
                    )]),
                })
            })
        }
        fn catalog_page<'a>(
            &'a self,
            _: &'a SetupScope,
            pinned: Option<&'a str>,
            cursor: Option<&'a str>,
        ) -> ModelFuture<'a, Result<CatalogPage, SafeFailure>> {
            Box::pin(async move {
                let (version, name, next) = if cursor.is_none() {
                    assert_eq!(pinned, None);
                    ("v1", "sparse", Some("more".into()))
                } else {
                    assert_eq!((pinned, cursor), (Some("v1"), Some("more")));
                    ("v2", "second", None)
                };
                Ok(CatalogPage {
                    version: version.into(),
                    tools: vec![CatalogEntry {
                        name: name.into(),
                        schema: None,
                    }],
                    next_cursor: next,
                })
            })
        }
        fn tool_detail<'a>(
            &'a self,
            _: &'a SetupScope,
            version: &'a str,
            name: &'a str,
        ) -> ModelFuture<'a, Result<ToolDetail, SafeFailure>> {
            Box::pin(async move {
                assert_eq!((version, name), ("v1", "sparse"));
                Ok(ToolDetail {
                    version: version.into(),
                    name: name.into(),
                    schema: json!({"type":"object"}),
                })
            })
        }
        fn dispatch<'a>(
            &'a self,
            _: &'a SetupScope,
            _: &'a str,
            _: &'a str,
            _: Value,
        ) -> ModelFuture<'a, Result<Value, SafeFailure>> {
            panic!("a drifting catalog must not be dispatched")
        }
        fn verify_event<'a>(
            &'a self,
            connection: &'a SetupScope,
            payload: &'a [u8],
            signature: &'a [u8],
        ) -> ModelFuture<'a, Result<VerifiedEvent, SafeFailure>> {
            Box::pin(async move {
                if payload != SIGNED_BYTES || signature != connection.instance.as_bytes() {
                    return Err(binding());
                }
                Ok(VerifiedEvent {
                    id: "event".into(),
                    version: "v1".into(),
                    data: serde_json::from_slice(payload).unwrap(),
                })
            })
        }
        fn event_schema(&self, version: &str) -> Option<&Value> {
            (version == "v1").then_some(&self.definition.configuration_schema)
        }
        fn normalize_event(&self, event: VerifiedEvent) -> Result<Value, SafeFailure> {
            self.normalized.fetch_add(1, Ordering::SeqCst);
            Ok(event.data)
        }
    }

    #[tokio::test]
    async fn setup_catalog_and_event_delivery_share_the_exact_connection_scope() {
        let provider = Fixture {
            definition: ConnectorDefinition {
                provider_type: "fixture".into(),
                display_name: "Fixture".into(),
                version: "1".into(),
                configuration_schema: json!({"type":"object"}),
                credential_schema: json!({"type":"object"}),
                default_credentials: CredentialUse::Forbidden,
                authentication: vec![AuthenticationRule {
                    pointer: "/credential_mode".into(),
                    equals: json!(true),
                    credentials: CredentialUse::Required,
                }],
            },
            current: AtomicBool::new(true),
            activations: AtomicUsize::new(0),
            inspections: AtomicUsize::new(0),
            normalized: AtomicUsize::new(0),
            delivered: Mutex::default(),
        };
        let connector = Connector::new(&provider, &provider, &provider).unwrap();
        let scope = SetupScope {
            principal: "principal".into(),
            provider_type: "fixture".into(),
            version: "1".into(),
            instance: "connection".into(),
            attempt: "current".into(),
            configuration: json!({"credential_mode":"true"}),
            credential_selection: None,
        };
        // String "true" does not satisfy the boolean authentication predicate.
        let pending = connector.start_setup(scope.clone(), None).await.unwrap();
        provider.current.store(false, Ordering::SeqCst);
        assert!(
            connector
                .complete_setup(&pending, &json!("exact"))
                .await
                .is_err()
        );
        assert_eq!(provider.inspections.load(Ordering::SeqCst), 0);
        provider.current.store(true, Ordering::SeqCst);
        assert!(
            connector
                .complete_setup(&pending, &json!("Exact"))
                .await
                .is_err()
        );
        connector
            .complete_setup(&pending, &json!("exact"))
            .await
            .unwrap();
        assert_eq!(provider.activations.load(Ordering::SeqCst), 1);
        assert!(connector.tool_catalog(&scope).await.is_err());
        assert!(
            connector
                .verify_event(&scope, br#"{"status":true}"#, b"connection")
                .await
                .is_err()
        );
        assert_eq!(provider.normalized.load(Ordering::SeqCst), 0);
        assert!(
            connector
                .verify_event(&scope, SIGNED_BYTES, b"connection")
                .await
                .unwrap()
        );
        assert!(
            !connector
                .verify_event(&scope, SIGNED_BYTES, b"connection")
                .await
                .unwrap()
        );
        let other = SetupScope {
            instance: "other".into(),
            ..scope
        };
        assert!(
            connector
                .verify_event(&other, SIGNED_BYTES, b"other")
                .await
                .unwrap()
        );
        assert_eq!(provider.delivered.lock().unwrap().len(), 2);
    }
}
