//! Bounded EIP JSON-RPC control envelopes and dispatch evidence.

use std::{collections::HashMap, fmt, io, num::NonZeroU64};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use owlagent_core::OperationId;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, MapAccess, Visitor},
};
use serde_json::{Map, Value, value::RawValue};
use sha2::{Digest as _, Sha256};

use crate::{
    inventory::{self, MethodSpec, Scope},
    schema::{self, Mode},
};

/// Replacement destination policy for controlled Session egress.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum EgressDestinations {
    Public,
    Allowlist {
        #[serde(default)]
        hosts: Vec<String>,
    },
}

/// Credential to inject only for the specified hosts. Contains the raw secret value.
#[derive(Clone, Serialize)]
pub struct EgressSecret {
    pub env: String,
    pub value: String,
    pub inject_hosts: Vec<String>,
}

/// Compare-and-swap update for an owned Session's controlled egress.
#[derive(Clone, Serialize)]
pub struct EgressUpdateParams {
    pub expected_revision: NonZeroU64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destinations: Option<EgressDestinations>,
    /// Add or replace credentials; EIP v1 calls this field `set_secrets`.
    #[serde(rename = "set_secrets", skip_serializing_if = "Vec::is_empty")]
    pub upsert_secrets: Vec<EgressSecret>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub remove_secrets: Vec<String>,
}

/// Injected credential metadata with a sentinel in place of the original value.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct EgressSecretStatus {
    pub env: String,
    pub sentinel: String,
    #[serde(default)]
    pub inject_hosts: Vec<String>,
}

/// Resulting controlled egress policy, including its revision for the next update.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct EgressStatus {
    pub revision: NonZeroU64,
    pub destinations: EgressDestinations,
    #[serde(default)]
    pub secrets: Vec<EgressSecretStatus>,
}

#[derive(Deserialize)]
pub(crate) struct EgressUpdateResult {
    pub egress: EgressStatus,
}

/// Digest of the original canonical operands. The input uses the pinned EIP field/default
/// omissions; relative timeout, delivery budget and operation identity are not operands.
///
/// # Errors
/// Rejects a missing or malformed EIP call context.
pub fn request_digest(method: &str, mut params: Value) -> Result<String, ProtocolError> {
    let context = params
        .get_mut("context")
        .and_then(Value::as_object_mut)
        .ok_or(ProtocolError::Payload)?;
    context.remove("operation_id");
    context.remove("timeout_ms");
    let mut hash = Sha256::new();
    hash.update(b"1.0\0");
    hash.update(method.as_bytes());
    hash.update([0]);
    hash.update(serde_json::to_vec(&params).map_err(|_| ProtocolError::Payload)?);
    Ok(hex::encode(hash.finalize()))
}

pub const MIN_RESPONSE_BYTES: usize = 4096;
pub const MIN_FRAME_BYTES: usize = 131_072;
const MAX_ID_BYTES: usize = 128;
const MAX_JSON_DEPTH: usize = 128;

/// Local failure detail. No remote text, selectors, URLs or lower-level error chains.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ProtocolError {
    #[error("invalid or unrouteable EIP envelope")]
    Route,
    #[error("invalid EIP payload")]
    Payload,
    #[error("EIP message exceeds its byte budget")]
    TooLarge,
    #[error("insufficient EIP byte budget")]
    Budget,
    #[error("unknown EIP method")]
    UnknownMethod,
    #[error("unsupported EIP method")]
    UnsupportedMethod,
}

#[derive(Clone, Debug, Copy, Eq, PartialEq)]
pub struct Limits {
    pub request: usize,
    pub response: usize,
    pub frame: usize,
}

impl Limits {
    /// # Errors
    /// Returns an error if the initial carrier budgets cannot represent EIP v1.
    pub fn initial(self) -> Result<Self, ProtocolError> {
        if self.request == 0 || self.response < MIN_RESPONSE_BYTES || self.frame < MIN_FRAME_BYTES {
            return Err(ProtocolError::Budget);
        }
        Ok(self)
    }

    /// Intersection of the local, proxy, Device and applicable Session limits.
    #[must_use]
    pub fn intersect(self, other: Self) -> Self {
        Self {
            request: self.request.min(other.request),
            response: self.response.min(other.response),
            frame: self.frame.min(other.frame),
        }
    }

    pub(crate) fn descriptor(value: &Value) -> Result<Self, ProtocolError> {
        fn field(value: &Value, name: &str) -> Result<usize, ProtocolError> {
            let limit = value[name].as_u64().ok_or(ProtocolError::Payload)?;
            Ok(usize::try_from(limit).unwrap_or(usize::MAX))
        }
        Ok(Self {
            request: field(value, "max_request_bytes")?,
            response: field(value, "max_response_bytes")?,
            frame: field(value, "max_transfer_frame_bytes")?,
        })
    }
}

#[derive(Clone, Eq, Hash, PartialEq, Serialize)]
#[serde(untagged)]
pub enum RequestId {
    Text(String),
    Integer(i64),
}

impl fmt::Debug for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RequestId([REDACTED])")
    }
}

impl RequestId {
    fn valid(&self) -> bool {
        match self {
            Self::Text(text) => (1..=MAX_ID_BYTES).contains(&text.len()),
            Self::Integer(_) => true,
        }
    }
}

impl<'de> Deserialize<'de> for RequestId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Id;
        impl Visitor<'_> for Id {
            type Value = RequestId;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("bounded EIP request ID")
            }
            fn visit_i64<E: serde::de::Error>(self, n: i64) -> Result<Self::Value, E> {
                Ok(RequestId::Integer(n))
            }
            fn visit_u64<E: serde::de::Error>(self, n: u64) -> Result<Self::Value, E> {
                i64::try_from(n)
                    .map(RequestId::Integer)
                    .map_err(|_| E::custom("invalid EIP request ID"))
            }
            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Self::Value, E> {
                if !(1..=MAX_ID_BYTES).contains(&s.len()) {
                    return Err(E::custom("invalid EIP request ID"));
                }
                Ok(RequestId::Text(s.to_owned()))
            }
        }
        d.deserialize_any(Id)
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub struct SessionId(String);

impl fmt::Debug for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionId([REDACTED])")
    }
}

impl SessionId {
    /// # Errors
    /// Rejects an empty Session selector.
    pub fn new(value: impl Into<String>) -> Result<Self, ProtocolError> {
        let value = value.into();
        if value.is_empty() {
            return Err(ProtocolError::Route);
        }
        Ok(Self(value))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Route {
    pub id: RequestId,
    pub session: Option<SessionId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Session {
    pub id: SessionId,
    pub owner_epoch: NonZeroU64,
}

/// An EIP request with a scope and byte budget chosen by the Host.
pub struct Request<'a, P> {
    pub id: RequestId,
    pub method: &'a str,
    pub session: Option<&'a Session>,
    pub params: P,
}

pub(crate) struct Outbound {
    pub method: &'static MethodSpec,
    pub route: Route,
    pub response_limit: usize,
    pub body: bytes::Bytes,
    pub expected_device: Option<String>,
    pub expected_generation: Option<u64>,
    pub required_methods: Vec<String>,
}

struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
    overflow: bool,
}

impl io::Write for BoundedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.bytes.len() {
            self.overflow = true;
            return Err(io::Error::other("EIP byte budget"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<P: Serialize> Request<'_, P> {
    /// # Errors
    /// Rejects invalid request shapes, selectors, methods or effective budgets before admission.
    pub fn encode(self, limits: Limits) -> Result<bytes::Bytes, ProtocolError> {
        Ok(self.outbound(limits)?.body)
    }

    pub(crate) fn outbound(self, limits: Limits) -> Result<Outbound, ProtocolError> {
        #[derive(Serialize)]
        struct Wire<'a, P> {
            jsonrpc: &'static str,
            id: &'a RequestId,
            method: &'a str,
            params: P,
            eip_max_response_bytes: usize,
            #[serde(skip_serializing_if = "Option::is_none")]
            eip_session: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            eip_owner_epoch: Option<NonZeroU64>,
        }
        let method = inventory::method(self.method).ok_or(ProtocolError::UnknownMethod)?;
        if !self.id.valid() || (method.scope == Scope::Session) != self.session.is_some() {
            return Err(ProtocolError::Route);
        }
        if limits.response < MIN_RESPONSE_BYTES {
            return Err(ProtocolError::Budget);
        }
        let mut writer = BoundedWriter {
            bytes: Vec::new(),
            limit: limits.request,
            overflow: false,
        };
        let wire = Wire {
            jsonrpc: "2.0",
            id: &self.id,
            method: method.name,
            params: self.params,
            eip_max_response_bytes: limits.response,
            eip_session: self.session.map(|s| s.id.as_str()),
            eip_owner_epoch: self.session.map(|s| s.owner_epoch),
        };
        serde_json::to_writer(&mut writer, &wire).map_err(|_| {
            if writer.overflow {
                ProtocolError::TooLarge
            } else {
                ProtocolError::Payload
            }
        })?;
        let env = envelope(&writer.bytes, limits.request)?;
        let params = validate_payload(method.params_type, env.get("params")?, Mode::Request)?;
        let lifecycle = matches!(method.name, "initialize" | "session.open");
        Ok(Outbound {
            method,
            route: Route {
                id: self.id,
                session: self.session.map(|s| s.id.clone()),
            },
            response_limit: limits.response,
            expected_device: if lifecycle {
                params["expected_device_id"].as_str().map(str::to_owned)
            } else {
                None
            },
            expected_generation: if lifecycle {
                params["expected_generation"].as_u64()
            } else {
                None
            },
            required_methods: if method.name == "session.open" {
                params["required_methods"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            } else {
                Vec::new()
            },
            body: writer.bytes.into(),
        })
    }
}

struct Envelope<'a> {
    fields: HashMap<String, &'a RawValue>,
    duplicated_payload: bool,
}

impl<'a> Envelope<'a> {
    fn get(&self, key: &str) -> Result<&'a RawValue, ProtocolError> {
        self.fields.get(key).copied().ok_or(ProtocolError::Payload)
    }
    fn parse<T: DeserializeOwned>(&self, key: &str) -> Result<T, ProtocolError> {
        parse(self.get(key)?.get())
    }
    fn route(&self) -> Result<Route, ProtocolError> {
        if self.parse::<String>("jsonrpc").as_deref() != Ok("2.0") {
            return Err(ProtocolError::Route);
        }
        let id = self.parse("id").map_err(|_| ProtocolError::Route)?;
        let session = self
            .fields
            .get("eip_session")
            .map(|v| SessionId::new(parse::<String>(v.get()).map_err(|_| ProtocolError::Route)?))
            .transpose()?;
        Ok(Route { id, session })
    }
}

impl<'de> Deserialize<'de> for Envelope<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // Track routing duplicates separately; none of their occurrences is authoritative.
        struct RouteRoot;
        impl<'de> Visitor<'de> for RouteRoot {
            type Value = Envelope<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("EIP control object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = HashMap::new();
                let mut duplicated_payload = false;
                while let Some((key, raw)) = map.next_entry::<String, &RawValue>()? {
                    match fields.entry(key) {
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(raw);
                        }
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            if matches!(entry.key().as_str(), "jsonrpc" | "id" | "eip_session") {
                                return Err(serde::de::Error::custom("duplicate EIP route"));
                            }
                            duplicated_payload = true;
                        }
                    }
                }
                Ok(Envelope {
                    fields,
                    duplicated_payload,
                })
            }
        }
        d.deserialize_map(RouteRoot)
    }
}

fn envelope(body: &[u8], limit: usize) -> Result<Envelope<'_>, ProtocolError> {
    if body.len() > limit {
        return Err(ProtocolError::TooLarge);
    }
    serde_json::from_slice(body).map_err(|_| ProtocolError::Route)
}

fn parse<T: DeserializeOwned>(raw: &str) -> Result<T, ProtocolError> {
    serde_json::from_str(raw).map_err(|_| ProtocolError::Payload)
}

/// A routed response whose payload has not yet been decoded.
pub struct RoutedResponse<'a> {
    pub route: Route,
    envelope: Envelope<'a>,
    size: usize,
}

impl<'a> RoutedResponse<'a> {
    /// # Errors
    /// Rejects oversized or unrouteable envelopes, including duplicate routing keys.
    pub fn route(body: &'a [u8], carrier_limit: usize) -> Result<Self, ProtocolError> {
        let envelope = envelope(body, carrier_limit)?;
        Ok(Self {
            route: envelope.route()?,
            envelope,
            size: body.len(),
        })
    }

    /// # Errors
    /// Rejects responses exceeding the pending budget or violating the method's result/error schema.
    pub fn decode(
        self,
        method: &MethodSpec,
        pending_limit: usize,
    ) -> Result<Response, ProtocolError> {
        if self.size > pending_limit {
            return Err(ProtocolError::TooLarge);
        }
        if (method.scope == Scope::Session) != self.route.session.is_some() {
            return Err(ProtocolError::Route);
        }
        let env = self.envelope;
        if env.duplicated_payload
            || env
                .fields
                .keys()
                .any(|key| key.starts_with("eip_") && key != "eip_session")
        {
            return Err(ProtocolError::Payload);
        }
        // Even otherwise ignored additive fields cannot conceal duplicates.
        for (key, raw) in &env.fields {
            if !matches!(
                key.as_str(),
                "result" | "error" | "jsonrpc" | "id" | "eip_session"
            ) {
                checked_json(raw, 0)?;
            }
        }
        match (env.fields.get("result"), env.fields.get("error")) {
            (Some(raw), None) => Ok(Response::Result(validate_payload(
                method.result_type,
                raw,
                Mode::Response,
            )?)),
            (None, Some(raw)) => {
                let value = validate_payload("EIPError", raw, Mode::Response)?;
                let wire: ErrorWire =
                    serde_json::from_value(value).map_err(|_| ProtocolError::Payload)?;
                let kind = ErrorKind::from_pair(wire.code, &wire.data.error_type)
                    .ok_or(ProtocolError::Payload)?;
                Ok(Response::Error(Box::new(RemoteError {
                    kind,
                    dispatch_stage: wire.data.dispatch_stage,
                    retry_hint: wire.data.retry_hint,
                    operation: wire.data.operation_id,
                    receipt: wire.data.receipt,
                    device_id: wire.data.device_id,
                    session_id: wire.data.session_id,
                    generation: wire.data.generation,
                    process: wire.data.process,
                    output: wire.data.output,
                    accepted_stdin_bytes: wire.data.accepted_stdin_bytes,
                    emitted_items: wire.data.emitted_items,
                })))
            }
            _ => Err(ProtocolError::Payload),
        }
    }
}

/// Validate a received request against the same wire contract, without admitting any operation.
///
/// # Errors
/// Rejects an invalid envelope, scope, limit, or typed request.
pub fn decode_request(body: &[u8], limit: usize) -> Result<DecodedRequest, ProtocolError> {
    let env = envelope(body, limit)?;
    let route = env.route()?;
    if env.duplicated_payload
        || env.fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "jsonrpc"
                    | "id"
                    | "method"
                    | "params"
                    | "eip_session"
                    | "eip_owner_epoch"
                    | "eip_max_response_bytes"
            )
        })
    {
        return Err(ProtocolError::Payload);
    }
    let method =
        inventory::method(&env.parse::<String>("method")?).ok_or(ProtocolError::UnknownMethod)?;
    let owner_epoch = env
        .fields
        .get("eip_owner_epoch")
        .map(|raw| parse::<NonZeroU64>(raw.get()))
        .transpose()?;
    if (method.scope == Scope::Session) != route.session.is_some()
        || owner_epoch.is_some() != route.session.is_some()
    {
        return Err(ProtocolError::Route);
    }
    let response_limit = env.parse::<usize>("eip_max_response_bytes")?;
    if response_limit < MIN_RESPONSE_BYTES {
        return Err(ProtocolError::Budget);
    }
    let params = validate_payload(method.params_type, env.get("params")?, Mode::Request)?;
    Ok(DecodedRequest {
        route,
        owner_epoch,
        response_limit,
        method,
        params,
    })
}

pub struct DecodedRequest {
    pub route: Route,
    pub owner_epoch: Option<NonZeroU64>,
    pub response_limit: usize,
    pub method: &'static MethodSpec,
    pub params: Value,
}

fn validate_payload(name: &str, raw: &RawValue, mode: Mode) -> Result<Value, ProtocolError> {
    let mut value = checked_json(raw, 0)?;
    if !schema::validate(name, &mut value, mode) {
        return Err(ProtocolError::Payload);
    }
    Ok(value)
}

// Parse only after route and budget admission. Retain raw fields until duplicate and
// nesting checks have run, independently of the Host’s serde_json feature selection.
fn checked_json(raw: &RawValue, depth: usize) -> Result<Value, ProtocolError> {
    if depth >= MAX_JSON_DEPTH {
        return Err(ProtocolError::Payload);
    }
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'{') => {
            struct Fields(usize);
            impl<'de> Visitor<'de> for Fields {
                type Value = Value;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("unique EIP JSON object")
                }
                fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
                    let mut fields = Map::new();
                    while let Some((key, raw)) = map.next_entry::<String, &RawValue>()? {
                        if fields.contains_key(&key) {
                            return Err(serde::de::Error::custom("duplicate EIP property"));
                        }
                        fields.insert(
                            key,
                            checked_json(raw, self.0 + 1).map_err(serde::de::Error::custom)?,
                        );
                    }
                    Ok(Value::Object(fields))
                }
            }
            serde_json::Deserializer::from_str(text)
                .deserialize_map(Fields(depth))
                .map_err(|_| ProtocolError::Payload)
        }
        Some(b'[') => serde_json::from_str::<Vec<&RawValue>>(text)
            .map_err(|_| ProtocolError::Payload)?
            .into_iter()
            .map(|item| checked_json(item, depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        _ => parse(text),
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct EncodedBytes(pub bytes::Bytes);

impl fmt::Debug for EncodedBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EncodedBytes([REDACTED])")
    }
}

impl EncodedBytes {
    /// # Errors
    /// Rejects padded, noncanonical or nonstandard base64.
    pub fn decode(text: &str) -> Result<Self, ProtocolError> {
        STANDARD_NO_PAD
            .decode(text)
            .map(|bytes| Self(bytes.into()))
            .map_err(|_| ProtocolError::Payload)
    }
}

impl Serialize for EncodedBytes {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire {
            encoding: &'static str,
            data: String,
        }
        Wire {
            encoding: "base64",
            data: STANDARD_NO_PAD.encode(&self.0),
        }
        .serialize(s)
    }
}

impl<'de> Deserialize<'de> for EncodedBytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            encoding: Encoding,
            data: String,
        }
        #[derive(Deserialize)]
        enum Encoding {
            #[serde(rename = "base64")]
            Base64,
        }
        let Wire {
            encoding: Encoding::Base64,
            data,
        } = Wire::deserialize(d)?;
        Self::decode(&data).map_err(serde::de::Error::custom)
    }
}

pub enum Response {
    Result(Value),
    Error(Box<RemoteError>),
}

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Result(_) => f.write_str("Result([REDACTED])"),
            Self::Error(error) => error.fmt(f),
        }
    }
}

macro_rules! error_kinds {
    ($($variant:ident = $code:literal => $name:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum ErrorKind { $($variant),+ }
        impl ErrorKind {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            #[must_use]
            pub const fn pair(self) -> (i32, &'static str) {
                match self { $(Self::$variant => ($code, $name)),+ }
            }
            #[must_use]
            pub fn from_pair(code: i32, name: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|kind| kind.pair() == (code, name))
            }
        }
    };
}

error_kinds! {
    ParseError = -32700 => "parse_error",
    InvalidRequest = -32600 => "invalid_request",
    MethodNotFound = -32601 => "method_not_found",
    InvalidParams = -32602 => "invalid_params",
    InternalError = -32603 => "internal_error",
    NotInitialized = -32001 => "not_initialized",
    AlreadyInitialized = -32002 => "already_initialized",
    ProtocolIncompatible = -32003 => "protocol_incompatible",
    Denied = -32010 => "denied",
    NotFoundOrDenied = -32011 => "not_found_or_denied",
    Unsupported = -32012 => "unsupported",
    StaleGeneration = -32020 => "stale_generation",
    InvalidHandle = -32021 => "invalid_handle",
    Busy = -32030 => "busy",
    QuotaExceeded = -32031 => "quota_exceeded",
    OutputLimitExceeded = -32032 => "output_limit_exceeded",
    Timeout = -32040 => "timeout",
    Cancelled = -32041 => "cancelled",
    UnknownOutcome = -32042 => "unknown_outcome",
    OperationInProgress = -32043 => "operation_in_progress",
    ProviderUnavailable = -32050 => "provider_unavailable",
    ExecutionIsolationFailed = -32051 => "execution_isolation_failed",
    CleanupFailed = -32052 => "cleanup_failed",
    CommandStartFailed = -32053 => "command_start_failed",
    Conflict = -32060 => "conflict",
    IntegrityMismatch = -32061 => "integrity_mismatch",
    SessionExpired = -32022 => "session_expired",
    SessionNotFound = -32023 => "session_not_found",
    NotReady = -32004 => "not_ready",
    ResponseTooLarge = -32033 => "response_too_large",
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchStage {
    PreDispatch,
    Dispatching,
    Dispatched,
    Completed,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptStage {
    Accepted,
    Dispatched,
    ExecConfirmed,
    Completed,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptOutcome {
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryHint {
    Never,
    SameRequest,
    AfterRefresh,
    AfterCapacity,
    ReconcileFirst,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Effect {
    NotDispatched,
    UnknownEffect,
}

#[derive(Clone, Deserialize)]
pub struct Receipt {
    pub operation_id: OperationId,
    pub device_id: String,
    pub generation: u64,
    pub session_id: String,
    pub method: String,
    pub request_digest: String,
    pub stage: ReceiptStage,
    pub outcome: Option<ReceiptOutcome>,
    pub observed_at: String,
}

impl fmt::Debug for Receipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receipt")
            .field("stage", &self.stage)
            .field("outcome", &self.outcome)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, thiserror::Error)]
#[error("remote EIP error: {kind:?} ({dispatch_stage:?})")]
pub struct RemoteError {
    pub kind: ErrorKind,
    pub dispatch_stage: DispatchStage,
    pub retry_hint: RetryHint,
    pub operation: Option<OperationId>,
    pub receipt: Option<Receipt>,
    pub device_id: Option<String>,
    pub session_id: Option<String>,
    pub generation: Option<u64>,
    pub process: Option<Value>,
    pub output: Option<Value>,
    pub accepted_stdin_bytes: Option<u64>,
    pub emitted_items: Option<u64>,
}

impl RemoteError {
    #[must_use]
    pub fn effect(&self) -> Effect {
        match (self.dispatch_stage, &self.receipt) {
            (DispatchStage::PreDispatch, None) => Effect::NotDispatched,
            _ => Effect::UnknownEffect,
        }
    }
}

impl fmt::Debug for RemoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteError")
            .field("kind", &self.kind)
            .field("dispatch_stage", &self.dispatch_stage)
            .field("retry_hint", &self.retry_hint)
            .field("receipt", &self.receipt)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
struct ErrorWire {
    code: i32,
    data: ErrorData,
}

#[derive(Deserialize)]
struct ErrorData {
    error_type: String,
    dispatch_stage: DispatchStage,
    retry_hint: RetryHint,
    operation_id: Option<OperationId>,
    receipt: Option<Receipt>,
    device_id: Option<String>,
    session_id: Option<String>,
    generation: Option<u64>,
    process: Option<Value>,
    output: Option<Value>,
    accepted_stdin_bytes: Option<u64>,
    emitted_items: Option<u64>,
}
