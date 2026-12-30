//! Bounded, non-generating connection operations. Never infer model access from a key probe.
use std::time::Duration;

use owlagent_core::PrivateNetworkAccess;
use reqwest::{Response, Url};
use serde_json::Value;

use crate::{
    Transport,
    adapters::{
        EndpointPolicy, check_literal,
        endpoint::{exact_url, scoped_client},
    },
};

pub(crate) const DEADLINE: Duration = Duration::from_secs(10);
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DiscoveredModel {
    pub id: String,
    pub display_name: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApiProvider {
    OpenAi,
    OpenAiCompatible,
    Anthropic,
    Google,
    OpenRouter,
}

/// Custom base URLs include any version or gateway prefix, e.g. `https://example.org/v1`.
#[derive(Default, Clone)]
pub struct ProbeOptions {
    pub base_url: Option<String>,
    pub allow_loopback_cleartext: bool,
    pub private_network_access: PrivateNetworkAccess,
}
pub type DiscoveryOptions = ProbeOptions;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ConnectionError {
    #[error("invalid provider connection")]
    Invalid,
    #[error("provider connection failed")]
    Transport,
    #[error("provider deadline exceeded")]
    Timeout,
    #[error("provider response too large")]
    TooLarge,
    #[error("provider rejected the request")]
    Rejected,
    #[error("invalid provider response")]
    Malformed,
}

pub(crate) async fn read_json(response: Response) -> Result<Value, ConnectionError> {
    read_json_bounded(response, MAX_BYTES).await
}

pub(crate) async fn read_json_bounded(
    mut response: Response,
    max_bytes: usize,
) -> Result<Value, ConnectionError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ConnectionError::Transport)?
    {
        if chunk.len() > max_bytes - bytes.len() {
            return Err(ConnectionError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    object(&bytes)
}

pub(crate) fn checked_url(raw: &str, policy: &EndpointPolicy) -> Result<Url, ConnectionError> {
    let url = exact_url(raw, Transport::Http, policy.allow_loopback_cleartext)
        .map_err(|_| ConnectionError::Invalid)?;
    check_literal(&url, policy.private_network_access).map_err(|_| ConnectionError::Invalid)?;
    Ok(url)
}

/// # Errors
/// Rejects invalid destinations, authentication failures and unbounded or malformed responses.
pub async fn probe_connection(
    provider: ApiProvider,
    key: &str,
    options: &ProbeOptions,
) -> Result<(), ConnectionError> {
    request(provider, key, options, true).await.map(drop)
}

/// # Errors
/// Fails if the first catalog page cannot be retrieved and decoded within the connection limits.
pub async fn discover_models(
    provider: ApiProvider,
    key: &str,
    options: &DiscoveryOptions,
) -> Result<Vec<DiscoveredModel>, ConnectionError> {
    request(provider, key, options, false).await
}

async fn request(
    provider: ApiProvider,
    key: &str,
    options: &ProbeOptions,
    probe: bool,
) -> Result<Vec<DiscoveredModel>, ConnectionError> {
    tokio::time::timeout(DEADLINE, async {
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(ConnectionError::Invalid);
        }
        let policy = EndpointPolicy {
            allow_loopback_cleartext: options.allow_loopback_cleartext,
            private_network_access: options.private_network_access,
            ..EndpointPolicy::default()
        };
        let base = match (&options.base_url, provider) {
            (Some(base), _) => base.trim_end_matches('/'),
            (None, ApiProvider::OpenAi) => "https://api.openai.com/v1",
            (None, ApiProvider::OpenAiCompatible) => return Err(ConnectionError::Invalid),
            (None, ApiProvider::Anthropic) => "https://api.anthropic.com/v1",
            (None, ApiProvider::Google) => "https://generativelanguage.googleapis.com/v1beta",
            (None, ApiProvider::OpenRouter) => "https://openrouter.ai/api/v1",
        };
        let key_probe = probe && provider == ApiProvider::OpenRouter;
        let path = if key_probe { "key" } else { "models" };
        let url = checked_url(&format!("{base}/{path}"), &policy)?;
        let request = scoped_client(&policy, Transport::Http)
            .map_err(|_| ConnectionError::Invalid)?
            .get(url);
        let response = match provider {
            ApiProvider::Google => request.header("x-goog-api-key", key),
            ApiProvider::Anthropic => request
                .bearer_auth(key)
                .header("x-api-key", key)
                .header("anthropic-version", "2023-06-01"),
            _ => request.bearer_auth(key),
        }
        .send()
        .await
        .map_err(|_| ConnectionError::Transport)?;
        if !response.status().is_success() {
            return Err(ConnectionError::Rejected);
        }
        let body = read_json(response).await?;
        if key_probe {
            return body["data"]
                .is_object()
                .then(Vec::new)
                .ok_or(ConnectionError::Malformed);
        }
        let (list, id, name) = match provider {
            ApiProvider::Google => ("models", "name", "displayName"),
            ApiProvider::OpenRouter => ("data", "id", "name"),
            _ => ("data", "id", "display_name"),
        };
        body[list]
            .as_array()
            .ok_or(ConnectionError::Malformed)?
            .iter()
            .map(|entry| {
                let id = entry[id]
                    .as_str()
                    .filter(|id| !id.trim().is_empty())
                    .ok_or(ConnectionError::Malformed)?;
                Ok(DiscoveredModel {
                    id: id.to_owned(),
                    display_name: entry[name].as_str().map(str::to_owned),
                })
            })
            .collect()
    })
    .await
    .map_err(|_| ConnectionError::Timeout)?
}

/// A duplicate protocol field cannot be used to select an account, retry a grant or retire a fence.
pub(crate) fn object(bytes: &[u8]) -> Result<Value, ConnectionError> {
    use serde::de::{self, Deserializer};
    struct Object;
    impl<'de> de::Visitor<'de> for Object {
        type Value = Value;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object with unique fields")
        }
        fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
            let mut doc = serde_json::Map::new();
            while let Some((key, value)) = map.next_entry::<String, Value>()? {
                if doc.insert(key, value).is_some() {
                    return Err(de::Error::custom("duplicate field"));
                }
            }
            Ok(Value::Object(doc))
        }
    }
    let mut input = serde_json::Deserializer::from_slice(bytes);
    let value = input
        .deserialize_map(Object)
        .map_err(|_| ConnectionError::Malformed)?;
    input.end().map_err(|_| ConnectionError::Malformed)?;
    Ok(value)
}
