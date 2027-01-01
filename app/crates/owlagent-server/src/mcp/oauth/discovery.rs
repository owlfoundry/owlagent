//! Explicit OAuth discovery, independent of the authenticated MCP session.
use super::{decode_document, https_url};
use anyhow::{Context, Result, ensure};
use reqwest::{
    Client, StatusCode,
    header::{HeaderMap, WWW_AUTHENTICATE},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use url::Url;

#[derive(Deserialize)]
struct ResourceMetadata {
    resource: String,
    authorization_servers: Vec<String>,
    #[serde(default)]
    scopes_supported: Vec<String>,
}

#[derive(Deserialize)]
pub(super) struct AuthorizationMetadata {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub registration_endpoint: String,
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    pub authorization_response_iss_parameter_supported: bool,
    token_endpoint_auth_methods_supported: Option<Vec<String>>,
    #[serde(default)]
    scopes_supported: Vec<String>,
    grant_types_supported: Option<Vec<String>>,
}

impl AuthorizationMetadata {
    pub fn registration_method(&self) -> Result<&'static str> {
        let Some(methods) = &self.token_endpoint_auth_methods_supported else {
            return Ok("client_secret_basic");
        };
        if methods.iter().any(|method| method == "none") {
            Ok("none")
        } else {
            ensure!(
                methods.iter().any(|method| method == "client_secret_basic"),
                "Unsupported MCP OAuth token authentication"
            );
            Ok("client_secret_basic")
        }
    }
}

pub(super) struct Discovered {
    pub auth: AuthorizationMetadata,
    resource: Option<ResourceMetadata>,
    challenge_scope: Option<String>,
}

impl Discovered {
    pub fn grant_types(&self) -> Vec<&'static str> {
        let mut types = vec!["authorization_code"];
        if self
            .auth
            .grant_types_supported
            .as_ref()
            .is_none_or(|grants| grants.iter().any(|x| x == "refresh_token"))
        {
            types.push("refresh_token");
        }
        types
    }

    pub fn scope(&self, explicit: Option<String>) -> String {
        if let Some(scope) = explicit {
            return scope;
        }
        let advertised = self
            .resource
            .as_ref()
            .map(|resource| resource.scopes_supported.as_slice())
            .filter(|scopes| !scopes.is_empty())
            .unwrap_or(&self.auth.scopes_supported);
        let mut scope: Vec<_> = self.challenge_scope.as_ref().map_or_else(
            || advertised.iter().map(String::as_str).collect(),
            |value| value.split_whitespace().collect(),
        );
        if self.grant_types().contains(&"refresh_token") {
            if !scope.contains(&"offline_access")
                && (advertised.iter().any(|x| x == "offline_access")
                    || self
                        .auth
                        .scopes_supported
                        .iter()
                        .any(|x| x == "offline_access"))
            {
                scope.push("offline_access");
            }
        } else {
            scope.retain(|item| *item != "offline_access");
        }
        scope.join(" ")
    }
}

pub(super) fn bearer_parameter<'a>(header: &'a str, name: &str) -> Option<&'a str> {
    let (scheme, mut params) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    while !params.is_empty() {
        let (key, rest) = params.trim_start_matches([' ', ',']).split_once('=')?;
        let rest = rest.trim_start();
        let (value, next) = if let Some(quoted) = rest.strip_prefix('"') {
            quoted.split_once('"')?
        } else {
            rest.split_once(',').unwrap_or((rest, ""))
        };
        if key.trim().eq_ignore_ascii_case(name) {
            return Some(value.trim());
        }
        params = next;
    }
    None
}

pub(super) fn metadata_url(base: &Url, kind: &str) -> Url {
    let mut url = base.clone();
    let suffix = if base.path() == "/" { "" } else { base.path() };
    url.set_path(&format!("/.well-known/{kind}{suffix}"));
    url.set_query(None);
    url
}

fn authorization_urls(issuer: &Url) -> Vec<Url> {
    let mut urls = vec![
        metadata_url(issuer, "oauth-authorization-server"),
        metadata_url(issuer, "openid-configuration"),
    ];
    if issuer.path() != "/" {
        let mut url = issuer.clone();
        url.set_path(&format!(
            "{}/.well-known/openid-configuration",
            issuer.path().trim_end_matches('/')
        ));
        urls.push(url);
    }
    urls
}

async fn metadata<T: DeserializeOwned>(
    client: &Client,
    urls: Vec<Url>,
    valid: impl Fn(&T) -> bool,
) -> Result<Option<T>> {
    let mut blocked = false;
    let mut visited = Vec::new();
    for url in urls {
        if visited.contains(&url) {
            continue;
        }
        visited.push(url.clone());
        match client.get(url).send().await {
            Ok(response) if response.status().is_success() => {
                if let Ok(value) = decode_document(response).await
                    && valid(&value)
                {
                    return Ok(Some(value));
                }
                blocked = true;
            }
            Ok(response)
                if matches!(response.status(), StatusCode::NOT_FOUND | StatusCode::GONE) => {}
            // Try later candidates, but an unavailable or invalid document cannot
            // establish that the protected-resource metadata is absent.
            _ => blocked = true,
        }
    }
    ensure!(!blocked, "MCP OAuth metadata discovery failed");
    Ok(None)
}

pub(super) async fn discover(
    client: &Client,
    resource: &Url,
    headers: HeaderMap,
) -> Result<Discovered> {
    let probe = client.post(resource.clone()).headers(headers)
        .header("accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{
            "protocolVersion":"2025-11-25", "capabilities":{}, "clientInfo":{"name":"OwlAgent", "version":env!("CARGO_PKG_VERSION")}
        }})).send().await?;
    let challenged = probe.status() == StatusCode::UNAUTHORIZED;
    ensure!(
        challenged || probe.status().is_success(),
        "MCP initialize failed"
    );
    let challenge = probe
        .headers()
        .get_all(WWW_AUTHENTICATE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find(|v| {
            v.split_once(' ')
                .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        });
    let challenge_scope = challenge
        .and_then(|v| bearer_parameter(v, "scope"))
        .map(str::to_owned);
    let mut urls = Vec::new();
    if let Some(hint) = challenge.and_then(|v| bearer_parameter(v, "resource_metadata")) {
        urls.push(https_url(hint)?);
    }
    drop(probe);
    let origin = resource.origin().ascii_serialization();
    let origin_url = Url::parse(&origin)?;
    urls.push(metadata_url(resource, "oauth-protected-resource"));
    urls.push(metadata_url(&origin_url, "oauth-protected-resource"));
    let protected = metadata(client, urls, |value: &ResourceMetadata| {
        https_url(&value.resource).is_ok_and(|url| &url == resource)
            && value
                .authorization_servers
                .first()
                .is_some_and(|issuer| https_url(issuer).is_ok_and(|url| url.query().is_none()))
    })
    .await?;
    ensure!(
        protected.is_some() || challenged,
        "MCP OAuth requires protected resource metadata"
    );
    let advertised = protected
        .as_ref()
        .and_then(|value| value.authorization_servers.first());
    let issuer = advertised.map_or_else(|| Ok(origin_url), |value| https_url(value))?;
    let auth = metadata(
        client,
        authorization_urls(&issuer),
        |value: &AuthorizationMetadata| {
            let matches = advertised.map_or_else(
                || {
                    value.issuer == origin
                        || value.issuer.strip_suffix('/') == Some(origin.as_str())
                },
                |expected| &value.issuer == expected,
            );
            matches
                && value
                    .code_challenge_methods_supported
                    .iter()
                    .any(|s| s == "S256")
        },
    )
    .await?
    .context("MCP OAuth authorization server metadata missing")?;
    Ok(Discovered {
        auth,
        resource: protected,
        challenge_scope,
    })
}

#[cfg(test)]
mod regression {
    use super::*;
    use axum::{Json, Router, routing::get};

    #[tokio::test]
    async fn unavailable_metadata_candidates_do_not_mask_a_valid_document_or_prove_absence() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let router = Router::new()
            .route("/busy", get(async || StatusCode::TOO_MANY_REQUESTS))
            .route("/error", get(async || StatusCode::INTERNAL_SERVER_ERROR))
            .route("/unrelated", get(async || Json(json!({"name":"wrong"}))))
            .route("/match", get(async || Json(json!({"name":"expected"}))));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client = Client::builder().no_proxy().build().unwrap();
        let urls = |paths: &[&str]| paths.iter().map(|path| root.join(path).unwrap()).collect();
        let valid = |body: &serde_json::Value| body["name"] == "expected";
        let found = metadata(
            &client,
            urls(&["busy", "error", "unrelated", "match"]),
            valid,
        )
        .await
        .unwrap();
        assert_eq!(found.unwrap()["name"], "expected");
        for path in ["busy", "error", "unrelated"] {
            assert!(
                metadata(&client, urls(&[path, "missing"]), valid)
                    .await
                    .is_err()
            );
        }
        assert!(
            metadata(&client, urls(&["missing"]), valid)
                .await
                .unwrap()
                .is_none()
        );
        server.abort();
    }
}

#[cfg(test)]
#[test]
fn token_auth_defaults_to_basic_and_prefers_advertised_public_clients() {
    let mut body = json!({"issuer":"https://fixture.invalid","authorization_endpoint":"https://fixture.invalid/authorize",
        "token_endpoint":"https://fixture.invalid/token","registration_endpoint":"https://fixture.invalid/register",
        "code_challenge_methods_supported":["S256"]});
    let registration = |body: &serde_json::Value| {
        serde_json::from_value::<AuthorizationMetadata>(body.clone())
            .unwrap()
            .registration_method()
    };
    assert_eq!(registration(&body).unwrap(), "client_secret_basic");
    body["token_endpoint_auth_methods_supported"] = json!(["client_secret_basic", "none"]);
    assert_eq!(registration(&body).unwrap(), "none");
    body["token_endpoint_auth_methods_supported"] = json!(["client_secret_post"]);
    assert!(registration(&body).is_err());
}
