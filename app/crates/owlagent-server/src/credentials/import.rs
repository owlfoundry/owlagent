//! Explicit, read-only imports from CLI files owned by the Daemon user.
use super::{CredentialRegistry, invalid};
use crate::http::{ApiResult, Shared, fail, require};
use anyhow::{Context, Result};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use owlagent::model::oauth::{CredentialSet, codex::OpenAiCodexCredentials, grok::GrokCredentials};
use owlagent_protocol::{Account, AccountOrigin, SubscriptionKind};
use serde::Deserialize;
use serde_json::Value;
use std::{
    env, fs,
    io::ErrorKind,
    path::{Path as FsPath, PathBuf},
};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};

const SOURCE: &str = "imported_cli";

pub(super) async fn account(
    State(app): State<Shared>,
    Path(provider): Path<String>,
) -> ApiResult<Json<Account>> {
    let provider = match provider.as_str() {
        "codex" => SubscriptionKind::Codex,
        "grok" => SubscriptionKind::Grok,
        _ => return Err(fail(StatusCode::NOT_FOUND).into()),
    };
    let state = app.clone();
    let account = tokio::task::spawn_blocking(move || {
        let path = import_path(provider)?;
        install(&state.credentials, provider, &path)
    })
    .await
    .context("CLI account import")??;
    app.hub.invalidate("account", &account.account_id);
    Ok(Json(account))
}

fn import_path(provider: SubscriptionKind) -> Result<PathBuf> {
    let default = |var, folder| {
        env::var_os(var)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| env::home_dir().map(|p| p.join(folder)))
            .map(|p| p.join("auth.json"))
    };
    match provider {
        SubscriptionKind::Codex => default("CODEX_HOME", ".codex"),
        SubscriptionKind::Grok => env::var_os("GROK_AUTH_PATH")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| default("GROK_HOME", ".grok")),
        _ => None,
    }
    .ok_or_else(|| fail(StatusCode::NOT_FOUND))
}

fn install(
    registry: &CredentialRegistry,
    provider: SubscriptionKind,
    path: &FsPath,
) -> Result<Account> {
    let bytes = fs::read(path).map_err(|e| match e.kind() {
        ErrorKind::NotFound => fail(StatusCode::NOT_FOUND),
        _ => invalid(),
    })?;
    let (set, id_token) = match provider {
        SubscriptionKind::Codex => {
            let (set, token) = codex(&bytes)?;
            (set, Some(token))
        }
        SubscriptionKind::Grok => (grok(&bytes)?, None),
        _ => return Err(fail(StatusCode::NOT_FOUND)),
    };
    let meta = registry.install(provider, &set, id_token, None, AccountOrigin::ImportedCli)?;
    Ok(registry.account_view(&meta))
}

#[derive(Deserialize)]
struct CodexFile {
    auth_mode: Option<String>,
    tokens: CodexTokens,
}

#[derive(Deserialize)]
struct CodexTokens {
    id_token: String,
    access_token: String,
    refresh_token: String,
    account_id: Option<String>,
}

fn codex(bytes: &[u8]) -> Result<(CredentialSet, String)> {
    let file: CodexFile = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    require(
        file.auth_mode.as_deref().is_none_or(|v| v == "chatgpt"),
        StatusCode::UNPROCESSABLE_ENTITY,
    )?;
    let CodexTokens {
        id_token,
        access_token,
        refresh_token,
        account_id,
    } = file.tokens;
    require(!id_token.is_empty(), StatusCode::UNPROCESSABLE_ENTITY)?;
    let account_id = account_id
        .or_else(|| codex_subject(&id_token))
        .ok_or_else(invalid)?;
    let credentials = OpenAiCodexCredentials {
        account_id,
        access_token,
        refresh_token,
    };
    Ok((
        credentials
            .into_set(SOURCE.into(), 1)
            .map_err(|_| invalid())?,
        id_token,
    ))
}

fn codex_subject(id_token: &str) -> Option<String> {
    // This claim recovers the storage identity from an explicitly trusted local file.
    // It is not used to authenticate the caller or grant permissions.
    let payload = id_token.split('.').nth(1)?;
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
    claims["https://api.openai.com/auth"]["chatgpt_account_id"]
        .as_str()
        .or_else(|| claims["chatgpt_account_id"].as_str())
        .map(str::to_owned)
}

#[derive(Deserialize)]
struct GrokEntry {
    auth_mode: String,
    key: String,
    user_id: String,
    oidc_issuer: String,
    oidc_client_id: String,
    refresh_token: Option<String>,
    create_time: String,
    expires_at: Option<String>,
}

fn grok(bytes: &[u8]) -> Result<CredentialSet> {
    let values: serde_json::Map<String, Value> =
        serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let mut candidates = values.into_iter().filter_map(|(scope, entry)| {
        let entry: GrokEntry = serde_json::from_value(entry).ok()?;
        let issuer = entry.oidc_issuer.trim_end_matches('/');
        if !matches!(entry.auth_mode.as_str(), "oidc" | "external")
            || scope != format!("{issuer}::{}", entry.oidc_client_id)
        {
            return None;
        }
        let create_time = OffsetDateTime::parse(&entry.create_time, &Rfc3339).ok()?;
        let expires_at = match entry.expires_at {
            Some(value) => OffsetDateTime::parse(&value, &Rfc3339).ok()?,
            None => create_time.checked_add(Duration::days(30))?,
        };
        GrokCredentials {
            account_id: entry.user_id,
            issuer: issuer.into(),
            client_id: entry.oidc_client_id,
            create_time: create_time.into(),
            expires_at: expires_at.into(),
            access_token: entry.key,
            refresh_token: entry.refresh_token,
        }
        .into_set(SOURCE.into(), 1)
        .ok()
    });
    let credential = candidates.next().ok_or_else(invalid)?;
    require(
        candidates.next().is_none(),
        StatusCode::UNPROCESSABLE_ENTITY,
    )?;
    Ok(credential)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn codex_import_copies_a_local_grant_and_upserts_without_changing_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        let claim = URL_SAFE_NO_PAD
            .encode(br#"{"https://api.openai.com/auth":{"chatgpt_account_id":"fixture"}}"#);
        let bytes = serde_json::to_vec(&json!({
            "tokens": {"id_token": format!("fixture.{claim}.fixture"), "access_token": "fixture-access", "refresh_token": "fixture-refresh"}
        })).unwrap();
        fs::write(&path, &bytes).unwrap();
        let registry = CredentialRegistry::open(dir.path()).unwrap();
        let imported = install(&registry, SubscriptionKind::Codex, &path).unwrap();
        assert_eq!(imported.subject, "fixture");
        assert!(matches!(imported.source, AccountOrigin::ImportedCli));
        assert_eq!(imported.login_revision, 1);
        let again = install(&registry, SubscriptionKind::Codex, &path).unwrap();
        assert_eq!(again.account_id, imported.account_id);
        assert_eq!(again.login_revision, 2);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let credentials = fs::read_to_string(
            dir.path()
                .join(format!("auth/oauth/{}.json", imported.account_id)),
        )
        .unwrap();
        assert!(credentials.contains("fixture-refresh"));
        assert!(
            !serde_json::to_string(&again)
                .unwrap()
                .contains("fixture-refresh")
        );
    }

    #[test]
    fn grok_import_requires_one_compatible_scope() {
        let mut file = json!({
            "https://auth.x.ai::fixture": {
                "auth_mode": "oidc", "key": "fixture-key", "refresh_token": "fixture-refresh",
                "user_id": "fixture-user", "create_time": "2030-01-02T03:04:05Z",
                "oidc_issuer": "https://auth.x.ai", "oidc_client_id": "fixture"
            },
            "other-cli-entry": { "auth_mode": "api_key", "key": "fixture-key" }
        });
        let parse = |doc: &Value| grok(&serde_json::to_vec(doc).unwrap());
        let grant = parse(&file).unwrap();
        assert_eq!(grant.scope().account, "fixture-user");
        assert_eq!(grant.scope().application, "fixture");
        let mut second = file["https://auth.x.ai::fixture"].clone();
        second["oidc_client_id"] = json!("fixture-2");
        file["https://auth.x.ai::fixture-2"] = second;
        assert!(parse(&file).is_err());
        file["https://auth.x.ai::fixture"]["oidc_issuer"] = json!("https://example.org");
        let grant = parse(&file).unwrap();
        assert_eq!(grant.scope().application, "fixture-2");
    }
}
