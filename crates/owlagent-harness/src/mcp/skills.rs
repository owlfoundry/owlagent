use std::{collections::BTreeSet, sync::Arc, time::Instant};

use base64::{Engine, engine::general_purpose::STANDARD};
use owlagent_core::BoxFuture;
use owlagent_core::SafeFailure;
use owlagent_model::CancellationToken;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    run::{
        RunIdentity, SkillContent, SkillLimits, SkillMetadata, SkillRef, SkillRevision, SkillSource,
    },
    schema::fingerprint,
};

use super::{McpUse, Server, complete_cache, denied, unavailable};

pub(super) struct McpSkills {
    server: Arc<Server>,
    source: String,
}

impl McpSkills {
    pub fn new(server: Arc<Server>) -> Self {
        let id = &server.identity;
        let source = format!(
            "mcp/{}",
            fingerprint(&json!([id.source, id.account, id.binding]))
        );
        Self { server, source }
    }

    fn metadata(&self, entry: &Value) -> Option<SkillMetadata> {
        let id = entry["uri"]
            .as_str()
            .filter(|uri| super::bounded_id(uri) && url::Url::parse(uri).is_ok())?;
        let frontmatter = entry["frontmatter"].as_object()?;
        let name = frontmatter
            .get("name")?
            .as_str()
            .filter(|name| !name.is_empty() && name.len() <= 64)?;
        let description = frontmatter
            .get("description")?
            .as_str()
            .filter(|desc| !desc.is_empty() && desc.len() <= 1024)?;
        let manifest = entry["resources"].as_array()?;
        let mut seen = BTreeSet::new();
        if manifest.len() > self.server.client.limits.max_entries
            || !manifest.iter().all(|file| {
                file["uri"].as_str().is_some_and(|uri| {
                    super::bounded_id(uri) && seen.insert(uri) && url::Url::parse(uri).is_ok()
                }) && digest(file).is_some()
                    && file["size"].as_u64().is_some()
            })
            || !seen.contains(id)
        {
            return None;
        }
        let mut normalized = manifest.clone();
        normalized.sort_by(|a, b| a["uri"].as_str().cmp(&b["uri"].as_str()));
        let revision = fingerprint(&json!([id, frontmatter, normalized]));
        Some(SkillMetadata {
            location: None,
            reference: SkillRef {
                source: self.source.clone(),
                id: id.into(),
                revision: SkillRevision::Revision(revision),
            },
            name: name.into(),
            description: description.into(),
        })
    }

    async fn read_exact(
        &self,
        reference: &SkillRef,
        limits: SkillLimits,
        deadline: Instant,
    ) -> Result<SkillContent, SafeFailure> {
        let server = &self.server;
        let allowed = || server.allows(McpUse::SkillRead(&reference.id));
        if reference.source != self.source || !allowed() {
            return Err(denied());
        }
        let cancel = CancellationToken::new();
        let params = json!({"uri":reference.id});
        let result = server
            .rpc("skills/get", params.clone(), false, deadline, &cancel)
            .await
            .map_err(|_| unavailable())?;
        let entry = &result["skill"];
        if !complete_cache(&result)
            || !self
                .metadata(entry)
                .is_some_and(|metadata| metadata.reference == *reference)
        {
            return Err(unavailable());
        }
        let file = entry["resources"]
            .as_array()
            .expect("checked manifest")
            .iter()
            .find(|file| file["uri"] == reference.id)
            .ok_or_else(unavailable)?;
        let size = file["size"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|size| *size <= server.client.limits.max_frame_bytes)
            .ok_or_else(unavailable)?;
        if !allowed() {
            return Err(denied());
        }
        let content = server
            .rpc("resources/read", params, false, deadline, &cancel)
            .await
            .map_err(|_| unavailable())?;
        let contents = content["contents"]
            .as_array()
            .filter(|entries| entries.len() == 1)
            .ok_or_else(unavailable)?;
        let item = &contents[0];
        if !complete_cache(&content) || item["uri"] != reference.id {
            return Err(unavailable());
        }
        let bytes = match (item["text"].as_str(), item["blob"].as_str()) {
            (Some(text), None) => text.as_bytes().to_vec(),
            (None, Some(blob)) => STANDARD.decode(blob).map_err(|_| unavailable())?,
            _ => return Err(unavailable()),
        };
        if bytes.len() != size || Some(hex::encode(Sha256::digest(&bytes)).as_str()) != digest(file)
        {
            return Err(unavailable());
        }
        let raw = std::str::from_utf8(&bytes).map_err(|_| unavailable())?;
        let (frontmatter, text) = server.host.parse_skill(raw).ok_or_else(unavailable)?;
        if frontmatter != entry["frontmatter"]
            || text.chars().count() > limits.read_characters
            || !allowed()
        {
            return Err(unavailable());
        }
        Ok(SkillContent {
            reference: reference.clone(),
            text,
        })
    }
}

impl SkillSource for McpSkills {
    fn source(&self) -> &str {
        &self.source
    }

    fn catalog<'a>(
        &'a self,
        run: &'a RunIdentity,
        limits: SkillLimits,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>> {
        Box::pin(async move {
            let server = &self.server;
            if run != &server.run || !server.allows(McpUse::SkillCatalog) {
                return Err(denied());
            }
            let mut catalog = Vec::new();
            let mut cursor = None;
            let mut seen = BTreeSet::new();
            let mut ids = BTreeSet::new();
            let mut chars = 0;
            let cancel = CancellationToken::new();
            for _ in 0..server.client.limits.max_pages {
                if !server.allows(McpUse::SkillCatalog) {
                    return Err(denied());
                }
                let result = server
                    .rpc(
                        "skills/list",
                        cursor
                            .take()
                            .map_or_else(|| json!({}), |cursor| json!({"cursor":cursor})),
                        false,
                        deadline,
                        &cancel,
                    )
                    .await
                    .map_err(|_| unavailable())?;
                if !complete_cache(&result) {
                    return Err(unavailable());
                }
                let entries = result["skills"]
                    .as_array()
                    .filter(|entries| entries.len() <= server.client.limits.max_entries)
                    .ok_or_else(unavailable)?;
                for skill in entries.iter().filter_map(|entry| self.metadata(entry)) {
                    chars += skill.name.chars().count() + skill.description.chars().count();
                    if chars > limits.catalog_characters
                        || catalog.len() == limits.entries.min(server.client.limits.max_entries)
                    {
                        return Ok(catalog);
                    }
                    if !ids.insert(skill.reference.id.clone()) {
                        return Err(unavailable());
                    }
                    catalog.push(skill);
                }
                let Some(next) = result.get("nextCursor") else {
                    return Ok(catalog);
                };
                cursor = Some(
                    next.as_str()
                        .filter(|s| super::bounded_id(s) && seen.insert((*s).to_owned()))
                        .ok_or_else(unavailable)?
                        .to_owned(),
                );
            }
            Err(unavailable())
        })
    }

    fn read<'a>(
        &'a self,
        run: &'a RunIdentity,
        reference: &'a SkillRef,
        limits: SkillLimits,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>> {
        Box::pin(async move {
            if run != &self.server.run {
                return Err(denied());
            }
            self.read_exact(reference, limits, deadline).await
        })
    }
}

fn digest(file: &Value) -> Option<&str> {
    file["digest"]
        .as_str()?
        .strip_prefix("sha256:")
        .filter(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        })
}
