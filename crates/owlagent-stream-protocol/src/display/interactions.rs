use std::collections::HashSet;

use owlagent_core::{RunId, ThreadId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{DisplayError, DisplayFold, ItemId, ItemKind};
use crate::wire::Timestamp;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionPrompt {
    Form { schema: Value },
    Url { url: String, display_host: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingInteraction {
    pub request: String,
    pub thread: ThreadId,
    pub run: RunId,
    pub tool_call_id: String,
    pub server: String,
    pub expires_at: Timestamp,
    pub message: String,
    pub prompt: InteractionPrompt,
}

/// A Host-owned full replacement, independent of a display cut or a stream terminal.
/// The MCP owner, not this projection, authorizes and validates typed feedback.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct PendingInteractions(Vec<PendingInteraction>);

impl PendingInteractions {
    #[must_use]
    pub fn entries(&self) -> &[PendingInteraction] {
        &self.0
    }
}

impl DisplayFold {
    #[must_use]
    pub const fn pending_interactions(&self) -> &PendingInteractions {
        &self.pending
    }

    /// Replace the sidecar, including after terminal delivery. The Host supplies its current
    /// HTTPS destination check (including exact display-host match and server-specific policy).
    /// Form schemas are display-only; MCP remains the owner of compilation and answer validation.
    ///
    /// # Errors
    /// Rejects invalid scope, expiration, bounds, duplicate or unknown call, or a denied URL.
    pub fn replace_pending_interactions(
        &mut self,
        entries: Vec<PendingInteraction>,
        now: Timestamp,
        checked_https: impl Fn(&str, &str, &str) -> bool,
    ) -> Result<(), DisplayError> {
        if entries.len() > 16 {
            return Err(DisplayError::Interaction("too many pending interactions"));
        }
        let mut seen = HashSet::new();
        for entry in &entries {
            let short = |s: &str, max| !s.is_empty() && s.len() <= max;
            if entry.thread != self.identity.thread
                || entry.run != self.identity.run
                || !short(&entry.request, 512)
                || !short(&entry.server, 512)
                || !short(&entry.message, 4096)
                || entry.expires_at.get() <= now.get()
                || !seen.insert((&entry.server, &entry.tool_call_id, &entry.request))
                || self
                    .items
                    .get(&ItemId::new(ItemKind::ToolCall, &entry.tool_call_id))
                    .is_none()
            {
                return Err(DisplayError::Interaction(
                    "invalid interaction scope, call, or lifetime",
                ));
            }
            match &entry.prompt {
                InteractionPrompt::Form { schema }
                    if schema["type"] == "object"
                        && super::compact_json(schema, 8192).is_some() => {}
                InteractionPrompt::Url { url, display_host }
                    if url.starts_with("https://")
                        && short(url, 4096)
                        && short(display_host, 253)
                        && checked_https(&entry.server, url, display_host) => {}
                _ => {
                    return Err(DisplayError::Interaction(
                        "invalid form or unverified HTTPS destination",
                    ));
                }
            }
        }
        self.pending = PendingInteractions(entries);
        Ok(())
    }
}
