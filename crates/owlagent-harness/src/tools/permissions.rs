use std::collections::BTreeMap;

use serde_json::Value;

/// `Inherit` selects the registration's mode, never a less specific rule.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub enum PermissionMode {
    #[default]
    Inherit,
    Allow,
    Deny,
    Ask,
    Review,
}

#[derive(Clone, Debug, Default)]
pub struct ToolPermissions {
    pub rules: BTreeMap<String, PermissionMode>,
    pub default: PermissionMode,
}

impl ToolPermissions {
    #[must_use]
    pub fn resolve(&self, identity: &str, source: PermissionMode) -> PermissionMode {
        match select(&self.rules, identity)
            .copied()
            .unwrap_or(self.default)
        {
            PermissionMode::Inherit if source == PermissionMode::Inherit => PermissionMode::Allow,
            PermissionMode::Inherit => source,
            explicit => explicit,
        }
    }
}

pub(super) fn select<'a, T>(rules: &'a BTreeMap<String, T>, identity: &str) -> Option<&'a T> {
    rules
        .get(identity)
        .or_else(|| {
            rules
                .iter()
                .filter_map(|(pattern, value)| {
                    let prefix = pattern.strip_suffix('*')?;
                    (prefix.ends_with(['.', '/'])
                        && identity.len() > prefix.len()
                        && identity.starts_with(prefix))
                    .then_some((prefix.len(), value))
                })
                .max_by_key(|(length, _)| *length)
                .map(|(_, value)| value)
        })
        .or_else(|| rules.get("*"))
}

/// The requested and validated operands share the same frozen target, grant and policy scope.
/// Compare the full values, including reference selections, before reusing the decision.
pub(crate) fn covered(requested: &Value, effective: &Value) -> bool {
    requested == effective
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inheritance_skips_broader_rules_and_prefix_requires_descendant() {
        use PermissionMode::{Allow, Ask, Deny, Inherit};
        let policy = ToolPermissions {
            rules: [
                ("*", Deny),
                ("tool/*", Ask),
                ("tool/s/*", Allow),
                ("tool/s/x", Inherit),
            ]
            .into_iter()
            .map(|(key, mode)| (key.to_owned(), mode))
            .collect(),
            default: Deny,
        };
        assert_eq!(policy.resolve("tool/s/x", Ask), Ask);
        assert_eq!(policy.resolve("tool/s/x/child", Deny), Allow);
        assert_eq!(policy.resolve("tool/s/", Deny), Ask);
        assert_eq!(policy.resolve("Tool/s/x", Allow), Deny);
    }
}
