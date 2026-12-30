use std::collections::{BTreeMap, BTreeSet};

use owlagent_core::{ErrorKind, ProviderOrigin, SafeFailure};
use serde::{Deserialize, Serialize};

use crate::failure;

/// Inert provider definition. No credentials or live client are stored here.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Provider {
    pub scope: String,
    pub dialect: String,
    pub defaults: ModelProfileOverride,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Support {
    #[default]
    Unknown,
    Yes,
    No,
}

impl Support {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip predicate takes a reference"
    )]
    const fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown)
    }

    const fn narrow(self, restriction: Self) -> Self {
        match (self, restriction) {
            (Self::No, _) | (_, Self::No) => Self::No,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::Yes, Self::Yes) => Self::Yes,
        }
    }
}

/// Scope, dialect, exact selected model and origin together identify the bound route.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelRoute {
    pub scope: String,
    pub dialect: String,
    pub model_id: String,
    pub origin: ProviderOrigin,
}

impl ModelRoute {
    pub(crate) fn valid(&self) -> bool {
        !self.scope.is_empty()
            && !self.dialect.is_empty()
            && !self.model_id.is_empty()
            && self.origin.is_compatible_with(&self.origin)
    }
}

macro_rules! capabilities {
    (flags: $($(#[$attribute:meta])* $flag:ident),+; sets: $($set:ident),+; bounds: $($bound:ident),+ $(;)?) => {
        /// Effective serving capabilities. An empty set is evidence of no support;
        /// `None` is absence of capability evidence.
        #[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(default)]
        pub struct ModelCapabilities {
            $($(#[$attribute])* pub $flag: Support,)+
            $(pub $set: Option<BTreeSet<String>>,)+
            $(pub $bound: Option<u64>,)+
        }

        /// Sparse declaration or restriction. No field may change the bound origin.
        #[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(default)]
        pub struct ModelProfileOverride {
            $(pub $flag: Option<Support>,)+
            $(pub $set: Option<BTreeSet<String>>,)+
            $(pub $bound: Option<u64>,)+
        }

        impl ModelCapabilities {
            /// Checks whether this profile claims only support and limits allowed by `other`.
            #[must_use]
            pub fn is_narrower_than(&self, other: &Self) -> bool {
                true $(&& (self.$flag != Support::Yes || other.$flag == Support::Yes))+
                    $(&& self.$set.as_ref().is_none_or(|selected| selected.is_empty() || other.$set.as_ref().is_some_and(|bound| selected.is_subset(bound))))+
                    $(&& other.$bound.is_none_or(|bound| self.$bound.is_some_and(|selected| selected <= bound)))+
            }

            pub(crate) fn declare(&mut self, value: &ModelProfileOverride) {
                $(if let Some(field) = value.$flag { self.$flag = field; })+
                $(if let Some(field) = &value.$set { self.$set = Some(field.clone()); })+
                $(if let Some(field) = value.$bound { self.$bound = Some(field); })+
            }

            fn narrow(&mut self, value: &ModelProfileOverride) {
                $(if let Some(field) = value.$flag { self.$flag = self.$flag.narrow(field); })+
                $(if let (Some(current), Some(limit)) = (&mut self.$set, &value.$set) {
                    current.retain(|item| limit.contains(item));
                })+
                $(if let Some(limit) = value.$bound {
                    self.$bound = Some(self.$bound.map_or(limit, |current| current.min(limit)));
                })+
            }
        }
    };
}

capabilities! {
    flags: media_bytes, media_url, provider_file, cache_breakpoints, function_tools, strict_tools, prompt_cache_key,
        parallel_tools, tool_choice, native_tools, defer_standalone, defer_with_tool_search,
        search_native, search_client, add_by_reference, add_with_definitions,
        native_json_object, native_json_schema, output_tool, forced_output_choice,
        reasoning_control,
        // Omit absent evidence to preserve the original V1 continuation projection bytes.
        #[serde(skip_serializing_if = "Support::is_unknown")] reasoning_mode_control,
        thinking_control, reasoning_replay, predecessor, conversation,
        http, websocket, duplex, in_memory, request_local_instructions;
    sets: instruction_roles, prompt_cache_retentions, image_mime, audio_mime, video_mime, document_mime,
        native_tool_kinds, schema_dialects;
    bounds: context_limit, output_limit, max_cache_breakpoints;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelProfile {
    pub route: ModelRoute,
    pub capabilities: ModelCapabilities,
}

impl ModelProfile {
    /// Match a wire observation to a granted declaration on this provider family.
    #[must_use]
    pub fn matches_native_kind(&self, declaration: &str, observed: &str) -> bool {
        declaration == observed
            || matches!(
                (self.route.origin.api_family.as_str(), declaration, observed),
                ("responses", "web_search_preview", "web_search")
                    | (
                        "anthropic-messages",
                        "code_execution_20250522",
                        "code_execution"
                    )
            )
    }

    /// Builds an effective profile from authoritative defaults and an exact model declaration.
    /// Endpoint and Host restrictions can subsequently narrow it.
    #[must_use]
    pub fn new(
        route: ModelRoute,
        defaults: &ModelProfileOverride,
        model: &ModelProfileOverride,
    ) -> Self {
        let mut capabilities = ModelCapabilities::default();
        capabilities.declare(defaults);
        capabilities.declare(model);
        Self {
            route,
            capabilities,
        }
    }

    /// Applies a restriction without changing the route or turning unknown support into support.
    #[must_use]
    pub fn narrowed(mut self, restriction: &ModelProfileOverride) -> Self {
        self.capabilities.narrow(restriction);
        self
    }
}

pub type RouteAuthorization<'a> = dyn Fn(&ModelProfile) -> bool + 'a;
pub type RunModelResolver<'a> = dyn Fn(&ModelSelector) -> Result<ModelProfile, SafeFailure> + 'a;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ModelSelector {
    pub scope: String,
    pub dialect: String,
    pub id: String,
}

/// One exact or alias key per scope and dialect. Registration is all-or-nothing.
#[derive(Clone, Debug, Default)]
pub struct ProviderCatalog {
    entries: BTreeMap<ModelSelector, ModelProfile>,
}

impl ProviderCatalog {
    /// Registers an exact route and its aliases.
    ///
    /// # Errors
    /// Rejects invalid keys and collisions, including aliases that shadow exact IDs.
    pub fn insert(
        &mut self,
        profile: &ModelProfile,
        aliases: impl IntoIterator<Item = String>,
    ) -> Result<(), SafeFailure> {
        if !profile.route.valid() {
            return Err(selection_failure("invalid_model_route"));
        }
        let keys = std::iter::once(profile.route.model_id.clone())
            .chain(aliases)
            .map(|id| ModelSelector {
                scope: profile.route.scope.clone(),
                dialect: profile.route.dialect.clone(),
                id,
            });
        let mut unique = BTreeSet::new();
        for key in keys {
            if key.id.is_empty() || self.entries.contains_key(&key) || !unique.insert(key) {
                return Err(selection_failure("model_alias_conflict"));
            }
        }
        self.entries
            .extend(unique.into_iter().map(|key| (key, profile.clone())));
        Ok(())
    }

    /// Resolves the concrete route, authorized resolver output, or exact catalog key, in that order.
    ///
    /// # Errors
    /// Rejects an invalid, unknown or unauthorized selection. An active resolver's error is final.
    pub fn resolve(
        &self,
        selection: &ModelSelector,
        concrete: Option<&ModelProfile>,
        resolver: Option<&RunModelResolver<'_>>,
        authorize: &RouteAuthorization<'_>,
    ) -> Result<ModelProfile, SafeFailure> {
        let profile = if let Some(profile) = concrete {
            profile.clone()
        } else if let Some(resolver) = resolver {
            resolver(selection)?
        } else {
            self.entries
                .get(selection)
                .cloned()
                .ok_or_else(|| selection_failure("unknown_model"))?
        };
        if !profile.route.valid()
            || profile.route.scope != selection.scope
            || profile.route.dialect != selection.dialect
        {
            return Err(selection_failure("invalid_model_route"));
        }
        if !authorize(&profile) {
            return Err(selection_failure("unauthorized_model"));
        }
        Ok(profile)
    }
}

fn selection_failure(code: &str) -> SafeFailure {
    failure(ErrorKind::InputOrBinding, code, "Model selection failed.")
}
