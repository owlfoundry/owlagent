//! First-party provider adapters and Host-scoped connection configuration.

mod auth;
pub(crate) mod endpoint;
mod generate;
mod history;
mod http;
mod output;
mod replay;
mod sse;
#[cfg(feature = "oauth")]
mod unauthorized;
mod ws;

pub mod anthropic;
pub mod google;
pub mod openai;

pub use auth::{AuthSource, CallbackAuth, ScopedHeaders, StaticApiKey};
pub use endpoint::{AuthorizedTarget, EndpointPolicy, TransportLimits};
#[doc(hidden)]
pub use endpoint::{GuardedResolver, check_literal, is_address_denied};

fn env_key(variable: &str) -> Result<String, owlagent_core::SafeFailure> {
    std::env::var(variable).map_err(|_| {
        owlagent_core::SafeFailure::new(
            owlagent_core::ErrorKind::InputOrBinding,
            "provider_credentials_missing",
            format!("Set {variable} to configure provider credentials."),
        )
    })
}

fn env_profile(
    model_id: impl Into<String>,
    provider: &str,
    dialect: &str,
    endpoint: &str,
) -> crate::ModelProfile {
    let model_id = model_id.into();
    let instruction_role = if provider == "openai" {
        "developer"
    } else {
        "system"
    };
    crate::ModelProfile {
        route: crate::ModelRoute {
            scope: provider.into(),
            dialect: dialect.into(),
            origin: owlagent_core::ProviderOrigin {
                adapter: provider.into(),
                api_family: dialect.into(),
                endpoint_or_deployment: endpoint.into(),
                account: Some("static".into()),
                model: Some(model_id.clone()),
                session: None,
            },
            model_id,
        },
        capabilities: crate::ModelCapabilities {
            http: crate::Support::Yes,
            function_tools: crate::Support::Yes,
            native_json_schema: crate::Support::Yes,
            instruction_roles: Some([instruction_role.into()].into()),
            ..crate::ModelCapabilities::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use owlagent_core::PrivateNetworkAccess;

    use super::{
        CallbackAuth, EndpointPolicy, StaticApiKey, TransportLimits,
        anthropic::{AnthropicMessages, MessagesOptions},
        google::{GenerateContentOptions, GoogleDeployment, GoogleGemini},
        openai::{
            ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses, ResponsesOptions,
        },
    };
    use crate::{EgressPolicy, Model, ModelProfileOverride};

    #[test]
    fn derived_binding_names_only_bound_transport_hosts() {
        let profile = super::env_profile("model", "fixture", "fixture", "fixture");
        let auth = Arc::new(StaticApiKey::new("fixture").unwrap());
        let policy = EndpointPolicy::default();
        let limits = TransportLimits::default();
        let bindings = [
            (
                OpenAiResponses::bind(
                    profile.clone(),
                    "https://openai.example.test:8443/v1/responses",
                    ResponsesOptions::default(),
                    &policy,
                    limits,
                    auth.clone(),
                )
                .unwrap()
                .binding(),
                "openai.example.test:8443",
            ),
            (
                AnthropicMessages::bind(
                    profile.clone(),
                    None,
                    MessagesOptions::default(),
                    &policy,
                    limits,
                    auth.clone(),
                )
                .unwrap()
                .binding(),
                "api.anthropic.com",
            ),
            (
                GoogleGemini::bind(
                    profile,
                    GoogleDeployment::GenerativeLanguage,
                    None,
                    GenerateContentOptions::default(),
                    &policy,
                    limits,
                    auth,
                )
                .unwrap()
                .binding(),
                "generativelanguage.googleapis.com",
            ),
        ];
        for (binding, host) in bindings {
            let ceiling = [host.into()].into();
            assert_eq!(binding.egress(), &EgressPolicy::AllowedHosts(ceiling));
            let selector = binding.default_selector();
            assert!(
                binding
                    .resolve(
                        &selector,
                        None,
                        PrivateNetworkAccess::Deny,
                        |_| true,
                        &ModelProfileOverride::default()
                    )
                    .is_ok()
            );
        }
    }

    #[test]
    fn proxies_and_undeclared_auth_do_not_claim_narrow_egress() {
        let url = "https://provider.example.test/v1/responses";
        let profile = super::env_profile("model", "openai", "responses", url);
        let proxy = EndpointPolicy {
            proxy: Some("https://proxy.example.test".into()),
            ..EndpointPolicy::default()
        };
        let limits = TransportLimits::default();
        let auth = Arc::new(StaticApiKey::new("fixture").unwrap());
        let proxied = OpenAiResponses::bind(
            profile.clone(),
            url,
            ResponsesOptions::default(),
            &proxy,
            limits,
            auth.clone(),
        )
        .unwrap()
        .binding();
        let chat = OpenAiChatCompletions::bind(
            profile.clone(),
            "https://provider.example.test/v1/chat/completions",
            ChatCompletionsOptions::default(),
            &proxy,
            limits,
            auth,
        )
        .unwrap();
        assert_eq!(
            chat.private_network_access(),
            Some(PrivateNetworkAccess::AllowLocal)
        );
        let callback = Arc::new(CallbackAuth::new(|_, _| {
            unreachable!("admission must not request credentials")
        }));
        let unknown = OpenAiResponses::bind(
            profile,
            url,
            ResponsesOptions::default(),
            &EndpointPolicy::default(),
            limits,
            callback,
        )
        .unwrap()
        .binding();
        for binding in [proxied, unknown] {
            assert_eq!(binding.egress(), &EgressPolicy::Unrestricted);
            let selector = binding.default_selector();
            let error = binding
                .resolve(
                    &selector,
                    None,
                    PrivateNetworkAccess::Deny,
                    |_| true,
                    &ModelProfileOverride::default(),
                )
                .err()
                .unwrap();
            assert_eq!(error.code, "model_egress_unenforceable");
        }
    }
}
