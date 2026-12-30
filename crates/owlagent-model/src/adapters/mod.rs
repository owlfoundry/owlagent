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

pub(crate) fn env_profile(
    model_id: impl Into<String>,
    provider: &str,
    dialect: &str,
    endpoint: &str,
) -> crate::ModelProfile {
    let model_id = model_id.into();
    let mode = provider == "openai"
        && dialect == "responses"
        && matches!(
            model_id.as_str(),
            "gpt-5.6-sol"
                | "gpt-5.6-terra"
                | "gpt-5.6-luna"
                | "gpt-6-astra"
                | "gpt-6-sol"
                | "gpt-6-luna"
                | "gpt-6.1-sol"
                | "gpt-6.2-astra"
                | "gpt-6.2-sol"
        );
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
            reasoning_mode_control: if mode {
                crate::Support::Yes
            } else {
                crate::Support::Unknown
            },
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
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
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
                .into_binding(),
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
                .into_binding(),
                "api.anthropic.com",
            ),
            (
                GoogleGenerateContent::bind(
                    profile,
                    GoogleDeployment::GenerativeLanguage,
                    None,
                    GenerateContentOptions::default(),
                    &policy,
                    limits,
                    auth,
                )
                .unwrap()
                .into_binding(),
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
    fn chat_completions_from_env_uses_official_public_route() {
        // Test the real environment-reading constructor in a child process, without
        // mutating this process's environment or requiring a real credential.
        const CHILD: &str = "OWLAGENT_TEST_OFFICIAL_CHAT_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "adapters::tests::chat_completions_from_env_uses_official_public_route",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env("OPENAI_API_KEY", "fixture")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }

        let chat = OpenAiChatCompletions::from_env("fixture-model").unwrap();
        assert_eq!(
            chat.private_network_access(),
            Some(PrivateNetworkAccess::Deny)
        );
        let route = &chat.profile().route;
        assert_eq!(route.model_id, "fixture-model");
        assert_eq!(route.dialect, "chat");
        assert_eq!(
            route.origin.endpoint_or_deployment,
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            chat.into_binding().egress(),
            &EgressPolicy::AllowedHosts(["api.openai.com".into()].into())
        );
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
        .into_binding();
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
        .into_binding();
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
