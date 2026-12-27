//! Anthropic Messages over HTTP/SSE.

mod decode;
mod lower;

use std::sync::Arc;

use owlagent_core::SafeFailure;
use reqwest::header::{HeaderMap, HeaderValue};

use crate::{
    CancellationToken, EstablishError, GenerationAdmission, Model, ModelFuture, ModelProfile,
    ModelStream, ModelStreamRequest, projection::projection_failure,
};

use super::{AuthSource, EndpointPolicy, TransportLimits, generate::HttpModel, http::before_send};

/// Capabilities that must be explicitly bound for the selected deployment.
#[derive(Clone)]
pub struct MessagesOptions {
    pub version: String,
    pub beta: Option<String>,
    pub prompt_cache: crate::PromptCacheConfig,
    /// The exact encrypted block and Host's audience designation. Other blocks stay private.
    pub public_encrypted_reasoning: Option<PublicEncryptedBlock>,
}

/// Authorization to disclose one exact provider value (never a blanket opt-in).
#[derive(Clone)]
pub struct PublicEncryptedBlock {
    pub value: String,
    pub designation: String,
}

impl Default for MessagesOptions {
    fn default() -> Self {
        Self {
            version: "2023-06-01".into(),
            beta: None,
            prompt_cache: crate::PromptCacheConfig::OFF,
            public_encrypted_reasoning: None,
        }
    }
}

pub struct AnthropicMessages {
    model: HttpModel,
    headers: HeaderMap,
    options: MessagesOptions,
}

impl AnthropicMessages {
    /// Bind the named model to the official HTTPS API with environment credentials.
    /// # Errors
    /// Rejects missing or invalid credentials and an invalid binding.
    pub fn from_env(model_id: impl Into<String>) -> Result<Self, SafeFailure> {
        Self::bind(
            super::env_profile(
                model_id,
                "anthropic",
                "anthropic-messages",
                "https://api.anthropic.com",
            ),
            None,
            MessagesOptions::default(),
            &EndpointPolicy::default(),
            TransportLimits::default(),
            Arc::new(super::StaticApiKey::header(
                "x-api-key",
                &super::env_key("ANTHROPIC_API_KEY")?,
            )?),
        )
    }

    /// Consume this adapter and derive egress from its bound transport destinations.
    #[must_use]
    pub fn into_binding(self) -> crate::ModelBinding<'static> {
        let egress = self.model.egress();
        crate::ModelBinding::new(Arc::new(self), egress)
    }

    /// Binds `/v1/messages` at the given base URL (or `https://api.anthropic.com`).
    /// Use the bound profile to prepare requests. The profile's account must match the opaque
    /// credential scope returned by `auth`, which supplies `x-api-key` or
    /// `Authorization: Bearer ...` for this exact target.
    ///
    /// # Errors
    /// Rejects invalid options, account identity, endpoint or transport configuration.
    pub fn bind(
        profile: ModelProfile,
        base_url: Option<&str>,
        options: MessagesOptions,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("invalid_anthropic_binding");
        let mut headers = HeaderMap::new();
        let version = options.version.as_bytes();
        if version.len() != 10
            || version.iter().enumerate().any(|(i, byte)| {
                if [4, 7].contains(&i) {
                    *byte != b'-'
                } else {
                    !byte.is_ascii_digit()
                }
            })
            || options
                .public_encrypted_reasoning
                .as_ref()
                .is_some_and(|grant| grant.value.is_empty() || grant.designation.is_empty())
        {
            return Err(invalid());
        }
        headers.insert(
            "anthropic-version",
            HeaderValue::from_str(&options.version).map_err(|_| invalid())?,
        );
        if let Some(beta) = &options.beta {
            if beta.trim().is_empty() {
                return Err(invalid());
            }
            headers.insert(
                "anthropic-beta",
                HeaderValue::from_str(beta).map_err(|_| invalid())?,
            );
        }
        let base = base_url
            .unwrap_or("https://api.anthropic.com")
            .trim_end_matches('/');
        let model = HttpModel::bind(
            profile,
            &format!("{base}/v1/messages"),
            "anthropic",
            "anthropic-messages",
            policy,
            limits,
            auth,
        )?;
        Ok(Self {
            model,
            headers,
            options,
        })
    }
}

impl Model for AnthropicMessages {
    fn private_network_access(&self) -> Option<owlagent_core::PrivateNetworkAccess> {
        Some(self.model.private_network_access())
    }

    fn profile(&self) -> &ModelProfile {
        &self.model.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(self.model.stream(
            request,
            admission,
            cancel,
            &self.headers,
            &["x-api-key", "authorization"],
            |dispatch| {
                let limit = self.model.total_bytes();
                let paused = dispatch
                    .continuation
                    .as_ref()
                    .map(|suspension| decode::PausedTurn::load(suspension.requirements(), limit))
                    .transpose()
                    .map_err(before_send)?;
                let body = lower::request(&dispatch.prepared, &self.options, paused.as_ref())
                    .map_err(before_send)?;
                let decoder = decode::MessagesDecoder::new(
                    dispatch,
                    self.options.public_encrypted_reasoning.clone(),
                    paused,
                    limit,
                )
                .map_err(before_send)?;
                Ok((body, decoder))
            },
        ))
    }
}
