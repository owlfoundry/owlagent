//! Anthropic Messages over HTTP/SSE.

mod decode;
mod lower;

use std::sync::Arc;

use owlagent_core::SafeFailure;
use reqwest::header::{HeaderMap, HeaderValue};

use crate::{
    CancellationToken, EstablishError, GenerationAdmission, Model, ModelFuture, ModelProfile,
    ModelStream, ModelStreamRequest, Transport, interface::establish_trusted,
    projection::projection_failure,
};

use super::{
    AuthSource, EndpointPolicy, TransportLimits,
    generate::{HttpModel, stateless},
    http::before_send,
};

/// Capabilities that must be explicitly bound for the selected deployment.
#[derive(Clone)]
pub struct MessagesOptions {
    pub version: String,
    pub beta: Option<String>,
    pub strict_tools: bool,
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
            strict_tools: false,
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
    /// Binds `/v1/messages` at the given base URL (or `https://api.anthropic.com`).
    /// Use the bound profile to prepare requests. The profile's account must match the opaque
    /// credential scope returned by `auth`, which supplies `x-api-key` for this exact target.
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
    fn profile(&self) -> &ModelProfile {
        &self.model.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(establish_trusted(
            self.profile(),
            request,
            admission,
            cancel,
            Transport::Http,
            move |dispatch| async move {
                stateless(&dispatch)?;
                let body =
                    lower::request(&dispatch.prepared, &self.options).map_err(before_send)?;
                let decoder = decode::MessagesDecoder::new(
                    &dispatch,
                    self.options.public_encrypted_reasoning.clone(),
                );
                self.model
                    .dispatch(
                        dispatch,
                        body,
                        &self.headers,
                        &["x-api-key", "authorization"],
                        decoder,
                    )
                    .await
            },
        ))
    }
}
