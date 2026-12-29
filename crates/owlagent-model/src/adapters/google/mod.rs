//! Google `GenerateContent` streaming with separate Generative Language and Vertex AI bindings.

mod decode;
#[cfg(feature = "oauth")]
mod interactions;
#[cfg(feature = "oauth")]
pub use interactions::GoogleAiPlan;
#[cfg(feature = "oauth")]
pub(super) use interactions::burst_rejection;
mod lower;
#[cfg(feature = "realtime")]
pub mod realtime;

use std::{collections::BTreeMap, sync::Arc};

use owlagent_core::SafeFailure;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

use crate::{
    CancellationToken, EstablishError, GenerationAdmission, Model, ModelFuture, ModelProfile,
    ModelStream, ModelStreamRequest, projection::projection_failure,
};

use super::{AuthSource, EndpointPolicy, TransportLimits, generate::HttpModel, http::before_send};

pub(crate) const GLA_DIALECT: &str = "google-gla";
pub(crate) const VERTEX_DIALECT: &str = "google-vertex";
pub(crate) use lower::provider_file_allowed;

#[derive(Clone)]
pub enum GoogleDeployment {
    GenerativeLanguage,
    Vertex { project: String, location: String },
}

#[derive(Clone, Copy, Default)]
pub enum GoogleSchema {
    /// Classic `generationConfig.responseSchema`.
    #[default]
    ResponseSchema,
    /// Classic `generationConfig.responseJsonSchema`.
    ResponseJsonSchema,
    /// GLA's modality-specific `generationConfig.responseFormat.text`.
    ResponseFormat,
}

#[derive(Clone, Default)]
pub struct GenerateContentOptions {
    pub schema: GoogleSchema,
    /// Synthesize IDs only for previously unsigned historical calls with no provider ID.
    pub require_function_ids: bool,
    /// Host-bound Vertex project and routing headers. Request overrides cannot set these.
    pub vertex_headers: BTreeMap<String, String>,
}

pub struct GoogleGenerateContent {
    model: HttpModel,
    deployment: GoogleDeployment,
    headers: HeaderMap,
    options: GenerateContentOptions,
}

impl GoogleGenerateContent {
    /// Bind the named model to the official HTTPS API with environment credentials.
    /// # Errors
    /// Rejects missing or invalid credentials and an invalid binding.
    pub fn from_env(model_id: impl Into<String>) -> Result<Self, SafeFailure> {
        Self::bind(
            super::env_profile(
                model_id,
                "google",
                GLA_DIALECT,
                "https://generativelanguage.googleapis.com",
            ),
            GoogleDeployment::GenerativeLanguage,
            None,
            GenerateContentOptions {
                schema: GoogleSchema::ResponseJsonSchema,
                ..GenerateContentOptions::default()
            },
            &EndpointPolicy::default(),
            TransportLimits::default(),
            Arc::new(super::StaticApiKey::header(
                "x-goog-api-key",
                &super::env_key("GEMINI_API_KEY")?,
            )?),
        )
    }

    /// Consume this adapter and derive egress from its bound transport destinations.
    #[must_use]
    pub fn into_binding(self) -> crate::ModelBinding<'static> {
        let egress = self.model.egress();
        crate::ModelBinding::new(Arc::new(self), egress)
    }

    /// Binds a GLA or Vertex streaming method using its published host by default. An explicit
    /// base URL still passes the Host's endpoint policy. Prepare requests against the bound
    /// profile; `auth` must return the profile's opaque account scope and the exact target's
    /// GLA `x-goog-api-key` or Vertex `Authorization: Bearer …` header.
    ///
    /// # Errors
    /// Rejects invalid deployment identities, options, scope, or transport configuration.
    pub fn bind(
        profile: ModelProfile,
        deployment: GoogleDeployment,
        base_url: Option<&str>,
        options: GenerateContentOptions,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("invalid_google_binding");
        let model = &profile.route.model_id;
        if !segment(model) {
            return Err(invalid());
        }
        let (host, path, dialect) = match &deployment {
            GoogleDeployment::GenerativeLanguage => {
                if !options.vertex_headers.is_empty() {
                    return Err(invalid());
                }
                (
                    "https://generativelanguage.googleapis.com".into(),
                    format!("v1beta/models/{model}"),
                    GLA_DIALECT,
                )
            }
            GoogleDeployment::Vertex { project, location } => {
                if !segment(project)
                    || location.is_empty()
                    || !location
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                    || matches!(options.schema, GoogleSchema::ResponseFormat)
                {
                    return Err(invalid());
                }
                let host = if location == "global" {
                    "https://aiplatform.googleapis.com".into()
                } else {
                    format!("https://{location}-aiplatform.googleapis.com")
                };
                (
                    host,
                    format!(
                        "v1/projects/{project}/locations/{location}/publishers/google/models/{model}"
                    ),
                    VERTEX_DIALECT,
                )
            }
        };
        let mut headers = HeaderMap::new();
        for (name, value) in &options.vertex_headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
            if !matches!(
                name.as_str(),
                "x-goog-user-project"
                    | "x-goog-request-params"
                    | "x-vertex-ai-endpoint-id"
                    | "x-vertex-ai-llm-request-type"
                    | "x-vertex-ai-llm-shared-request-type"
            ) || headers.contains_key(&name)
            {
                return Err(invalid());
            }
            headers.insert(name, HeaderValue::from_str(value).map_err(|_| invalid())?);
        }
        let base = base_url.unwrap_or(&host).trim_end_matches('/');
        let model = HttpModel::bind(
            profile,
            &format!("{base}/{path}:streamGenerateContent"),
            "google",
            dialect,
            policy,
            limits,
            auth,
        )?;
        Ok(Self {
            model,
            deployment,
            headers,
            options,
        })
    }
}

impl GoogleDeployment {
    const fn is_vertex(&self) -> bool {
        matches!(self, Self::Vertex { .. })
    }
}

fn segment(value: &str) -> bool {
    !value.is_empty()
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

impl Model for GoogleGenerateContent {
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
        let credentials = if self.deployment.is_vertex() {
            &["authorization"]
        } else {
            &["x-goog-api-key"]
        };
        Box::pin(self.model.stream(
            request,
            admission,
            cancel,
            &self.headers,
            credentials,
            |dispatch| {
                let body = lower::request(&dispatch.prepared, &self.deployment, &self.options)
                    .map_err(before_send)?;
                let decoder = decode::GoogleDecoder::new(dispatch, self.deployment.is_vertex());
                Ok((body, decoder))
            },
        ))
    }
}
