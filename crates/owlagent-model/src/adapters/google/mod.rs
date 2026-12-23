//! Google `GenerateContent` streaming with separate Generative Language and Vertex AI bindings.

mod decode;
mod lower;

use std::{collections::BTreeMap, sync::Arc};

use owlagent_core::SafeFailure;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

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
                    "google-gla",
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
                    "google-vertex",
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
                let body = lower::request(&dispatch.prepared, &self.deployment, &self.options)
                    .map_err(before_send)?;
                let decoder = decode::GoogleDecoder::new(&dispatch, self.deployment.is_vertex());
                let credential = if self.deployment.is_vertex() {
                    &["authorization"]
                } else {
                    &["x-goog-api-key"]
                };
                self.model
                    .dispatch(dispatch, body, &self.headers, credential, decoder)
                    .await
            },
        ))
    }
}
