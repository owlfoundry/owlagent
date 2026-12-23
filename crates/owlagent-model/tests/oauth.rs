#![cfg(feature = "oauth")]

mod common;

use std::{
    future::pending,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use common::{
    Admission, BudgetLog, history, options, request, request_with,
    wire::{Action, HttpRequest, Observed, Segment, Wire, sse, ws},
};
use owlagent_core::{
    Annotations, Content, InputId, InputKey, InputSource, Message, ModelRequest, ProviderOrigin,
    RequestPart, RetryHint,
};
use owlagent_model::{
    BudgetDisposition, CancellationToken, DispatchEvidence, EstablishError, Model,
    ModelCapabilities, ModelFuture, ModelProfile, ModelRoute, ModelStreamOutcome,
    ModelStreamRequest, ProjectionOptions, RequestSettings, StreamDisposition, Support, Transport,
    adapters::{
        AuthSource, EndpointPolicy, StaticApiKey, TransportLimits,
        anthropic::{AnthropicMessages, MessagesOptions},
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
        openai::{
            ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses, ResponsesOptions,
            ResponsesTransport,
        },
    },
    oauth::{
        AccessGrantSource, AtomicRecord, AtomicStore, BearerTokenExchange, CredentialScope,
        CredentialSet, OAuthAuthSource, OAuthTarget, RefreshExchange, RefreshFailure, Replacement,
        Reservation, Resolution, RotationOwner, SdkStore, StoreError, TokenEndpoint, Version,
    },
};
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore, oneshot};
use uuid::Uuid;

const ACCESS_OLD: &str = "old-access-oauth-sentinel";
const ACCESS_NEW: &str = "new-access-oauth-sentinel";
const REFRESH_OLD: &str = "old-refresh-oauth-sentinel";
const REFRESH_NEW: &str = "new-refresh-oauth-sentinel";
const CLIENT_SECRET: &str = "client-secret-oauth-sentinel";
const RAW_ERROR: &str = "raw-error-oauth-sentinel";
const API: &str = "/gateway/model";
const TOKEN: &str = "/oauth/token";
const VERTEX_ROUTE: &str = "/v1/projects/project/locations/global/publishers/google/models/test-model:streamGenerateContent";
const LIMIT: Duration = Duration::from_secs(3);

fn scope() -> CredentialScope {
    CredentialScope {
        persistence: "grant-owner".into(),
        provider_family: "openai-compatible".into(),
        issuer: "trusted-issuer".into(),
        account: "bound-account".into(),
        application: "demo-client".into(),
        tenant: Some("tenant-1".into()),
    }
}

fn fresh() -> SystemTime {
    SystemTime::now() + Duration::from_secs(60)
}

fn credentials(g: u64, expired: bool) -> CredentialSet {
    CredentialSet::new(
        scope(),
        g,
        if expired {
            SystemTime::UNIX_EPOCH
        } else {
            fresh()
        },
        ACCESS_OLD.into(),
        Some(REFRESH_OLD.into()),
    )
    .unwrap()
}

fn replacement() -> Replacement {
    Replacement {
        access_token: ACCESS_NEW.into(),
        refresh_token: Some(REFRESH_NEW.into()),
        expires_at: fresh(),
    }
}

fn endpoint() -> TokenEndpoint {
    TokenEndpoint::new(scope(), "https://issuer.example/oauth/token", false).unwrap()
}

fn profile() -> ModelProfile {
    ModelProfile {
        route: ModelRoute {
            model_id: "test-model".into(),
            scope: "model-scope".into(),
            dialect: "openai".into(),
            origin: ProviderOrigin {
                adapter: "openai".into(),
                api_family: scope().provider_family,
                endpoint_or_deployment: "gateway".into(),
                account: Some(scope().account),
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities {
            http: Support::Yes,
            websocket: Support::Yes,
            conversation: Support::Yes,
            ..ModelCapabilities::default()
        },
    }
}

fn policy() -> EndpointPolicy {
    EndpointPolicy {
        allow_loopback_cleartext: true,
        ..EndpointPolicy::default()
    }
}

fn auth(wire: &Wire, owner: Arc<RotationOwner>) -> Arc<OAuthAuthSource> {
    let origin = profile().route.origin;
    Arc::new(
        OAuthAuthSource::bind(
            owner,
            vec![
                OAuthTarget::new(origin.clone(), &wire.http(API), Transport::Http, true).unwrap(),
                OAuthTarget::new(origin, &wire.ws(API), Transport::WebSocket, true).unwrap(),
            ],
        )
        .unwrap(),
    )
}

fn responses(wire: &Wire, auth: Arc<dyn AuthSource>, prefer_ws: bool) -> OpenAiResponses {
    OpenAiResponses::bind(
        profile(),
        &wire.http(API),
        ResponsesOptions {
            websocket_url: Some(wire.ws(API)),
            transport: if prefer_ws {
                ResponsesTransport::PreferWsAllowHttp
            } else {
                ResponsesTransport::Http
            },
            ..ResponsesOptions::default()
        },
        &policy(),
        TransportLimits::default(),
        auth,
    )
    .unwrap()
}

fn authorized(model: &dyn Model, reuse: Option<bool>) -> ModelStreamRequest {
    let mut req = request(model.profile(), 1);
    let expected = req.binding.clone();
    req.authorize_reuse = reuse.map(|allow| {
        Box::new(move |binding: &_| {
            assert_eq!(binding, &expected);
            allow
        }) as Box<owlagent_model::ReuseAuthorization>
    });
    req
}

async fn run(
    model: &dyn Model,
    admission: &Admission,
    reuse: Option<bool>,
) -> Result<ModelStreamOutcome, EstablishError> {
    Ok(model
        .stream(
            authorized(model, reuse),
            admission,
            CancellationToken::new(),
        )
        .await?
        .collect()
        .await)
}

fn completed() -> Value {
    json!({"type":"response.completed","response":{"id":"resp_ok","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0}}})
}

fn success() -> Action {
    Action::sse(vec![sse(&completed())])
}

fn denial(mut body: Value) -> Action {
    body["error"] =
        json!({"code":"invalid_token","message":format!("{RAW_ERROR} {ACCESS_OLD} {REFRESH_OLD}")});
    Action::Http {
        status: 401,
        headers: vec![(
            "www-authenticate".into(),
            "Bearer realm=\"model\", error=\"invalid_token\"".into(),
        )],
        chunks: vec![Segment::Data(body.to_string().into_bytes())],
    }
}

fn redirect(url: String) -> Action {
    Action::Http {
        status: 307,
        headers: vec![("location".into(), url)],
        chunks: vec![],
    }
}

fn http(wire: &Wire) -> Vec<HttpRequest> {
    wire.traffic()
        .into_iter()
        .filter_map(|event| match event {
            Observed::Http(req) => Some(req),
            Observed::Create(_) => None,
        })
        .collect()
}

fn sent(req: &HttpRequest, token: &str) {
    assert!(
        req.headers["authorization"] == [format!("Bearer {token}")],
        "unexpected authorization on the wire"
    );
}

fn assert_safe(value: &impl std::fmt::Debug) {
    let display = format!("{value:?}");
    for secret in [
        ACCESS_OLD,
        ACCESS_NEW,
        REFRESH_OLD,
        REFRESH_NEW,
        CLIENT_SECRET,
        RAW_ERROR,
    ] {
        assert!(
            !display.contains(secret),
            "diagnostic contains secret material"
        );
    }
}

struct Sdk {
    grant: Mutex<CredentialSet>,
    loads: AtomicUsize,
    fail_save: AtomicBool,
    saves: Mutex<Vec<CredentialSet>>,
}

impl Sdk {
    fn new(grant: CredentialSet) -> Arc<Self> {
        Arc::new(Self {
            grant: Mutex::new(grant),
            loads: AtomicUsize::new(0),
            fail_save: AtomicBool::new(false),
            saves: Mutex::default(),
        })
    }
}

impl SdkStore for Sdk {
    fn load<'a>(
        &'a self,
        _: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<CredentialSet, StoreError>> {
        Box::pin(async {
            self.loads.fetch_add(1, Ordering::SeqCst);
            Ok(self.grant.lock().unwrap().clone())
        })
    }
    fn save<'a>(&'a self, grant: &'a CredentialSet) -> ModelFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            self.saves.lock().unwrap().push(grant.clone());
            if self.fail_save.load(Ordering::SeqCst) {
                return Err(StoreError);
            }
            *self.grant.lock().unwrap() = grant.clone();
            Ok(())
        })
    }
}

impl AccessGrantSource for Sdk {
    fn load<'a>(
        &'a self,
        scope: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<CredentialSet, StoreError>> {
        SdkStore::load(self, scope)
    }
}

#[derive(Clone, Copy)]
enum Behavior {
    Replace,
    Reject,
    NoSend,
    Panic,
    Stall,
}

struct Exchanger {
    calls: AtomicUsize,
    started: Notify,
    resume: Semaphore,
    behavior: Behavior,
}

impl Exchanger {
    fn new(behavior: Behavior, gated: bool) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::default(),
            started: Notify::new(),
            resume: Semaphore::new(if gated { 0 } else { 100 }),
            behavior,
        })
    }
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
    async fn started(&self) {
        tokio::time::timeout(LIMIT, self.started.notified())
            .await
            .unwrap();
    }
}

impl RefreshExchange for Exchanger {
    fn exchange<'a>(
        &'a self,
        endpoint: &'a TokenEndpoint,
        current: &'a CredentialSet,
    ) -> ModelFuture<'a, Result<Replacement, RefreshFailure>> {
        Box::pin(async move {
            assert_eq!(current.scope(), endpoint.scope());
            assert!(
                current.refresh_token() == Some(REFRESH_OLD),
                "unexpected refresh credential"
            );
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            self.resume.acquire().await.unwrap().forget();
            match self.behavior {
                Behavior::Replace => Ok(replacement()),
                Behavior::Reject => Err(RefreshFailure::Rejected),
                Behavior::NoSend => Err(RefreshFailure::RefreshNotDispatched),
                Behavior::Panic => panic!("fixture exchange panic"),
                Behavior::Stall => pending().await,
            }
        })
    }
}

fn sdk(store: Arc<Sdk>, exchanger: Arc<Exchanger>) -> Arc<RotationOwner> {
    RotationOwner::sdk_managed(scope(), store, endpoint(), exchanger, LIMIT).unwrap()
}

#[derive(Clone, Copy)]
enum Ack {
    Normal,
    Lost,
    WrongOperation,
    Incomplete,
    SuccessorBeforeResolve,
}

struct Store {
    record: Mutex<(AtomicRecord, Option<CredentialSet>)>,
    ack: Ack,
    reserves: AtomicUsize,
    resolves: AtomicUsize,
    observed_reserved: Notify,
}

impl Store {
    fn new(grant: CredentialSet, ack: Ack) -> Arc<Self> {
        Arc::new(Self {
            record: Mutex::new((
                AtomicRecord::Current {
                    credentials: grant,
                    revision: Uuid::new_v4(),
                    publication: None,
                },
                None,
            )),
            ack,
            reserves: AtomicUsize::new(0),
            resolves: AtomicUsize::new(0),
            observed_reserved: Notify::new(),
        })
    }
    fn record(&self) -> AtomicRecord {
        self.record.lock().unwrap().0.clone()
    }
}

impl AtomicStore for Store {
    fn read<'a>(
        &'a self,
        _: &'a CredentialScope,
    ) -> ModelFuture<'a, Result<AtomicRecord, StoreError>> {
        Box::pin(async move {
            let record = self.record();
            if matches!(record, AtomicRecord::Reserved(_)) {
                self.observed_reserved.notify_one();
            }
            Ok(record)
        })
    }
    fn reserve<'a>(
        &'a self,
        expected: Version,
        fence: &'a Reservation,
    ) -> ModelFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move {
            let mut state = self.record.lock().unwrap();
            let AtomicRecord::Current {
                credentials,
                revision,
                ..
            } = &state.0
            else {
                return Ok(false);
            };
            if expected.revision != *revision
                || expected.generation != credentials.generation()
                || expected.generation != fence.generation
                || credentials.scope() != &fence.scope
            {
                return Ok(false);
            }
            *state = (
                AtomicRecord::Reserved(fence.clone()),
                Some(credentials.clone()),
            );
            self.reserves.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        })
    }
    fn resolve<'a>(
        &'a self,
        fence: &'a Reservation,
        resolution: Resolution,
    ) -> ModelFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move {
            let mut state = self.record.lock().unwrap();
            self.resolves.fetch_add(1, Ordering::SeqCst);
            if matches!(self.ack, Ack::SuccessorBeforeResolve)
                && matches!(resolution, Resolution::Retire | Resolution::Publish(_))
            {
                state.0 = AtomicRecord::Current {
                    credentials: CredentialSet::new(
                        fence.scope.clone(),
                        fence.generation + 1,
                        fresh(),
                        ACCESS_NEW.into(),
                        Some(REFRESH_NEW.into()),
                    )
                    .unwrap(),
                    revision: Uuid::new_v4(),
                    publication: None,
                };
            }
            if !matches!(&state.0, AtomicRecord::Reserved(active) if active == fence) {
                return Ok(false);
            }
            let mut lose_ack = false;
            state.0 = match resolution {
                Resolution::ReleaseNotDispatched => AtomicRecord::Current {
                    credentials: state.1.take().unwrap(),
                    revision: Uuid::new_v4(),
                    publication: None,
                },
                Resolution::Retire => AtomicRecord::Retired {
                    scope: fence.scope.clone(),
                    generation: fence.generation,
                },
                Resolution::Publish(credentials) => {
                    lose_ack = !matches!(self.ack, Ack::Normal);
                    AtomicRecord::Current {
                        credentials: if matches!(self.ack, Ack::Incomplete) {
                            CredentialSet::new(
                                credentials.scope().clone(),
                                credentials.generation(),
                                credentials.expires_at(),
                                credentials.access_token().into(),
                                Some(REFRESH_OLD.into()),
                            )
                            .unwrap()
                        } else {
                            (*credentials).clone()
                        },
                        revision: Uuid::new_v4(),
                        publication: Some(if matches!(self.ack, Ack::WrongOperation) {
                            Uuid::new_v4()
                        } else {
                            fence.operation
                        }),
                    }
                }
            };
            state.1 = None;
            if lose_ack { Err(StoreError) } else { Ok(true) }
        })
    }
}

fn atomic(store: Arc<Store>, exchanger: Arc<Exchanger>, timeout: Duration) -> Arc<RotationOwner> {
    RotationOwner::atomic(scope(), store, endpoint(), exchanger, timeout).unwrap()
}

fn assert_complete(outcome: &ModelStreamOutcome, admission: &Admission, transport: Transport) {
    assert!(
        matches!(outcome.disposition, StreamDisposition::Completed(_)),
        "{outcome:?}"
    );
    assert_eq!(outcome.evidence.call_id.as_str(), "call-0");
    assert_eq!(outcome.metadata.transport, transport);
    assert_eq!(admission.calls(), 1);
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(id, _)] if id == &outcome.evidence.call_id)
    );
}

#[tokio::test]
async fn http_and_chat_replay_exact_body_and_one_budget_per_admission() {
    for chat in [false, true] {
        let success = if chat {
            Action::sse(vec![
                sse(
                    &json!({"id":"chat_ok","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}),
                ),
                "data: [DONE]\n\n".into(),
            ])
        } else {
            success()
        };
        let wire = Wire::new([denial(json!({})), success]).await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let auth = auth(
            &wire,
            sdk(Sdk::new(credentials(0, false)), exchange.clone()),
        );
        let model: Box<dyn Model> = if chat {
            Box::new(
                OpenAiChatCompletions::bind(
                    profile(),
                    &wire.http(API),
                    ChatCompletionsOptions::default(),
                    &policy(),
                    TransportLimits::default(),
                    auth,
                )
                .unwrap(),
            )
        } else {
            Box::new(responses(&wire, auth, false))
        };
        let admission = Admission::default();
        let out = run(model.as_ref(), &admission, Some(true)).await.unwrap();
        assert_complete(&out, &admission, Transport::Http);
        assert_eq!(exchange.calls(), 1);
        let traffic = http(&wire);
        assert_eq!(traffic.len(), 2);
        assert_eq!(traffic[0].body, traffic[1].body);
        sent(&traffic[0], ACCESS_OLD);
        sent(&traffic[1], ACCESS_NEW);
    }
}

fn vertex_oauth_model(wire: &Wire, token: &Wire) -> GoogleGenerateContent {
    let bind = |auth| {
        GoogleGenerateContent::bind(
            profile(),
            GoogleDeployment::Vertex {
                project: "project".into(),
                location: "global".into(),
            },
            Some(&wire.http("")),
            GenerateContentOptions::default(),
            &policy(),
            TransportLimits::default(),
            auth,
        )
        .unwrap()
    };
    let bound = bind(Arc::new(StaticApiKey::new(ACCESS_OLD).unwrap()));
    bind(http_oauth(wire, token, &bound, VERTEX_ROUTE))
}

fn http_oauth(wire: &Wire, token: &Wire, bound: &dyn Model, route: &str) -> Arc<dyn AuthSource> {
    let origin = bound.profile().route.origin.clone();
    let scope = CredentialScope {
        provider_family: origin.api_family.clone(),
        ..scope()
    };
    let credentials = CredentialSet::new(
        scope.clone(),
        0,
        fresh(),
        ACCESS_OLD.into(),
        Some(REFRESH_OLD.into()),
    )
    .unwrap();
    let endpoint = TokenEndpoint::new(scope.clone(), &token.http(TOKEN), true).unwrap();
    let owner = RotationOwner::sdk_managed(
        scope,
        Sdk::new(credentials),
        endpoint,
        Arc::new(BearerTokenExchange::new(None, 1024).unwrap()),
        LIMIT,
    )
    .unwrap();
    let target = OAuthTarget::new(origin, &wire.http(route), Transport::Http, true).unwrap();
    Arc::new(OAuthAuthSource::bind(owner, vec![target]).unwrap())
}

fn refreshed_token() -> Action {
    Action::json_error(
        200,
        &json!({
            "access_token":ACCESS_NEW, "refresh_token":REFRESH_NEW, "token_type":"Bearer", "expires_in":3600
        }),
    )
}

fn request_with_prompt(model: &dyn Model) -> ModelStreamRequest {
    let mut history = history();
    history.messages.push(Message::Request(ModelRequest {
        parts: vec![RequestPart::UserInput {
            input: InputKey {
                source: InputSource::new("host"),
                input_id: InputId::new("prompt"),
            },
            content: vec![Content::Text("hello".into())],
            annotations: Annotations::new(),
        }],
        annotations: Annotations::new(),
    }));
    let mut request = request_with(model.profile(), 1, &history, options());
    request.authorize_reuse = Some(Box::new(|_| true));
    request
}

#[tokio::test]
async fn vertex_refreshes_once_before_streaming_and_never_replays_observed_usage() {
    for observed in [false, true] {
        let mut response =
            json!({"error":{"code":401,"status":"UNAUTHENTICATED","message":ACCESS_OLD}});
        if observed {
            response["responseId"] = json!("vertex-started");
            response["usageMetadata"] = json!({"promptTokenCount":3});
        }
        let deny = invalid_token_response(&response);
        let success = Action::sse(vec![sse(&json!({
            "responseId":"vertex-ok", "modelVersion":"model-served",
            "candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}]
        }))]);
        let wire = Wire::new([deny, success]).await;
        let token = Wire::new([refreshed_token()]).await;
        let model = vertex_oauth_model(&wire, &token);
        let admission = Admission::default();
        let request = request_with_prompt(&model);
        let result = match model
            .stream(request, &admission, CancellationToken::new())
            .await
        {
            Ok(stream) => Ok(stream.collect().await),
            Err(error) => Err(error),
        };
        let traffic = http(&wire);
        if observed {
            let error = result.unwrap_err();
            assert_safe(&error);
            let evidence = error.evidence.unwrap();
            assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
            assert_eq!(
                evidence.provider_response_id.as_deref(),
                Some("vertex-started")
            );
            assert_eq!(evidence.usage.usage.counts.input_tokens, Some(3));
            assert_eq!(traffic.len(), 1);
            assert_eq!(token.accepts(), 0);
        } else {
            let outcome = result.unwrap();
            assert_complete(&outcome, &admission, Transport::Http);
            assert_eq!(
                outcome.evidence.provider_response_id.as_deref(),
                Some("vertex-ok")
            );
            assert_eq!(token.accepts(), 1);
            assert_eq!(traffic.len(), 2);
            assert_eq!(traffic[0].body, traffic[1].body);
            sent(&traffic[1], ACCESS_NEW);
        }
        assert_eq!(admission.calls(), 1);
        assert_eq!(
            traffic[0].line,
            format!("POST {VERTEX_ROUTE}?alt=sse HTTP/1.1")
        );
        sent(&traffic[0], ACCESS_OLD);
    }
}

#[tokio::test]
async fn anthropic_only_replays_an_auth_error_without_generated_content() {
    for observed in [false, true] {
        let mut body = json!({
            "type":"error", "error":{"type":"authentication_error", "message":"expired"}
        });
        if observed {
            body["message"] = json!({"role":"assistant", "content":[{
                "type":"web_search_tool_result", "tool_use_id":"search-one",
                "content":[{"type":"web_search_result", "title":"Example"}]
            }]});
        }
        let wire = Wire::new([
            invalid_token_response(&body),
            Action::sse(vec![
                include_str!("fixtures/wire/anthropic/completed.sse").into(),
            ]),
        ])
        .await;
        let token = Wire::new([refreshed_token()]).await;
        let bind = |auth| {
            let mut profile = profile();
            profile.capabilities.output_limit = Some(2048);
            AnthropicMessages::bind(
                profile,
                Some(&wire.http("")),
                MessagesOptions::default(),
                &policy(),
                TransportLimits::default(),
                auth,
            )
            .unwrap()
        };
        let bound = bind(Arc::new(StaticApiKey::new(ACCESS_OLD).unwrap()));
        let model = bind(http_oauth(&wire, &token, &bound, "/v1/messages"));
        let admission = Admission::default();
        let result = model
            .stream(
                request_with_prompt(&model),
                &admission,
                CancellationToken::new(),
            )
            .await;
        let traffic = http(&wire);
        if observed {
            assert_reconciled(&result.expect_err("uncertain rejection"), &admission);
            assert_eq!(traffic.len(), 1);
            assert_eq!(token.accepts(), 0);
        } else {
            let outcome = result.unwrap().collect().await;
            assert_complete(&outcome, &admission, Transport::Http);
            assert_eq!(traffic.len(), 2);
            assert_eq!(token.accepts(), 1);
            assert_eq!(traffic[0].body, traffic[1].body);
            sent(&traffic[1], ACCESS_NEW);
        }
        sent(&traffic[0], ACCESS_OLD);
        assert_eq!(admission.calls(), 1);
    }
}

fn invalid_token_response(body: &Value) -> Action {
    Action::Http {
        status: 401,
        headers: vec![(
            "www-authenticate".into(),
            ["Bearer", r#"error="invalid_token""#].join(" "),
        )],
        chunks: vec![Segment::Data(body.to_string().into_bytes())],
    }
}

fn assert_reconciled(error: &EstablishError, admission: &Admission) {
    assert_safe(error);
    let evidence = error.evidence.as_deref().unwrap();
    assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
    let log = admission.log();
    let [BudgetLog::Finished(_, disposition)] = log.as_slice() else {
        panic!("expected exactly one budget finalization");
    };
    assert_safe(disposition);
    assert!(
        matches!(&**disposition, BudgetDisposition::Reconcile(observed) if observed == evidence)
    );
}

#[tokio::test]
async fn vertex_replay_redacts_both_bearers_from_non_401_rejections() {
    let wire = Wire::new([
        invalid_token_response(&json!({"error":{"code":401,"status":"UNAUTHENTICATED"}})),
        Action::json_error(
            403,
            &json!({
                "responseId":ACCESS_OLD, "modelVersion":ACCESS_NEW,
                "usageMetadata":{"promptTokenCount":3}
            }),
        ),
    ])
    .await;
    let token = Wire::new([refreshed_token()]).await;
    let model = vertex_oauth_model(&wire, &token);
    let admission = Admission::default();
    let error = model
        .stream(
            request_with_prompt(&model),
            &admission,
            CancellationToken::new(),
        )
        .await
        .expect_err("uncertain rejection");
    assert_reconciled(&error, &admission);
    let evidence = error.evidence.unwrap();
    assert_eq!(evidence.usage.usage.counts.input_tokens, Some(3));
    assert_eq!(evidence.provider_response_id, None);
    assert_eq!(evidence.served_id, None);
    let traffic = http(&wire);
    assert_eq!(traffic.len(), 2);
    sent(&traffic[0], ACCESS_OLD);
    sent(&traffic[1], ACCESS_NEW);
    assert_eq!(token.accepts(), 1);
    assert_eq!(admission.calls(), 1);
}

#[tokio::test]
async fn generative_language_redacts_static_key_without_replaying_a_401() {
    let wire = Wire::new([invalid_token_response(&json!({
        "responseId":ACCESS_OLD, "usageMetadata":{"promptTokenCount":3},
        "error":{"code":401,"status":"UNAUTHENTICATED"}
    }))])
    .await;
    let key = StaticApiKey::header("x-goog-api-key", ACCESS_OLD)
        .unwrap()
        .with_account(scope().account);
    let model = GoogleGenerateContent::bind(
        profile(),
        GoogleDeployment::GenerativeLanguage,
        Some(&wire.http("")),
        GenerateContentOptions::default(),
        &policy(),
        TransportLimits::default(),
        Arc::new(key),
    )
    .unwrap();
    let admission = Admission::default();
    let error = model
        .stream(
            request_with_prompt(&model),
            &admission,
            CancellationToken::new(),
        )
        .await
        .expect_err("uncertain rejection");
    assert_reconciled(&error, &admission);
    let evidence = error.evidence.unwrap();
    assert_eq!(evidence.provider_response_id, None);
    assert_eq!(evidence.usage.usage.counts.input_tokens, Some(3));
    let traffic = http(&wire);
    assert_eq!(traffic.len(), 1);
    assert!(
        traffic[0].headers["x-goog-api-key"] == [ACCESS_OLD],
        "unexpected API key on the wire"
    );
    assert!(!traffic[0].headers.contains_key("authorization"));
    assert_eq!(admission.calls(), 1);
}

#[tokio::test]
async fn http_replay_is_opt_in_and_never_attempts_a_third_request() {
    for (reuse, accepted, exchanges) in [(Some(true), 2, 1), (Some(false), 1, 0), (None, 1, 0)] {
        let wire = Wire::new([denial(json!({})), denial(json!({})), success()]).await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let model = responses(
            &wire,
            auth(
                &wire,
                sdk(Sdk::new(credentials(0, false)), exchange.clone()),
            ),
            false,
        );
        let admission = Admission::default();
        let err = run(&model, &admission, reuse).await.unwrap_err();
        assert_safe(&err);
        assert!(err.reuse.is_none());
        assert_eq!(
            err.evidence.unwrap().dispatch,
            DispatchEvidence::NotDispatched
        );
        assert_eq!(wire.accepts(), accepted);
        assert_eq!(exchange.calls(), exchanges);
        assert_eq!(admission.calls(), 1);
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if **disposition == BudgetDisposition::ReleaseUnused)
        );
    }
}

#[tokio::test]
async fn websocket_auth_replay_stays_on_ws_and_never_chains_with_fallback() {
    for scenario in 0..4 {
        let unavailable = || Action::Http {
            status: 503,
            headers: vec![],
            chunks: vec![],
        };
        let actions = match scenario {
            0 => [
                denial(json!({})),
                Action::websocket(vec![vec![ws(&completed())]]),
            ],
            1 => [denial(json!({})), unavailable()],
            2 => [unavailable(), denial(json!({}))],
            _ => [denial(json!({})), denial(json!({}))],
        };
        let wire = Wire::new(actions).await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let model = responses(
            &wire,
            auth(
                &wire,
                sdk(Sdk::new(credentials(0, false)), exchange.clone()),
            ),
            true,
        );
        let admission = Admission::default();
        let outcome = run(&model, &admission, Some(true)).await;
        if scenario == 0 {
            assert_complete(&outcome.unwrap(), &admission, Transport::WebSocket);
            assert!(matches!(&wire.traffic()[2], Observed::Create(_)));
        } else {
            assert!(outcome.unwrap_err().reuse.is_none());
        }
        let traffic = http(&wire);
        assert_eq!(traffic.len(), 2);
        assert!(traffic[0].line.starts_with("GET "));
        assert!(
            traffic[1]
                .line
                .starts_with(if scenario == 2 { "POST " } else { "GET " })
        );
        sent(&traffic[0], ACCESS_OLD);
        sent(
            &traffic[1],
            if scenario == 2 {
                ACCESS_OLD
            } else {
                ACCESS_NEW
            },
        );
        assert_eq!(exchange.calls(), usize::from(scenario != 2));
        assert_eq!(admission.calls(), 1);
        assert_eq!(admission.log().len(), 1);
    }
}

#[tokio::test]
async fn response_observations_or_static_auth_keep_401_unresolved() {
    let native = json!({"type":"web_search_call","id":"ws_123","status":"completed","action":{"type":"search","query":"owl"}});
    for (body, static_key, usage, response_id, native_count) in [
        (json!({"usage":{"input_tokens":0}}), false, Some(0), None, 0),
        (
            json!({"response":{},"response_id":"resp_wrapped","usage":{"input_tokens":0}}),
            false,
            Some(0),
            Some("resp_wrapped"),
            0,
        ),
        (
            json!({"response":{"id":"resp_known","output":[native]}}),
            false,
            None,
            Some("resp_known"),
            1,
        ),
        (json!({}), true, None, None, 0),
        (json!({"id":ACCESS_OLD}), false, None, None, 0),
    ] {
        let wire = Wire::new([denial(body)]).await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let auth: Arc<dyn AuthSource> = if static_key {
            Arc::new(StaticApiKey::new(ACCESS_OLD).unwrap())
        } else {
            auth(
                &wire,
                sdk(Sdk::new(credentials(0, false)), exchange.clone()),
            )
        };
        let model = responses(&wire, auth, false);
        let admission = Admission::default();
        let err = run(&model, &admission, Some(true)).await.unwrap_err();
        assert_safe(&err);
        let evidence = err.evidence.unwrap();
        assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
        assert_eq!(evidence.usage.usage.counts.input_tokens, usage);
        assert_eq!(evidence.provider_response_id.as_deref(), response_id);
        assert_eq!(evidence.native_effects.len(), native_count);
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(&**disposition, BudgetDisposition::Reconcile(value) if value == evidence.as_ref()))
        );
        assert_eq!(wire.accepts(), 1);
        assert_eq!(exchange.calls(), 0);
    }
}

#[tokio::test]
async fn http_conversation_confirmation_is_not_reopened_by_a_401() {
    let wire = Wire::new([denial(json!({}))]).await;
    let exchange = Exchanger::new(Behavior::Replace, false);
    let authorization = auth(
        &wire,
        sdk(Sdk::new(credentials(0, false)), exchange.clone()),
    );
    let probe = responses(&wire, authorization.clone(), false);
    let mut req = request_with(
        probe.profile(),
        1,
        &history(),
        ProjectionOptions {
            settings: RequestSettings {
                conversation: Some("conversation".into()),
                ..RequestSettings::default()
            },
            ..options()
        },
    );
    let prefix = probe.confirm_explicit_prefix(&req.prepared, 0).unwrap();
    let model = OpenAiResponses::bind(
        profile(),
        &wire.http(API),
        ResponsesOptions {
            retained_prefix: Some(prefix),
            ..ResponsesOptions::default()
        },
        &policy(),
        TransportLimits::default(),
        authorization,
    )
    .unwrap();
    req.authorize_reuse = Some(Box::new(|_| {
        panic!("consumed conversation cannot request replay")
    }));
    let admission = Admission::default();
    let err = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "oauth_reauthenticate");
    assert_eq!(wire.accepts(), 1);
    assert_eq!(exchange.calls(), 0);
}

#[tokio::test]
async fn expiry_flight_absorbs_late_401_and_survives_elected_waiter_drop() {
    let (return_401, wait_for_expiry) = oneshot::channel();
    let Action::Http {
        status,
        headers,
        mut chunks,
    } = denial(json!({}))
    else {
        unreachable!()
    };
    chunks.insert(0, Segment::Pause(wait_for_expiry));
    let wire = Wire::new([
        Action::Http {
            status,
            headers,
            chunks,
        },
        success(),
        success(),
    ])
    .await;
    let expires_at = SystemTime::now() + Duration::from_secs(1);
    let grant = CredentialSet::new(
        scope(),
        0,
        expires_at,
        ACCESS_OLD.into(),
        Some(REFRESH_OLD.into()),
    )
    .unwrap();
    let exchange = Exchanger::new(Behavior::Replace, true);
    let store = Store::new(grant, Ack::Normal);
    let owner = atomic(store.clone(), exchange.clone(), LIMIT);
    let auth = auth(&wire, owner);
    let model = Arc::new(responses(&wire, auth, false));
    let original = tokio::spawn({
        let model = model.clone();
        async move { run(model.as_ref(), &Admission::default(), Some(true)).await }
    });
    wire.wait_for(1).await;
    sent(&http(&wire)[0], ACCESS_OLD);
    tokio::time::sleep(
        expires_at
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    )
    .await;
    let elected = tokio::spawn({
        let model = model.clone();
        async move { run(model.as_ref(), &Admission::default(), None).await }
    });
    exchange.started().await;
    let expired_admission = Admission::default();
    let expiry_waiter = run(model.as_ref(), &expired_admission, None);
    tokio::pin!(expiry_waiter);
    assert!(futures_util::poll!(&mut expiry_waiter).is_pending());
    elected.abort();
    assert!(elected.await.unwrap_err().is_cancelled());
    return_401.send(()).unwrap();
    exchange.resume.add_permits(1);
    let (expiry, auth_retry) = tokio::join!(expiry_waiter, original);
    assert_complete(&expiry.unwrap(), &expired_admission, Transport::Http);
    assert!(matches!(
        auth_retry.unwrap().unwrap().disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(exchange.calls(), 1);
    assert_eq!(store.reserves.load(Ordering::SeqCst), 1);
    assert_eq!(wire.accepts(), 3);
    for req in &http(&wire)[1..] {
        sent(req, ACCESS_NEW);
    }
}

#[tokio::test]
async fn independent_writer_waits_observes_atomic_publication_and_does_not_exchange() {
    let wire = Wire::new([success(), success()]).await;
    let store = Store::new(credentials(5, true), Ack::Normal);
    let exchange = Exchanger::new(Behavior::Replace, true);
    let writer_a = responses(
        &wire,
        auth(&wire, atomic(store.clone(), exchange.clone(), LIMIT)),
        false,
    );
    let writer_b = responses(
        &wire,
        auth(&wire, atomic(store.clone(), exchange.clone(), LIMIT)),
        false,
    );
    let admission_a = Admission::default();
    let admission_b = Admission::default();
    let a = run(&writer_a, &admission_a, None);
    let b = async {
        exchange.started().await;
        let request = run(&writer_b, &admission_b, None);
        tokio::pin!(request);
        assert!(futures_util::poll!(&mut request).is_pending());
        tokio::time::timeout(LIMIT, store.observed_reserved.notified())
            .await
            .unwrap();
        assert_eq!(wire.accepts(), 0);
        assert_eq!(exchange.calls(), 1);
        exchange.resume.add_permits(1);
        request.await
    };
    let (a, b) = tokio::join!(a, b);
    assert_complete(&a.unwrap(), &admission_a, Transport::Http);
    assert_complete(&b.unwrap(), &admission_b, Transport::Http);
    assert_eq!(store.reserves.load(Ordering::SeqCst), 1);
    assert_eq!(exchange.calls(), 1);
    for req in http(&wire) {
        sent(&req, ACCESS_NEW);
    }
}

#[tokio::test]
async fn released_reservation_is_not_an_authority_for_a_same_generation_successor() {
    let wire = Wire::new([]).await;
    let store = Store::new(credentials(9, true), Ack::Normal);
    let first_exchange = Exchanger::new(Behavior::NoSend, true);
    let retry_exchange = Exchanger::new(Behavior::Replace, true);
    let first = responses(
        &wire,
        auth(&wire, atomic(store.clone(), first_exchange.clone(), LIMIT)),
        false,
    );
    let retry = responses(
        &wire,
        auth(&wire, atomic(store.clone(), retry_exchange.clone(), LIMIT)),
        false,
    );
    let admission = Admission::default();
    let first_result = run(&first, &admission, None);
    let controls = async {
        first_exchange.started().await;
        let AtomicRecord::Reserved(old) = store.record() else {
            panic!("first fence missing")
        };
        first_exchange.resume.add_permits(1);
        old
    };
    let (first_result, old) = tokio::join!(first_result, controls);
    assert_eq!(
        first_result.unwrap_err().failure.retry_hint,
        Some(RetryHint::Retry)
    );
    let retry_result = run(&retry, &admission, None);
    let controls = async {
        retry_exchange.started().await;
        let AtomicRecord::Reserved(new) = store.record() else {
            panic!("second fence missing")
        };
        assert_eq!(old.generation, new.generation);
        assert_ne!(old.reserved_revision, new.reserved_revision);
        let obsolete = Reservation {
            reserved_revision: old.reserved_revision,
            ..new.clone()
        };
        assert!(!store.resolve(&obsolete, Resolution::Retire).await.unwrap());
        assert!(
            !store
                .resolve(&old, Resolution::ReleaseNotDispatched)
                .await
                .unwrap()
        );
        assert!(matches!(store.record(), AtomicRecord::Reserved(active) if active == new));
        retry_exchange.resume.add_permits(1);
    };
    tokio::join!(
        async {
            let _ = retry_result.await;
        },
        controls
    );
    assert!(
        matches!(store.record(), AtomicRecord::Current { credentials, .. } if credentials.generation() == 10)
    );
}

#[tokio::test]
async fn timeout_and_panic_settle_waiters_but_restart_cannot_reuse_reserved_token() {
    let wire = Wire::new([]).await;
    for behavior in [Behavior::Stall, Behavior::Panic] {
        let exchange = Exchanger::new(behavior, true);
        let store = Store::new(credentials(0, true), Ack::Normal);
        let deadline = Duration::from_millis(120);
        let model = responses(
            &wire,
            auth(&wire, atomic(store.clone(), exchange.clone(), deadline)),
            false,
        );
        let first_admission = Admission::default();
        let second_admission = Admission::default();
        let cancelled_admission = Admission::default();
        let cancelled_req = CancellationToken::new();
        let first = run(&model, &first_admission, None);
        let others = async {
            exchange.started().await;
            let second = run(&model, &second_admission, None);
            let cancelled = model.stream(
                request(model.profile(), 2),
                &cancelled_admission,
                cancelled_req.clone(),
            );
            tokio::pin!(second, cancelled);
            assert!(futures_util::poll!(&mut second).is_pending());
            assert!(futures_util::poll!(&mut cancelled).is_pending());
            cancelled_req.cancel();
            assert_eq!(cancelled.await.unwrap_err().failure.code, "model_cancelled");
            exchange.resume.add_permits(1);
            second.await
        };
        let (first, second) = tokio::join!(first, others);
        for err in [first.unwrap_err(), second.unwrap_err()] {
            assert_eq!(err.failure.retry_hint, Some(RetryHint::Reconcile));
            assert_safe(&err);
        }
        assert_eq!(exchange.calls(), 1);
        let AtomicRecord::Reserved(before) = store.record() else {
            panic!("exchange fence disappeared")
        };
        let restart = responses(
            &wire,
            auth(&wire, atomic(store.clone(), exchange.clone(), deadline)),
            false,
        );
        let err = run(&restart, &Admission::default(), None)
            .await
            .unwrap_err();
        assert_eq!(err.failure.retry_hint, Some(RetryHint::Reconcile));
        assert!(matches!(store.record(), AtomicRecord::Reserved(after) if before == after));
        assert_eq!(exchange.calls(), 1);
        assert_eq!(wire.accepts(), 0);
    }
}

#[tokio::test]
async fn lost_publication_ack_needs_operation_identity_and_complete_replacement() {
    for (ack, valid) in [
        (Ack::Lost, true),
        (Ack::WrongOperation, false),
        (Ack::Incomplete, false),
    ] {
        let wire = Wire::new([success()]).await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let store = Store::new(credentials(0, true), ack);
        let model = responses(
            &wire,
            auth(&wire, atomic(store.clone(), exchange.clone(), LIMIT)),
            false,
        );
        let admission = Admission::default();
        let result = run(&model, &admission, None).await;
        if valid {
            assert_complete(&result.unwrap(), &admission, Transport::Http);
            sent(&http(&wire)[0], ACCESS_NEW);
            assert!(
                matches!(store.record(), AtomicRecord::Current { credentials, .. } if credentials.refresh_token() == Some(REFRESH_NEW))
            );
        } else {
            assert_eq!(
                result.unwrap_err().failure.retry_hint,
                Some(RetryHint::Reconcile)
            );
            assert_eq!(
                run(&model, &admission, None)
                    .await
                    .unwrap_err()
                    .failure
                    .retry_hint,
                Some(RetryHint::Reconcile)
            );
            assert_eq!(wire.accepts(), 0);
        }
        assert_eq!(exchange.calls(), 1);
        assert_eq!(store.reserves.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn sdk_save_error_retries_only_the_complete_dirty_set() {
    let wire = Wire::new([success()]).await;
    let store = Sdk::new(credentials(0, true));
    let exchange = Exchanger::new(Behavior::Replace, false);
    store.fail_save.store(true, Ordering::SeqCst);
    let model = responses(
        &wire,
        auth(&wire, sdk(store.clone(), exchange.clone())),
        false,
    );
    let err = run(&model, &Admission::default(), None).await.unwrap_err();
    assert_eq!(err.failure.code, "oauth_persistence_failed");
    assert_eq!(err.failure.retry_hint, Some(RetryHint::Reconcile));
    assert_safe(&err);
    assert_eq!(wire.accepts(), 0);
    assert_eq!(store.grant.lock().unwrap().generation(), 0);
    store.fail_save.store(false, Ordering::SeqCst);
    let admission = Admission::default();
    assert_complete(
        &run(&model, &admission, None).await.unwrap(),
        &admission,
        Transport::Http,
    );
    assert_eq!(exchange.calls(), 1);
    let saves = store.saves.lock().unwrap();
    assert_eq!(saves.len(), 2);
    assert_eq!(saves[0], saves[1]);
    assert_eq!(saves[1].generation(), 1);
    assert!(
        saves[1].refresh_token() == Some(REFRESH_NEW),
        "stored rotated refresh token differs"
    );
    assert_safe(&*saves);
    sent(&http(&wire)[0], ACCESS_NEW);
}

#[tokio::test]
async fn decisive_rejection_retires_only_its_own_fence_and_can_adopt_a_winner() {
    for (ack, winner) in [(Ack::Normal, false), (Ack::SuccessorBeforeResolve, true)] {
        let wire = Wire::new([success()]).await;
        let store = Store::new(credentials(0, true), ack);
        let exchange = Exchanger::new(Behavior::Reject, false);
        let model = responses(
            &wire,
            auth(&wire, atomic(store.clone(), exchange.clone(), LIMIT)),
            false,
        );
        let admission = Admission::default();
        let result = run(&model, &admission, None).await;
        if winner {
            assert_complete(&result.unwrap(), &admission, Transport::Http);
            sent(&http(&wire)[0], ACCESS_NEW);
        } else {
            let err = result.unwrap_err();
            assert_eq!(err.failure.code, "oauth_reauthenticate");
            assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
            assert!(matches!(
                store.record(),
                AtomicRecord::Retired { generation: 0, .. }
            ));
            assert_eq!(
                run(&model, &admission, None)
                    .await
                    .unwrap_err()
                    .failure
                    .retry_hint,
                Some(RetryHint::Never)
            );
            assert_eq!(wire.accepts(), 0);
        }
        assert_eq!(exchange.calls(), 1);
    }
}

#[tokio::test]
async fn foreign_scope_stale_generation_and_same_generation_conflict_fail_closed() {
    let wire = Wire::new([success()]).await;
    let store = Store::new(credentials(4, false), Ack::Normal);
    let exchange = Exchanger::new(Behavior::Replace, false);
    let model = responses(
        &wire,
        auth(&wire, atomic(store.clone(), exchange.clone(), LIMIT)),
        false,
    );
    run(&model, &Admission::default(), None).await.unwrap();
    for invalid in 0..6 {
        let mut identity = scope();
        match invalid {
            0 => identity.issuer = "foreign".into(),
            1 => identity.account = "foreign".into(),
            2 => identity.application = "foreign".into(),
            3 => identity.tenant = None,
            _ => (),
        }
        let grant = CredentialSet::new(
            identity,
            if invalid == 4 { 3 } else { 4 },
            fresh(),
            ACCESS_NEW.into(),
            Some(REFRESH_NEW.into()),
        )
        .unwrap();
        store.record.lock().unwrap().0 = AtomicRecord::Current {
            credentials: grant,
            revision: Uuid::new_v4(),
            publication: None,
        };
        let err = run(&model, &Admission::default(), None).await.unwrap_err();
        assert_eq!(err.failure.code, "oauth_incompatible_credentials");
        assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
    }
    assert_eq!(exchange.calls(), 0);
    assert_eq!(wire.accepts(), 1);
}

#[tokio::test]
async fn access_only_grant_adopts_new_authorization_and_never_resends_exhausted_version() {
    for install_new in [false, true] {
        let access =
            |g, token: &str| CredentialSet::new(scope(), g, fresh(), token.into(), None).unwrap();
        let wire = Wire::new([denial(json!({})), success()]).await;
        let store = Sdk::new(access(0, ACCESS_OLD));
        let owner = RotationOwner::access_only(scope(), store.clone(), LIMIT).unwrap();
        let model = responses(&wire, auth(&wire, owner), false);
        let mut req = request(model.profile(), 1);
        let host = store.clone();
        req.authorize_reuse = Some(Box::new(move |_| {
            if install_new {
                *host.grant.lock().unwrap() = access(1, ACCESS_NEW);
            }
            true
        }));
        let admission = Admission::default();
        let result = model
            .stream(req, &admission, CancellationToken::new())
            .await;
        if install_new {
            assert_complete(
                &result.unwrap().collect().await,
                &admission,
                Transport::Http,
            );
            sent(&http(&wire)[1], ACCESS_NEW);
        } else {
            assert_eq!(
                result.unwrap_err().failure.retry_hint,
                Some(RetryHint::Never)
            );
            assert_eq!(
                run(&model, &Admission::default(), None)
                    .await
                    .unwrap_err()
                    .failure
                    .code,
                "oauth_reauthenticate"
            );
            assert_eq!(wire.accepts(), 1);
        }
        assert!(store.saves.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn scope_mismatch_precedes_store_access_and_redirects_never_receive_credentials() {
    let redirect_destination = Wire::new([]).await;
    let wire = Wire::new([redirect(redirect_destination.http(API))]).await;
    let foreign_port = Wire::new([]).await;
    let store = Sdk::new(credentials(0, false));
    let exchange = Exchanger::new(Behavior::Replace, false);
    let auth = auth(&wire, sdk(store.clone(), exchange.clone()));
    for (index, url) in [
        wire.http(API),
        foreign_port.http(API),
        wire.http("/wrong/api"),
        wire.http(API).replace("127.0.0.1", "localhost"),
        wire.http(API),
    ]
    .into_iter()
    .enumerate()
    {
        let mut profile = profile();
        match index {
            0 => profile.route.origin.account = None,
            4 => profile.route.origin.endpoint_or_deployment = "foreign-logical-origin".into(),
            _ => (),
        }
        let model = OpenAiResponses::bind(
            profile,
            &url,
            ResponsesOptions::default(),
            &policy(),
            TransportLimits::default(),
            auth.clone(),
        )
        .unwrap();
        let err = run(&model, &Admission::default(), Some(true))
            .await
            .unwrap_err();
        assert_eq!(err.failure.code, "oauth_target_denied");
        assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
        assert_safe(&err);
    }
    assert_eq!(store.loads.load(Ordering::SeqCst), 0);
    assert_eq!(wire.accepts(), 0);
    assert_eq!(foreign_port.accepts(), 0);
    let model = responses(&wire, auth, false);
    let err = run(&model, &Admission::default(), Some(true))
        .await
        .unwrap_err();
    assert_eq!(err.failure.code, "provider_redirect_denied");
    assert_eq!(redirect_destination.accepts(), 0);
    assert_eq!(exchange.calls(), 0);
}

#[tokio::test]
async fn real_token_exchange_is_scoped_and_does_not_forward_model_headers_or_secrets_on_redirect() {
    for issue_redirect in [false, true] {
        let foreign = Wire::new([]).await;
        let token = Wire::new([if issue_redirect { redirect(foreign.http(TOKEN)) } else {
            Action::json_error(200, &json!({"access_token":ACCESS_NEW,"refresh_token":REFRESH_NEW,"expires_in":60,"token_type":"Bearer",
                "issuer":scope().issuer,"account_id":scope().account,"client_id":scope().application,"tenant":scope().tenant,"scope":"model:read"}))
        }]).await;
        let model_wire = Wire::new([success()]).await;
        let store = Store::new(credentials(0, true), Ack::Normal);
        let exchange =
            Arc::new(BearerTokenExchange::new(Some(CLIENT_SECRET.into()), 1024).unwrap());
        let target = TokenEndpoint::new(scope(), &token.http(TOKEN), true).unwrap();
        let owner = RotationOwner::atomic(scope(), store.clone(), target, exchange, LIMIT).unwrap();
        let model = responses(&model_wire, auth(&model_wire, owner), false);
        let mut req = request(model.profile(), 1);
        req.prepared = request_with(
            model.profile(),
            1,
            &history(),
            ProjectionOptions {
                header_policy: owlagent_model::HeaderPolicy {
                    defaults: [("X-Model-Only".into(), "provider-setting".into())].into(),
                    ..Default::default()
                },
                ..options()
            },
        )
        .prepared;
        let result = model
            .stream(req, &Admission::default(), CancellationToken::new())
            .await;
        let exchange_trace = http(&token);
        assert_eq!(exchange_trace.len(), 1);
        assert!(exchange_trace[0].line.starts_with("POST /oauth/token "));
        assert!(!exchange_trace[0].headers.contains_key("authorization"));
        assert!(!exchange_trace[0].headers.contains_key("x-model-only"));
        let form = std::str::from_utf8(&exchange_trace[0].body).unwrap();
        assert!(form.contains(&format!("refresh_token={REFRESH_OLD}")));
        assert!(form.contains(&format!("client_secret={CLIENT_SECRET}")));
        assert!(!form.contains(ACCESS_OLD));
        assert_eq!(foreign.accepts(), 0);
        if issue_redirect {
            let err = result.unwrap_err();
            assert_safe(&err);
            assert_eq!(err.failure.retry_hint, Some(RetryHint::Reconcile));
            assert!(matches!(store.record(), AtomicRecord::Reserved(_)));
            assert_eq!(model_wire.accepts(), 0);
        } else {
            assert!(matches!(
                result.unwrap().collect().await.disposition,
                StreamDisposition::Completed(_)
            ));
            let traffic = http(&model_wire);
            sent(&traffic[0], ACCESS_NEW);
            assert_eq!(traffic[0].headers["x-model-only"], ["provider-setting"]);
            assert_safe(&store.record());
        }
    }
}

#[tokio::test]
async fn upgrade_success_disables_auth_replay_for_all_websocket_frames() {
    let wire = Wire::new([Action::websocket(vec![vec![ws(&json!({
        "type":"error", "status":401, "error":{"code":"invalid_token","message":RAW_ERROR}
    }))]])])
    .await;
    let exchange = Exchanger::new(Behavior::Replace, false);
    let model = responses(
        &wire,
        auth(
            &wire,
            sdk(Sdk::new(credentials(0, false)), exchange.clone()),
        ),
        true,
    );
    let admission = Admission::default();
    let outcome = run(&model, &admission, Some(true)).await.unwrap();
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Interrupted { .. }
    ));
    assert!(matches!(
        wire.traffic().as_slice(),
        [Observed::Http(_), Observed::Create(_)]
    ));
    assert_eq!(admission.calls(), 1);
    assert_eq!(exchange.calls(), 0);
    assert_safe(&outcome);
}

#[tokio::test]
async fn websocket_lane_cannot_reuse_an_older_credential_generation() {
    let upgrade = || Action::websocket(vec![vec![ws(&completed())], vec![ws(&completed())]]);
    let wire = Wire::new([upgrade(), denial(json!({})), success(), upgrade()]).await;
    let exchange = Exchanger::new(Behavior::Replace, false);
    let model = responses(
        &wire,
        auth(
            &wire,
            sdk(Sdk::new(credentials(0, false)), exchange.clone()),
        ),
        true,
    );
    assert!(matches!(
        run(&model, &Admission::default(), None)
            .await
            .unwrap()
            .disposition,
        StreamDisposition::Completed(_)
    ));
    let admission = Admission::default();
    let mut req = request_with(
        model.profile(),
        2,
        &history(),
        ProjectionOptions {
            settings: RequestSettings {
                transport: Some(Transport::Http),
                ..RequestSettings::default()
            },
            ..options()
        },
    );
    req.authorize_reuse = Some(Box::new(|_| true));
    let http_outcome = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_complete(&http_outcome, &admission, Transport::Http);
    let admission = Admission::default();
    let ws_outcome = run(&model, &admission, None).await.unwrap();
    assert_complete(&ws_outcome, &admission, Transport::WebSocket);
    let traffic = http(&wire);
    assert_eq!(traffic.len(), 4);
    sent(&traffic[0], ACCESS_OLD);
    sent(&traffic[1], ACCESS_OLD);
    sent(&traffic[2], ACCESS_NEW);
    sent(&traffic[3], ACCESS_NEW);
    assert!(traffic[3].line.starts_with("GET "));
    assert_eq!(exchange.calls(), 1);
}

#[tokio::test]
async fn token_endpoint_invalid_grant_retires_without_echoing_provider_diagnostic() {
    let token = Wire::new([Action::json_error(
        400,
        &json!({"error":"invalid_grant","error_description":format!("{REFRESH_OLD} {RAW_ERROR}"),"trace_id":"issuer-trace"}),
    )])
    .await;
    let wire = Wire::new([]).await;
    let store = Store::new(credentials(0, true), Ack::Normal);
    let owner = RotationOwner::atomic(
        scope(),
        store.clone(),
        TokenEndpoint::new(scope(), &token.http(TOKEN), true).unwrap(),
        Arc::new(BearerTokenExchange::new(Some(CLIENT_SECRET.into()), 1024).unwrap()),
        LIMIT,
    )
    .unwrap();
    let model = responses(&wire, auth(&wire, owner), false);
    let err = run(&model, &Admission::default(), None).await.unwrap_err();
    assert_eq!(err.failure.code, "oauth_reauthenticate");
    assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
    assert!(matches!(
        store.record(),
        AtomicRecord::Retired { generation: 0, .. }
    ));
    assert_safe(&err);
    assert_eq!(wire.accepts(), 0);
    assert_eq!(token.accepts(), 1);
}

#[test]
fn dropping_executor_drops_leader_but_not_its_committed_fence() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let first = runtime();
    let exchange = Exchanger::new(Behavior::Stall, false);
    let store = Store::new(credentials(0, true), Ack::Normal);
    let owner = atomic(store.clone(), exchange.clone(), Duration::from_millis(120));
    first.block_on(async {
        let wire = Wire::new([]).await;
        let model = responses(&wire, auth(&wire, owner.clone()), false);
        tokio::spawn(async move {
            let _ = run(&model, &Admission::default(), None).await;
        });
        exchange.started().await;
        assert!(matches!(store.record(), AtomicRecord::Reserved(_)));
    });
    drop(first);
    runtime().block_on(async {
        let wire = Wire::new([]).await;
        let model = responses(&wire, auth(&wire, owner), false);
        let err = tokio::time::timeout(LIMIT, run(&model, &Admission::default(), None))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.failure.retry_hint, Some(RetryHint::Reconcile));
        assert_eq!(exchange.calls(), 1);
        assert_eq!(wire.accepts(), 0);
        assert!(matches!(store.record(), AtomicRecord::Reserved(_)));
    });
}

#[tokio::test]
async fn token_reply_rejects_foreign_or_conflicting_identity_without_resolving_the_fence() {
    for claims in [
        json!({"account_id":"foreign","client_id":"other-app"}),
        json!({"issuer":"foreign"}),
        json!({"tenant":null}),
        json!({"issuer":"trusted-issuer","iss":"different-issuer"}),
    ] {
        let mut reply = json!({"access_token":ACCESS_NEW,"refresh_token":REFRESH_NEW,"expires_in":60,"token_type":"Bearer"});
        reply
            .as_object_mut()
            .unwrap()
            .extend(claims.as_object().unwrap().clone());
        for use_atomic in [true, false] {
            let token = Wire::new([Action::json_error(200, &reply)]).await;
            let wire = Wire::new([]).await;
            let atomic_store = Store::new(credentials(0, true), Ack::Normal);
            let sdk_store = Sdk::new(credentials(0, true));
            let exchange = Arc::new(BearerTokenExchange::new(None, 1024).unwrap());
            let endpoint = TokenEndpoint::new(scope(), &token.http(TOKEN), true).unwrap();
            let owner = if use_atomic {
                RotationOwner::atomic(scope(), atomic_store.clone(), endpoint, exchange, LIMIT)
            } else {
                RotationOwner::sdk_managed(scope(), sdk_store.clone(), endpoint, exchange, LIMIT)
            }
            .unwrap();
            let model = responses(&wire, auth(&wire, owner), false);
            let err = run(&model, &Admission::default(), None).await.unwrap_err();
            assert_eq!(err.failure.code, "oauth_incompatible_credentials");
            assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
            assert_safe(&err);
            if use_atomic {
                assert!(matches!(atomic_store.record(), AtomicRecord::Reserved(_)));
                assert_eq!(atomic_store.resolves.load(Ordering::SeqCst), 0);
            } else {
                let again = run(&model, &Admission::default(), None).await.unwrap_err();
                assert_eq!(again.failure.retry_hint, Some(RetryHint::Never));
                assert!(sdk_store.saves.lock().unwrap().is_empty());
            }
            assert_eq!(token.accepts(), 1);
            assert_eq!(wire.accepts(), 0);
        }
    }
}

#[tokio::test]
async fn replay_rejection_redacts_both_presented_bearers_from_error_and_budget() {
    let wire = Wire::new([
        denial(json!({})),
        denial(json!({"response":{"id":ACCESS_OLD,"model":ACCESS_NEW,"usage":{"input_tokens":0},
            "output":[{"type":"web_search_call","id":"web_search_123","status":"completed","action":{"type":"search","query":"owl"}}]}})),
    ]).await;
    let exchange = Exchanger::new(Behavior::Replace, false);
    let owner = sdk(Sdk::new(credentials(0, false)), exchange.clone());
    let model = responses(&wire, auth(&wire, owner), false);
    let admission = Admission::default();
    let err = run(&model, &admission, Some(true)).await.unwrap_err();
    assert_safe(&err);
    assert_safe(&admission.log());
    let evidence = err.evidence.unwrap();
    assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
    assert_eq!(evidence.usage.usage.counts.input_tokens, Some(0));
    assert_eq!(evidence.native_effects.len(), 1);
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(&**disposition, BudgetDisposition::Reconcile(observed) if observed == evidence.as_ref()))
    );
    assert_eq!(wire.accepts(), 2);
    assert_eq!(exchange.calls(), 1);
}

#[tokio::test]
async fn slow_access_waiter_never_sends_a_rejected_flight_snapshot() {
    for successor in [false, true] {
        let access =
            |g, token: &str| CredentialSet::new(scope(), g, fresh(), token.into(), None).unwrap();
        let wire = Wire::new([denial(json!({})), success(), success()]).await;
        let store = Sdk::new(access(0, ACCESS_OLD));
        let model = responses(
            &wire,
            auth(
                &wire,
                RotationOwner::access_only(scope(), store.clone(), LIMIT).unwrap(),
            ),
            false,
        );
        let first_admission = Admission::default();
        let slow_admission = Admission::default();
        let first = run(&model, &first_admission, None);
        let slow = run(&model, &slow_admission, None);
        tokio::pin!(first, slow);
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut slow).is_pending());
        assert_eq!(
            first.await.unwrap_err().failure.retry_hint,
            Some(RetryHint::Never)
        );
        assert_eq!(store.loads.load(Ordering::SeqCst), 1);
        if successor {
            *store.grant.lock().unwrap() = access(1, ACCESS_NEW);
            run(&model, &Admission::default(), None).await.unwrap();
            assert_complete(&slow.await.unwrap(), &slow_admission, Transport::Http);
            assert_eq!(wire.accepts(), 3);
            for request in &http(&wire)[1..] {
                sent(request, ACCESS_NEW);
            }
        } else {
            assert_eq!(
                slow.await.unwrap_err().failure.retry_hint,
                Some(RetryHint::Never)
            );
            assert_eq!(wire.accepts(), 1);
        }
        sent(&http(&wire)[0], ACCESS_OLD);
    }
}

#[tokio::test]
async fn late_rejection_never_exchanges_an_expired_successor() {
    for use_atomic in [true, false] {
        let wire = Wire::new([denial(json!({}))]).await;
        let atomic_store = Store::new(credentials(0, false), Ack::Normal);
        let sdk_store = Sdk::new(credentials(0, false));
        let exchange = Exchanger::new(Behavior::Replace, false);
        let owner = if use_atomic {
            atomic(atomic_store.clone(), exchange.clone(), LIMIT)
        } else {
            sdk(sdk_store.clone(), exchange.clone())
        };
        let model = responses(&wire, auth(&wire, owner), false);
        let mut req = request(model.profile(), 1);
        let fixture = atomic_store.clone();
        req.authorize_reuse = Some(Box::new(move |_| {
            let expired = credentials(1, true);
            if use_atomic {
                fixture.record.lock().unwrap().0 = AtomicRecord::Current {
                    credentials: expired,
                    revision: Uuid::new_v4(),
                    publication: None,
                };
            } else {
                *sdk_store.grant.lock().unwrap() = expired;
            }
            true
        }));
        let err = model
            .stream(req, &Admission::default(), CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
        assert_eq!(exchange.calls(), 0);
        assert_eq!(atomic_store.reserves.load(Ordering::SeqCst), 0);
        assert_eq!(wire.accepts(), 1);
    }
}

#[tokio::test]
async fn publication_compare_miss_adopts_independent_login() {
    let wire = Wire::new([success(), success()]).await;
    let exchange = Exchanger::new(Behavior::Replace, false);
    let store = Store::new(credentials(0, true), Ack::SuccessorBeforeResolve);
    let model = responses(
        &wire,
        auth(&wire, atomic(store.clone(), exchange.clone(), LIMIT)),
        false,
    );
    for _ in 0..2 {
        let admission = Admission::default();
        assert_complete(
            &run(&model, &admission, None).await.unwrap(),
            &admission,
            Transport::Http,
        );
    }
    assert!(
        matches!(store.record(), AtomicRecord::Current { credentials, publication: None, .. } if credentials.generation() == 1)
    );
    assert_eq!(exchange.calls(), 1);
    assert_eq!(store.resolves.load(Ordering::SeqCst), 1);
    for request in http(&wire) {
        sent(&request, ACCESS_NEW);
    }
}

#[tokio::test]
async fn ambiguous_bearer_challenges_and_error_envelopes_never_prove_pre_dispatch() {
    const CHALLENGE: &str = "Bearer error=\"invalid_token\"";
    for (challenge, body) in [
        (
            r#"Bearer realm="a", Realm="b", error="invalid_token""#,
            r#"{"error":"invalid_token"}"#,
        ),
        (CHALLENGE, r#"["invalid_token"]"#),
        (CHALLENGE, r#"{"error":["invalid_token"]}"#),
        (
            CHALLENGE,
            r#"{"error":["invalid_token",null,null,null,null,null]}"#,
        ),
        (
            CHALLENGE,
            r#"{"error":"invalid_token","error":"invalid_token"}"#,
        ),
    ] {
        let wire = Wire::new([Action::Http {
            status: 401,
            headers: vec![("www-authenticate".into(), challenge.into())],
            chunks: vec![body.into()],
        }])
        .await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let model = responses(
            &wire,
            auth(
                &wire,
                sdk(Sdk::new(credentials(0, false)), exchange.clone()),
            ),
            false,
        );
        let admission = Admission::default();
        let err = run(&model, &admission, Some(true)).await.unwrap_err();
        let evidence = err.evidence.unwrap();
        assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(&**disposition, BudgetDisposition::Reconcile(_)))
        );
        assert_eq!(exchange.calls(), 0);
        assert_eq!(wire.accepts(), 1);
    }
}

#[tokio::test]
async fn malformed_token_error_never_retires_the_reserved_grant() {
    for body in [
        r#"["invalid_grant"]"#,
        r#"{"error":"invalid_grant","error":"invalid_grant"}"#,
        r#"{"error":"invalid_grant","error_description":"a","error_description":"b"}"#,
    ] {
        let token = Wire::new([Action::Http {
            status: 400,
            headers: vec![],
            chunks: vec![body.into()],
        }])
        .await;
        let wire = Wire::new([]).await;
        let store = Store::new(credentials(0, true), Ack::Normal);
        let owner = RotationOwner::atomic(
            scope(),
            store.clone(),
            TokenEndpoint::new(scope(), &token.http(TOKEN), true).unwrap(),
            Arc::new(BearerTokenExchange::new(None, 1024).unwrap()),
            LIMIT,
        )
        .unwrap();
        let model = responses(&wire, auth(&wire, owner), false);
        let err = run(&model, &Admission::default(), None).await.unwrap_err();
        assert_eq!(err.failure.retry_hint, Some(RetryHint::Reconcile));
        assert!(matches!(store.record(), AtomicRecord::Reserved(_)));
        assert_eq!(store.resolves.load(Ordering::SeqCst), 0);
        assert_eq!(wire.accepts(), 0);
        assert_eq!(token.accepts(), 1);
    }
}

#[tokio::test]
async fn token_reply_accepts_github_google_and_oidc_extensions() {
    for (extension, refresh) in [
        (
            json!({"refresh_token_expires_in":15_897_600,"expires_in":28_800,"refresh_token":REFRESH_NEW}),
            REFRESH_NEW,
        ),
        (
            json!({"id_token":"opaque-oidc-id-token","expires_in":3600,"refresh_token":null}),
            REFRESH_OLD,
        ),
        (
            json!({"ext_expires_in":3600,"foci":"1","session_state":"session"}),
            REFRESH_OLD,
        ),
    ] {
        let mut reply = json!({"access_token": ACCESS_NEW, "token_type":"bearer"});
        reply
            .as_object_mut()
            .unwrap()
            .extend(extension.as_object().unwrap().clone());
        let token = Wire::new([Action::json_error(200, &reply)]).await;
        let wire = Wire::new([success()]).await;
        let store = Store::new(credentials(0, true), Ack::Normal);
        let target = TokenEndpoint::new(scope(), &token.http(TOKEN), true).unwrap();
        let exchange = Arc::new(BearerTokenExchange::new(None, 1024).unwrap());
        let owner = RotationOwner::atomic(scope(), store.clone(), target, exchange, LIMIT).unwrap();
        let model = responses(&wire, auth(&wire, owner), false);
        assert!(matches!(
            run(&model, &Admission::default(), None)
                .await
                .unwrap()
                .disposition,
            StreamDisposition::Completed(_)
        ));
        sent(&http(&wire)[0], ACCESS_NEW);
        let AtomicRecord::Current {
            credentials: saved, ..
        } = store.record()
        else {
            panic!("replacement was not published");
        };
        assert_eq!(saved.refresh_token(), Some(refresh));
    }
}

#[tokio::test]
async fn bearer_401_allows_quoted_commas_unknown_params_and_gateway_fields() {
    let challenge = concat!(
        "Bearer",
        r#" realm="model, east", error=invalid_token, charset="UTF-8", error_description="quoted \"token\", expired""#
    );
    let body = json!({"status":401,"request_id":"gateway-1","detail":"expired","error":{"code":"invalid_token","gateway":"edge"}});
    let wire = Wire::new([
        Action::Http {
            status: 401,
            headers: vec![("www-authenticate".into(), challenge.into())],
            chunks: vec![Segment::Data(body.to_string().into_bytes())],
        },
        success(),
    ])
    .await;
    let exchange = Exchanger::new(Behavior::Replace, false);
    let model = responses(
        &wire,
        auth(
            &wire,
            sdk(Sdk::new(credentials(0, false)), exchange.clone()),
        ),
        false,
    );
    let result = run(&model, &Admission::default(), Some(true))
        .await
        .unwrap();
    assert!(matches!(
        result.disposition,
        StreamDisposition::Completed(_)
    ));
    assert_eq!(exchange.calls(), 1);
    assert_eq!(wire.accepts(), 2);
}

#[tokio::test]
async fn oauth_selects_all_bearer_challenges_and_rejects_nested_consumption_evidence() {
    let invalid = r#"Bearer error="invalid_token""#;
    let nested = r#"{"error":{"code":"invalid_token","details":{"usage":{"input_tokens":3}}}}"#;
    let safe = r#"{"error":{"code":"invalid_token","details":[]}}"#;
    for (headers, body, refreshes, attributable) in [
        (vec!["DPoP", invalid], safe, true, false),
        (
            vec![r#"DPoP algs="ES256", Bearer error="invalid_token""#],
            safe,
            true,
            false,
        ),
        (
            vec![invalid, r#"Bearer error="insufficient_scope""#],
            safe,
            false,
            false,
        ),
        (vec![invalid, "Bearer error="], safe, false, false),
        (vec![invalid, invalid], safe, true, false),
        (vec![invalid], nested, false, false),
        (
            vec![invalid],
            r#"{"response_id":"resp_401","usage":{"input_tokens":3},"error":{"code":"invalid_token","details":{"usage":{"input_tokens":3}}}}"#,
            false,
            true,
        ),
    ] {
        let mut actions = vec![Action::Http {
            status: 401,
            headers: headers
                .into_iter()
                .map(|value| ("www-authenticate".into(), value.into()))
                .collect(),
            chunks: vec![body.into()],
        }];
        if refreshes {
            actions.push(success());
        }
        let wire = Wire::new(actions).await;
        let exchange = Exchanger::new(Behavior::Replace, false);
        let model = responses(
            &wire,
            auth(
                &wire,
                sdk(Sdk::new(credentials(0, false)), exchange.clone()),
            ),
            false,
        );
        let result = run(&model, &Admission::default(), Some(true)).await;
        if refreshes {
            assert!(matches!(
                result.unwrap().disposition,
                StreamDisposition::Completed(_)
            ));
        } else {
            let evidence = result.unwrap_err().evidence.unwrap();
            assert_ne!(evidence.dispatch, DispatchEvidence::NotDispatched);
            if attributable {
                assert_eq!(evidence.usage.usage.counts.input_tokens, Some(3));
                assert_eq!(evidence.provider_response_id.as_deref(), Some("resp_401"));
            }
        }
        assert_eq!(exchange.calls(), usize::from(refreshes));
        assert_eq!(wire.accepts(), 1 + usize::from(refreshes));
    }
}
