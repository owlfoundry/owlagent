mod common;

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use owlagent_core::{
    Annotations, BlobIntegrity, BlobRef, BytesValue, CallArguments, CallDisposition, CallKey,
    Content, InputId, InputKey, InputSource, MediaSource, Message, ModelRequest, ModelResponse,
    NativeToolCallPart, NativeToolResultPart, OpaqueReplayArtifact, PartRange,
    PrivateReasoningPart, ReasoningTextKind, RequestPart, ResponseId, ResponsePart, ResponseStatus,
    ThoughtSignaturePart, ToolCallPart, ToolReturnPart,
};
use owlagent_model::{
    HeaderPolicy, ModelProfile, ModelProfileOverride, ModelSelector, ProjectionOptions,
    ProviderCatalog, ReplayRequirements, Support, ToolDefinition, prepare,
    testing::fixture_profile,
};
use serde_json::json;

use common::{failure, history, options};

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise the route and capability matrix"
)]
fn reasoning_modes_and_service_tiers_are_route_specific() {
    use owlagent_model::ReasoningMode;

    let request = |adapter: &str,
                   family: &str,
                   host: &str,
                   model: &str,
                   tier: Option<&str>,
                   mode,
                   support| {
        let mut profile = fixture_profile();
        profile.route.origin.adapter = adapter.into();
        profile.route.origin.api_family = family.into();
        profile.route.origin.endpoint_or_deployment = format!("https://{host}/v1");
        profile.route.origin.model = Some(model.into());
        profile.route.model_id = model.into();
        profile.capabilities.reasoning_mode_control = support;
        let mut options = options();
        options.settings.service_tier = tier.map(str::to_owned);
        options.settings.reasoning_mode = mode;
        prepare(&history(), &profile, options)
            .map(|_| ())
            .map_err(|failure| failure.code)
    };
    for (adapter, family, host, model, tier) in [
        (
            "openai",
            "responses",
            "api.openai.com",
            "gpt-6.2-sol",
            "ultrafast",
        ),
        ("openai", "chat", "api.openai.com", "gpt-6.2-sol", "fast"),
        (
            "google",
            "google-gla",
            "generativelanguage.googleapis.com",
            "gemini",
            "priority",
        ),
        (
            "anthropic",
            "anthropic-messages",
            "api.anthropic.com",
            "claude-opus-5",
            "fast",
        ),
    ] {
        assert_eq!(
            request(
                adapter,
                family,
                host,
                model,
                Some(tier),
                None,
                Support::Unknown
            ),
            Ok(())
        );
        assert_eq!(
            request(
                adapter,
                family,
                host,
                model,
                Some("not-a-tier"),
                None,
                Support::Unknown
            )
            .unwrap_err(),
            "invalid_service_tier"
        );
    }
    assert_eq!(
        request(
            "openai",
            "responses",
            "api.openai.com",
            "gpt-6.2-sol",
            None,
            Some(ReasoningMode::Pro),
            Support::Yes
        ),
        Ok(())
    );
    for (family, host, support) in [
        ("codex", "chatgpt.com", Support::Yes),
        ("responses", "api.openai.com", Support::Unknown),
        ("responses", "api.openai.com:8443", Support::Yes),
        ("responses", "proxy.example", Support::Yes),
    ] {
        assert_eq!(
            request(
                "openai",
                family,
                host,
                "gpt-6.2-sol",
                None,
                Some(ReasoningMode::Standard),
                support
            )
            .unwrap_err(),
            "unsupported_reasoning_mode"
        );
    }
    assert_eq!(
        request(
            "openai",
            "responses",
            "api.openai.com:8443",
            "gpt-6.2-sol",
            Some("ultrafast"),
            None,
            Support::Yes
        )
        .unwrap_err(),
        "unsupported_service_tier"
    );
    assert_eq!(
        request(
            "openai",
            "chat",
            "api.openai.com",
            "gpt-6.2-sol",
            Some("ultrafast"),
            None,
            Support::Yes
        )
        .unwrap_err(),
        "invalid_service_tier"
    );
}

#[test]
fn catalog_scope_dialect_and_authority_resolve_exactly() {
    let mut catalog = ProviderCatalog::default();
    let profile = fixture_profile();
    catalog.insert(&profile, ["alias".into()]).unwrap();
    let by_alias = ModelSelector {
        scope: profile.route.scope.clone(),
        dialect: profile.route.dialect.clone(),
        id: "alias".into(),
    };
    let mut conflicting = profile.clone();
    conflicting.route.model_id = "alias".into();
    assert_eq!(
        catalog
            .insert(&conflicting, ["not-inserted".into()])
            .unwrap_err()
            .code,
        "model_alias_conflict"
    );
    assert_eq!(
        catalog.resolve(&by_alias, None, None, &|_| true).unwrap(),
        profile
    );
    assert_eq!(
        catalog
            .resolve(&by_alias, None, None, &|_| false)
            .unwrap_err()
            .code,
        "unauthorized_model"
    );
    assert_eq!(
        catalog
            .resolve(
                &by_alias,
                None,
                Some(&|_| Err(failure("refused_by_resolver"))),
                &|_| true
            )
            .unwrap_err()
            .code,
        "refused_by_resolver"
    );
    let wrong = ModelSelector {
        dialect: "other".into(),
        ..by_alias.clone()
    };
    assert_eq!(
        catalog
            .resolve(&wrong, None, Some(&|_| Ok(profile.clone())), &|_| true)
            .unwrap_err()
            .code,
        "invalid_model_route"
    );
    assert_eq!(
        catalog
            .resolve(&wrong, None, None, &|_| true)
            .unwrap_err()
            .code,
        "unknown_model"
    );
    assert_eq!(
        catalog
            .resolve(
                &by_alias,
                Some(&profile),
                Some(&|_| panic!("concrete Model wins")),
                &|_| true
            )
            .unwrap(),
        profile
    );
    assert!(
        catalog
            .resolve(
                &ModelSelector {
                    id: "not-inserted".into(),
                    ..by_alias
                },
                None,
                None,
                &|_| true
            )
            .is_err()
    );
}

#[test]
fn strict_and_deferred_functions_require_explicit_capability_and_activation() {
    use owlagent_model::{Deferral, Strictness, ToolChoice};

    let mut profile = fixture_profile();
    profile.capabilities.function_tools = Support::Yes;
    profile.capabilities.strict_tools = Support::Unknown;
    profile.capabilities.defer_standalone = Support::Yes;
    profile.capabilities.tool_choice = Support::Yes;
    let mut plan = options();
    plan.tools.push(ToolDefinition::Function {
        name: "lookup".into(),
        description: Some("Find a record.".into()),
        input_schema: json!({"type":"object"}),
        strict: Strictness::Required,
        defer_loading: true,
    });
    let history = history();
    assert_eq!(
        prepare(&history, &profile, plan.clone()).unwrap_err().code,
        "unsupported_strict_tools"
    );
    profile.capabilities.strict_tools = Support::Yes;
    assert_eq!(
        prepare(&history, &profile, plan.clone()).unwrap_err().code,
        "inactive_deferred_tool"
    );
    plan.settings.deferral = Some(Deferral::Standalone);
    plan.settings.tool_choice = Some(ToolChoice::Named("lookup".into()));
    assert_eq!(
        prepare(&history, &profile, plan.clone()).unwrap_err().code,
        "inactive_deferred_tool"
    );
    plan.settings.tool_choice = None;
    assert_eq!(
        prepare(&history, &profile, plan.clone()).unwrap().tools(),
        plan.tools
    );
}

#[test]
fn authoritative_support_and_host_narrowing_are_distinct() {
    let route = fixture_profile().route;
    let profile = ModelProfile::new(
        route,
        &ModelProfileOverride {
            output_limit: Some(200),
            function_tools: Some(Support::No),
            image_mime: Some(BTreeSet::from(["image/png".into(), "image/jpeg".into()])),
            ..ModelProfileOverride::default()
        },
        &ModelProfileOverride {
            output_limit: Some(300),
            function_tools: Some(Support::Yes),
            ..ModelProfileOverride::default()
        },
    );
    assert_eq!(profile.capabilities.output_limit, Some(300));
    assert_eq!(profile.capabilities.function_tools, Support::Yes);
    let narrow = profile.narrowed(&ModelProfileOverride {
        media_url: Some(Support::Yes),
        audio_mime: Some(BTreeSet::from(["audio/wav".into()])),
        image_mime: Some(BTreeSet::from(["image/png".into(), "image/webp".into()])),
        output_limit: Some(250),
        function_tools: Some(Support::No),
        ..ModelProfileOverride::default()
    });
    assert_eq!(narrow.capabilities.media_url, Support::Unknown);
    assert_eq!(narrow.capabilities.audio_mime, None);
    assert_eq!(
        narrow.capabilities.image_mime,
        Some(BTreeSet::from(["image/png".into()]))
    );
    assert_eq!(narrow.capabilities.output_limit, Some(250));
    let tool = ToolDefinition::Function {
        name: "search".into(),
        input_schema: json!({}),
        description: None,
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    };
    assert_eq!(
        prepare(
            &history(),
            &narrow,
            ProjectionOptions {
                tools: vec![tool],
                ..options()
            }
        )
        .unwrap_err()
        .code,
        "unsupported_function_tools"
    );

    let mut history = history();
    let request = |source| {
        Message::Request(ModelRequest {
            parts: vec![RequestPart::UserInput {
                input: InputKey {
                    source: InputSource::new("user"),
                    input_id: InputId::new("input"),
                },
                content: vec![Content::Image {
                    media_type: "image/png".into(),
                    source,
                    detail: None,
                }],
                annotations: Annotations::new(),
            }],
            annotations: Annotations::new(),
        })
    };
    history.messages.push(request(MediaSource::Url(
        "https://invalid.example/asset".into(),
    )));
    assert_eq!(
        prepare(&history, &narrow, options()).unwrap_err().code,
        "unsupported_media_url"
    );
    history.messages[0] = request(MediaSource::Bytes(BytesValue::Ref(BlobRef {
        locator: "priv-scope".into(),
        expected_len: 12,
        integrity: BlobIntegrity::Sha256(String::new()),
    })));
    assert_eq!(
        prepare(&history, &narrow, options()).unwrap_err().code,
        "unresolved_content"
    );
}

fn private(bytes: &'static [u8]) -> BytesValue {
    BytesValue::Inline(Bytes::from_static(bytes))
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one original response exercises linked and independent groups"
)]
fn replay_drops_incompatible_dependency_closure_and_remaps_independent_ranges() {
    let mut current = fixture_profile();
    current.route.origin.account = Some("new-account".into());
    current.route.origin.session = Some("new-session".into());
    current.capabilities.native_tools = Support::Yes;
    current.capabilities.native_tool_kinds = Some(BTreeSet::from(["search".into()]));
    let now = current.route.origin.clone();
    let mut prior = now.clone();
    prior.account = Some("old-account".into());
    prior.session = Some("old-session".into());
    let id = ResponseId::new("r2");
    let key = |ordinal| CallKey {
        response_id: id.clone(),
        ordinal,
    };
    let native = NativeToolCallPart {
        key: key(0),
        origin: prior.clone(),
        provider_call_id: "x".into(),
        kind: "search".into(),
        payload: json!({}),
        annotations: Annotations::new(),
    };
    let result = NativeToolResultPart {
        call_key: key(0),
        origin: prior.clone(),
        provider_call_id: "x".into(),
        payload: json!({}),
        annotations: Annotations::new(),
    };
    let call = ToolCallPart {
        key: key(1),
        provider_call_id: Some("fx".into()),
        tool_name: "lookup".into(),
        arguments: Some(CallArguments::Json(json!({"keep": true}))),
        annotations: Annotations::new(),
    };
    let answer = Message::Request(ModelRequest {
        parts: vec![RequestPart::ToolReturn(ToolReturnPart {
            call: key(1),
            disposition: CallDisposition::Returned,
            content: vec![Content::Text("reply".into())],
            annotations: Annotations::new(),
        })],
        annotations: Annotations::new(),
    });
    let response = ModelResponse {
        id: id.clone(),
        provider_response_id: Some("old-locator".into()),
        status: ResponseStatus::Accepted,
        parts: vec![
            ResponsePart::Content(Content::Text("keep".into())),
            ResponsePart::PrivateReasoning(PrivateReasoningPart {
                origin: now.clone(),
                payload: BytesValue::Ref(BlobRef {
                    locator: "blob-private".into(),
                    expected_len: 14,
                    integrity: BlobIntegrity::Sha256(String::new()),
                }),
                annotations: Annotations::new(),
            }),
            ResponsePart::ThoughtSignature(ThoughtSignaturePart {
                origin: now.clone(),
                signature: private(b"secret-signature"),
                associated_parts: PartRange { start: 1, end: 2 },
                annotations: Annotations::new(),
            }),
            ResponsePart::OpaqueReplayArtifact(OpaqueReplayArtifact {
                origin: now.clone(),
                kind: "depends-on-signature".into(),
                payload: private(b"secret-opaque"),
                associated_parts: PartRange { start: 2, end: 3 },
                annotations: Annotations::new(),
            }),
            ResponsePart::NativeToolCall(native),
            ResponsePart::NativeToolResult(result),
            ResponsePart::ToolCall(call),
            ResponsePart::Reasoning {
                kind: ReasoningTextKind::Summary,
                text: "portable".into(),
                provenance: "provider".into(),
                annotations: Annotations::new(),
            },
            ResponsePart::Content(Content::Text("signed-now".into())),
            ResponsePart::ThoughtSignature(ThoughtSignaturePart {
                origin: now,
                signature: private(b"retain-but-redact"),
                associated_parts: PartRange { start: 8, end: 9 },
                annotations: Annotations::new(),
            }),
        ],
        annotations: Annotations::new(),
    };
    let mut history = history();
    history.messages = vec![Message::Response(response), answer.clone()];
    let snapshot = history.clone();
    let replay = ReplayRequirements {
        response_origins: BTreeMap::from([(id.clone(), prior)]),
        required_parts: BTreeMap::new(),
    };
    let prepared = prepare(
        &history,
        &current,
        ProjectionOptions {
            replay: replay.clone(),
            ..options()
        },
    )
    .unwrap();
    let Message::Response(projected) = &prepared.history().messages[0] else {
        panic!("response preserved");
    };
    let [
        ResponsePart::Content(Content::Text(first)),
        ResponsePart::ToolCall(call),
        ResponsePart::Reasoning {
            kind: ReasoningTextKind::Summary,
            ..
        },
        ResponsePart::Content(Content::Text(_)),
        ResponsePart::ThoughtSignature(retained),
    ] = projected.parts.as_slice()
    else {
        panic!("wrong projection shape");
    };
    assert_eq!(first, "keep");
    assert_eq!(call.key, key(1));
    assert_eq!(call.provider_call_id, None);
    assert_eq!(
        call.arguments,
        Some(CallArguments::Json(json!({"keep": true})))
    );
    assert_eq!(projected.provider_response_id, None);
    assert_eq!(retained.associated_parts, PartRange { start: 3, end: 4 });
    assert_eq!(prepared.history().messages[1], answer);
    assert_eq!(history, snapshot);
    let diagnostics = format!("{history:?} {projected:?} {prepared:?}");
    for secret in [
        "secret-private",
        "secret-signature",
        "secret-opaque",
        "retain-but-redact",
    ] {
        assert!(!diagnostics.contains(secret));
    }
    let required = ReplayRequirements {
        required_parts: BTreeMap::from([(id, BTreeSet::from([3]))]),
        ..replay
    };
    assert_eq!(
        prepare(
            &history,
            &current,
            ProjectionOptions {
                replay: required,
                ..options()
            }
        )
        .unwrap_err()
        .code,
        "required_replay_unavailable"
    );
}

#[test]
fn projection_omits_optional_raw_reasoning_and_rejects_required_raw_reasoning() {
    let profile = fixture_profile();
    let mut history = history();
    let id = ResponseId::new("prior");
    let answer = ResponsePart::Content(Content::Text("answer".into()));
    history.messages.push(Message::Response(ModelResponse {
        id: id.clone(),
        provider_response_id: None,
        status: ResponseStatus::Accepted,
        parts: vec![
            ResponsePart::Reasoning {
                kind: ReasoningTextKind::Raw,
                text: "raw reasoning".into(),
                provenance: "adapter".into(),
                annotations: Annotations::new(),
            },
            answer.clone(),
        ],
        annotations: Annotations::new(),
    }));
    let prepared = prepare(&history, &profile, options()).unwrap();
    let Message::Response(projected) = &prepared.history().messages[0] else {
        panic!("response preserved");
    };
    assert_eq!(projected.parts, [answer]);
    assert_eq!(
        prepare(
            &history,
            &profile,
            ProjectionOptions {
                replay: ReplayRequirements {
                    required_parts: BTreeMap::from([(id, BTreeSet::from([0]))]),
                    ..ReplayRequirements::default()
                },
                ..options()
            }
        )
        .unwrap_err()
        .code,
        "required_replay_unavailable"
    );
}

#[test]
fn request_header_merges_are_case_insensitive_and_never_override_credentials() {
    let policy = HeaderPolicy {
        defaults: BTreeMap::from([("X-Optional".into(), "initial".into())]),
        allowlisted: BTreeSet::from([
            "x-optional".into(),
            "authorization".into(),
            "x-account".into(),
        ]),
        protected: BTreeSet::from(["X-Account".into()]),
    };
    let allowed = prepare(
        &history(),
        &fixture_profile(),
        ProjectionOptions {
            header_policy: policy.clone(),
            request_headers: BTreeMap::from([("X-OPTIONAL".into(), "override".into())]),
            ..options()
        },
    )
    .unwrap();
    assert_eq!(allowed.headers()["x-optional"], "override");
    assert_eq!(policy.defaults["X-Optional"], "initial");
    for name in ["AUTHORIZATION", "x-account", "x-unlisted"] {
        let error = prepare(
            &history(),
            &fixture_profile(),
            ProjectionOptions {
                header_policy: policy.clone(),
                request_headers: BTreeMap::from([(name.into(), "request".into())]),
                ..options()
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "protected_model_header");
    }
}
