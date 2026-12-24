use std::{collections::BTreeMap, sync::Arc};

use base64::{Engine as _, engine::general_purpose::STANDARD};

use owlagent_core::{BytesValue, CanonicalHistory, Content, MediaSource, PartRange, ResponsePart};
use owlagent_model::{
    CacheTtl, FinishReason, OutputRequirement, ProjectionOptions, PromptCacheConfig,
    ResponseCandidate,
    adapters::{
        AuthSource, StaticApiKey,
        anthropic::{AnthropicMessages, MessagesOptions},
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent, GoogleSchema},
    },
};
use serde_json::json;

use super::{
    common::{Admission, history, options},
    openai::{accepted, candidate, dialog, profile, returns, run, settled, tool, user},
    replay::{Replay, limits},
    schema::KEY,
    snapshots,
};

fn key(header: &str) -> Arc<dyn AuthSource> {
    Arc::new(
        StaticApiKey::header(header, KEY)
            .unwrap()
            .with_account("fixture"),
    )
}

fn retain(candidate: &ResponseCandidate, h: &mut CanonicalHistory, plan: &mut ProjectionOptions) {
    h.messages.push(accepted(
        candidate.id.clone(),
        candidate.metadata.provider_response_id.clone(),
        candidate.parts.clone(),
    ));
    h.messages.push(returns(&candidate.parts));
    plan.replay
        .response_origins
        .insert(candidate.id.clone(), candidate.metadata.origin.clone());
}

pub async fn signed_tool_cache(case: &str) {
    let cassette = super::load(case);
    let cache_sites = snapshots::cache_sites(&cassette);
    let fixture = Replay::start(cassette).await;
    let model = AnthropicMessages::bind(
        profile("anthropic", "messages", "claude-fixture", "system"),
        Some(&fixture.http("")),
        MessagesOptions {
            prompt_cache: PromptCacheConfig::all(CacheTtl::FiveMinutes),
            ..MessagesOptions::default()
        },
        &fixture.policy(),
        limits(),
        key("x-api-key"),
    )
    .unwrap();
    let mut history = dialog();
    let mut plan = options();
    plan.tools = vec![tool("lookup")];
    plan.instructions.push(
        owlagent_model::TransientInstruction::text("Fixture system instruction.")
            .with_role("system"),
    );
    let admission = Admission::default();
    let (first, first_snap) = run(&model, 1, &history, plan.clone(), &admission)
        .await
        .unwrap();
    let first = candidate(&first);
    assert!(matches!(
        &first.parts[..],
        [
            ResponsePart::PrivateReasoning(_),
            ResponsePart::ThoughtSignature(signature),
            ResponsePart::ToolCall(_)
        ] if signature.associated_parts == (PartRange {start: 0, end: 1})
    ));
    assert_eq!(first.usage.counts.cache_write_tokens, Some(20));
    retain(first, &mut history, &mut plan);
    let (second, second_snap) = run(&model, 2, &history, plan, &admission).await.unwrap();
    assert_eq!(candidate(&second).usage.counts.cache_read_tokens, Some(20));
    settled(&admission, 2);
    assert_eq!(fixture.finish().await.unwrap(), 2);
    insta::assert_json_snapshot!(
        "anthropic_signed_tool_cache",
        json!({"cache_sites":cache_sites,"turns":[first_snap,second_snap]})
    );
}

fn google(fixture: &Replay, vertex: bool) -> GoogleGenerateContent {
    let (deployment, opts, auth) = if vertex {
        (
            GoogleDeployment::Vertex {
                project: "fixture-project".into(),
                location: "global".into(),
            },
            GenerateContentOptions {
                schema: GoogleSchema::ResponseJsonSchema,
                vertex_headers: BTreeMap::from([(
                    "x-vertex-ai-llm-shared-request-type".into(),
                    "flex".into(),
                )]),
                ..GenerateContentOptions::default()
            },
            Arc::new(StaticApiKey::new(KEY).unwrap().with_account("fixture"))
                as Arc<dyn AuthSource>,
        )
    } else {
        (
            GoogleDeployment::GenerativeLanguage,
            GenerateContentOptions::default(),
            key("x-goog-api-key"),
        )
    };
    GoogleGenerateContent::bind(
        profile(
            "google",
            if vertex {
                "google-vertex"
            } else {
                "google-gla"
            },
            "gemini-fixture",
            "system",
        ),
        deployment,
        Some(&fixture.http("")),
        opts,
        &fixture.policy(),
        limits(),
        auth,
    )
    .unwrap()
}

pub async fn gla_signed(case: &str) {
    let fixture = super::replay(case).await;
    let model = google(&fixture, false);
    let mut h = dialog();
    let mut plan = options();
    plan.tools = vec![tool("lookup")];
    let admission = Admission::default();
    let (first, first_snap) = run(&model, 1, &h, plan.clone(), &admission).await.unwrap();
    let first = candidate(&first);
    assert_eq!(first.finish_reason, FinishReason::ToolRequest);
    assert!(
        matches!(&first.parts[..], [ResponsePart::ToolCall(a), ResponsePart::ThoughtSignature(s1), ResponsePart::ToolCall(b), ResponsePart::ThoughtSignature(s2)]
        if a.tool_name == b.tool_name && a.provider_call_id != b.provider_call_id && s1.signature != s2.signature
        && s1.associated_parts == (PartRange {start: 0, end: 1}) && s2.associated_parts == (PartRange {start: 2, end: 3}))
    );
    retain(first, &mut h, &mut plan);
    let (second, second_snap) = run(&model, 2, &h, plan, &admission).await.unwrap();
    assert_eq!(candidate(&second).finish_reason, FinishReason::Stop);
    settled(&admission, 2);
    assert_eq!(fixture.finish().await.unwrap(), 2);
    insta::assert_json_snapshot!("google_gla_signed", [first_snap, second_snap]);
}

pub async fn vertex_media(case: &str) {
    let fixture = super::replay(case).await;
    let model = google(&fixture, true);
    let mut h = history();
    // A static 1×1 PNG exercises inline media without fetching anything.
    let image = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGMwTpv5HwAENAIyWy0K4AAAAABJRU5ErkJggg==").unwrap();
    h.messages.push(user(
        "image",
        vec![Content::Image {
            media_type: "image/png".into(),
            source: MediaSource::Bytes(BytesValue::Inline(image.into())),
            detail: None,
        }],
    ));
    let mut plan = options();
    plan.output = OutputRequirement::Native {
        schema: Some(json!({"type":"object","properties":{"answer":{"type":"integer"}}})),
    };
    let admission = Admission::default();
    let (result, snap) = run(&model, 1, &h, plan, &admission).await.unwrap();
    let candidate = candidate(&result);
    assert_eq!(candidate.usage.counts.output_tokens, Some(15));
    assert_eq!(
        candidate.metadata.service_tier.as_ref().unwrap().as_str(),
        "priority"
    );
    settled(&admission, 1);
    assert_eq!(fixture.finish().await.unwrap(), 1);
    insta::assert_json_snapshot!("google_vertex_media", snap);
}
