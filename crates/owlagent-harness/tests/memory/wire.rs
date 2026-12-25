use std::{sync::Arc, time::Duration};

use owlagent_core::{ContributionKey, ModelAttemptId, ResponseId, RunId, UsageId, UsageRecordId};
use owlagent_harness::testing::TestHost;
use owlagent_model::{
    CancellationToken, GenerationBinding, GenerationLimits, GenerationPath, Model,
    ModelStreamRequest, NewGenerationReason, PreparedModelRequest, ProjectionOptions,
    RequestSettings, Support,
    adapters::{
        EndpointPolicy, StaticApiKey, TransportLimits,
        anthropic::{AnthropicMessages, MessagesOptions},
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
        openai::{OpenAiResponses, ResponsesOptions},
    },
    prepare,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::TcpListener,
    time::timeout,
};

#[derive(Clone, Copy, Debug)]
enum Provider {
    OpenAi,
    Anthropic,
    Google,
}

pub(super) async fn assert_file_conflicts(request: &PreparedModelRequest, version: &str) {
    for provider in [Provider::OpenAi, Provider::Anthropic, Provider::Google] {
        let wire = capture(request, provider).await;
        let failures: Vec<_> = tool_payloads(&wire, provider)
            .into_iter()
            .filter(|result| result.get("code").is_some())
            .collect();
        assert_eq!(failures.len(), 3, "{provider:?}: {wire}");
        for result in &failures[..2] {
            assert_eq!(result["failed"], true);
            assert_eq!(result["code"], "read_conflict");
            assert_eq!(result["path"], "a.md");
            assert_eq!(result["current"]["entry"]["version"], version);
            assert_eq!(result["current"]["text"], "external-v2");
        }
        assert_eq!(
            failures[2],
            json!({"code": "memory_invalid_reference", "failed": true})
        );
    }
}

async fn capture(request: &PreparedModelRequest, provider: Provider) -> Value {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let policy = EndpointPolicy {
        allow_loopback_cleartext: true,
        private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
        ..Default::default()
    };
    let limits = TransportLimits::default();
    let mut profile = request.profile().clone();
    profile.route.origin.account = Some("static".into());
    profile.capabilities.http = Support::Yes;
    let model: Arc<dyn Model> = match provider {
        Provider::OpenAi => Arc::new(
            OpenAiResponses::bind(
                profile,
                &format!("{base}/v1/responses"),
                ResponsesOptions::default(),
                &policy,
                limits,
                Arc::new(StaticApiKey::new("test-key").unwrap()),
            )
            .unwrap(),
        ),
        Provider::Anthropic => Arc::new(
            AnthropicMessages::bind(
                profile,
                Some(&base),
                MessagesOptions::default(),
                &policy,
                limits,
                Arc::new(StaticApiKey::header("x-api-key", "test-key").unwrap()),
            )
            .unwrap(),
        ),
        Provider::Google => Arc::new(
            GoogleGenerateContent::bind(
                profile,
                GoogleDeployment::GenerativeLanguage,
                Some(&base),
                GenerateContentOptions::default(),
                &policy,
                limits,
                Arc::new(StaticApiKey::header("x-goog-api-key", "test-key").unwrap()),
            )
            .unwrap(),
        ),
    };
    let host = TestHost::new(model.clone()).with_local_network();
    let profile = model.profile();
    let prepared = prepare(
        request.history(),
        profile,
        ProjectionOptions {
            requested_id: profile.route.model_id.clone(),
            instructions: request.instructions().to_vec(),
            tools: request.tools().to_vec(),
            settings: RequestSettings {
                max_output_tokens: Some(128),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let dispatch = model.stream(
        ModelStreamRequest {
            prepared,
            binding: GenerationBinding {
                run: RunId::new("wire-run"),
                attempt: ModelAttemptId::new("wire-attempt"),
                response: ResponseId::new("wire-response"),
                route: profile.route.clone(),
                contribution: ContributionKey {
                    usage_id: UsageId::new("wire-usage"),
                    record_id: UsageRecordId::new("wire-record"),
                    response_ordinal: 0,
                },
            },
            path: GenerationPath::NewGeneration(NewGenerationReason::Primary),
            limits: GenerationLimits::default(),
            authorize_reuse: None,
        },
        &host,
        CancellationToken::new(),
    );
    timeout(Duration::from_secs(3), async {
        tokio::select! {
            wire = read_wire(listener) => wire,
            result = dispatch => panic!("{provider:?} finished before sending a request: {result:?}"),
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{provider:?} did not send a request"))
}

async fn read_wire(listener: TcpListener) -> Value {
    let (socket, _) = listener.accept().await.unwrap();
    let mut socket = BufReader::new(socket);
    let mut length = None;
    loop {
        let mut line = String::new();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.split_once(':')
            && key.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut body = vec![0; length.unwrap()];
    socket.read_exact(&mut body).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn tool_payloads(wire: &Value, provider: Provider) -> Vec<Value> {
    match provider {
        Provider::OpenAi => wire["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "function_call_output")
            .map(|item| serde_json::from_str(item["output"][0]["text"].as_str().unwrap()).unwrap())
            .collect(),
        Provider::Anthropic => wire["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap())
            .filter(|item| item["type"] == "tool_result" && item["is_error"] == true)
            .map(|item| serde_json::from_str(item["content"][1]["text"].as_str().unwrap()).unwrap())
            .collect(),
        Provider::Google => wire["contents"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["parts"].as_array().unwrap())
            .map(|item| &item["functionResponse"]["response"])
            .filter(|response| response["status"] == "failed")
            .map(|response| response["output"][0].clone())
            .collect(),
    }
}
