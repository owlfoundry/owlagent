use super::*;
use owlagent_core::{BytesValue, MediaSource, PrivateNetworkAccess};
use owlagent_harness::{
    capability::media::MediaProjection,
    steering::{HandoffMode, SteeringOptions},
    testing::TestExecution,
    tools::{Tool, ToolDeclaration},
};
use owlagent_model::{
    Support,
    adapters::{
        CallbackAuth, EndpointPolicy, ScopedHeaders, TransportLimits,
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
    },
    testing::fixture_profile,
};
use owlagent_storage::state::StateBlobStore;
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::oneshot,
};

fn image(bytes: &[u8]) -> Content {
    Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(bytes.to_vec().into())),
        detail: None,
    }
}

fn google_model(endpoint: &str) -> GoogleGenerateContent {
    let mut profile = fixture_profile();
    profile.route.origin.account = Some("fixture-account".into());
    profile.capabilities.http = Support::Yes;
    profile.capabilities.media_bytes = Support::Yes;
    profile.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
    GoogleGenerateContent::bind(
        profile,
        GoogleDeployment::GenerativeLanguage,
        Some(endpoint),
        GenerateContentOptions::default(),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: PrivateNetworkAccess::AllowLocal,
            ..Default::default()
        },
        TransportLimits::default(),
        Arc::new(CallbackAuth::new(|target, _| {
            Box::pin(async move {
                ScopedHeaders::for_target(
                    target,
                    [("x-goog-api-key", "fixture-key")],
                    "fixture-account".into(),
                    "1".into(),
                )
            })
        })),
    )
    .unwrap()
}

async fn serve(
    listener: TcpListener,
    arrived: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
) -> [Value; 2] {
    let frames = [
        json!({"functionCall":{"id":"fixture-call","name":"show_image","args":{}}}),
        json!({"text":"done"}),
    ];
    let mut pause = Some((arrived, release));
    let mut requests = Vec::new();
    for part in frames {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        requests.push(http::request_body(&mut socket, None).await);
        if let Some((arrived, release)) = pause.take() {
            arrived.send(()).unwrap();
            release.await.unwrap();
        }
        let frame = json!({"candidates":[{"index":0,"content":{"role":"model","parts":[part]},"finishReason":"STOP"}]});
        let body = format!("data: {frame}\n\n");
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\n{body}",
            body.len()
        );
        socket.get_mut().write_all(reply.as_bytes()).await.unwrap();
    }
    requests.try_into().unwrap()
}

async fn project_followup(duplicate: bool) -> [Value; 2] {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (arrived, first_request) = oneshot::channel();
    let (release, ready) = oneshot::channel();
    let server = tokio::spawn(serve(listener, arrived, ready));
    let original = image(&[1, 2, 3]);
    let returned = [
        Content::Text("tool output".into()),
        original.clone(),
        image(&[4, 5, 6]),
    ];
    let expected_reply = returned.clone();
    let agent = AgentBuilder::new("google-media-wire")
        .default_dependencies(|| ())
        .output_text()
        .unpriced()
        .tool(Tool::raw_standalone(
            ToolDeclaration::new("show_image", json!({"type":"object"})),
            Ok::<_, SafeFailure>,
            None,
            |_: Value, _| Box::pin(async { Ok(()) }),
            move |()| Ok(returned.to_vec()),
        ))
        .build()
        .unwrap();
    let host = TestHost::new(Arc::new(google_model(&endpoint)))
        .with_local_network()
        .with_execution(Arc::new(TestExecution::default()), false);
    let bindings = host
        .checkpoint_bindings()
        .0
        .with_media_projection(MediaProjection {
            reference_duplicate_images: true,
            ..Default::default()
        });
    let identity = bindings.identity().clone();
    let checkpoints = host.checkpoints();
    let mut initial = input();
    initial.content = vec![Content::Text("initial input".into()), original.clone()];
    let expected_initial = initial.content.clone();
    let stream = agent.run(initial).host(bindings).stream();
    let steering = stream.steering();
    let mut draining = tokio::spawn(drain(stream));
    tokio::select! {
        ready = first_request => ready.unwrap(),
        early = &mut draining => panic!("run ended before first request: {:?}", early.unwrap().1.outcome.disposition()),
    }
    let mut followup = super::steering::offer("ordinary follow-up", HandoffMode::Queued);
    if duplicate {
        followup.input.content.push(original);
    }
    let expected_followup = followup.input.content.clone();
    steering
        .submit(followup, SteeringOptions::default(), |record| {
            checkpoints.accept_steering(&identity, record)
        })
        .await
        .unwrap();
    release.send(()).unwrap();
    let (_, result) = draining.await.unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    let cut = checkpoints.head(&identity.history).unwrap();
    let store = checkpoints.blobs();
    let parts = cut
        .state()
        .history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(request.parts.iter()),
            Message::Response(_) => None,
        })
        .flatten()
        .collect::<Vec<_>>();
    let user: Vec<_> = parts
        .iter()
        .filter_map(|part| match part {
            RequestPart::UserInput { content, .. } => Some(content),
            _ => None,
        })
        .collect();
    assert_eq!(user.len(), 2);
    assert_content(user[0], &expected_initial, store.as_ref()).await;
    assert_content(user[1], &expected_followup, store.as_ref()).await;
    let replies: Vec<_> = parts
        .iter()
        .filter_map(|part| match part {
            RequestPart::ToolReturn(reply) => Some(reply.content.as_slice()),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 1);
    assert_content(replies[0], &expected_reply, store.as_ref()).await;
    server.await.unwrap()
}

async fn assert_content(actual: &[Content], expected: &[Content], store: &dyn StateBlobStore) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        let mut actual = actual.clone();
        if let Content::Image {
            source: MediaSource::Bytes(value),
            ..
        } = &mut actual
            && let BytesValue::Ref(blob) = value
        {
            *value = BytesValue::Inline(store.load(blob).await.unwrap());
        }
        assert_eq!(&actual, expected);
    }
}

#[tokio::test]
async fn google_media_references_leave_reply_media_and_followup_in_separate_wire_segments() {
    let [first, without] =
        tokio::time::timeout(Duration::from_secs(10), Box::pin(project_followup(false)))
            .await
            .expect("baseline Google exchange stalled");
    let [first_duplicate, with] =
        tokio::time::timeout(Duration::from_secs(10), Box::pin(project_followup(true)))
            .await
            .expect("extended Google exchange stalled");
    assert_eq!(first, first_duplicate);
    let original = without["contents"].as_array().unwrap();
    let extended = with["contents"].as_array().unwrap();
    assert_eq!(original.len(), 4);
    assert_eq!(extended.len(), original.len());
    assert_eq!(extended[..3], original[..3]);
    assert_eq!(
        original[2],
        json!({"role":"user","parts":[{"functionResponse":{
            "name":"show_image",
            "response":{"status":"returned","output":["[image:img-1]","[image:img-2]","tool output"]},
            "parts":[{"inlineData":{"mimeType":"image/png","data":"BAUG"}}]
        }}]})
    );
    assert_eq!(
        original[3],
        json!({"role":"user","parts":[{"text":"ordinary follow-up"}]})
    );
    assert_eq!(
        extended[3],
        json!({"role":"user","parts":[{"text":"ordinary follow-up"},{"text":"[image:img-1]"}]})
    );
}

fn structured_frame(google: bool, id: &str, answer: &str) -> String {
    let frames = if google {
        vec![
            json!({"responseId":id,"candidates":[{"content":{"parts":[{"text":answer}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2}}),
        ]
    } else {
        let item = json!({"type":"message","id":format!("item_{id}"),"role":"assistant","status":"completed","content":[{"type":"output_text","text":answer}]});
        vec![
            json!({"type":"response.created","response":{"id":id,"model":"test-model","status":"in_progress","output":[]}}),
            json!({"type":"response.output_item.done","output_index":0,"item":item}),
            json!({"type":"response.completed","response":{"id":id,"status":"completed","output":[item],"usage":{"input_tokens":4,"output_tokens":2}}}),
        ]
    };
    frames.into_iter().fold(String::new(), |mut data, frame| {
        use std::fmt::Write;
        write!(data, "data: {frame}\n\n").unwrap();
        data
    })
}

#[tokio::test]
async fn completed_malformed_native_json_retries_once_on_generate_and_responses() {
    use owlagent_model::adapters::{
        StaticApiKey,
        openai::{OpenAiResponses, ResponsesOptions},
    };
    for google in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (id, answer) in [("bad", "{"), ("good", r#"{"answer":42}"#)] {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let request = http::request_body(&mut socket, None).await;
                if id == "good" {
                    assert!(request.to_string().contains("invalid_representation"));
                }
                let body = structured_frame(google, id, answer);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                socket
                    .get_mut()
                    .write_all(response.as_bytes())
                    .await
                    .unwrap();
            }
        });
        let model: Arc<dyn owlagent_model::Model> = if google {
            Arc::new(google_model(&endpoint))
        } else {
            let mut profile = fixture_profile();
            profile.capabilities.http = Support::Yes;
            profile.route.origin.account = Some("fixture-account".into());
            Arc::new(
                OpenAiResponses::bind(
                    profile,
                    &format!("{endpoint}/responses"),
                    ResponsesOptions::default(),
                    &EndpointPolicy {
                        allow_loopback_cleartext: true,
                        private_network_access: PrivateNetworkAccess::AllowLocal,
                        ..Default::default()
                    },
                    TransportLimits::default(),
                    Arc::new(StaticApiKey::new("fixture-key").unwrap()),
                )
                .unwrap(),
            )
        };
        let host = TestHost::new(model).with_local_network();
        let agent = AgentBuilder::new("json-retry")
            .output(OutputContract::new(
                OutputSchema::Json(json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"],"additionalProperties":false})),
                |candidate| match candidate { OutputCandidate::Json(value) => Ok(value), _ => panic!("expected JSON") },
                |_| Ok(()), |_| None,
            )).max_output_retries(1).unpriced().build().unwrap();
        let result = agent.run(input()).host(host.bindings().0).await.unwrap();
        assert_eq!(
            result.outcome.disposition(),
            &RunDisposition::Completed,
            "google={google}"
        );
        assert_eq!(result.output, Some(json!({"answer":42})));
        assert_eq!(result.usage.requests, 2);
        server.await.unwrap();
    }
}
