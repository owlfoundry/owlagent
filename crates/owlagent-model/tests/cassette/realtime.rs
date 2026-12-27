use std::sync::Arc;

use futures_util::StreamExt;
use owlagent_core::ThreadId;
use owlagent_model::adapters::openai::realtime::OpenAiRealtime;
use owlagent_model::{
    CancellationToken, GenerationLimits, Support,
    adapters::StaticApiKey,
    realtime::{
        LiveCall, RealtimeBinding, RealtimeConfig, RealtimeEvent, RealtimeSession, ResponseEnd,
        ResultDelivery,
    },
};
use serde_json::{Value, json};

use super::{
    common::{Admission, request},
    openai::{profile, settled, tool},
    replay::{WAIT, limits},
    schema::KEY,
    snapshots::counts,
};

async fn response(session: &mut RealtimeSession) -> (Option<LiveCall>, Vec<Value>) {
    let mut events = Vec::new();
    let mut tool = None;
    loop {
        match tokio::time::timeout(WAIT, session.next())
            .await
            .unwrap()
            .expect("live event")
        {
            RealtimeEvent::ResponseStarted { response, .. } => {
                events.push(json!({"started":response}));
            }
            RealtimeEvent::FunctionCall {
                call,
                name,
                arguments,
            } => {
                let args: Value = serde_json::from_str(&arguments).unwrap();
                events.push(json!({"tool":name,"ordinal":call.ordinal(),"arguments":args}));
                assert!(tool.replace(call).is_none());
            }
            RealtimeEvent::TextDelta { text, .. } => events.push(json!({"text_delta":text})),
            RealtimeEvent::TextDone { text, .. } => events.push(json!({"text":text})),
            RealtimeEvent::Usage { usage, .. } => {
                events.push(json!({"usage":counts(&usage.counts)}));
            }
            RealtimeEvent::ResponseDone(outcome) => {
                assert_eq!(outcome.end, ResponseEnd::Completed);
                events.push(json!({"completed":true,"dispatch":outcome.evidence.dispatch,"usage":counts(&outcome.evidence.usage.usage.counts)}));
                return (tool, events);
            }
            _ => panic!("unexpected live event"),
        }
    }
}

pub async fn duplex(case: &str) {
    let wire = super::replay(case).await;
    let mut model_profile = profile(
        "openai",
        "openai-compatible",
        "gpt-realtime-fixture",
        "developer",
    );
    model_profile.route.dialect = "openai-realtime".into();
    model_profile.capabilities.duplex = Support::Yes;
    model_profile.capabilities.output_limit = Some(100);
    let model = OpenAiRealtime::bind(
        model_profile.clone(),
        &wire.ws("/v1/realtime"),
        &wire.policy(),
        limits(),
        Arc::new(StaticApiKey::new(KEY).unwrap().with_account("fixture")),
    )
    .unwrap();
    let mut config = RealtimeConfig::new(ThreadId::new("fixture-thread"));
    config.tools.push(tool("lookup"));
    let admission = Arc::new(Admission::default());
    let mut session = model
        .connect(config, admission.clone(), CancellationToken::new())
        .await
        .unwrap();
    let handle = session.handle();
    let binding = |n| {
        let b = request(&model_profile, n).binding;
        RealtimeBinding {
            run: b.run,
            response: b.response,
            route: b.route,
            contribution: b.contribution,
        }
    };
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    let (call, first) = response(&mut session).await;
    let call = call.unwrap();
    let ResultDelivery::Confirmed(evidence) = handle
        .send_result(call.clone(), "fixture result".into())
        .await
    else {
        panic!("result ACK did not confirm both IDs");
    };
    assert_eq!(evidence.call, call);
    assert_ne!(evidence.item_id, call.item_id());
    handle
        .create_response(binding(2), GenerationLimits::default())
        .await
        .unwrap();
    let (call, second) = response(&mut session).await;
    assert!(call.is_none());
    let closed = session.close().await;
    assert!(closed.failure.is_none() && closed.unresolved_results.is_empty());
    settled(&admission, 2);
    let log = admission.log();
    let [
        super::common::BudgetLog::Finished(a, _),
        super::common::BudgetLog::Finished(b, _),
    ] = log.as_slice()
    else {
        panic!("expected independent settlement");
    };
    assert_ne!(a, b);
    assert_eq!(wire.finish().await.unwrap(), 1);
    insta::assert_json_snapshot!(
        "realtime_duplex",
        json!({"manual_confirmed":true,"first":first,"result_ack":"confirmed","second":second})
    );
}
