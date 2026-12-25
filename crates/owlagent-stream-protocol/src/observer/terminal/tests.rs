use owlagent_core::{CallKey, ResponseId, RunId, TargetOccurrence, ThreadId};
use owlagent_harness::{
    HarnessRunEvent,
    run::{EventHeader, HarnessObservation, PublicCall},
    tools::{DeferredRoute, ExternalRequest},
};
use serde_json::json;
use time::OffsetDateTime;

use super::*;

fn header(sequence: u64) -> EventHeader {
    EventHeader {
        thread_id: ThreadId::new("thread"),
        run_id: RunId::new("run"),
        sequence,
        occurred_at: OffsetDateTime::UNIX_EPOCH,
    }
}

fn observer(routes: &[PublicCallRoute]) -> (HarnessAguiStreamObserver, Vec<CallKey>) {
    let identity = header(1);
    let mut observer =
        HarnessAguiStreamObserver::new(identity.thread_id.clone(), identity.run_id.clone());
    observer
        .observe(&HarnessRunEvent::<()>::Observation {
            header: identity,
            observation: HarnessObservation::RunStarted,
        })
        .unwrap();
    let response = ResponseId::new("response");
    let keys = routes
        .iter()
        .enumerate()
        .map(|(ordinal, _)| CallKey {
            response_id: response.clone(),
            ordinal: u32::try_from(ordinal).unwrap(),
        })
        .collect::<Vec<_>>();
    let calls = routes
        .iter()
        .zip(&keys)
        .map(|(route, key)| PublicCall {
            key: key.clone(),
            name: "action".into(),
            arguments: None,
            route: *route,
        })
        .collect();
    let opened = observer
        .observe(&HarnessRunEvent::<()>::Observation {
            header: header(2),
            observation: HarnessObservation::CallsAccepted { response, calls },
        })
        .unwrap();
    assert_eq!(
        opened.associations.len(),
        routes
            .iter()
            .filter(|route| !matches!(route, PublicCallRoute::Frontend | PublicCallRoute::Output))
            .count()
    );
    (observer, keys)
}

fn deferred(call: &CallKey) -> DeferredRequest {
    DeferredRequest {
        request_id: "interrupt".into(),
        occurrence: TargetOccurrence {
            call: call.clone(),
            path: Vec::new(),
        },
        route: DeferredRoute::Direct {
            name: "action".into(),
        },
        target: "target".into(),
        expires_at: OffsetDateTime::UNIX_EPOCH,
        kind: DeferredRequestKind::ExternalResult(ExternalRequest {
            arguments: Value::Null,
            result_schema: json!({"type":"object"}),
        }),
    }
}

#[test]
fn frontend_success_announces_only_explicit_frontend_calls_in_opening_order() {
    let (mut observer, keys) = observer(&[
        PublicCallRoute::Frontend,
        PublicCallRoute::RetainedExternal,
        PublicCallRoute::Frontend,
    ]);
    let receipt = observer
        .observe(&HarnessRunEvent::<()>::Observation {
            header: header(3),
            observation: HarnessObservation::CallReplied(Box::new(
                owlagent_harness::run::PublicReply {
                    call: keys[1].clone(),
                    disposition: Some(owlagent_core::CallDisposition::Retained {
                        execution_id: owlagent_core::ExecutionId::new("retained"),
                    }),
                    content: vec![],
                },
            )),
        })
        .unwrap();
    assert!(
        matches!(&receipt.durable[..], [Event::ToolCallResult { tool_call_id, .. }] if tool_call_id == "3:run:tool:2")
    );
    let binding = header(4);
    let source = Source::new(&binding, None).unwrap();
    let mut batch = Batch::default();
    let outcome = observer
        .terminal_outcome(&source, &RunDisposition::Completed, None, &mut batch)
        .unwrap();
    let associations = batch
        .associations
        .iter()
        .map(|link| &link.source.call)
        .collect::<Vec<_>>();
    assert_eq!(associations, [&keys[0], &keys[2]]);
    assert_eq!(
        serde_json::to_value(&outcome).unwrap(),
        json!({"type":"success","pendingToolCallIds":["3:run:tool:1","3:run:tool:3"]})
    );
    assert_eq!(
        batch.events.iter().map(Event::kind).collect::<Vec<_>>(),
        [
            "TOOL_CALL_START",
            "TOOL_CALL_ARGS",
            "TOOL_CALL_END",
            "TOOL_CALL_START",
            "TOOL_CALL_ARGS",
            "TOOL_CALL_END"
        ]
    );
    batch.events.push(Event::RunFinished {
        header: source.base.clone(),
        thread_id: "thread".into(),
        run_id: "run".into(),
        outcome: Some(outcome),
        result: None,
        usage: None,
    });
    observer.publish(batch, binding.sequence).unwrap();
    observer.grammar.finish().unwrap();
}

#[test]
fn interrupt_uses_blocking_evidence_and_rejects_unrepresentable_routes() {
    let binding = header(3);
    let source = Source::new(&binding, None).unwrap();
    let disposition = RunDisposition::Suspended;
    let mut batch = Batch::default();
    let (mut blocking, keys) = observer(&[PublicCallRoute::BlockingExternal]);
    let outcome = blocking
        .terminal_outcome(
            &source,
            &disposition,
            Some(&[deferred(&keys[0])]),
            &mut batch,
        )
        .unwrap();
    let wire = serde_json::to_value(outcome).unwrap();
    assert_eq!(wire["type"], "interrupt");
    assert_eq!(wire["interrupts"][0]["toolCallId"], "3:run:tool:1");
    assert_eq!(wire["interrupts"][0]["reason"], "external_result");
    assert_eq!(wire.get("pendingToolCallIds"), None);
    assert!(
        blocking
            .terminal_outcome(&source, &disposition, None, &mut batch)
            .is_err()
    );
    let (mut mixed, keys) =
        observer(&[PublicCallRoute::BlockingExternal, PublicCallRoute::Frontend]);
    assert!(
        mixed
            .terminal_outcome(
                &source,
                &disposition,
                Some(&[deferred(&keys[0])]),
                &mut batch
            )
            .is_err()
    );
    let (mut retained, keys) = observer(&[PublicCallRoute::RetainedExternal]);
    assert!(
        retained
            .terminal_outcome(
                &source,
                &disposition,
                Some(&[deferred(&keys[0])]),
                &mut batch
            )
            .is_err()
    );
    assert_eq!(batch.events, []);
    assert_eq!(batch.associations, []);
}

#[test]
fn cancellation_omits_results_and_does_not_publish_frontend_obligations() {
    let mut base = BaseEvent::default();
    assert!(
        project_result(
            &mut base,
            &RunDisposition::Completed,
            Some(&Value::Null),
            true
        )
        .is_none()
    );
    assert_eq!(
        base.metadata.as_ref().unwrap()["owlagent.result_omitted"],
        true
    );
    let mut base = BaseEvent::default();
    assert!(
        project_result(
            &mut base,
            &RunDisposition::Cancelled,
            Some(&json!("value")),
            true
        )
        .is_none()
    );
    assert_eq!(base.metadata, None);
    let (mut observer, _) = observer(&[PublicCallRoute::Frontend]);
    let binding = header(3);
    let source = Source::new(&binding, None).unwrap();
    let mut batch = Batch::default();
    let outcome = observer
        .terminal_outcome(&source, &RunDisposition::Cancelled, None, &mut batch)
        .unwrap();
    assert_eq!(
        serde_json::to_value(outcome).unwrap(),
        json!({"type":"cancelled"})
    );
    assert_eq!(batch.events, []);
    assert_eq!(batch.associations, []);
}
