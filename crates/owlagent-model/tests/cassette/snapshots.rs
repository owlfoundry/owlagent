use futures_util::StreamExt;
use owlagent_core::{CallArguments, Content, ResponsePart, Usage};
use owlagent_model::{
    EstablishError, ModelStream, ModelStreamEvent, ModelStreamOutcome, PartDelta,
    PrimaryFailureCause, StreamDisposition,
};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Serialize)]
pub struct TurnSnapshot {
    events: Vec<Value>,
    outcome: Value,
}

pub fn counts(usage: &Usage) -> Value {
    json!({"input":usage.input_tokens,"output":usage.output_tokens,"cache_read":usage.cache_read_tokens,
        "cache_write":usage.cache_write_tokens,"reasoning":usage.reasoning_tokens,"input_other":usage.input_modalities.other_tokens})
}

// These are fixture request paths, not payload values. Replay checks the entire
// actual request before returning, so each listed cache site is also checked on wire.
pub fn cache_sites(cassette: &super::schema::Cassette) -> Vec<Vec<String>> {
    fn gather(value: &Value, path: &str, sites: &mut Vec<String>) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    let field = format!("{path}/{key}");
                    if matches!(
                        key.as_str(),
                        "cache_control" | "prompt_cache_key" | "prompt_cache_retention"
                    ) {
                        sites.push(field);
                    } else {
                        gather(value, &field, sites);
                    }
                }
            }
            Value::Array(items) => {
                for (index, value) in items.iter().enumerate() {
                    gather(value, &format!("{path}/{index}"), sites);
                }
            }
            _ => (),
        }
    }
    cassette
        .interactions
        .iter()
        .map(|turn| {
            let mut sites = vec![];
            gather(&turn.request.body, "", &mut sites);
            sites
        })
        .collect()
}

fn view_part(part: &ResponsePart) -> Value {
    match part {
        ResponsePart::Content(Content::Text(text)) => json!({"text":text}),
        ResponsePart::Content(Content::Structured { role, value }) => {
            json!({"structured":value,"role":role})
        }
        ResponsePart::ToolCall(call) => json!({"tool":call.tool_name,"ordinal":call.key.ordinal,
            "arguments":match &call.arguments { Some(CallArguments::Json(args)) => args.clone(), _ => Value::Null }}),
        ResponsePart::PrivateReasoning(_) => json!("private_reasoning"),
        ResponsePart::ThoughtSignature(part) => json!({"signature_for":part.associated_parts}),
        ResponsePart::OpaqueReplayArtifact(part) => json!({"opaque_for":part.associated_parts}),
        _ => panic!("unmapped fixture response part"),
    }
}

fn cause(value: Option<PrimaryFailureCause>) -> Option<Value> {
    value.map(|cause| json!({"kind":format!("{:?}",cause.kind),"status":cause.http_status}))
}

pub fn error(err: &EstablishError) -> Value {
    json!({"code":err.failure.code,"kind":err.failure.kind,"primary":cause(err.cause),
        "dispatch":err.evidence.as_ref().map(|e| e.dispatch),"rejection":err.rejection.map(|r|format!("{r:?}"))})
}

pub async fn drain(mut stream: ModelStream) -> (ModelStreamOutcome, TurnSnapshot) {
    let mut events = vec![];
    while let Some(event) = stream.next().await {
        let value = match event {
            ModelStreamEvent::PartStart { id, kind } => json!(["start", id, kind]),
            ModelStreamEvent::PartDelta { id, delta } => json!([
                match delta {
                    PartDelta::Text(_) => "text",
                    PartDelta::Json(_) => "json",
                    PartDelta::Arguments(_) => "arguments",
                    PartDelta::Private(_) => "private",
                    PartDelta::Media(_) => "media",
                },
                id
            ]),
            ModelStreamEvent::PartEnd { id, .. } => json!(["end", id]),
            ModelStreamEvent::Usage(update) => json!({"usage":counts(&update.usage.counts)}),
            ModelStreamEvent::Metadata { update, usage, .. } => {
                json!({"metadata":{"served":update.served_id,"tier":update.service_tier()},
                "usage":usage.map(|report| counts(&report.usage.counts))})
            }
            ModelStreamEvent::Finished { reason, .. } => json!({"finished":reason}),
            ModelStreamEvent::Interrupted(failure) => json!({"interrupted":failure.code}),
            ModelStreamEvent::Suspended(()) => json!("suspended"),
        };
        events.push(value);
    }
    let outcome = stream.collect().await;
    let (state, parts) = match &outcome.disposition {
        StreamDisposition::Completed(candidate) => (
            json!({"finish":candidate.finish_reason}),
            candidate.parts.as_slice(),
        ),
        StreamDisposition::Interrupted {
            failure, prefix, ..
        } => (
            json!({"code":failure.code,"kind":failure.kind}),
            prefix.as_slice(),
        ),
        StreamDisposition::Suspended(_) => panic!("unexpected suspension in cassette"),
    };
    let snapshot = TurnSnapshot {
        events,
        outcome: json!({"state":state, "parts":parts.iter().map(view_part).collect::<Vec<_>>(),
            "usage":counts(&outcome.evidence.usage.usage.counts),"dispatch":outcome.evidence.dispatch,
            "selected":outcome.metadata.selected_id,"served":outcome.metadata.served_id,
            "tier":outcome.metadata.service_tier(),"primary":cause(outcome.cause)}),
    };
    (outcome, snapshot)
}
