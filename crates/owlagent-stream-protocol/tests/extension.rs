use owlagent_stream_protocol::{
    extension::{
        CitationAnchor, CitationProjection, CitationSource, CitationTarget, CitationText,
        TextCitation, capability_custom,
    },
    wire::{BaseEvent, Event},
};
use serde_json::{Value, json};

#[test]
fn capability_namespace_cannot_claim_builtin_names_or_metadata() {
    let plain = BaseEvent::default();
    assert!(
        capability_custom(
            "demo",
            "owlagent.harness.tool_progress",
            plain.clone(),
            None,
            Value::Null
        )
        .is_err()
    );
    assert!(
        capability_custom(
            "owlagent",
            "owlagent.tool_images",
            plain.clone(),
            None,
            Value::Null
        )
        .is_err()
    );
    let reserved = BaseEvent {
        metadata: Some(serde_json::Map::from_iter([(
            "owlagent.object_ref".into(),
            Value::Null,
        )])),
        ..BaseEvent::default()
    };
    assert!(capability_custom("demo", "demo.update", reserved, None, Value::Null).is_err());
    let event = capability_custom("demo", "demo.update", plain, None, json!({"any":null})).unwrap();
    assert!(
        matches!(event, Event::Custom { name, value, .. } if name == "demo.update" && value == json!({"any":null}))
    );
}

#[test]
fn citations_use_unicode_offsets_and_skip_ambiguous_redaction() {
    let mut projection = CitationProjection::new("message".into(), Some("child".into())).unwrap();
    let citation = TextCitation {
        anchor: CitationAnchor {
            target: CitationTarget::Content,
            start: 1,
            end: 2,
        },
        sources: vec![CitationSource {
            title: "Source".into(),
            locator: Some("x".repeat(2049)),
            excerpts: vec!["😀".repeat(513)],
        }],
    };
    let revised = CitationText {
        original: "x😀a",
        visible: "a",
    };
    assert_eq!(
        projection.project(
            BaseEvent::default(),
            &revised,
            None,
            [citation.clone()],
            false
        ),
        None
    );
    let text = CitationText {
        original: "x😀a",
        visible: "x😀a",
    };
    let Some(Event::Custom {
        value,
        subagent_run_id,
        ..
    }) = projection.project(
        BaseEvent::default(),
        &text,
        None,
        [citation.clone(), citation.clone()],
        false,
    )
    else {
        panic!("missing citation")
    };
    assert_eq!(subagent_run_id.as_deref(), Some("child"));
    let sources = &value["citations"].as_array().unwrap()[0]["sources"][0];
    assert_eq!(value["citations"].as_array().unwrap().len(), 1);
    assert_eq!(sources.get("locator"), None);
    assert_eq!(
        sources["excerpts"][0].as_str().unwrap().chars().count(),
        512
    );
    assert_eq!(
        projection.project(BaseEvent::default(), &text, None, [citation], false),
        None
    );
    let Some(Event::Custom { value, .. }) =
        projection.project(BaseEvent::default(), &revised, None, [], true)
    else {
        panic!("missing replacement")
    };
    assert_eq!(
        value,
        json!({"message_id":"message","citations":[],"replace":true})
    );
}
