use owlagent_stream_protocol::{
    fragment::{CustomEventAssembler, FRAME_BYTES, fragment},
    wire::{BaseEvent, Event},
};

fn custom(name: &str, owner: Option<&str>, text: String) -> Event {
    Event::Custom {
        header: BaseEvent::default(),
        subagent_run_id: owner.map(str::to_owned),
        name: name.into(),
        value: text.into(),
    }
}

#[test]
fn escaped_multibyte_fragments_interleave_and_isolate_bad_groups() {
    let event_a = custom("example.a", None, "😀\"\\\u{1}".repeat(15_000));
    let event_b = custom("example.b", Some("inline"), "𝄞雪".repeat(30_000));
    let a = fragment(event_a.clone(), 7, 0).unwrap();
    let b = fragment(event_b.clone(), 7, 1).unwrap();
    assert!(a.len() > 1 && b.len() > 1);
    assert!(
        a.iter()
            .chain(&b)
            .all(|event| serde_json::to_vec(event).unwrap().len() <= FRAME_BYTES)
    );
    let mut assembler = CustomEventAssembler::default();
    assert!(
        assembler
            .observe("host", "run", a[0].clone())
            .unwrap()
            .event
            .is_none()
    );
    assert!(
        assembler
            .observe("host", "run", b[0].clone())
            .unwrap()
            .event
            .is_none()
    );
    let mut bad = a[1].clone();
    if let Event::Custom { value, .. } = &mut bad {
        value["index"] = 0.into();
    }
    assert!(assembler.observe("host", "run", bad).is_err());
    let completed = b
        .into_iter()
        .skip(1)
        .filter_map(|event| assembler.observe("host", "run", event).unwrap().event)
        .collect::<Vec<_>>();
    assert_eq!(completed, [event_b]);
    assert_eq!(assembler.finish("host", "run"), []);
    let completed = a
        .into_iter()
        .filter_map(|event| assembler.observe("host", "run", event).unwrap().event)
        .collect::<Vec<_>>();
    assert_eq!(completed, [event_a]);
    let transient = custom("owlagent.desktop.overlay", None, "x".repeat(FRAME_BYTES));
    assert_eq!(fragment(transient, 7, 2).unwrap(), []);
}

#[test]
fn terminal_reports_every_gap_for_only_its_producer_and_run() {
    let event = custom("example.test", None, "x".repeat(FRAME_BYTES * 2));
    let first = fragment(event.clone(), 9, 0).unwrap();
    let second = fragment(event.clone(), 9, 1).unwrap();
    let mut assembler = CustomEventAssembler::default();
    for (producer, run, frame) in [
        ("host", "a", first[0].clone()),
        ("host", "a", second[0].clone()),
        ("host", "b", first[0].clone()),
        ("other", "a", second[0].clone()),
    ] {
        assert!(
            assembler
                .observe(producer, run, frame)
                .unwrap()
                .event
                .is_none()
        );
    }
    let terminal = serde_json::from_value(
        serde_json::json!({"type":"RUN_FINISHED","threadId":"thread","runId":"a"}),
    )
    .unwrap();
    let report = assembler.observe("host", "a", terminal).unwrap();
    assert!(matches!(report.event, Some(Event::RunFinished { .. })));
    assert_eq!(
        report
            .gaps
            .iter()
            .map(|gap| gap.key.as_ref().unwrap().id.as_str())
            .collect::<Vec<_>>(),
        ["9:0", "9:1"]
    );
    let completed: Vec<_> = first
        .into_iter()
        .skip(1)
        .filter_map(|frame| assembler.observe("host", "b", frame).unwrap().event)
        .collect();
    assert_eq!(completed, [event]);
    let terminal =
        serde_json::from_value(serde_json::json!({"type":"RUN_ERROR","message":"failed"})).unwrap();
    let report = assembler.observe("other", "a", terminal).unwrap();
    assert!(matches!(report.event, Some(Event::RunError { .. })));
    assert_eq!(report.gaps.len(), 1);
    assert_eq!(report.gaps[0].key.as_ref().unwrap().producer, "other");
}
