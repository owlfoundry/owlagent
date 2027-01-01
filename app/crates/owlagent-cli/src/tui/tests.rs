use super::*;
use crossterm::event::{KeyCode as Key, KeyEvent, KeyModifiers as Mod};
use owlagent_protocol::{Decision, DisplayHead, DisplayWindow, Project, Run, Thread};
use ratatui::{backend::TestBackend, style::Color};
use serde_json::{Value, json};
use std::fmt::Write as _;
use unicode_width::UnicodeWidthStr;

fn thread(id: &str, title: &str, project: &str) -> Thread {
    serde_json::from_value(json!({"thread_id":id,"kind":"root","side_available":true,"title":title,"project_id":project,"metadata_version":1,"config_version":1,"created_at":"now","config":{"agent_id":"default","default_model_id":"gpt-5.4","environment_profile_id":"local","browser_bindings":[]}})).unwrap()
}
fn run(id: &str, status: &str) -> Run {
    Run {
        thread_id: id.into(),
        run_id: format!("run-{id}"),
        status: status.into(),
        approval_revision: 7,
        approval_soft_deadline: None,
        approval_hard_deadline: None,
        error_code: None,
        latest_cut_id: Some("cut".into()),
        goal: None,
    }
}
fn sample() -> AppState {
    let mut app = AppState::default();
    app.index.selectors.projects = ["OwlAgent", "OwlSpace"]
        .map(|name| Project {
            project_id: name.into(),
            ..Project::default()
        })
        .into();
    app.index.threads = vec![
        thread("one", "Stream display patches", "OwlAgent"),
        thread("two", "Model adapters", "OwlAgent"),
        thread("three", "Gateway health check", "OwlSpace"),
        thread("four", "Release notes", "OwlSpace"),
    ];
    app.index
        .runs
        .insert("three".into(), run("three", "running"));
    app.switch(Some(app.index.threads[0].clone()), &mut vec![]);
    app.draft_ready = true;
    app
}
fn item(index: u64, kind: &str, text: &str) -> Value {
    let tool = kind == "tool_call";
    let data = if tool {
        json!({"args":{"kind":"inline","value":"{\"command\":\"cargo test -p owlagent-client\"}"},"result":{"kind":"inline","value":"running 4 tests\ntest result: ok. 4 passed; 0 failed"}})
    } else {
        json!({"content":{"kind":"inline","value":text}})
    };
    json!({"id":{"kind":kind,"id":index.to_string()},"ordinal":index,"created_position":index,"position":index,"created_at":0,"updated_at":1200,"status":if index==4{"in_progress"}else{"completed"},"shape":{"role":"assistant","name":"shell"},"data":data})
}
fn streaming(app: &mut AppState) {
    let run = run("one", "running");
    app.index.runs.insert("one".into(), run.clone());
    app.view.run = Some(run);
    display(
        app,
        "Check the client and show me how to attach a second terminal.",
    );
}
fn display(app: &mut AppState, prompt: &str) {
    let mut user = item(1, "text_message", prompt);
    user["shape"]["role"] = json!("user");
    let items = vec![
        user,
        item(
            2,
            "reasoning_message",
            "Check the existing daemon before opening a new session.",
        ),
        item(3, "tool_call", ""),
        item(
            4,
            "text_message",
            "## Client ready\nAll **four tests** passed. Use `--thread` to follow the *same* run.\n\n```sh\nowlagent --thread thread_42\n```\n- Both terminals see live updates.\n- Each keeps its own draft.",
        ),
    ];
    app.view
        .log
        .install(
            DisplayWindow {
                history_revision: 0,
                turns: vec![],
                context_percent: Some(18),
                before: None,
                runs: vec![DisplayHead {
                    history_revision: 0,
                    run_id: "run-one".into(),
                    run_ordinal: 1,
                    watermark: 4,
                    active_tail: vec![],
                    sealed_page_digests: vec![],
                    items,
                }],
            },
            false,
        )
        .unwrap();
}
fn approval(app: &mut AppState) {
    app.index
        .runs
        .insert("two".into(), run("two", "waiting_approval"));
    app.reduce(Action::Frame(Frame::ApprovalState{channel:"focus".into(),run_id:"run-one".into(),status:"waiting_approval".into(),latest_cut_id:Some("cut".into()),approval_revision:7,pending_approvals:vec![json!({"target":"shell","kind":{"approval":{"requested":{"command":"cargo test --workspace"}}}})],pending_interactions:vec![],approval_soft_deadline:None,approval_hard_deadline:None,error_code:None})).unwrap();
}
fn screen(app: &mut AppState, w: u16, h: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(w, h)).unwrap();
    terminal
        .draw(|f| app.viewport = render::render(f, app))
        .unwrap();
    let buffer = terminal.backend().buffer();
    let mut grid = String::new();
    for y in 0..h {
        let mut x = 0;
        while x < w {
            let cell = &buffer[(x, y)];
            assert_eq!(cell.bg, Color::Reset);
            grid.push_str(cell.symbol());
            x += u16::try_from(cell.symbol().width().max(1)).unwrap();
        }
        grid.push('\n');
    }
    assert!(grid.lines().all(|line| line.width() == usize::from(w)));
    grid
}
fn local_command(app: &mut AppState, text: &str) -> Vec<Effect> {
    for c in text.chars() {
        app.reduce(key(c)).unwrap();
    }
    app.reduce(Action::Key(Key::Enter.into())).unwrap()
}
fn key(c: char) -> Action {
    Action::Key(Key::Char(c).into())
}
fn ctrl(c: char) -> Action {
    Action::Key(KeyEvent::new(Key::Char(c), Mod::CONTROL))
}

#[test]
fn rendered_viewports() {
    let mut capture = String::new();
    for (w, h) in [(140, 40), (80, 24)] {
        let mut app = sample();
        let mut draw = |state: &mut AppState, name: &str| {
            let text = screen(state, w, h);
            writeln!(capture, "=== {w}x{h} · {name} ===\n{text}").unwrap();
            text
        };
        let welcome = draw(&mut app, "Welcome");
        assert!(
            welcome.contains("OwlAgent")
                && welcome.contains("Ctrl+T")
                && welcome.contains("Ask anything")
        );
        assert_eq!(welcome.contains("Gateway health"), w >= 120);
        assert!(!welcome.contains("ctx —") && !welcome.contains(" · daemon"));
        streaming(&mut app);
        let live = draw(&mut app, "Streaming · collapsed");
        assert!(
            live.contains("▸ shell")
                && live.contains("1.2s")
                && live.contains("▸ thinking")
                && live.contains("Steer this run")
        );
        assert!(!live.contains("4 passed"));
        app.reduce(ctrl('o')).unwrap();
        let expanded = draw(&mut app, "Streaming · expanded");
        assert!(
            expanded.contains("▾ shell")
                && expanded.contains("4 passed")
                && expanded.contains("▾ thinking")
        );
        assert!(!expanded.contains("{\"command\""));
        assert!(
            expanded.contains("│ sh")
                && expanded.contains("• Both")
                && expanded.contains("four tests")
        );
        app.index.unread_inbox = 3;
        let effects = local_command(&mut app, "/btw what changed?");
        let [Effect::Side(_, request, _, _)] = effects.as_slice() else {
            panic!("expected side prompt")
        };
        app.reduce(Action::Side(*request, owlagent_protocol::SideEvent::Text {
            delta: "The client now resumes the daemon connection and fetches the current Thread state.".into(),
        })).unwrap();
        app.reduce(Action::Side(*request, owlagent_protocol::SideEvent::Done))
            .unwrap();
        let side = draw(&mut app, "Side chat · unread Inbox");
        assert!(side.contains("Inbox 3") && side.contains("The client now resumes"));
        app.reduce(Action::Key(Key::Esc.into())).unwrap();
        approval(&mut app);
        let dock = draw(&mut app, "Approval · another thread waiting");
        assert!(
            dock.contains("cargo test --workspace")
                && dock.contains("y Approve")
                && dock.contains("! 1")
        );
        app.reduce(ctrl('k')).unwrap();
        assert!(draw(&mut app, "Command palette").contains("/goal"));
        app.reduce(Action::Key(Key::Esc.into())).unwrap();
        app.reduce(ctrl('t')).unwrap();
        assert!(draw(&mut app, "Thread switcher").contains("Switch thread"));
    }
    if let Some(path) = std::env::var_os("OWLAGENT_TUI_CAPTURE") {
        std::fs::write(path, capture).unwrap();
    }
}
#[test]
fn approval_decisions_use_the_observed_revision_and_clear_on_successor() {
    let mut app = sample();
    approval(&mut app);
    app.reduce(key('d')).unwrap();
    assert!(app.view.details);
    for c in ['y', 'n'] {
        let actions = app.reduce(key(c)).unwrap();
        let [Effect::Decide(r, d)] = actions.as_slice() else {
            panic!()
        };
        assert_eq!(r.approval_revision, 7);
        assert_eq!(matches!(d, Decision::Approve), c == 'y');
    }
    app.reduce(Action::Frame(Frame::ApprovalState {
        channel: "f".into(),
        run_id: "next".into(),
        latest_cut_id: None,
        approval_revision: 0,
        approval_soft_deadline: None,
        approval_hard_deadline: None,
        error_code: None,
        status: "running".into(),
        pending_approvals: vec![],
        pending_interactions: vec![],
    }))
    .unwrap();
    assert_eq!(app.view.approvals, [] as [serde_json::Value; 0]);
    assert!(app.view.running());
    app.reduce(Action::Paste("one\ntwo\nthree\nfour\nfive".into()))
        .unwrap();
    let send = app.reduce(Action::Key(Key::Enter.into())).unwrap();
    assert!(
        matches!(&send[..],[Effect::Send(_,Some(run))] if run.run_id=="next" && app.view.composer.text().lines().count()==5)
    );
}
#[test]
fn scrolling_anchors_the_content_and_thread_switch_preserves_input() {
    let mut app = sample();
    streaming(&mut app);
    display(&mut app, &"a line\n".repeat(30));
    screen(&mut app, 80, 24);
    app.reduce(Action::Scroll(-3)).unwrap();
    let top = app.view.log.scroll.unwrap();
    display(&mut app, &"a line\n".repeat(31));
    assert!(screen(&mut app, 80, 24).contains("↓ New output"));
    assert_eq!(app.viewport.top, top);
    app.view.run = None;
    assert!(screen(&mut app, 80, 24).contains("↓ Latest"));
    app.view.log.apply(transcript::Delta {
        id:"run-one".into(),position:5,patch:Some(serde_json::from_value(json!({"changes":[{"operation":"update","id":{"kind":"text_message","id":"4"},"fields":{"position":5},"append":{"content":"!"}}]})).unwrap())
    }).unwrap();
    assert!(screen(&mut app, 80, 24).contains("↓ New output"));
    app.reduce(Action::Key(Key::End.into())).unwrap();
    assert!(app.view.log.scroll.is_none());
    app.reduce(Action::Paste("my terminal draft".into()))
        .unwrap();
    app.reduce(Action::Click(state::Hit::Thread("two".into())))
        .unwrap();
    assert_eq!(app.view.composer.text(), "");
    app.reduce(Action::Click(state::Hit::Thread("one".into())))
        .unwrap();
    assert_eq!(app.view.composer.text(), "my terminal draft");
}

#[test]
fn display_cutover_ignores_overlap_and_applies_the_suffix_once() {
    let mut app = sample();
    app.view.log.loading = Some(vec![]);
    let delta = |position| {
        Action::Frame(Frame::Event {
            channel: "focus".into(),
            run_id: "run-one".into(),
            position: owlagent_protocol::Position::Durable(position),
            event: Value::Null,
            patch: Some(
                json!({"changes":[{"operation":"update", "id":{"kind":"text_message","id":"1"},"fields":{"position":position},"append":{"content":"!"}}]}),
            ),
            resume_cursor: position.to_string(),
        })
    };
    app.reduce(delta(2)).unwrap();
    app.reduce(delta(3)).unwrap();
    app.reduce(Action::Loaded(
        app.generation,
        DisplayWindow {
            history_revision: 0,
            turns: vec![],
            context_percent: None,
            before: None,
            runs: vec![DisplayHead {
                history_revision: 0,
                run_id: "run-one".into(),
                run_ordinal: 1,
                watermark: 2,
                active_tail: vec![],
                sealed_page_digests: vec![],
                items: vec![item(1, "text_message", "Hi!")],
            }],
        },
        false,
    ))
    .unwrap();
    assert_eq!(app.view.log.copy().as_deref(), Some("Hi!!"));
    assert!(matches!(&app.reduce(ctrl('y')).unwrap()[..],[Effect::Copy(text,_)] if text=="Hi!!"));
}

#[test]
fn picker_and_keybindings_keep_regular_text_and_pending_input_separate() {
    let mut app = sample();
    for c in "/threads".chars() {
        app.reduce(key(c)).unwrap();
    }
    app.reduce(Action::Key(Key::Enter.into())).unwrap();
    assert!(matches!(
        app.picker.as_ref().map(|p| p.kind),
        Some(Kind::Threads)
    ));
    app.reduce(Action::Key(Key::Esc.into())).unwrap();
    app.reduce(key('a')).unwrap();
    app.reduce(ctrl('j')).unwrap();
    app.reduce(key('b')).unwrap();
    assert_eq!(app.view.composer.text(), "a\nb");
    app.reduce(ctrl('c')).unwrap();
    assert_eq!(app.view.composer.text(), "a\nb");
    assert!(matches!(
        &app.reduce(ctrl('c')).unwrap()[..],
        [Effect::Quit]
    ));
}

#[test]
fn printable_keys_caret_and_modal_navigation_do_not_interfere() {
    let mut app = sample();
    streaming(&mut app);
    assert!(
        matches!(&app.reduce(ctrl('y')).unwrap()[..], [Effect::Copy(text,_)] if text.starts_with("## Client ready"))
    );
    for c in "yes".chars() {
        assert!(app.reduce(key(c)).unwrap().is_empty());
    }
    assert_eq!(app.view.composer.take(), "yes");
    app.view.log.scroll = Some(3);
    for c in "Check Gateway".chars() {
        app.reduce(key(c)).unwrap();
    }
    app.reduce(Action::Key(Key::Home.into())).unwrap();
    app.reduce(Action::Key(Key::End.into())).unwrap();
    assert_eq!(app.view.composer.before_cursor(), "Check Gateway");
    app.reduce(Action::Key(Key::Left.into())).unwrap();
    app.reduce(ctrl('k')).unwrap();
    for action in [
        key('e'),
        ctrl('w'),
        key('x'),
        ctrl('u'),
        Action::Key(Key::PageDown.into()),
        Action::Key(Key::BackTab.into()),
        ctrl('n'),
        ctrl('p'),
        Action::Key(Key::Left.into()),
    ] {
        assert!(app.reduce(action).unwrap().is_empty());
    }
    let picker = app.picker.as_ref().unwrap();
    assert_eq!(picker.query, "");
    assert_eq!(picker.selected, 7);
    assert_eq!(app.view.composer.before_cursor(), "Check Gatewa");
    assert_eq!(app.view.composer.text(), "Check Gateway");
    assert!(app.reduce(ctrl('c')).unwrap().is_empty());
    assert!(app.picker.is_none());
    app.reduce(ctrl('d')).unwrap();
    assert_eq!(app.view.composer.text(), "Check Gatewa");
    assert_eq!(app.view.log.scroll, Some(3));
}
#[test]
fn inline_file_completion_only_starts_on_a_local_token_boundary() {
    let mut app = sample();
    app.reduce(key('@')).unwrap();
    assert!(app.toast.is_none() && app.picker.is_none());
    app.index.selectors.projects[0].roots = vec!["root".into()];
    app.remote = true;
    app.view.composer.take();
    app.reduce(key('@')).unwrap();
    assert!(app.toast.is_none() && app.picker.is_none());
    app.remote = false;
    app.view.composer.insert("user");
    app.reduce(key('@')).unwrap();
    assert!(app.picker.is_none());
    app.view.composer.insert("host ");
    assert!(matches!(&app.reduce(key('@')).unwrap()[..],[Effect::Files(root)] if root=="root"));
}
#[test]
fn short_viewports_keep_modal_hitboxes_out_of_the_approval_dock() {
    let mut app = sample();
    streaming(&mut app);
    approval(&mut app);
    app.view.pending = Some("pending".into());
    app.view.details = true;
    app.view.approvals[0]["kind"]["approval"]["requested"]["command"] =
        json!("long command ".repeat(20));
    for h in 7..=10 {
        for w in [16, 22, 29, 80, 140] {
            app.picker = None;
            let text = screen(&mut app, w, h);
            assert!(text.contains("──"));
            app.picker = Some(picker::Picker::new(
                Kind::Threads,
                vec![Entry {
                    id: "1".into(),
                    label: "中文标题".repeat(10),
                    detail: "中文项目".repeat(10),
                }],
                false,
            ));
            screen(&mut app, w, h);
            assert!(
                app.viewport
                    .hits
                    .iter()
                    .all(|(_, hit)| matches!(hit, state::Hit::Pick(_)))
            );
        }
    }
    app.picker = None;
    let text = screen(&mut app, 80, 24);
    assert!(text.contains("Esc Cancel") && text.contains("Resolve approval above"));
    assert!(text.lines().filter(|s| s.contains("long command")).count() >= 3);
}
#[test]
fn focus_survives_stale_summary_and_resets_on_gap_or_deletion() {
    let mut app = sample();
    approval(&mut app);
    let mut stale = sample().index;
    stale.runs.insert("one".into(), run("one", "running"));
    app.reduce(Action::Index(stale)).unwrap();
    assert!(app.view.waiting() && !app.view.approvals.is_empty());
    app.view.composer.insert("wait until approved");
    assert!(
        app.reduce(Action::Key(Key::Enter.into()))
            .unwrap()
            .is_empty()
    );
    let gap = Action::Frame(Frame::Event {
        channel: "focus".into(),
        run_id: "run-one".into(),
        position: owlagent_protocol::Position::Durable(9),
        event: Value::Null,
        patch: None,
        resume_cursor: "gap".into(),
    });
    assert!(matches!(&app.reduce(gap).unwrap()[..],[Effect::Focus(Some(id))] if id=="one"));
    assert!(app.view.approvals.is_empty() && app.view.run.is_none());
    assert_eq!(app.view.composer.text(), "wait until approved");
    app.reduce(Action::Frame(Frame::Reset {
        channel: "focus".into(),
        reason: "cursor_unavailable".into(),
    }))
    .unwrap();
    assert!(app.toast.is_none());
    app.reduce(Action::Index(Index::default())).unwrap();
    assert_eq!(app.id(), Some("one"));
    app.reduce(Action::Index(Index {
        verified_current: Some(("one".into(), None)),
        ..Index::default()
    }))
    .unwrap();
    assert!(app.current.is_none());
}
#[test]
fn retry_requests_fresh_detail_and_summary_refresh_keeps_pending_prompt() {
    let mut app = sample();
    let mut detail = app.current.clone().unwrap();
    detail.title = Some("Generated schedule thread".into());
    detail.pending_prompt = Some(
        serde_json::from_value(json!({
            "execution_id":"exact-execution", "source_id":"authored", "status":"failed",
            "parts":["Continue"], "mode":"normal", "skill_mentions":[], "can_retry":true
        }))
        .unwrap(),
    );
    app.reduce(Action::Index(Index {
        verified_current: Some(("one".into(), Some(Box::new(detail)))),
        ..Index::default()
    }))
    .unwrap();
    assert_eq!(
        app.current.as_ref().unwrap().title.as_deref(),
        Some("Generated schedule thread")
    );
    app.reduce(Action::Index(sample().index)).unwrap();
    assert_eq!(
        app.current
            .as_ref()
            .unwrap()
            .pending_prompt
            .as_ref()
            .unwrap()
            .execution_id,
        "exact-execution"
    );
    for c in "/retry".chars() {
        app.reduce(Action::Key(Key::Char(c).into())).unwrap();
    }
    let effects = app.reduce(Action::Key(Key::Enter.into())).unwrap();
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::Retry(id) if id == "one"))
    );
}

#[test]
fn immediate_http_results_and_late_context_responses_respect_focus() {
    let mut app = sample();
    let mut t = app.current.clone().unwrap();
    t.config.default_model_id = None;
    app.index.selectors.default_model_id = Some("configured".into());
    t.config_version += 1;
    app.reduce(Action::Updated(t.clone(), false)).unwrap();
    assert_eq!(app.model(), "configured");
    app.index
        .selectors
        .model_presets
        .push(owlagent_protocol::ModelPresetSummary {
            id: "configured".into(),
            name: "actual-model".into(),
            route: "openai/actual-model".into(),
        });
    assert_eq!(app.model(), "actual-model");
    app.reduce(Action::Sent("one".into(), Some(run("one", "running"))))
        .unwrap();
    assert!(matches!(
        &app.reduce(Action::Key(Key::Esc.into())).unwrap()[..],
        [Effect::Cancel(_)]
    ));
    let effects = app
        .reduce(Action::Frame(Frame::ApprovalState {
            channel: "focus".into(),
            run_id: "run-one".into(),
            status: "completed".into(),
            latest_cut_id: None,
            approval_revision: 0,
            approval_soft_deadline: None,
            approval_hard_deadline: None,
            error_code: None,
            pending_approvals: vec![],
            pending_interactions: vec![],
        }))
        .unwrap();
    let [Effect::Context(_, rev)] = effects[..] else {
        panic!()
    };
    app.reduce(Action::Context(app.generation, rev, Some(17)))
        .unwrap();
    assert_eq!(app.view.log.context, Some(17));
    app.reduce(Action::Updated(t, true)).unwrap();
    app.reduce(Action::Context(app.generation, rev, Some(17)))
        .unwrap();
    assert_eq!(app.view.log.context, None);
    app.reduce(Action::Sent("one".into(), Some(run("one", "running"))))
        .unwrap();
    assert!(!app.view.running());
}
#[test]
fn code_click_markdown_sidebar_and_short_scroll() {
    let mut app = sample();
    streaming(&mut app);
    screen(&mut app, 140, 40);
    app.reduce(Action::Scroll(-3)).unwrap();
    assert_eq!(app.view.log.scroll, None);
    let hit = app
        .viewport
        .hits
        .iter()
        .find(|(_, h)| matches!(h, state::Hit::Code(_)))
        .unwrap()
        .1
        .clone();
    assert!(
        matches!(&app.reduce(Action::Click(hit)).unwrap()[..],[Effect::Copy(text,"Copied code")] if text.starts_with("owlagent --thread"))
    );
    app.reduce(Action::Click(state::Hit::Project("OwlSpace".into())))
        .unwrap();
    assert!(!screen(&mut app, 140, 40).contains("Gateway health"));
    app.reduce(Action::Click(state::Hit::Project("OwlSpace".into())))
        .unwrap();
    screen(&mut app, 140, 8);
    app.reduce(Action::SidebarScroll(3)).unwrap();
    screen(&mut app, 140, 8);
    assert!(app.viewport.sidebar_top > 0);
}

#[test]
fn expanded_tool_output_is_bounded_and_footer_prioritizes_connection_state() {
    let mut app = sample();
    let mut tool = item(1, "tool_call", "");
    tool["data"]["result"]["value"] = json!("work\n".repeat(1000));
    app.view
        .log
        .install(
            DisplayWindow {
                history_revision: 0,
                turns: vec![],
                context_percent: None,
                before: None,
                runs: vec![DisplayHead {
                    history_revision: 0,
                    run_id: "run-one".into(),
                    run_ordinal: 1,
                    watermark: 1,
                    active_tail: vec![],
                    sealed_page_digests: vec![],
                    items: vec![tool],
                }],
            },
            false,
        )
        .unwrap();
    app.reduce(ctrl('o')).unwrap();
    let rows = app.view.log.rows(76);
    assert_eq!(rows.len(), 26);
    assert_eq!(rows[25].line.to_string(), "│ … 976 more lines");
    app.remote = true;
    assert!(screen(&mut app, 80, 24).contains(" · remote"));
    app.reconnecting = true;
    let grid = screen(&mut app, 80, 24);
    assert!(grid.contains("reconnecting…") && !grid.contains(" ·  · "));
}

#[test]
fn inline_completion_releases_global_shortcuts() {
    let mut app = sample();
    streaming(&mut app);
    app.index.selectors.projects[0].roots.push("root".into());
    for prefix in ['/', '@'] {
        app.reduce(key(prefix)).unwrap();
        assert!(app.picker.as_ref().unwrap().inline);
        assert!(matches!(
            &app.reduce(ctrl('y')).unwrap()[..],
            [Effect::Copy(..)]
        ));
        assert!(app.picker.is_none());
        assert_eq!(
            app.view.composer.take(),
            if prefix == '/' {
                String::new()
            } else {
                prefix.to_string()
            }
        );
    }
    app.reduce(key('/')).unwrap();
    app.reduce(ctrl('t')).unwrap();
    assert!(matches!(
        app.picker.as_ref().map(|p| p.kind),
        Some(Kind::Threads)
    ));
}

#[test]
fn mcp_elicitation_keeps_the_ordinary_draft_and_submits_the_exact_request() {
    let mut app = sample();
    app.reduce(Action::Paste("Existing draft".into())).unwrap();
    app.reduce(Action::Frame(Frame::ApprovalState {
        channel: "focus".into(), run_id: "run-one".into(), status: "running".into(),
        latest_cut_id: None,
        approval_revision: 0,
        approval_soft_deadline: None, approval_hard_deadline: None, error_code: None, pending_approvals: vec![],
        pending_interactions: vec![json!({"interaction_id":"interaction-original","message":"Choose a region","server_id":"fixture","prompt":{"kind":"form","schema":{"type":"object","properties":{"region":{"type":"string"}}}}})],
    })).unwrap();
    assert!(
        app.reduce(Action::Key(KeyEvent::new(Key::Enter, Mod::NONE)))
            .unwrap()
            .is_empty()
    );
    app.reduce(Action::Paste(r#"{"region":"west"}"#.into()))
        .unwrap();
    let effects = app
        .reduce(Action::Key(KeyEvent::new(Key::Enter, Mod::NONE)))
        .unwrap();
    let [Effect::Respond(thread, interaction, response)] = effects.as_slice() else {
        panic!("Expected MCP response");
    };
    assert_eq!(thread, "one");
    assert_eq!(interaction, "interaction-original");
    assert_eq!(response.content, Some(json!({"region":"west"})));
    assert_eq!(app.view.composer.text(), "Existing draft");
}

#[test]
fn question_and_acp_permission_docks_render_and_submit_distinct_decisions() {
    let mut app = sample();
    app.reduce(Action::Paste("preserve my draft".into()))
        .unwrap();
    let state = |request, revision| {
        Action::Frame(Frame::ApprovalState {
            channel: "focus".into(),
            run_id: "run-one".into(),
            status: "waiting_approval".into(),
            latest_cut_id: Some("cut".into()),
            approval_revision: revision,
            approval_soft_deadline: None,
            approval_hard_deadline: None,
            error_code: None,
            pending_approvals: vec![request],
            pending_interactions: vec![],
        })
    };
    app.reduce(state(json!({"kind":{"external_result":{"arguments":{
        "question":"Choose a color", "options":["Blue","Green"], "min_selections":1, "max_selections":1
    }}},"request_id":"question","target":"ask_user_question"}), 7)).unwrap();
    let grid = screen(&mut app, 95, 25);
    assert!(grid.contains("Choose a color") && grid.contains("[ ] Green"));
    assert!(!grid.contains("Approve"));
    assert!(
        app.reduce(Action::Key(Key::Down.into()))
            .unwrap()
            .is_empty()
    );
    assert!(app.reduce(key(' ')).unwrap().is_empty());
    let decisions = app.reduce(Action::Key(Key::Enter.into())).unwrap();
    assert!(
        matches!(&decisions[..], [Effect::Decide(run, Decision::Answer(value))] if run.approval_revision == 7 && *value == json!({"choices":["Green"]}))
    );
    assert_eq!(app.view.composer.text(), "preserve my draft");
    app.view.composer.take();
    app.reduce(state(json!({"kind":"acp_permission","request_id":"peer","target":"peer tool",
        "title":"Read the workspace?","options":[{"id":"allow","name":"Allow always","kind":"allow_always"}]}), 8)).unwrap();
    let grid = screen(&mut app, 95, 25);
    assert!(grid.contains("Read the workspace?") && grid.contains("Allow always"));
    assert!(
        matches!(&app.reduce(key('y')).unwrap()[..], [Effect::Decide(run, Decision::Approve)] if run.approval_revision == 8)
    );
}

#[test]
fn side_question_routes_separately_and_inbox_count_renders() {
    let mut app = sample();
    app.index.unread_inbox = 3;
    assert!(screen(&mut app, 110, 28).contains("Inbox 3"));
    let effects = local_command(&mut app, "/btw what changed?");
    let [Effect::Side(thread, request, question, None)] = effects.as_slice() else {
        panic!("expected one side request")
    };
    assert_eq!(thread, "one");
    assert_eq!(question, "what changed?");
    app.reduce(Action::Side(
        *request,
        owlagent_protocol::SideEvent::Text {
            delta: "Only the fixture".into(),
        },
    ))
    .unwrap();
    assert!(screen(&mut app, 110, 28).contains("Only the fixture"));
    let copied = app
        .reduce(Action::Key(KeyEvent::new(Key::Char('y'), Mod::CONTROL)))
        .unwrap();
    assert!(matches!(copied.as_slice(), [Effect::Copy(answer, _)] if answer == "Only the fixture"));
    app.reduce(Action::Key(KeyEvent::new(Key::Esc, Mod::NONE)))
        .unwrap();
    assert!(app.side.as_ref().is_some_and(|side| !side.visible));
    assert_eq!(app.view.composer.text(), "");
}

#[test]
fn side_dismissal_cancels_only_the_active_pane_and_respects_picker_priority() {
    let mut app = sample();
    let ask = |app: &mut AppState, question: &str| local_command(app, &format!("/btw {question}"));
    let effects = ask(&mut app, "first");
    let [Effect::Side(_, request, _, None)] = effects.as_slice() else {
        panic!("expected side turn");
    };
    app.reduce(Action::Side(
        *request,
        owlagent_protocol::SideEvent::Admission(owlagent_protocol::SideAdmission {
            accepted: true,
            side_id: "side-one".into(),
            turn_id: Some("turn-one".into()),
            forked_continuation_id: None,
        }),
    ))
    .unwrap();
    app.reduce(ctrl('k')).unwrap();
    assert!(app.picker.is_some());
    assert!(app.reduce(Action::Key(Key::Esc.into())).unwrap().is_empty());
    assert!(app.picker.is_none() && app.side.is_some());
    assert!(app.reduce(Action::Key(Key::Esc.into())).unwrap().is_empty());
    assert!(ask(&mut app, "replacement").is_empty());
    assert!(local_command(&mut app, "/btw").is_empty());
    assert!(app.side.as_ref().is_some_and(|pane| pane.visible));
    let mut switch = vec![];
    let next = app
        .index
        .threads
        .iter()
        .find(|t| t.thread_id == "two")
        .unwrap()
        .clone();
    app.switch(Some(next), &mut switch);
    assert!(
        matches!(switch.as_slice(), [Effect::CancelSide(old, Some((side, turn))), Effect::Focus(Some(new))] if old == "one" && new == "two" && side == "side-one" && turn == "turn-one")
    );
    assert!(app.side.is_none());
    let effects = ask(&mut app, "third");
    let [Effect::Side(_, request, _, None)] = effects.as_slice() else {
        panic!("expected side turn");
    };
    assert!(
        matches!(app.reduce(ctrl('c')).unwrap().as_slice(), [Effect::CancelSide(id, None)] if id == "two")
    );
    app.reduce(Action::Side(
        *request,
        owlagent_protocol::SideEvent::Cancelled,
    ))
    .unwrap();
    app.reduce(Action::Paste("/new replacement".into()))
        .unwrap();
    let effects = app.reduce(Action::Key(Key::Enter.into())).unwrap();
    assert!(
        matches!(effects.as_slice(), [Effect::Side(_, _, question, None)] if question == "replacement")
    );
    assert!(app.reduce(Action::Key(Key::Esc.into())).unwrap().is_empty());
}

#[test]
fn project_mcp_trust_requires_confirmation_of_the_displayed_digest() {
    let mut app = sample();
    app.picker = Some(picker::Picker::new(Kind::Mcp, vec![], false));
    let server = serde_json::from_value(json!({
        "id":"fixture", "transport":"stdio", "trust":"untrusted_changed", "config_sha256":"reviewed-digest",
        "preview":{"transport":"stdio","project_root":"/work","command":"fixture","args":["--inspect"],"cwd":"/work/child"},
        "health":"unknown", "oauth":"not_configured"
    })).unwrap();
    app.reduce(Action::McpRows(
        app.generation,
        app.project.clone(),
        vec![server],
    ))
    .unwrap();
    let enter = || Action::Key(Key::Enter.into());
    assert!(app.reduce(enter()).unwrap().is_empty());
    let view = screen(&mut app, 80, 24);
    for value in [
        "Review Project MCP",
        "--inspect",
        "/work/child",
        "reviewed-digest",
    ] {
        assert!(view.contains(value), "missing {value}");
    }
    assert!(app.reduce(enter()).unwrap().is_empty());
    let effects = app.reduce(key('y')).unwrap();
    assert!(
        matches!(&effects[..], [Effect::McpSelect(Some(project), server)] if project == "OwlAgent" && server.config_sha256 == "reviewed-digest")
    );
}

#[test]
fn rejected_steering_keeps_the_shared_draft_and_new_edits() {
    let mut app = sample();
    app.view.run = Some(run("one", "running"));
    app.reduce(Action::Paste("Keep this text".into())).unwrap();
    let effects = app.reduce(Action::Key(Key::Enter.into())).unwrap();
    let [Effect::Send(id, Some(_))] = effects.as_slice() else {
        panic!("expected live steering")
    };
    assert_eq!(app.view.pending.as_deref(), Some("Keep this text"));
    app.reduce(Action::Paste("\nnew edit".into())).unwrap();
    let receipt = SteeringReceipt::Acp {
        submission_id: "offer".into(),
        acp_acknowledgement: json!({"accepted":false}),
    };
    let error = accept_steering(&receipt).unwrap_err();
    app.reduce(Action::Rejected(id.clone(), error.to_string()))
        .unwrap();
    assert_eq!(app.view.composer.text(), "Keep this text\nnew edit");
}

#[test]
fn shared_restored_pasted_and_predicted_commands_are_not_local_commands() {
    let enter = || Action::Key(Key::Enter.into());
    for text in [
        "!echo never",
        "/attach /tmp/private",
        "/btw never",
        "/mouse off",
    ] {
        let mut app = sample();
        app.view
            .composer
            .project(text.to_owned(), text.len(), vec![]);
        assert!(matches!(
            app.reduce(enter()).unwrap().as_slice(),
            [Effect::Send(_, None)]
        ));
        assert!(app.local.is_none());
        let mut app = sample();
        app.reduce(Action::Paste(text.into())).unwrap();
        assert!(matches!(
            app.reduce(enter()).unwrap().as_slice(),
            [Effect::Send(_, None)]
        ));
    }
    let mut app = sample();
    assert!(
        matches!(local_command(&mut app, "!echo local").as_slice(), [Effect::Shell(command)] if command == "echo local")
    );
    assert_eq!(app.view.composer.text(), "");
    app.reduce(key('!')).unwrap();
    app.reduce(Action::Paste("echo never".into())).unwrap();
    assert!(app.reduce(enter()).unwrap().is_empty());
    assert!(
        matches!(local_command(&mut app, "/attach local.txt").as_slice(), [Effect::Attach(path)] if path == "local.txt")
    );
    assert!(matches!(
        local_command(&mut app, "/mouse off").as_slice(),
        [Effect::Mouse(false)]
    ));
    app.prediction = Some(owlagent_protocol::Prediction {
        continuation_id: "run-old".into(),
        text: "!echo ghost".into(),
    });
    assert!(app.reduce(enter()).unwrap().is_empty());
    assert_eq!(app.view.composer.text(), "");
    app.reduce(Action::Key(Key::Esc.into())).unwrap();
    assert!(app.ghost().is_none());
    app.prediction.as_mut().unwrap().continuation_id = "run-new".into();
    assert!(app.reduce(Action::Key(Key::Tab.into())).unwrap().is_empty());
    assert_eq!(app.view.composer.text(), "!echo ghost");
    assert!(matches!(
        app.reduce(enter()).unwrap().as_slice(),
        [Effect::Send(_, None)]
    ));
}

#[test]
fn selecting_new_again_keeps_the_same_prethread_composer() {
    let mut app = AppState::default();
    app.view.composer.insert("already synced");
    app.switch(None, &mut vec![]);
    assert_eq!(app.view.composer.text(), "already synced");
}

#[test]
fn unified_diff_and_exploring_groups_are_rendered_with_real_styles() {
    let mut log = super::transcript::Transcript::default();
    let tool = |ordinal, name, args| {
        let mut row = item(ordinal, "tool_call", "");
        row["shape"]["name"] = json!(name);
        row["data"]["args"] =
            json!({"kind":"inline","value":serde_json::to_string(&args).unwrap()});
        row
    };
    log.install(
        DisplayWindow {
            history_revision: 0,
            turns: vec![],
            context_percent: None,
            before: None,
            runs: vec![DisplayHead {
                history_revision: 0,
                run_id: "run".into(),
                run_ordinal: 1,
                watermark: 5,
                active_tail: vec![],
                sealed_page_digests: vec![],
                items: vec![
                    tool(1, "file_read", json!({"path":"a"})),
                    tool(2, "file_stat", json!({"path":"a"})),
                    tool(3, "file_list", json!({"path":"b"})),
                    tool(
                        4,
                        "file_patch",
                        json!({"path":"a","old":"a\nb\nc\n","new":"a\nd\nc\n"}),
                    ),
                    tool(5, "file_search", json!({"query":"a"})),
                ],
            }],
        },
        false,
    )
    .unwrap();
    let rows = log.rows(80);
    assert_eq!(
        rows[0].line.to_string(),
        "▸ Exploring · 3 calls · 2 known paths"
    );
    assert!(
        rows.last()
            .unwrap()
            .line
            .to_string()
            .contains("1 calls · 0 known paths")
    );
    let color = |prefix: &str| {
        rows.iter()
            .flat_map(|row| &row.line.spans)
            .find(|span| span.content.starts_with(prefix))
            .unwrap()
            .style
            .fg
    };
    assert_eq!(color("-b"), Some(Color::Red));
    assert_eq!(color("+d"), Some(Color::Green));
    assert_eq!(color("@@"), Some(Color::Cyan));
    log.toggle(rows[0].fold.clone().unwrap());
    assert!(
        log.rows(80)
            .iter()
            .any(|row| row.line.to_string().contains("file_stat"))
    );
}

#[cfg(unix)]
#[test]
fn editor_failure_restores_raw_mouse_paste_and_keyboard_modes_under_pty() {
    use std::{
        fs::File,
        io::Read,
        process::{Command, Stdio},
    };
    let pty = nix::pty::openpty(None, None).unwrap();
    let slave = File::from(pty.slave);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tui::tests::editor_pty_child", "--nocapture"])
        .env("OWLAGENT_EDITOR_PTY_TEST", "1")
        .env("VISUAL", "sh -c 'exit 7'")
        .stdin(slave.try_clone().unwrap())
        .stdout(slave.try_clone().unwrap())
        .stderr(Stdio::from(slave))
        .spawn()
        .unwrap();
    let mut bytes = Vec::new();
    let _ = File::from(pty.master).read_to_end(&mut bytes);
    let output = String::from_utf8_lossy(&bytes);
    assert!(child.wait().unwrap().success(), "{output}");
    assert!(output.contains("editor-child-restored"));
    for sequence in [
        "\x1b[?1049h",
        "\x1b[?1049l",
        "\x1b[?2004h",
        "\x1b[?2004l",
        "\x1b[?1000h",
        "\x1b[?1000l",
        "\x1b[>1u",
        "\x1b[<1u",
    ] {
        assert_eq!(
            output.matches(sequence).count(),
            2,
            "terminal sequence {sequence:?} in {output:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn editor_pty_child() {
    use nix::sys::termios::{LocalFlags, tcgetattr};
    if std::env::var_os("OWLAGENT_EDITOR_PTY_TEST").is_none() {
        return;
    }
    let flags = || tcgetattr(std::io::stdin()).unwrap().local_flags;
    let original = flags();
    assert!(original.contains(LocalFlags::ICANON));
    let screen = Screen::with_keyboard(true).unwrap();
    assert!(!flags().contains(LocalFlags::ICANON));
    let result = screen.suspend(|| {
        assert_eq!(flags(), original);
        local::editor("frozen")
    });
    assert!(result.unwrap_err().to_string().contains('7'));
    assert!(!flags().contains(LocalFlags::ICANON));
    drop(screen);
    assert_eq!(flags(), original);
    println!("editor-child-restored");
}

#[test]
fn ongoing_goal_command_inspects_and_worktree_does_not_change_draft_mode() {
    let mut app = sample();
    assert!(matches!(
        local_command(&mut app, "/goal").as_slice(),
        [Effect::DraftMode(owlagent_protocol::RunMode::Goal)]
    ));
    app.current.as_mut().unwrap().goal = Some(
        serde_json::from_value(json!({
            "goal_id":"goal-1", "revision":1, "objective":"Review evidence", "status":"waiting",
            "iteration":1, "max_iterations":5, "needs_restore_audit":false
        }))
        .unwrap(),
    );
    assert!(
        matches!(local_command(&mut app, "/goal").as_slice(), [Effect::Inspect("goal", Some(id))] if id == "one")
    );
    assert!(local_command(&mut app, "/worktree").is_empty());
    assert!(app.toast.as_deref().unwrap().contains("active Goal"));
    let refresh = app
        .reduce(Action::GoalEditConflict(
            app.generation,
            "Objective changed".into(),
        ))
        .unwrap();
    assert!(matches!(refresh.as_slice(), [Effect::Refresh]));
}

#[tokio::test]
async fn tui_uses_exact_pending_retry_and_checks_missing_sidebar_threads_over_http() {
    use axum::{
        Json, Router,
        http::StatusCode,
        routing::{get, post},
    };
    let mut detail = thread("one", "Off-sidebar root", "OwlAgent");
    detail.retryable_run_id = Some("legacy".into());
    let mut pending = serde_json::to_value(&detail).unwrap();
    pending["pending_prompt"] = json!({
        "execution_id":"exact-execution", "source_id":"authored", "status":"failed",
        "parts":["Continue"], "mode":"normal", "skill_mentions":[], "can_retry":true
    });
    let mut blocked = pending.clone();
    blocked["thread_id"] = json!("blocked");
    blocked["pending_prompt"]["can_retry"] = json!(false);
    detail.thread_id = "fallback".into();
    let router = Router::new()
        .route("/api/v1/status", get(|| async { Json(json!({"instance_id":"fixture","protocol_version":owlagent_protocol::VERSION,"binary_version":"fixture","bind_mode":"local","active_runs":0,"auth_required":false})) }))
        .route("/api/v1/threads", get(|| async { Json(json!([])) }))
        .route("/api/v1/runs", get(|| async { Json(json!([])) }))
        .route("/api/v1/selectors", get(|| async { Json(owlagent_protocol::Selectors::default()) }))
        .route("/api/v1/summary", get(|| async { Json(json!({"counts":owlagent_protocol::SummaryCounts::default()})) }))
        .route("/api/v1/threads/one", get(|| async { Json(pending) }))
        .route("/api/v1/threads/blocked", get(|| async { Json(blocked) }))
        .route("/api/v1/threads/fallback", get(|| async { Json(detail) }))
        .route("/api/v1/threads/temporary", get(|| async { StatusCode::SERVICE_UNAVAILABLE }))
        .route("/api/v1/threads/one/pending-prompt/retry", post(|Json(body): Json<Value>| async move {
            assert_eq!(body["retry_of"], "exact-execution");
            Json(run("pending", "preparing"))
        }))
        .route("/api/v1/threads/fallback/runs/legacy/retry", post(|| async { Json(run("legacy", "preparing")) }));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", socket.local_addr().unwrap());
    let task = tokio::spawn(async { axum::serve(socket, router).await.unwrap() });
    let client = Client::remote(&origin, "fixture".into()).await.unwrap();
    assert!(
        matches!(retry_prompt(&client, "one".into()).await.unwrap(), Action::Sent(_,Some(run)) if run.run_id == "run-pending")
    );
    assert!(
        matches!(retry_prompt(&client, "fallback".into()).await.unwrap(), Action::Sent(_,Some(run)) if run.run_id == "run-legacy")
    );
    assert!(matches!(
        retry_prompt(&client, "blocked".into()).await.unwrap(),
        Action::Toast(_)
    ));
    let verified = index(&client, Some("one".into()))
        .await
        .unwrap()
        .verified_current
        .unwrap()
        .1
        .unwrap();
    assert_eq!(
        verified.pending_prompt.unwrap().execution_id,
        "exact-execution"
    );
    assert!(matches!(
        index(&client, Some("removed".into()))
            .await
            .unwrap()
            .verified_current,
        Some((_, None))
    ));
    assert!(index(&client, Some("temporary".into())).await.is_err());
    task.abort();
}
