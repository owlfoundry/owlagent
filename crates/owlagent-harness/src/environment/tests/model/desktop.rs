use owlagent_core::{Message, RequestPart, ToolReturnPart};

use super::*;

const DESKTOP_ACTIONS: &[Action] = &[
    Action::ComputerObserve,
    Action::ComputerPressKeys,
    Action::ComputerReadClipboard,
    Action::ComputerA11YDescribe,
    Action::ComputerA11YRoots,
];

fn desktop_catalog() -> (MountCatalog, Provider, Provider) {
    let selected = Provider::new("selected", DESKTOP_ACTIONS);
    let other = Provider::new("other", DESKTOP_ACTIONS);
    let catalog = MountCatalog::new(
        [selected.mount("default"), other.mount("other")],
        Some("default"),
    )
    .unwrap();
    (catalog, selected, other)
}

fn image_model(turns: impl IntoIterator<Item = Vec<Step>>) -> Arc<ScriptedModel> {
    let mut profile = owlagent_model::testing::fixture_profile();
    profile.capabilities.media_bytes = owlagent_model::Support::Yes;
    profile.capabilities.image_mime = Some(BTreeSet::from(["image/jpeg".into()]));
    Arc::new(ScriptedModel::from_steps(turns).with_profile(profile))
}

fn last_reply(history: &owlagent_core::CanonicalHistory) -> &ToolReturnPart {
    history
        .messages
        .iter()
        .rev()
        .find_map(|message| {
            let Message::Request(request) = message else {
                return None;
            };
            request.parts.iter().rev().find_map(|part| match part {
                RequestPart::ToolReturn(reply) => Some(reply),
                _ => None,
            })
        })
        .expect("tool return in next model request")
}

#[tokio::test]
async fn desktop_alias_null_selects_the_default_mount() {
    let agent = builder()
        .capability(Arc::new(ComputerTools::default()))
        .build()
        .unwrap();
    for (name, operands) in [
        ("computer_observe", json!({"alias":null})),
        (
            "computer_press_keys",
            json!({"alias":null,"keys":["enter"]}),
        ),
        ("computer_read_clipboard", json!({"alias":null})),
        ("computer_accessibility_describe", json!({"alias":null})),
        ("computer_accessibility_roots", json!({"alias":null})),
    ] {
        let (catalog, selected, other) = desktop_catalog();
        let model = image_model([tool(name, &operands), text("done")]);
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let result = agent
            .run(
                (),
                input(),
                host.bindings().0.with_environment(catalog).0,
                RunOverrides::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("done"),
            "{name}: {:?}",
            result.outcome.disposition()
        );
        let requests = model.received();
        let reply = last_reply(requests[1].0.history());
        assert_eq!(reply.disposition, CallDisposition::Returned, "{name}");
        assert_eq!(selected.record.opens.load(SeqCst), 1, "{name}");
        assert_eq!(other.record.opens.load(SeqCst), 0, "{name}");
    }
}

#[tokio::test]
async fn invalid_desktop_aliases_do_not_fall_back_to_the_default() {
    let agent = builder()
        .capability(Arc::new(ComputerTools::default()))
        .build()
        .unwrap();
    for name in ["computer_observe", "computer_accessibility_describe"] {
        let invalid = if name == "computer_observe" {
            "computer_arguments_invalid"
        } else {
            "environment_invalid_arguments"
        };
        for (alias, expected) in [("", invalid), ("unknown", "environment_select_mount")] {
            let (catalog, selected, other) = desktop_catalog();
            let model = model([tool(name, &json!({"alias":alias})), text("done")]);
            let host = TestHost::new(model.clone())
                .with_execution(Arc::new(TestExecution::default()), false);
            agent
                .run(
                    (),
                    input(),
                    host.bindings().0.with_environment(catalog).0,
                    RunOverrides::default(),
                )
                .await
                .unwrap();
            let requests = model.received();
            let reply = last_reply(requests[1].0.history());
            let CallDisposition::Failed(error) = &reply.disposition else {
                panic!(
                    "{name}: alias {alias:?} unexpectedly returned {:?}",
                    reply.disposition
                )
            };
            assert_eq!(error.code, expected, "{name}: {alias:?}");
            assert_eq!(selected.record.opens.load(SeqCst), 0);
            assert_eq!(other.record.opens.load(SeqCst), 0);
        }
    }
}

#[cfg(all(feature = "browser", feature = "codeact"))]
mod nested_media {
    use owlagent_core::{BytesValue, MediaSource};

    use crate::capability::{
        browser::BrowserUseCapability,
        codeact::{
            CodeActCapability, CodeActFault, CodeActLimits, CodeActRequest, CodeActRunner,
            CodeActRuntime, CodeActSession,
        },
        media::{ContentFilter, ImageFilter, MediaProjection},
    };

    use super::*;

    struct Screenshots;

    impl CodeActRuntime for Screenshots {
        fn supports(&self, _: CodeActLimits) -> bool {
            true
        }
        fn open(
            &self,
            _: CodeActLimits,
        ) -> std::result::Result<Arc<dyn CodeActSession>, CodeActFault> {
            Ok(Arc::new(Self))
        }
    }

    impl CodeActSession for Screenshots {
        fn evaluate(
            &self,
            request: CodeActRequest,
        ) -> ModelFuture<'static, std::result::Result<Value, CodeActFault>> {
            Box::pin(async move {
                for _ in 0..2 {
                    for (name, operands) in [
                        ("browser_screenshot", json!({})),
                        ("computer_observe", json!({})),
                        ("browser_screenshot", json!({"visual_action":true})),
                    ] {
                        request.callbacks.call(name.into(), operands).await.unwrap();
                    }
                }
                Ok(json!("captured"))
            })
        }

        fn close(&self) -> ModelFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    async fn run(
        name: &str,
        images: Option<ImageFilter>,
    ) -> (Arc<ScriptedModel>, HarnessRunResult<String>) {
        let (catalog, _, _) = desktop_catalog();
        let (browser, tasks) = crate::browser::screenshot_fixture(&desktop_jpeg());
        let model = image_model([tool(name, &json!({"code":"capture"})), text("done")]);
        let host =
            TestHost::new(model.clone()).with_execution(Arc::new(TestExecution::default()), false);
        let agent = builder()
            .capability(Arc::new(ComputerTools::default()))
            .capability(Arc::new(
                BrowserUseCapability::new([crate::browser::BrowserTool::Screenshot])
                    .with_codeact_tools([crate::browser::BrowserTool::Screenshot]),
            ))
            .capability(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            .tool_override(
                "tool/native/run_code",
                crate::tools::ToolOverride {
                    presentation: Some(crate::tools::ToolPresentation {
                        rename: Some(name.into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .build()
            .unwrap();
        let bindings = host
            .bindings()
            .0
            .with_environment(catalog)
            .0
            .with_browsers(browser)
            .with_codeact_runtime(Arc::new(Screenshots))
            .with_media_projection(MediaProjection {
                reference_duplicate_images: true,
                content: ContentFilter {
                    lossy: true,
                    ..Default::default()
                },
                images,
                ..Default::default()
            });
        let result = agent
            .run((), input(), bindings, RunOverrides::default())
            .await
            .unwrap();
        for task in tasks {
            task.abort();
        }
        (model, result)
    }

    #[tokio::test]
    async fn codeact_projects_mixed_screenshots_by_their_own_geometry() {
        let (model, result) = run("capture_code", None).await;
        assert_eq!(
            result.output.as_deref(),
            Some("done"),
            "{:?}",
            result.outcome.disposition()
        );
        let requests = model.received();
        let reply = last_reply(requests[1].0.history());
        assert_eq!(reply.disposition, CallDisposition::Returned);
        let mut observations = Vec::new();
        let mut images = Vec::new();
        let mut geometry = None;
        for part in &reply.content {
            match part {
                Content::Structured { role, value } if role == "computer" || role == "browser" => {
                    geometry = Some((role.as_str(), value));
                }
                Content::Image {
                    source: MediaSource::Bytes(BytesValue::Inline(bytes)),
                    ..
                } => {
                    let (role, value) = geometry.take().unwrap();
                    assert_eq!(*bytes, desktop_jpeg());
                    if role == "computer" {
                        observations.push(value["observation_id"].as_str().unwrap());
                        images.push("pixel");
                    } else if value["visual_action"] == true {
                        images.push("actionable browser");
                    } else {
                        images.push("ordinary browser");
                    }
                }
                _ => {}
            }
        }
        assert_eq!(
            images,
            [
                "ordinary browser",
                "pixel",
                "actionable browser",
                "pixel",
                "actionable browser"
            ]
        );
        assert_ne!(observations[0], observations[1]);
    }

    #[tokio::test]
    async fn codeact_rejects_an_oversized_pixel_screenshot_before_model_dispatch() {
        let (model, result) = run(
            "run_code",
            Some(ImageFilter {
                max_dimension: 256,
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(failed(&result), "screenshot_recapture_required");
        assert_eq!(model.received().len(), 1);
    }
}
