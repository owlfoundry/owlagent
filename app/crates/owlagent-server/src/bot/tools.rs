use crate::{
    config::{BotConfig, Config, ProjectRemoteRoot},
    http::Shared,
};
use anyhow::{Context, Result};
use owlagent::{
    AgentBuilder, RunBindings,
    core::{ErrorKind, SafeFailure},
    harness::{
        environment::{ComputerCapability, EnvironmentController, EnvironmentMount, MountCatalog},
        tools::{Tool, ToolAdapter, ToolDeclaration, ValidatedInvocation},
    },
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

fn unavailable(code: &str) -> SafeFailure {
    SafeFailure::new(
        ErrorKind::InputOrBinding,
        code,
        "The selected assistant operation is unavailable.",
    )
}

#[derive(Clone)]
enum Target {
    Local(String),
    Remote(ProjectRemoteRoot),
}

type Targets = Arc<BTreeMap<String, Target>>;

#[derive(Clone)]
enum Operation {
    List(Shared, Arc<Config>, Targets),
    Open(Shared, Arc<Config>, Arc<EnvironmentController>, Targets),
    Publish(Shared, String),
}
impl ToolAdapter for Operation {
    fn validate(&self, args: Value) -> Result<ValidatedInvocation, SafeFailure> {
        let op = self.clone();
        let input = match self {
            Self::List(..) => String::new(),
            Self::Open(..) => args["target"]
                .as_str()
                .ok_or_else(|| unavailable("environment_target_required"))?
                .to_owned(),
            Self::Publish(..) => args["text"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 16 * 1024)
                .ok_or_else(|| unavailable("invalid_bot_message"))?
                .to_owned(),
        };
        Ok(ValidatedInvocation::local(args, move |call| {
            Box::pin(async move {
                if call.is_cancelled() {
                    return Err(unavailable("run_cancelled"));
                }
                let output = match op {
                    Self::List(app, snapshot, targets) => {
                        let root = &snapshot.resolved.root;
                        let targets = targets.iter().map(|(id, target)| {
                            let ready = match target {
                                Target::Local(_) => true,
                                Target::Remote(remote) => app.envd.project_device_online(root, remote),
                            };
                            json!({"id":id,"status":if ready {"available"} else {"unavailable"}})
                        }).chain([json!({"id":"host-desktop","status":if desktop_allowed(&app, &root.webui.bot) {"available"} else {"unavailable"}})]).collect::<Vec<_>>();
                        Ok::<_, SafeFailure>(json!({"default":"bot","targets":targets}))
                    }
                    Self::Open(app, snapshot, controller, targets) => {
                        let alias = format!("target-{}", uuid::Uuid::new_v4().simple());
                        let root = &snapshot.resolved.root;
                        let config = &root.webui.bot;
                        let mount = if input == "host-desktop" {
                            if !desktop_allowed(&app, config) {
                                return Err(unavailable("computer_sharing_disabled"));
                            }
                            app.envd
                                .desktop_mount(&app, super::ID, &input, alias.clone())
                                .await
                        } else {
                            match targets
                                .get(&input)
                                .ok_or_else(|| unavailable("environment_target_unknown"))?
                            {
                                Target::Local(path) => mount(&app, path, &alias, config),
                                Target::Remote(remote) => {
                                    let thread = app
                                        .db
                                        .read(|db| crate::threads::find(db, super::ID))
                                        .await
                                        .map_err(|_| {
                                            unavailable("environment_target_unavailable")
                                        })?;
                                    app.envd
                                        .project_remote_entry(
                                            &app,
                                            &thread,
                                            root,
                                            remote,
                                            alias.clone(),
                                        )
                                        .await
                                        .map(|mount| restrict(mount, config))
                                }
                            }
                        }
                        .map_err(|_| unavailable("environment_target_unavailable"))?;
                        controller
                            .mount(mount)
                            .map_err(|_| unavailable("environment_mount_failed"))?;
                        Ok(json!({"alias":alias,"default":"bot"}))
                    }
                    Self::Publish(app, run) => {
                        let id = crate::checkpoint::hash(
                            &serde_json::to_vec(&call.occurrence().call)
                                .map_err(|_| unavailable("invalid_bot_message"))?,
                        );
                        let id = format!("{run}:{id}");
                        let state = app.clone();
                        let notify_run = run.clone();
                        let output=app.db.publish(move|db|{
                        let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM runs WHERE run_id=?1 AND thread_id=?2 AND ended_at IS NULL)",rusqlite::params![run,super::ID],|r|r.get(0))?;
                        anyhow::ensure!(active,"bot run is inactive");
                        let written=super::message(db,&run,&input,&id)?;
                        Ok((id,written))
                    },move|(_,written)|if *written{super::changed(&state);state.push.offer(crate::push::Event::bot(&notify_run));}).await.map_err(|_|unavailable("bot_message_not_published"))?;
                        Ok(json!({"message_id":output.0}))
                    }
                }?;
                Ok(vec![owlagent::Content::Text(output.to_string())])
            })
        }))
    }
}

fn mount(app: &Shared, path: &str, alias: &str, config: &BotConfig) -> Result<EnvironmentMount> {
    let mut mount = app
        .envd
        .direct_mount_entries("default", &[path.to_owned()])?
        .pop()
        .context("assistant mount missing")?;
    alias.clone_into(&mut mount.alias);
    Ok(restrict(mount, config))
}

fn restrict(mut mount: EnvironmentMount, config: &BotConfig) -> EnvironmentMount {
    mount.ceiling.retain(|action| {
        let name = action.name();
        if name.starts_with("file_") {
            config.files_enabled.unwrap_or(true)
        } else if name.starts_with("computer_") {
            false
        } else {
            config.shell_enabled.unwrap_or(false)
        }
    });
    mount
}

pub(crate) fn bind<'a>(
    app: &Shared,
    snapshot: &Config,
    run: &str,
    bindings: RunBindings<'a>,
    mut builder: AgentBuilder,
) -> Result<(RunBindings<'a>, AgentBuilder)> {
    let config = &snapshot.resolved.root.webui.bot;
    let root = super::workspace(app).canonicalize()?;
    let root = root.to_str().context("assistant path is not Unicode")?;
    let catalog = MountCatalog::new([mount(app, root, "bot", config)?], Some("bot"))?;
    let (bindings, controller) = bindings.bind_mounts(catalog);
    let targets = Arc::new(
        snapshot
            .resolved
            .root
            .projects
            .iter()
            .filter(|(_, project)| {
                project
                    .environment_profile
                    .as_deref()
                    .is_none_or(|env| matches!(env, "default" | "local"))
            })
            .flat_map(|(id, project)| {
                let local =
                    project.roots.iter().enumerate().map(move |(i, root)| {
                        (format!("{id}:{}", i + 1), Target::Local(root.clone()))
                    });
                let remote = project
                    .remote_roots
                    .iter()
                    .enumerate()
                    .map(move |(i, root)| {
                        (
                            format!("{id}:device:{}", i + 1),
                            Target::Remote(root.clone()),
                        )
                    });
                local.chain(remote)
            })
            .collect::<BTreeMap<_, _>>(),
    );
    if desktop_allowed(app, &snapshot.resolved.root.webui.bot) {
        builder = builder.capability(ComputerCapability::default());
    }
    let snapshot = Arc::new(snapshot.clone());
    let operations = [
        (
            "list_environment_targets",
            "List configured workspace targets. Host desktop availability is explicit.",
            None,
            Operation::List(app.clone(), snapshot.clone(), targets.clone()),
        ),
        (
            "open_environment_target",
            "Mount a configured target without changing the assistant default mount.",
            Some("target"),
            Operation::Open(app.clone(), snapshot, Arc::new(controller), targets),
        ),
        (
            "publish_bot_message",
            "Publish a visible assistant message to the owner.",
            Some("text"),
            Operation::Publish(app.clone(), run.to_owned()),
        ),
    ];
    for (name, description, arg, op) in operations {
        let schema = if let Some(arg) = arg {
            json!({"type":"object","properties":{(arg):{"type":"string"}},"required":[arg],"additionalProperties":false})
        } else {
            json!({"type":"object","additionalProperties":false})
        };
        builder = builder.tool(Tool::adapted(
            ToolDeclaration::new(name, schema).description(description),
            op,
        ));
    }
    Ok((bindings, builder))
}

fn desktop_allowed(app: &Shared, config: &crate::config::BotConfig) -> bool {
    config.computer_enabled.unwrap_or(false)
        && app
            .config
            .borrow()
            .resolved
            .root
            .webui
            .bot
            .computer_enabled
            .unwrap_or(false)
        && crate::envd::LocalEnvdManager::host_desktop_allowed(app)
}

#[tokio::test]
async fn bot_desktop_requires_opt_in_in_the_captured_and_current_config() -> Result<()> {
    for (setting, allowed) in [(None, false), (Some(false), false), (Some(true), true)] {
        let dir = tempfile::tempdir()?;
        let bot = setting.map_or_else(|| json!({}), |value| json!({"computer_enabled":value}));
        std::fs::write(
            dir.path().join("owlagent.yaml"),
            json!({
                "envd":{"computer_use":true},"webui":{"bot":bot},
            })
            .to_string(),
        )?;
        let (server, app) = crate::tests::Server::inspected(dir.path()).await;
        let captured = app.config.borrow().resolved.root.webui.bot.clone();
        assert_eq!(desktop_allowed(&app, &captured), allowed);
        let mut stale = captured;
        stale.computer_enabled = Some(!allowed);
        assert!(!desktop_allowed(&app, &stale));
        drop(app);
        server.stop().await;
    }
    Ok(())
}
