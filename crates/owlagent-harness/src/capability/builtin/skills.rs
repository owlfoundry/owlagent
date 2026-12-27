use super::error;
use crate::{
    capability::{
        ArgumentsDraft, Binding, BoundCapability, Call, Capability, HookFuture, HookPhase,
        Ordering, Position, RunFact, RunView, SurfaceTarget,
    },
    run::{BindContext, SkillRef},
    tools::{BoundToolset, Tool, Toolset},
};
use owlagent_core::{CallDisposition, Content, Message, RequestPart, SafeFailure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

/// A routing aid, independent of Tool permissions and Host review.
#[derive(Clone)]
pub enum SkillTrigger {
    Tool(String),
    Group(String),
    ShellCommand(String),
    FilePath(String),
}
#[derive(Clone)]
pub struct SkillRule {
    pub trigger: SkillTrigger,
    pub skill: String,
}
#[derive(Default, Clone)]
pub struct SkillsCapability {
    pub rules: Vec<SkillRule>,
}
impl Capability for SkillsCapability {
    owner!("skills");
    fn ordering(&self) -> Ordering {
        Ordering {
            position: Position::Inner,
            ..Default::default()
        }
    }
    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(Skills {
            policy: self,
            targets: Mutex::default(),
            reads: Arc::default(),
        }))
    }
}
struct Skills {
    policy: Arc<SkillsCapability>,
    targets: Mutex<Arc<[SurfaceTarget]>>,
    reads: Arc<Mutex<Vec<SkillRef>>>,
}
impl SkillTrigger {
    fn matches(&self, target: &SurfaceTarget, args: &Value) -> bool {
        let d = &target.declaration;
        match self {
            Self::Tool(id) => id == &target.identity || id == &d.name,
            Self::Group(name) => d
                .presentation
                .group
                .as_ref()
                .is_some_and(|g| &g.name == name),
            Self::FilePath(prefix) => ["path", "src", "dst", "source", "destination"]
                .iter()
                .filter_map(|k| args[k].as_str())
                .any(|path| {
                    path == prefix
                        || path
                            .strip_prefix(prefix)
                            .is_some_and(|tail| tail.starts_with(['/', '\\']))
                }),
            Self::ShellCommand(command) => {
                d.name == "shell_exec"
                    && args["command"].as_str().is_some_and(|shell| {
                        shell.split([';', '|', '&', '\n']).any(|part| {
                            let mut words = part.split_whitespace();
                            !command.trim().is_empty()
                                && command
                                    .split_whitespace()
                                    .all(|word| words.next() == Some(word))
                        })
                    })
            }
        }
    }
}
fn reviewed(view: &RunView<'_>, reference: &SkillRef) -> bool {
    let expected = json!(reference);
    view.history().messages.iter().any(|message| {
        let Message::Request(request) = message else {
            return false;
        };
        request.parts.iter().any(|part| {
            let RequestPart::ToolReturn(reply) = part else {
                return false;
            };
            reply.disposition == CallDisposition::Returned
                && reply.content.iter().any(|part| {
                    matches!(part, Content::Structured { role, value }
                    if role == "owlagent.skill"
                        && value["reference"] == expected
                        && value["text"].is_string())
                })
        })
    })
}
impl BoundCapability for Skills {
    fn uses_surface_targets(&self) -> bool {
        true
    }
    fn uses_skill_catalog(&self) -> bool {
        true
    }
    fn wraps(&self, p: HookPhase) -> bool {
        p == HookPhase::Validate && !self.policy.rules.is_empty()
    }
    fn toolsets(self: Arc<Self>) -> Vec<Arc<dyn BoundToolset>> {
        vec![self]
    }
    fn observe<'a>(&'a self, _: RunView<'a>, fact: &'a RunFact) -> HookFuture<'a, ()> {
        Box::pin(async move {
            if let RunFact::SurfacePrepared(surface) = fact {
                *self.targets.lock().expect("skill targets") = surface.targets.clone();
            }
            Ok(())
        })
    }
    fn wrap_validate<'a>(&'a self, mut c: Call<'a, ArgumentsDraft>) -> HookFuture<'a> {
        Box::pin(async move {
            let targets = self.targets.lock().expect("skill targets").clone();
            if let Some(target) = targets.iter().find(|t| t.identity == c.input.target)
                && &target.owner != c.view.owner()
                && let Some(args) = &c.input.arguments
            {
                for rule in &self.policy.rules {
                    if !rule.trigger.matches(target, args) {
                        continue;
                    }
                    let catalog = c.view.skills().catalog();
                    let mut entries = catalog.iter().filter(|i| i.name == rule.skill);
                    let Some(item) = entries.next() else {
                        return Err(error("required_skill_unavailable"));
                    };
                    if entries.next().is_some() {
                        return Err(error("ambiguous_skill"));
                    }
                    if !self
                        .reads
                        .lock()
                        .expect("read skills")
                        .contains(&item.reference)
                        || !reviewed(&c.view, &item.reference)
                    {
                        let message = format!(
                            "Read {} with read_skill before retrying this operation.",
                            json!(rule.skill)
                        );
                        c.input.checkpoint(message);
                        break;
                    }
                }
            }
            c.proceed().await
        })
    }
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Read {
    name: String,
    source: Option<String>,
}
impl BoundToolset for Skills {
    fn id(&self) -> &'static str {
        "skills"
    }
    fn prepare<'a>(&'a self, v: RunView<'a>) -> HookFuture<'a, Toolset> {
        Box::pin(async move {
            let skills = v.skills();
            let reads = self.reads.clone();
            let references = skills
                .catalog()
                .into_iter()
                .map(|i| (i.name, i.reference))
                .collect::<Vec<_>>();
            let version = hex::encode(Sha256::digest(
                serde_json::to_vec(&references).expect("skill references"),
            ));
            let tool = Tool::from_fn(
                "read_skill",
                "Read the exact catalog version of a named skill. Specify source for ambiguous names.",
                move |args: Read| {
                    let skills = skills.clone();
                    let reads = reads.clone();
                    async move {
                        let mut entries = skills.catalog().into_iter().filter(|i| {
                            i.name == args.name
                                && args.source.as_ref().is_none_or(|s| s == &i.reference.source)
                        });
                        let item = entries.next().ok_or_else(|| error("skill_not_found"))?;
                        if entries.next().is_some() {
                            return Err(error("ambiguous_skill"));
                        }
                        let content = skills.read(&item.reference).await?;
                        let mut read = reads.lock().expect("read skills");
                        if !read.contains(&item.reference) {
                            read.push(item.reference);
                        }
                        Ok::<_, SafeFailure>(Content::Structured {
                            role: "owlagent.skill".into(),
                            value: json!({"reference": content.reference, "text": content.text}),
                        })
                    }
                },
            )
            .version(version);
            Ok(Toolset::new().tool(tool))
        })
    }
}
