---
title: Typed Rust agents, structured output and streams
description: Inject dependencies, choose JSON visibility, handle terminal outcomes and continue a conversation with a checkpoint.
---

# Agents and outputs

Use `Agent<D, O>` to specify what an invocation needs (`D`) and what a successful answer looks like (`O`). Start with `Agent` for plain text. Choose a struct when downstream code needs fields it can validate and use directly.

## Build a typed reporter

In the [provider project](./getting-started), add `cargo add serde_json@1` alongside Serde and Schemars. Pass a model binding that supports structured output to this function. `Deps` supplies the repository; the model chooses the issue number.

```rust
use owlagent::{Agent, ModelBinding, RunResult, Tool};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

struct Deps { repo: String }
#[derive(Deserialize, Serialize, JsonSchema)]
struct Issue { number: u32 }
#[derive(Deserialize, Serialize, JsonSchema)]
struct Report { title: String, detail: String }

async fn report(model: ModelBinding<'_>, repo: String)
    -> Result<RunResult<Report>, Box<dyn std::error::Error>>
{
    let agent: Agent<Deps, Report> = Agent::builder("reporter")
        .deps::<Deps>()
        .instructions("Use the issue reference as the title. Summarize the problem.")
        .tool(Tool::with_deps("reference", "Format an issue reference",
            |d: Arc<Deps>, i: Issue| async move { format!("{}#{}", d.repo, i.number) }))
        .output_json_with_view::<Report>(|r| Some(serde_json::json!({"title": r.title})))
        .max_output_retries(1)
        .build()?;
    let run = agent.run("Issue 42: the queue stalls on restart").deps(Deps { repo });
    Ok(run.embedded(model).await?)
}
```

`build()` fixes the contract. `.deps(value)` supplies one value for this run; tools share it via `Arc<D>`. For a local default, register `.default_dependencies(|| Deps { repo: "owl".into() })`. An explicit run value takes precedence.

Register [Core Capabilities](./capabilities) on the same builder to add policies such as loop detection, working state, and automatic selection of a supported structured output tool.

## Choose what to publish

| Builder                                 | Typed output | `result.public_view` for JSON                |
| --------------------------------------- | ------------ | -------------------------------------------- |
| `.output_text()` (default)              | `String`     | Use the text result                          |
| `.output_json::<Report>()`              | `Report`     | `None`                                       |
| `.output_json_public::<Report>()`       | `Report`     | Whole serialized value; requires `Serialize` |
| `.output_json_with_view::<Report>(...)` | `Report`     | Projection selected by your closure          |

JSON output uses `JsonSchema` and `Deserialize` to check and decode the final value. JSON schema contracts allow two correction attempts by default. Use `max_output_retries(0)` to disable them. Text and output-tool contracts default to zero. Schema corrections identify the schema pointer and constraint, not the rejected value. With `max_output_retries(1)`, a repairable validation failure gives the model one correction attempt within the run budget. Log the terminal disposition and usage when a correction fails.

::: tip Public view
The projection selects the final JSON shown to a consumer. Apply your audience policy separately to history, tool results and streamed text.
:::

## Supply dynamic instructions

Keep the stable role in `.instructions(...)`. In a service, bind `RequestContext` for facts that change between steps. This callback renders a host-selected language as a required instruction. Put retrieved files in `ContextContribution.data` so they remain request data.

```rust
use owlagent::{RunBindings, model::InstructionStability};
use owlagent::harness::run::{ContextContribution, ContextRetention,
    InstructionBlock, InstructionPlacement, RequestContext};
use std::sync::Arc;

fn language(host: RunBindings<'_>, chinese: bool) -> RunBindings<'_> {
    let locale = if chinese { "Chinese" } else { "English" };
    host.with_request_context(RequestContext {
        capture: Some(Arc::new(move |_, _| Ok(ContextContribution {
            instructions: vec![InstructionBlock {
                stable_id: "reply-language".into(), role: None,
                placement: InstructionPlacement { position: 10, exclusive: false },
                stability: InstructionStability::Dynamic,
                text: format!("Respond in {locale}."),
                retention: ContextRetention::Required,
            }],
            data: vec![],
        }))),
        ..Default::default()
    })
}
```

Grant `RunUse::RequestContext` for this host. Assign distinct stable IDs and choose placement relative to other instruction blocks.

## Read the stream to completion

Add `cargo add futures-util`. After binding the run, call `.stream()` to receive incremental `RunEvent`s. Text deltas are previews; use the terminal result to update application state.

```rust
use futures_util::StreamExt;
use owlagent::{Agent, EmbeddedHost, RunEvent, RunResult, harness::run::RunObservation};

async fn preview(agent: &Agent, host: EmbeddedHost<'_>) -> Option<RunResult<String>> {
    let mut events = agent.run("Summarize the patch").embedded(host).stream();
    while let Some(event) = events.next().await {
        match event {
            RunEvent::Observation { observation: RunObservation::ModelTextDelta { text, .. }, .. }
                => print!("{text}"),
            RunEvent::Observation { .. } => {}
            RunEvent::Result(done) => return Some(done.result),
        }
    }
    None
}
```

`None` here signals truncation. For a single awaited result, `.await?` propagates `StreamTruncated`. Both paths lead to the same `RunResult<O>` when drained.

## Handle every outcome

Borrow `result.view()` before consuming the result if you need to save `usage`, `public_history` or the checkpoint handle. For a value-first API, recover the entire result through `IntoOutputError` when extraction fails.

```rust
use owlagent::{IntoOutputError, RunResult, RunResultView};

fn extract<O>(result: RunResult<O>) -> Result<O, RunResult<O>> {
    result.into_output().map_err(|err: IntoOutputError<O>| {
        let status = match err.result().view() {
            RunResultView::Completed(None) => "live session ended",
            RunResultView::Deferred(_) => "save pending tool requests",
            RunResultView::ProviderSuspended => "resume the provider session",
            RunResultView::Failed(_) => "record safe failure",
            RunResultView::Cancelled => "record cancellation",
            _ => "inspect outcome",
        };
        eprintln!("{status}");
        err.into_result()
    })
}
```

`Completed(Some(value))` takes the `Ok` path. `err.failure()` borrows the safe failure when present. Route a deferred result to [human review](./human-in-the-loop-and-steering).

## Continue a conversation

Render `result.public_history.messages` as a transcript. For a follow-up that needs private replay data and tool correlations, load the committed checkpoint and bind the next writer with current authority.

```rust
use owlagent::{Agent, RunBindings, RunStream};
use owlagent::harness::checkpoint::{CheckpointCandidate, RestoreRequest};
use std::sync::Arc;

fn follow_up(agent: &Agent, cut: Arc<CheckpointCandidate>, host: RunBindings<'_>)
    -> RunStream<String>
{
    let next = RestoreRequest::new(cut).with_input("Which test covers that change?");
    agent.resume(next).host(host).stream()
}
```

Choose a continuable cut, keep the thread and lineage, and assign a fresh run ID. See [host runs](./host-runs) for predecessor selection and restore authority.
