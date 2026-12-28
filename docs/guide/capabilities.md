---
title: Compose Capability 2.0 policies in OwlAgent
description: Use the built-in policy catalog, wrap one Run phase and narrow its tool inventory with the OwlAgent Rust facade.
---

# Capabilities

A `Capability` declares reusable policy on an Agent. At Run binding, it gives the driver a `Binding` with its per-Run `BoundCapability`. Hosts supply current resources and grants through `RunBindings`.

## Start with built-in policies

Register only the policies the application needs. This Agent detects repeated calls and supplies bounded working-state tools:

```rust
use owlagent::{Agent, BuildError, DetectLoopsCapability, WorkingStateCapability};

fn research_agent() -> Result<Agent, BuildError> {
    Agent::builder("research")
        .capability(DetectLoopsCapability::default())
        .capability(WorkingStateCapability::default())
        .build()
}
```

| Purpose                  | Capabilities                                                                      | What to bind or configure                                                                 |
| ------------------------ | --------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| Runtime and workspace    | `RuntimeContextCapability`, `FileContextCapability`, `WorkspaceOutlineCapability` | Allowlisted metadata keys; a mounted workspace for bounded guidance and directory context |
| Work across steps        | `WorkingStateCapability`, `HandoffCapability`, `DetectLoopsCapability`            | State bounds, handoff policy, and loop thresholds                                         |
| Select tools and Skills  | `ToolDiscoveryCapability`, `SkillsCapability`                                     | Tool groups and discovery policy; a verified Skill source and selection rules             |
| Fetch or generate media  | `WebCapability`, `NativeImageGenerationCapability`, `DocumentsCapability`         | Authorized Web provider, provider-native image support, or a Host `DocumentConverter`     |
| Select structured output | `StructuredOutputAutoToolChoiceCapability`                                        | An Agent output contract and a model route that supports output tools                     |

`EmbeddedHost` allows the built-in working-state and handoff tools by default. Supply Skill sources or a trusted workspace digest inventory with `with_request_context` for `read_skill`. `with_workspace` gives context and Skill readers a read-only root. It neither trusts arbitrary files nor enables `EnvironmentCapability` tools.

## Wrap a Run phase

The wrapper below forwards the Run and records its completion. `Call::proceed` invokes the next wrapper or the driver-owned operation. Its result is a `Completion` observation.

```rust
use owlagent::{
    Agent, BindContext, Binding, BoundCapability, BuildError, Call, Capability,
    CapabilityId, HookFuture, HookPhase, RunDraft, SafeFailure,
};
use std::sync::Arc;

struct Measure(CapabilityId);

impl Capability for Measure {
    fn id(&self) -> &CapabilityId {
        &self.0
    }

    fn bind(self: Arc<Self>, _: BindContext<'_>) -> Result<Binding, SafeFailure> {
        Ok(Binding::new(MeasureRun))
    }
}

struct MeasureRun;

impl BoundCapability for MeasureRun {
    fn wraps(&self, phase: HookPhase) -> bool {
        matches!(phase, HookPhase::Run)
    }

    fn wrap_run<'a>(&'a self, call: Call<'a, RunDraft>) -> HookFuture<'a> {
        Box::pin(async move {
            let completion = call.proceed().await?;
            eprintln!("run succeeded: {}", completion.succeeded());
            Ok(completion)
        })
    }
}

fn with_metrics() -> Result<Agent, BuildError> {
    Agent::builder("measured")
        .capability(Measure(CapabilityId::new("example.measure")))
        .build()
}
```

Use `Ordering` only when a wrapper must sit outside or inside another capability. Use the `context` callback for a bounded `ContextContribution`, and typed capability inputs for per-Run resources. Checkpointed state uses the capability ID and its `StateCodec`.

Call `proceed()` exactly once for a successful handoff. Return `Err` to reject it. To skip a tool with guidance, set `ArgumentsDraft::checkpoint` and proceed. In `wrap_output`, prompted JSON and malformed native JSON arrive as `OutputCandidate::Text`. Repair the draft and clear `invalid_structured_output` for a repaired native document before proceeding. The driver still parses and validates the result.

`wrap_execute` observes admission. `Completion::admitted()` does not mean the handler finished. Use `observe` with `RunFact::ExecutionSettled` for the target, effect and reply disposition, including retained work. For attempt and model events, use `AttemptStarted`, `AttemptFinished`, `ModelRequest` and `ModelResponse` instead of the removed v0.2 callbacks. Request a summary through `HandoffCapability`; `DriverAction::RequestHandoff` has been removed.

## Narrow the tool surface

A `BoundToolset` prepares registrations for the current `RunView`. A `ToolsetLayer` edits their `Inventory`: filter entries, adjust presentation, or reduce authority. A `TargetHandle` belongs to one preparation. The Host reviews and authorizes the original target after the layers run.

Attach a layer with `Agent::builder("research").tool_layer(layer)` or `Hooks::new().tool_layer(layer)` on an existing capability. Inside `apply`, use `inventory.set_description(handle, "Look up a project")?` to change the model-facing description without changing the handler or its grants.

See [tools and connectors](./tools-and-connectors) for registration, review and execution ownership, and [context and compaction](./compaction) for managing the history visible to a model.
