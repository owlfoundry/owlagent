---
title: Inline, Async, and ACP subagents
description: Choose how child Agents execute, who owns their work, and how the Host observes and resumes results.
---

# Subagents

Delegate a read-only task while keeping the child's authority explicit. Inline and Async are in the base build. Prepare a built `child` and host implementations of `InlineHost` and `SubagentOperator` for the modes you use.

## Pick the execution owner

```rust
use owlagent::Agent;
use owlagent::harness::{checkpoint::CheckpointCompatibility, subagents::ChildEdge};

let edge = ChildEdge::new(
    "reader", child.definition().clone(),
    CheckpointCompatibility {
        definition: "reader-v1".into(), output: "text-v1".into(),
    },
    "reports-read",
);
let parent = Agent::builder("review").subagent_edge(edge).build()?;
let bindings = bindings
    .with_inline_host(inline_host)
    .with_subagent_operator(operator);
```

`ChildEdge.authority` is a host-defined selector. Resolve `reports-read` to current grants when constructing child bindings. Reject an unknown or revoked selector instead of passing the parent's credentials through.

```mermaid One edge selects the child policy. Either the inline host or the async operator owns execution.
flowchart TD
    E[ChildEdge] -->|delegate| I[InlineInvocation]
    E -->|delegate_async| P[SubagentPlan]
    I --> H[InlineHost]
    P --> O[SubagentOperator]
```

- **Inline:** `InlineInvocation.authority` carries the selector. Claim the child identity and bind its scoped model and resources. `delegate` returns a result and an inline reference for `resume_subagent`.
- **Async:** `SubagentPlan.authority` goes to the operator. `delegate_async` returns an accepted execution identity. Inspect `subagent_info` or `subagent_wait` for completion. After lost contact, look up the same identity; `resume_subagent_async` needs the retained cut.

## Map an external ACP path

Enable `acp` for `subagents::acp::Client`. Open an authorized session, send `prompt`, and call `close` when done. For environment callbacks, implement `EnvironmentHost::map_path`. After validating the active session and peer path style, a read-only mapping can end with:

```rust
use owlagent::harness::{
    environment::EnvironmentFileRef, subagents::acp::environment::PathUse,
};

(use_ == PathUse::Read && path == "/reports/summary.txt").then(|| EnvironmentFileRef {
    alias: "review".into(),
    path: "/srv/review/summary.txt".into(),
})
```

This maps exactly one read to a native file on `review`. Other paths and writes return `None`. Recheck callback authority even after session reattachment.

Next: [meter each generation](./usage-and-pricing) or [project ACP events](./stream-and-display).
