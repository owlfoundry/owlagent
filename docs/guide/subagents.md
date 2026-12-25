---
title: Inline, Async, and ACP subagents
description: Choose how child Agents execute, who owns their work, and how the Host observes and resumes results.
---

# Subagents

**Features:** Inline and Host-managed Async are available in the base build. For either mode, declare a `ChildEdge` with the child definition, compatibility, and a Host-defined `authority` selector. The Harness passes the selector to the Host as `InlineInvocation.authority` for Inline calls and as `SubagentPlan.authority` for Async calls. Enable `acp` for a separate external ACP v1 client.

| Mode   | Host binding and entry points                                                                                                                                                                                | Observe                                                                                                                                                                                           |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Inline | Bind `InlineHost` with `with_inline_host`. Claim a child identity and supply its scoped resources and model. Use `delegate` with the child name and task, and `resume_subagent` with the returned reference. | The parent observes child events and receives the inline reference and result.                                                                                                                    |
| Async  | Bind `SubagentOperator` with `with_subagent_operator`. Use `delegate_async` to start work and `resume_subagent_async` with the execution and exact retained cut to continue.                                 | Acceptance carries an execution identity. Use `subagent_info` to read its disposition or `subagent_wait` to observe it for a bounded interval. Recover against the same identity on lost contact. |
| ACP    | Create a `subagents::acp::Client` over an authorized duplex stream or supported stdio. Call `open`, `prompt`, and `close` through the client.                                                                | Observe prompt, steering, and cancellation evidence from the bound session. Scope callback authority to the current session, including after an authorized reattachment.                          |

`with_subagent_operator` alone exposes only the Async tools. When both bindings are present, `delegate` still runs Inline; use `delegate_async` to ask the operator to admit separate work.

For the minimal local example, `full_host` builds an Inline child definition, binds a `ScriptedModel` through `RunBindings::new` with the child's identity, and delegates exactly once. The parent and child model requests can be inspected separately. For displays, use [AG-UI stream observation](./stream-and-display); an ACP prompt projection also requires `stream-protocol`.
