---
title: Mount local, Docker, E2B, and Envd environments
description: Configure Run-scoped mounts, route tools by alias, and load verified SKILL.md files from a Rust Host.
---

# Environments and mounts

Give an agent a review folder, a build sandbox, or several workspaces through the same set of file and shell tools. Register `EnvironmentCapability` in the Agent and supply a `MountCatalog` for each Run. Local mounts are available in the base SDK. Enable `docker`, `e2b`, or `envd-client` for the matching remote source.

## Bind a local workspace

A `MountCatalog` lists the mounts visible to one Run and can name a default. Each `EnvironmentMount` pairs an alias and `EnvironmentSource` with a working directory, action ceiling, and `EnvironmentBinding`. The binding identifies the exact target, the configuration and authority revisions, and the callback that approves each use. The Harness opens a source on its first authorized use. The Host decides which source and grant belong to each request.

This example grants file reads in an existing draft directory and adds an optional Shell action in a separate worker directory. On Linux, the example Shell is `/bin/sh -c`; replace the executable and argument prefix for your platform. Pass absolute directories that the current process can open.

```rust
use owlagent::harness::environment::{
    Action, EnvironmentBinding, EnvironmentController, EnvironmentMount, EnvironmentSource,
    MountCatalog, Result,
    direct_local::{LocalEnvironmentSource, NativeShell},
};
use owlagent::{Agent, RunBindings};
use std::sync::Arc;

fn mount(alias: &str, source: Arc<dyn EnvironmentSource>, actions: &[Action]) -> EnvironmentMount {
    let descriptor = source.descriptor();
    let ceiling = descriptor
        .actions
        .into_iter()
        .filter(|action| actions.contains(action))
        .collect::<std::collections::BTreeSet<_>>();
    let grant = ceiling.clone();
    let target = descriptor.target;
    let expected = target.clone();
    EnvironmentMount {
        alias: alias.into(),
        working_directory: None,
        ceiling,
        binding: EnvironmentBinding {
            target,
            configuration_revision: "config-v1".into(),
            authority_revision: "grant-v1".into(),
            authority: Arc::new(move |request| {
                request.target == &expected && grant.contains(&request.action)
            }),
        },
        source,
    }
}

fn bind_local<'a>(
    bindings: RunBindings<'a>,
    draft: &str,
    worker: &str,
    enable_shell: bool,
) -> Result<(RunBindings<'a>, EnvironmentController)> {
    let draft = Arc::new(LocalEnvironmentSource::new(draft, draft, None)?);
    let shell = enable_shell.then(|| NativeShell {
        executable: "/bin/sh".into(),
        argv: vec!["-c".into()],
    });
    let worker = Arc::new(LocalEnvironmentSource::new(worker, worker, shell)?);
    let mut worker_actions = vec![Action::Stat, Action::Read, Action::List];
    if enable_shell {
        worker_actions.push(Action::Shell);
    }
    let catalog = MountCatalog::new(
        [
            mount(
                "draft",
                draft,
                &[Action::Stat, Action::Read, Action::List, Action::CopySource],
            ),
            mount("worker", worker, &worker_actions),
        ],
        Some("draft"),
    )?;
    Ok(bindings.bind_mounts(catalog))
}

fn agent() -> std::result::Result<Agent, owlagent::BuildError> {
    Agent::builder("workspace")
        .capability(owlagent::harness::environment::EnvironmentCapability::default())
        .build()
}
```

`bind_mounts` returns the bindings and an `EnvironmentController`. The service can use that controller to replace or unmount an alias, change the default, and collect cleanup issues. If the catalog is fixed, `bindings.with_mounts(catalog)` lets you chain other binding calls without keeping a controller. Invoke the Agent with `agent.run(input).host(bindings)` and apply your [tool policy](./tools-and-connectors) to the operations it can call.

The local directory root scopes file tools; native Shell runs with the host account’s OS permissions. For untrusted commands, choose an isolated execution source with the required filesystem and network controls.

On POSIX hosts, `LocalEnvironmentSource` spawns each command in its own process group. While retaining the root process identity, teardown sends `TERM` and, after a bounded grace period, `KILL`, then reports `ProcessTreeCleanup::Verified` when the group check returns `ESRCH`. An unconfirmed group reports `ProcessTreeCleanup::Failed` and surfaces a cleanup error on release or close; platforms without group supervision report `ProcessTreeCleanup::Unverified` after reaping the root. Configure the foreground wait before runtime-owned Shell calls release to background execution with `EnvironmentCapability::default().with_shell_release_after(wait)` (default two seconds, minimum 1 ms).

`FilesystemScope::Directory` is the Direct Local default. Set `FilesystemScope::Host` only for a mount whose explicitly authorized native operations should resolve outside its working root. `Environment::read` and `Environment::list` take a `ReadScope`: automatic guidance and outlines use `Confined`, while explicit document conversion honors the mount with `Mount`. Shell working directories and automatic Skill discovery remain confined.

## Route reads and copy explicitly

Relative file paths resolve inside the chosen mount, using its working directory. With the example above, `file_read` with `{"path":"notes.txt"}` uses `draft`; `{"alias":"worker","path":"notes.txt"}` selects `worker`. A single mount is its own default. With multiple mounts and no default, include the alias in each request. An explicit unknown alias produces a routing error.

Cross-mount copy checks both endpoints before reading the source. To copy into a review folder, mount it as `review` with `CopyDestination`, and grant `CopySource` on `draft`. Scope those grants to the actual source and destination paths if only a subset of each root should participate. Supply both aliases on `file_copy`:

```json
{"src_alias":"draft","src":"notes.txt","dst_alias":"review","dst":"incoming.txt"}
```

Keep the returned receipt with the Run's operation record. If the destination write is uncertain, inspect the original destination and effect before trying again. When replacing a mount while a Run is active, use the controller's replacement operation: existing operations keep the original admitted target, and new ones resolve the current alias.

## Connect a remote execution source

Provision the compute outside OwlAgent, then populate its source from trusted provider evidence. Reuse the `mount` function above to grant only the actions relevant to the tenant. A daemon socket, API key, or authenticated carrier stays on the Host side.

| Source and facade feature               | Choose it for                                                              | Evidence and configuration                                                                                            |
| --------------------------------------- | -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `DockerEnvironmentSource` · `docker`    | An existing Docker Engine container                                        | Daemon ID, full container ID, generation from start time and image ID, and an approved `DockerEndpoint`               |
| `E2bEnvironmentSource` · `e2b`          | An existing managed sandbox                                                | Sandbox domain and ID, generation from `startedAt` and `templateID`, and a credentialed `E2bEndpoint`                 |
| `EnvdEnvironmentSource` · `envd-client` | An EIP v1 Device with negotiated files, process, ports, or desktop support | A fixed `EnvdConfig` plus a callback returning access to the authenticated Device and its authorized Session recovery |

The constructors below bind three pre-provisioned targets. `NativeShell` and any file-helper path refer to executables in the remote environment for Docker and E2B. With Envd, choose the permitted `shell_profile` on `EnvdConfig`; the optional key passed to `prepare` identifies the previously retained recovery scope. Resolve it in the Host's Device/Session registry.

```rust
use owlagent::harness::environment::{
    EnvironmentSource, Result, TargetEvidence,
    direct_local::NativeShell,
    docker::{DockerEndpoint, DockerEnvironmentSource},
    e2b::{E2bEndpoint, E2bEnvironmentSource},
    envd::{EnvdAccess, EnvdConfig, EnvdEnvironmentSource},
};
use owlagent::{BoxFuture, CancellationToken};
use std::{path::PathBuf, sync::Arc};

fn docker_source(
    target: TargetEvidence,
    endpoint: DockerEndpoint,
    shell: NativeShell,
    file_helper: PathBuf,
) -> Result<Arc<dyn EnvironmentSource>> {
    Ok(Arc::new(DockerEnvironmentSource::new(
        target,
        "/work",
        "/work",
        Some(shell),
        Some(file_helper),
        endpoint,
    )?))
}
fn e2b_source(
    target: TargetEvidence,
    endpoint: E2bEndpoint,
    shell: NativeShell,
    file_helper: PathBuf,
) -> Result<Arc<dyn EnvironmentSource>> {
    Ok(Arc::new(E2bEnvironmentSource::new(
        target,
        "/work",
        "/work",
        Some(shell),
        Some(file_helper),
        endpoint,
    )?))
}
fn envd_source(
    config: EnvdConfig,
    prepare: impl Fn(Option<String>, CancellationToken) -> BoxFuture<'static, Result<EnvdAccess>>
    + Send
    + Sync
    + 'static,
) -> Result<Arc<dyn EnvironmentSource>> {
    Ok(Arc::new(EnvdEnvironmentSource::new(
        config,
        Arc::new(prepare),
    )?))
}
```

For Docker and E2B, use the respective `generation` constructor with the provider's reported identity. On reconnect, verify that identity before allowing an operation to continue. If ownership changed, let the Host bind a new authorized target and handle any outstanding old-owner receipt separately.

Envd reverse WebSocket carriers apply outbound backpressure to binary transfers (starting at two 64 KiB batches and adapting between 1 and 16 batches from measured RTT) while keeping Pong, cancellation, and keepalive control frames eligible. When no Ping is outstanding, the Host sends an idle keepalive Ping after 20 seconds and closes the carrier if the oldest outstanding Ping remains unacknowledged for 60 seconds after flush (matching the 60-second Envd browser tunnel heartbeat timeout). For a connected, authorized Session, use `ReadySession::update_egress` with `EgressUpdateParams` and read its `EgressStatus` to confirm the active policy.

## Load verified Skills from a mount

A Skill is a directory containing a `SKILL.md` entry. Supply an `EnvironmentSkillSource` with an explicit mount root and the digests of files you trust. Build the digest inventory from a reviewed release or a Host-verified artifact. A file becomes visible when it lies in an immediate child of the root and appears in your trusted inventory; the Harness checks authorization and digest when reading it.

```rust
use owlagent::RunBindings;
use owlagent::harness::{
    environment::EnvironmentFileRef,
    run::{EnvironmentSkillSource, RequestContext},
};
use std::sync::Arc;

fn attach_skills(
    mut context: RequestContext,
    bindings: RunBindings<'_>,
    digest: [u8; 32],
) -> RunBindings<'_> {
    let root = EnvironmentFileRef {
        alias: "draft".into(),
        path: "/srv/draft/.agents/skills".into(),
    };
    let review = EnvironmentFileRef {
        alias: "draft".into(),
        path: "/srv/draft/.agents/skills/review/SKILL.md".into(),
    };
    let source = EnvironmentSkillSource::new("workspace-skills", vec![root])
        .with_content_digest(review, digest);
    context.environment_skills.push(Arc::new(source));
    bindings.with_request_context(context)
}
```

Mount `/srv/draft` with directory listing, stat, and read authority, and allow the appropriate Skill source and read through `RunAuthority`. After replacing a mount or publishing a different Skill version, refresh the Host's digest inventory and offer it to a fresh Run. The recorded alias and revision let you diagnose why a stale selection stopped resolving. For GUI capabilities on the mounted target, see [browser and realtime](./browser-and-realtime).
