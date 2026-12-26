---
title: Multi-mount environments and EIP v1 execution
description: Bind Direct Local, Envd, Docker, or E2B as a scoped execution mount in an OwlAgent Run.
---

# Environments

Read `notes.txt` from two directories without exposing a shell. The base build includes Direct Local. Create the two directories below with different file contents, and register `EnvironmentCapability::default()` on the agent. The host supplies a separate `Arc<EnvironmentAuthority>` for each mount.

## Select the mount first

```rust
use owlagent::harness::environment::{
    EnvironmentAuthority, EnvironmentBinding, EnvironmentMount,
    EnvironmentSource, MountCatalog, direct_local::LocalEnvironmentSource,
};
use std::sync::Arc;

fn local(alias: &str, root: &str, grant: Arc<EnvironmentAuthority>) -> EnvironmentMount {
    let source = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
    let descriptor = source.descriptor();
    EnvironmentMount {
        alias: alias.into(), working_directory: None,
        ceiling: descriptor.actions,
        binding: EnvironmentBinding {
            target: descriptor.target,
            configuration_revision: "local-v1".into(),
            authority_revision: "grant-v1".into(),
            authority: grant,
        },
        source,
    }
}

let mounts = MountCatalog::new([
    local("draft", "/srv/draft", draft_grant),
    local("review", "/srv/review", review_grant),
], Some("draft"))?;
let (bindings, controller) = bindings.bind_mounts(mounts);
```

With `file_read`, `{"path":"notes.txt"}` reads from `draft` and `{"alias":"review","path":"notes.txt"}` reads from `review`. A single mount is its own default. With several mounts and no default, omission fails. An unknown alias fails even if the path exists elsewhere.

```mermaid The same relative path resolves against the selected mount's working directory.
flowchart TD
    F[notes.txt] -->|default| D[draft]
    F -->|explicit alias| R[review]
    D --> A["/srv/draft/notes.txt"]
    R --> B["/srv/review/notes.txt"]
```

`working_directory` overrides the source's working directory with an absolute native path. Interpret paths using the selected target's style, including Windows drive paths when supported. A path never switches targets. Use the returned controller for host-side mount changes.

## Copy across mounts

Grant `CopySource` and `CopyDestination` separately. Pass these arguments to `file_copy` and inspect the destination in its receipt:

```json
{"src_alias":"draft","src":"notes.txt","dst_alias":"review","dst":"incoming.txt"}
```

Each missing alias selects the default independently. Both roles are pinned before the source read. Recheck the destination grant before writing. `file_move` stays on one mount.

## Load a skill from a mount

`EnvironmentSkillSource` takes search roots as `EnvironmentFileRef` pairs. An empty list uses `.agents/skills` on the default mount. Supply `digest: [u8; 32]` from the host's independently verified SHA-256 inventory:

```rust
use owlagent::harness::{
    environment::EnvironmentFileRef,
    run::{EnvironmentSkillSource, RequestContext},
};

let file = EnvironmentFileRef {
    alias: "draft".into(),
    path: "/srv/draft/.agents/skills/review/SKILL.md".into(),
};
let skills = EnvironmentSkillSource::new("files", vec![])
    .with_content_digest(file, digest);
let mut context = RequestContext::default();
context.environment_skills.push(Arc::new(skills));
let bindings = bindings.with_request_context(context);
```

Only inventoried files can appear in the catalog. Reading a selected skill checks the mount identity and content digest.

## Choose an execution source

| Source       | Facade feature | Host binding                                                                                                                                                        |
| ------------ | -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Direct Local | Base           | Existing local root, working directory, and optional supported Shell setup; `LocalEnvironmentSource::new(root, cwd, None)` opens a file-only fixture without Shell. |
| Envd         | `envd-client`  | EIP v1 endpoint, authorized Session, and scoped execution mount.                                                                                                    |
| Docker       | `docker`       | Selected endpoint and fixed existing container.                                                                                                                     |
| E2B          | `e2b`          | Account and fixed existing sandbox.                                                                                                                                 |

Next: [connect a browser over Envd](./browser-and-realtime).
