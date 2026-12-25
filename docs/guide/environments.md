---
title: Multi-mount environments and EIP v1 execution
description: Bind Direct Local, Envd, Docker, or E2B as a scoped execution mount in an OwlAgent Run.
---

# Environments

An Environment is a Run's catalog of scoped execution mounts. Register `EnvironmentTools` to expose Environment operations as tools. Build a `MountCatalog` with an explicit default alias as needed, then call `RunBindings::with_environment`. Keep the returned controller in the Host for mount changes; passed-in Run resources use the bound view.

| Source       | Facade feature | Host binding                                                                                                                                             |
| ------------ | -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Direct Local | Base           | Existing local root, working directory, and optional supported Shell setup; `DirectLocal::new(root, cwd, None)` opens a file-only fixture without Shell. |
| Envd         | `envd-client`  | EIP v1 endpoint, authorized Session, and scoped execution mount.                                                                                         |
| Docker       | `docker`       | Selected endpoint and fixed existing container.                                                                                                          |
| E2B          | `e2b`          | Account and fixed existing sandbox.                                                                                                                      |

Each mount declares allowed actions and an authority revision. Select an explicit alias or the configured default, then resolve the path in the selected target’s native style. Compound work pins its targets and normalized operands; approval rechecks the same targets. A successful binding can still expose only a subset of files, process control, port inspection, or computer and clipboard actions. Inspect the live descriptor instead of assuming readiness from the feature flag.

## Remote execution evidence

EIP v1 describes Device and Session lifecycle, operation identity and evidence. Device tunnels can carry [CDP](./browser-and-realtime); carrier reconnection and Session reattachment have different lifetimes. On uncertain delivery, use the original operation identity and the source's recovery evidence. For a fixed Docker or E2B target, keep provisioning and replacement in Host code and treat a changed target as a different binding.

The `full_host` fixture binds a temporary Direct Local mount and reads one authorized file into the [object catalog](./memory-objects-media), without Shell.
