---
title: File memory, object references, and media projection
description: Bind versioned memory, import Agent objects, and project media into a serving model's supported request.
---

# Memory, objects, and media

Give a model a file from the `review` mount and reuse its immutable reference. The base build includes memory, object storage interfaces, and media projection. The host supplies a scoped store, an `ObjectExport` with authorization, publication and resolution callbacks, and the [mount catalog](./environments).

## Import one file

Register `ObjectStoreCapability` as `objects` and `FileMemoryCapability` as `memory`. Pass a `FileMemoryMounts` value for the memory owner and the export for the object owner:

```rust
let bindings = bindings
    .with_input(memory.owner().clone(), memory_mounts)
    .with_owner_object_export(objects.owner().clone(), export);
let (bindings, controller) = bindings.with_environment(catalog);
```

Call `asset_ref` with this input:

```json
{"alias":"review","path":"notes.txt","media_type":"text/plain"}
```

Use the returned `owlagent-object://obj_…` URI in a tool field that accepts references. Resolve it through the same owner. Authorize each use before reading payload bytes. A denied use must read zero bytes.

`always_load` adds bounded file memory to a fresh request; use observed versions for writes. Use `RecordMemoryCapability` for searchable records and `mem0` for the optional Mem0 adapter. Keep private checkpoint blobs in a separate `StateBlobStore`.

## Avoid sending the same image twice

```rust
use owlagent::harness::capability::media::MediaProjection;

let bindings = bindings
    .with_provider_file_authorizer(authorize_file)
    .with_media_projection(MediaProjection {
        reference_duplicate_images: true,
        ..Default::default()
    });
```

With `reference_duplicate_images` enabled, the first ordinary inline image gets an `[image:img-N]` marker. Matching later images refer to that anchor in the prepared request. The canonical bytes stay intact. Actionable screenshots and URLs are excluded.

```mermaid Projection changes what the model sees while original bytes remain in history.
flowchart TD
    H[Canonical history] --> P[Media projection]
    P --> M[Model request]
    H --> C[Checkpoint]
```

::: danger Check disclosure on every route
Even without `with_media_projection`, media URLs reject embedded credentials, fragments, and credential-controlled provider storage hosts. A `ProviderFile` uses a separate route, file ID, and MIME check after format and origin validation. Supply `Arc<ProviderFileAuthorizer>` or access is denied.
:::

Next: [expose tools under scoped grants](./tools-and-connectors).
