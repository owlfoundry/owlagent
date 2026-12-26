---
title: Give agents scoped memory, object storage, and model media
description: Configure versioned file memory, searchable record memory, object handoffs, and per-model media disclosure in OwlAgent.
---

# Memory, objects, and media

Keep a runbook available across sessions, recall a customer's preferences, or pass one uploaded image between tools without copying it into prompts. The base SDK provides file and record memory capabilities, object interfaces, and media projection. The Host binds a scoped backend per Run. Enable `mem0` only when using the Mem0 record adapter.

## Pick the storage surface

| What you want to remember                 | Bind this                                                  | How the Agent uses it                                                        |
| ----------------------------------------- | ---------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Shared Markdown runbook or user notes     | `FileMemoryCapability` and `FileMemoryStore`               | Read by path, search text, and edit against observed versions                |
| Searchable facts or preferences           | `RecordMemoryCapability` and `RecordMemoryStore`           | Search and enumerate a collection; add, update, or delete records explicitly |
| An immutable file exchanged between tools | `ObjectStoreCapability`, `ObjectStore`, and `ObjectExport` | Import it once, then pass the URI to approved destinations                   |
| Private Run state required for recovery   | `StateBlobStore` via [Host checkpoints](./host-runs)       | Recover the same Run inputs and obligations through a committed cut          |

The same Agent can mount several eligible resources. For example, mount a shared runbook read-only and a customer-specific preference collection under write access. For each mutable resource, select the namespace from authenticated account information before opening the store.

## Mount versioned file memory

`FileMemoryMounts` is the access list for a `FileMemoryCapability` registration. Use `LocalDirFileStore` for a reference implementation backed by a directory. Give each scope a stable `cursor_key`; change it when your policy changes which tree or files are visible. `always_load` lists bounded context files to deliver for a fresh input. Reserve it for short, useful documents.

```rust
use owlagent::RunBindings;
use owlagent::harness::capability::{
    MemoryAccess,
    file_memory::{FileMemoryCapability, FileMemoryMount, FileMemoryMounts},
};
use owlagent::storage::{
    StoreError, memory::file::DEFAULT_WRITE_BYTES, reference::LocalDirFileStore,
};
use std::{path::Path, sync::Arc};

async fn bind_runbook<'a>(
    bindings: RunBindings<'a>,
    memory: &FileMemoryCapability,
    root: &Path,
    tenant_scope: &str,
    cursor_key: String,
) -> Result<RunBindings<'a>, StoreError> {
    let store = LocalDirFileStore::open(root, tenant_scope, DEFAULT_WRITE_BYTES).await?;
    let mount = FileMemoryMount {
        name: "runbook".into(),
        cursor_key,
        access: MemoryAccess::ReadOnly,
        always_load: vec!["overview.md".into()],
        store: Arc::new(store),
    };
    Ok(bindings.with_capability_input(memory, FileMemoryMounts(vec![mount])))
}
```

For an editor Agent, grant `MemoryAccess::ReadWrite` on an isolated tree. Let it read `notes.md` using `memory_file_view`, propose a bounded `memory_file_edit`, and verify the updated content. Edits match `old_string` exactly once; deletion takes the exact version returned by the view. If another writer changed the file, the store reports a version conflict. Read the new version, check whether the proposed change still applies, and then pick a fresh edit. This preserves concurrent updates while keeping ordinary reads and writes simple.

## Add searchable records

Register `RecordMemoryCapability` next to your file capability and bind `RecordMemoryMounts` for the current user. Each mount names one collection, declares read or write access, and opts into initial semantic recall with `recall: true`. Use `memory_record_search` to retrieve focused facts during a task. Record updates use last accepted write semantics, so choose file memory for text that needs collaborative editing with version conflicts.

Here is a read-only favorite-settings collection backed by a provisioned Mem0 endpoint. The Host supplies the origin, credential and user namespace. Select `Mem0Backend::Platform` for Platform or `Mem0Backend::Oss` for your own service; begin with the default public-network policy and opt into private egress only for an approved endpoint.

```rust
use owlagent::RunBindings;
use owlagent::harness::capability::{
    MemoryAccess,
    record_memory::{RecordMemoryCapability, RecordMemoryMount, RecordMemoryMounts},
};
use owlagent::storage::{
    StoreError,
    memory::mem0::{Mem0Backend, Mem0RecordStore},
};
use std::sync::Arc;

fn bind_preferences<'a>(
    bindings: RunBindings<'a>,
    memory: &RecordMemoryCapability,
    backend: Mem0Backend,
    origin: &str,
    user_id: &str,
    credential: &str,
) -> Result<RunBindings<'a>, StoreError> {
    let store = Mem0RecordStore::new(backend, origin, user_id, credential)?;
    Ok(bindings.with_capability_input(
        memory,
        RecordMemoryMounts(vec![RecordMemoryMount {
            name: "preferences".into(),
            cursor_key: format!("preferences:{user_id}"),
            access: MemoryAccess::ReadOnly,
            recall: true,
            store: Arc::new(store),
        }]),
    ))
}
```

## Import and hand off an object

`ObjectStoreCapability` makes `asset_ref` available when the Run has a readable [Environment mount](./environments). `ObjectExport` connects that capability to a scoped store, a URI resolver, an optional publication callback, and an export authorization check. Start locally with `ObjectExport::direct` on a scoped store; it remembers associations in memory. For cross-Run handoffs, store the URI-to-reference association in your catalog and pass its publisher and resolver to an `ObjectExport` bound to the authorized audience.

```rust
use owlagent::RunBindings;
use owlagent::harness::tools::{
    ObjectExport, ObjectExportAuthority, ObjectExportResolver, ObjectRefTools,
    ObjectReferencePublisher,
};
use owlagent::storage::object::ObjectStore;
use std::sync::Arc;

fn bind_catalog<'a>(
    bindings: RunBindings<'a>,
    store: Arc<dyn ObjectStore>,
    resolve: Arc<ObjectExportResolver>,
    publish: Arc<ObjectReferencePublisher>,
    authorize: Arc<ObjectExportAuthority>,
    rules: ObjectRefTools,
) -> RunBindings<'a> {
    bindings.with_object_store_export(ObjectExport {
        store,
        resolve,
        publish: Some(publish),
        authorize,
        rules,
        max_dispatch_bytes: 64 * 1024,
    })
}
```

1. Register `ObjectStoreCapability` with your Agent. Grant the Run access to `review/notes.txt` and call `asset_ref` with the arguments below.
2. Keep the returned `ref` field, an `owlagent-object://obj_…` URI. Use it directly with `asset_info`, or pass it as the entire value of a declared compatible reference field in another tool.
3. For tool argument substitution, allow the exact prepared recipient in `ObjectRefTools`, register its supported object fields, and authorize the object for that tool and operation in `ObjectExport.authorize`. The Harness then resolves the reference and streams bounded payload bytes into the compatible dispatch form.

```json
{"alias":"review","path":"notes.txt","media_type":"text/plain"}
```

Give external recipients distinct grants; for MCP use the fully qualified source and native tool name. Resolve enough metadata to classify the request, and authorize before payload reads. If the destination or object claim changes during review, have the Host verify it again.

## Project media for the selected model

`MediaProjection` prepares the serving request while keeping canonical content intact. Turn on `reference_duplicate_images` when repeated ordinary images dominate the prompt. The first image gets an `[image:img-N]` anchor, and duplicates refer to it. Actionable screenshots retain their coordinate geometry and bypass duplicate anchors. A provider-native file requires its own `ProviderFileAuthorizer` for the exact model route, provider file ID and MIME type.

```rust
use owlagent::harness::capability::media::MediaProjection;
use owlagent::{RunBindings, model::ProviderFileAuthorizer};
use std::sync::Arc;

fn media_policy(
    bindings: RunBindings<'_>,
    authorize: Arc<ProviderFileAuthorizer>,
) -> RunBindings<'_> {
    bindings
        .with_provider_file_authorizer(authorize)
        .with_media_projection(MediaProjection {
            reference_duplicate_images: true,
            ..Default::default()
        })
}
```

Key the authorizer to the authenticated tenant and the file's original provider scope. Apply the same check whenever you prepare a fallback route or restore a checkpoint. If the new route cannot serve a required file, return a disclosure or projection failure to the caller and ask for an authorized alternative. For observing media-related latency, see [observability](./observability).
