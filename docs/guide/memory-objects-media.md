---
title: File memory, object references, and media projection
description: Bind versioned memory, import Agent objects, and project media into a serving model's supported request.
---

# Memory, objects, and media

**Features:** Base for memory, objects and media; `mem0` for Mem0 record storage. Bind resources to the owning capability. Private checkpoint blobs are a separate Host store for execution state.

## Load memory and export an object

1. Register `FileMemoryCapability` and pass `FileMemoryMounts` to `with_input(memory.owner().clone(), mounts)`. Set the mount's authorized store and access mode. `always_load` selects paths to deliver as bounded, untrusted context before the first request for new ordinary input. File writes use observed versions; advance the cursor key when the visible scope changes.
2. Use `RecordMemoryCapability` and `RecordMemoryMounts` for searchable records and optional recall. With `mem0`, bind `Mem0RecordStore` for Platform or OSS. Shared namespaces expose search, list and add; use a backend that enforces scope for update or delete.
3. Register `ObjectStoreCapability` and bind a scoped `ObjectStore` and `ObjectExport` through `with_owner_object_export`. Give `asset_ref` a path on an authorized Environment mount. The returned `owlagent-object://obj_*` URI resolves through the owner's publisher and resolver to its immutable stored bytes. Use the retention policy to promote what should outlive temporary storage.

At dispatch, an object reference may be used only in a tool slot that declares reference support. Authorize the exact use before any payload read. Check the returned URI, catalog scope and object bytes independently of the tool's public summary.

## Project media without rewriting history

Set serving limits via `RunBindings::with_media_projection`. For example, set `ContentFilter.max_media_items = Some(0)` and `lossy = true` to project an omission marker while preserving the original media in the checkpoint history. Offer a separately authorized and metered reader with `with_file_media_understanding`, a single-hop fetcher for `MediaUrlCapability`, or a native image saver when the Host can reconcile publication.

The `full_host` test compares a prepared request with the committed canonical history: file memory appears only in the request, media is omitted under the selected serving limit, and `asset_ref` resolves back to the original file bytes.
