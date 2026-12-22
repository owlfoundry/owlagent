# 12. Memory, Objects, and Media

## Design Position

OwlAgent keeps three binary and knowledge planes strictly separated at both type and runtime boundaries:

1. **Continuation Blob Storage (`StateBlobStore`):** Host-owned externalization of inline `BytesValue` payloads into `BytesValue::Ref(BlobRef)` and retained inline subagent checkpoints referenced by `HarnessState`, owned by [Checkpoints, Context, and Compaction](07-checkpoints-context-and-compaction.md).
2. **Scoped Immutable Objects (`ObjectStore`):** Run-bound immutable binary catalog (`owlagent-object://obj_*`) enabling cross-tool byte reuse via Object Reference Transport without embedding base64 in model history.
3. **Cross-Conversation Agent Memory (`FileMemoryStore` and `RecordMemoryStore`):** Untrusted knowledge persisted across Threads with explicit read/write tools and first-input context projection.

Alongside these storage planes, OwlAgent defines a deterministic, copy-on-write **Media and Pre-Model Filter Pipeline** (`MediaProfileOverride`, `ContentFilter`, `ImageFilter`, `AudioInputPolicy`, `VideoInputPolicy`, `FileUnderstanding`, `read_media_url`, `ColdStartFilter`, and `NativeImageGeneration`) that adapts multimodal history for each attempt's serving model without mutating canonical history or source bytes.

## Ownership Matrix

| Concern                                                                        | Owner                                                           |
| ------------------------------------------------------------------------------ | --------------------------------------------------------------- |
| `ObjectStore`, `FileMemoryStore`, `RecordMemoryStore` traits & local backends  | `owlagent-storage` (zero HTTP by default; `mem0` feature-gated) |
| Object scope, authorization, quotas, TTL/LRU eviction, physical persistence    | Host                                                            |
| Capture, `asset_*` management tools, Object Reference Transport substitution   | `ObjectStoreCapability` (`owlagent-harness`)                    |
| File memory CAS tools, read-set dependency guards, context cursors, projection | `FileMemoryCapability` (`owlagent-harness`)                     |
| Record memory tools, bounded parallel recall, untrusted XML-safe projection    | `RecordMemoryCapability` (`owlagent-harness`)                   |
| Pre-model media profiles, raster preparation, eviction, cold-start reduction   | Media filter Capabilities (`owlagent-harness`)                  |
| Durable checkpointing of `HarnessState` and `MemoryCursors`                    | Host                                                            |

## Scoped Object Store

`ObjectStoreCapability` requires a Host-supplied `RunBindings.object_store`. Missing stores or orphan bindings fail preparation before model work. Knowing an object ID grants no access; every operation executes under current Host Run authority. `ObjectStore` and `StateBlobStore` are completely isolated namespaces: a `BlobRef` cannot be read through `ObjectStore`, and an `ObjectRef` cannot be loaded through `StateBlobStore`.

### Store Operations and Retention Lifecycle

| Operation                       | Contract                                                                                                            |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `put(bytes, media_type, name?)` | Admits immutable bytes into `temporary` retention; returns `ObjectInfo` with unique immutable `obj_*` identifier.   |
| `read(object_id)`               | Returns call-local owned bytes independently of later eviction or deletion; refreshes temporary LRU access time.    |
| `info(object_id)`               | Returns payload-free `ObjectInfo` (`object_id`, `media_type`, `size`, `sha256`, `name?`, `retention`).              |
| `store(object_id)`              | Idempotently promotes an available entry from `temporary` to `stored`; cannot resurrect expired or deleted entries. |
| `list(offset, limit)`           | Returns bounded metadata page (default `50`, maximum `100`); does not refresh temporary LRU access.                 |
| `delete(object_id)`             | Removes the entry from future lookup without affecting bytes already owned by completed reads.                      |

Presentation encodes references as `owlagent-object://obj_<opaque-id>` and never includes raw bytes or base64. Temporary entries are bounded by Host idle TTL, entry count, and total byte quotas; `stored` entries are excluded from temporary eviction. There are **no approval-lifetime pins**: a temporary object may expire while a deferred call awaits approval, and persisted history preserves only the reference string, not object availability.

### Capture and Management Tools

When `capture_media = true`, `ObjectStoreCapability` snapshots `BinaryContent` from user prompts and ordinary tool returns (up to `max_object_bytes`, default 100 MiB, hard ceiling 512 MiB) into temporary storage and attaches compact structured reference metadata beside native media—preserving native vision/audio projection and actionable screenshot geometry. Additive capture never fetches arbitrary URLs and never fails a valid Run on Host size rejection (reporting unavailable capture while keeping native content intact).

| Tool                             | Contract                                                                                                 |
| -------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `asset_ref(path, media_type?)`   | Imports one authorized regular Environment file through a pinned file scope into `temporary` retention.  |
| `asset_store(ref?, path?)`       | Promotes an existing ref or imports and promotes an Environment file; requires exactly one of the two.   |
| `asset_info(ref)`                | Returns payload-free `ObjectInfo` metadata and canonical `owlagent-object://obj_*` reference.            |
| `asset_list(offset=0, limit=50)` | Returns a bounded metadata page (`limit <= 100`).                                                        |
| `asset_delete(ref)`              | Deletes the entry from the current Run's store.                                                          |

Management tools consume references directly, never expand their own arguments, and never interpret Environment paths as raw Host paths.

### Object Reference Transport

Object Reference Transport substitutes `owlagent-object://obj_*` strings with base64 exclusively at the final target dispatch boundary for opted-in tools whose string arguments accept base64. Targets default to unsupported. Opt-in uses either native tool metadata (`owlagent.harness.supports_object_refs = true`) or a case-sensitive `object_ref_tools` map evaluated against **original unprefixed tool names** (before Host prefixes or `ToolSearch` grouping):

1. Exact tool-name entries beat all wildcard patterns.
2. Among matching `*` wildcard patterns (`*` matches zero or more characters anywhere; all other characters are literal), the pattern with more literal (non-`*`) characters wins.
3. Ties in literal character count resolve to `false`, independently of mapping order.
4. Matching rules override native metadata; unmatched tools retain their native declaration (default `false`).

```mermaid
flowchart LR
    Args["Reference-valued arguments"] --> Gate["Tool permissions and review"]
    Gate -->|deny or defer| Stop["No object read"]
    Gate -->|admissible| Validate["Validate candidate once"]
    Validate --> Coverage["Check effective target and argument coverage"]
    Coverage -->|denied or awaiting decision| Stop
    Coverage -->|authorized| Sub["Authorize reads and substitute base64 in final arguments"]
    Sub --> Target["Tool or MCP target"]
```

Target-dispatch and Rust composition invariants:

- **Composition rejection:** Custom Rust tools whose deserialization or validation layer cannot admit `ObjectRef` strings alongside constrained string schemas MUST fail explicitly at composition time rather than silently failing at runtime.
- **Single-pass validation:** The front gate checks target permissions and review before custom validation. Validate an admitted candidate once and check that the resulting values are covered; an uncovered change needs fresh authorization. A denied or unresolved proposal performs no `ObjectStore::read`. Substitution does not rerun validation.
- **Target-only recursive substitution:** Final dispatch recursively replaces whole `ObjectRef` string values only at substitutable fields of the resolved target declared under [tool preparation](05-tools-permissions-and-deferred.md), including nested map values, array items, and typed fields, inside a call-local copy—never dictionary keys, substrings, CodeAct program source, or proxy envelopes. Each distinct remaining reference is read at most once per call; references removed by validation hooks are not read. Substitution never re-runs validators, default factories, or hooks, and expanded base64 never enters tool-call history, approval requests, or CodeAct source.

## File Memory

File memory mounts one or more named UTF-8 text trees (`read` or `write` access) backed by `FileMemoryStore`. The model accesses file memory solely through `memory_file_*` tools—never via Environment file or shell tools.

### Store Contract and Format Limits

| Operation                                           | Contract                                                                                             |
| --------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `list()` / `read(path)`                             | Returns `FileEntry(path, version, size, description)` or `FileText(path, text, version)`.            |
| `write(path, text, expected, origin, dependencies)` | Atomic CAS against `expected` (`None` = create-only) AND every observed path in `dependencies`.      |
| `move(src, dst, expected, origin, dependencies)`    | Atomic rename when `src` equals `expected`, `dst` is absent, and every dependency holds (no copy).   |
| `delete(path, expected, origin, dependencies)`      | Atomic delete when `path` equals `expected` and every dependency holds.                              |
| `changes(since)`                                    | Returns cursor captured **before** subsequent reads (`Changes(cursor, paths)` or `FullResync`).      |
| `search(...)` (optional `SearchableFileStore`)      | Returns matching lines carrying the version from the same snapshot; non-searchable stores fall back. |

Format defaults: `max_file_bytes = 64 KiB`, `path_bytes = 256` (NFC relative path, no leading/trailing `/`, no `.`/`..`/backslashes/control chars), `frontmatter_bytes = 2 KiB` (YAML mapping whose only interpreted key is `description`, <= 200 chars), `context_bytes = 32 KiB`, `always_load_bytes = 8 KiB`, `write_retries = 3`.

### File Memory Tools and Read-Set Dependency Guard

| Tool                 | Precondition at call                                 | Access | Effects                   | Recovery retry |
| -------------------- | ---------------------------------------------------- | ------ | ------------------------- | -------------- |
| `memory_file_view`   | File or directory exists                             | read   | `read`                    | Retryable      |
| `memory_file_grep`   | None (literal, case-insensitive defaults)            | read   | `read`                    | Retryable      |
| `memory_file_create` | Target path does not exist                           | write  | `write`                   | None           |
| `memory_file_edit`   | `old_string` matches exactly once in current content | write  | `read`, `write`           | None           |
| `memory_file_append` | File exists (inserts leading LF if missing)          | write  | `read`, `write`           | None           |
| `memory_file_move`   | Source exists and destination does not               | write  | `read`, `write`, `delete` | None           |
| `memory_file_delete` | Current version equals model-supplied viewed version | write  | `delete`                  | None           |

Concurrency and projection invariants:

1. **Same-namespace read-set guard:** `FileMemoryCapability` tracks observed file versions and observed absences per conversation and `cursor_key` (bounded to 2,048 paths per memory with no silent eviction; overflow fails reads with `read_set_full`). Every write submits the observed map for that destination memory as `dependencies`; the store verifies all dependencies and mutates under one namespace lock or transaction. Any mismatch fails with `read_conflict` (carrying the current file) before storage effects—even for an otherwise no-op write—without automatic retry.
2. **Batch isolation:** Read results become guarded dependencies after a primary model response commits, before its tools run. A reread inside the **same** tool batch never refreshes the guard for a write already chosen by that response; confirmed own mutations advance already-tracked entries so consecutive own edits do not self-conflict.
3. **First-input context projection:** Escaped `<memory-context>` blocks (`INPUT_PREAMBLE`, `trust="untrusted"`) are injected **only** on the first model request of a logical Run's primary execution for an ordinary input request (never on deferred resume, steering, or compaction). When no cursor exists or `changes()` returns `FullResync`, full context emits owner-configured `always_load` files plus a collapsed index; otherwise it emits `changes` or omits `unchanged` mounts. Budget allocation reserves minimum wrappers and view pointers first, fills `always_load` within `always_load_bytes`, splits remaining space across indexes/change lists (collapsing deepest directories first), and falls back to one fixed-size view reminder if budgets are extremely small. Cursors record the pre-read boundary in `MemoryCursors` and clear alongside read-set guards on primary `ContextRestoredEvent`.
4. **Delivery observation:** Each projection emits `memory_context` carrying per-mount `status` (`full`, `changes`, `unchanged`, `omitted`, `unavailable`), `cursor`, and SHA-256 digests of delivered `always_load` prefixes (32 KiB source budget, never file text), consumed by [AG-UI Stream Protocol and Display](15-ag-ui-stream-protocol-and-display.md).
5. **Local `DirectoryFileStore`:** Shipped in `owlagent-storage`; exposes content-based versions, serializes concurrent publication across processes, publishes mutations atomically, rejects symlinks, and supports listing-digest cursors.

## Record Memory

Record memory mounts named similarity-searchable stores (`RecordMemoryStore`, `read` or `write` access) with five tools: `memory_record_search` (1..=20, default 5), `memory_record_list` (1..=100, default 20), `memory_record_add`, `memory_record_update`, and `memory_record_delete` (1..=8,000 non-blank characters). Records are unversioned (last-write-wins), strictly namespace-isolated, and never written implicitly by Harness. An unconfirmed backend write fails with `write_unconfirmed` and is **never retried**.

On the same first-input rule as file memory, mounts with `recall = true` execute bounded parallel searches (input text truncated to 2,000 chars, default `recall_limit = 5`, `recall_bytes = 8192`, shared `recall_seconds = 2.0`) and inject escaped `<memory-recall>` untrusted blocks. Recall failures or timeouts degrade gracefully (`failed` / `timeout` in the `memory_recall` observation carrying record ID + SHA-256 digests) without failing the Run.

Optional `mem0` REST adapters (`owlagent-storage`, `feature = "mem0"`) support `mem0_platform` (`Authorization: Token`, paged <= 200) and `mem0_oss` (`X-API-Key`, unpaged <= 1,000), validating namespace `user_id` (1..=256 printable chars, no spaces or `*`), bounding responses to 8 MiB, checking `user_id` ownership before `update`/`delete`, sending `infer = false` on `add`, and verifying every mutation via readback (`write_unconfirmed` on mismatch or 5xx/transport uncertainty).

## Media Profiles and Pre-Model Filters

All media and cold-start filters execute as deterministic copy-on-write projections at each model attempt after committed context projection. They detach outgoing request envelopes while sharing immutable source bytes and never mutate canonical `HarnessState`.

```mermaid
flowchart LR
    History["Committed Canonical History"] --> Integrity["MessageIntegrityFilter"]
    Integrity --> ColdStart["ColdStartFilter"]
    ColdStart --> Content["ContentFilter"]
    Content --> AV["Audio & Video Input Policies"]
    AV --> Image["ImageFilter"]
    Image --> Reader["FileUnderstanding Fallback"]
    Reader --> Model["Attempt Model Request"]
```

### `MediaProfileOverride` and Multimodal Policies

| Component               | Default bounds and normative rules                                                                                                                                                                                                                                                                                |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `MediaProfileOverride`  | Explicit override of `supports_{image,document,audio_file,video}_input` and `supported_*_media_types`; `None` inherits provider `ModelProfile`.                                                                                                                                                                   |
| `ContentFilter`         | Optional filter enforcing `accepted_media`, `max_media_items`, `max_binary_bytes`, rejecting credential-bearing URLs, preserving annotations.                                                                                                                                                                     |
| `AudioInputPolicy`      | 10 MiB Base64-after aggregate budget (newest-to-oldest); admits `wav`, `mpeg`, `ogg`, `flac`, `aiff`, `aac`, `mp4`, `webm` (with alias normalization); non-uploaded `AudioUrl` becomes a `read_media_url` notice.                                                                                                 |
| `VideoInputPolicy`      | 10 MiB Base64-after aggregate budget (encounter order); YouTube `VideoUrl` requires explicit `url_input.video: [youtube]` and unrestricted `allowed_hosts`; other `VideoUrl` entries become notices.                                                                                                              |
| `ImageFilter`           | Off-executor decode cap **80M pixels**; EXIF orientation on re-encode; vertical slice (`max_height = 4096`, `overlap = 50`); `max_image_bytes = 5 MiB` Base64-after; `max_image_dimension = 8000`; `max_images = 20`; `image_retention_ratio = 0.6` batch eviction; animated/multipage bypass slicing/conversion. |
| `FileUnderstanding`     | Triggered only on explicit profile rejection; inlines unsupported text (<= 64 KiB) or dispatches images (<= 100 MiB) and PDF/audio/video (<= 16 MiB) to `RunBindings.file_media_understanding` (<= 4 files/attempt, newest first, <= 16,384 chars, Run-local hash dedupe, skips serving model and compaction).    |
| `read_media_url`        | Direct HTTP(S) acquisition (<= 100 MiB image, <= 16 MiB audio/video); checks `allowed_hosts` on every hop (<= 5 redirects, no HTTPS downgrade, no redirect into YouTube); 120 s total deadline.                                                                                                                   |
| `ColdStartFilter`       | After idle interval since latest `ModelResponse`, shortens oversized string leaves in already-consumed tool results before latest response; exempts results tagged `owlagent.cold-start = "preserve"` (such as Skill reads).                                                                                      |
| `NativeImageGeneration` | Calls Host `NativeImageSaver` on completed generated images before output validation, recording text references in history; save failure fails Run.                                                                                                                                                               |

**Actionable screenshot geometry invariant:** Pixel-mode `computer_observe` images are never resized, rotated, or split by `ImageFilter` (over-limit captures return a reminder to recapture at a smaller `max_dimension`). Normalized `browser_screenshot` captures with `visual_action: true` may convert format or resize proportionally but are **never split or rotated**. Batch eviction computes batch size `max_images - ceil(max_images * image_retention_ratio) + 1` (with defaults, 21 images evict 9 and retain 12, keeping histories 22..=29 prefix-stable for prompt caching).

## Failure Semantics and Compatibility

| Failure condition                                     | Required outcome                                                                                  |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Missing `ObjectStore` or unsupported target tool      | Distinct pre-dispatch developer diagnostic (`object_refs_disabled` / `object_refs_not_supported`) |
| Expired, evicted, or deleted `ObjectRef`              | Fails without guessing IDs, fabricating base64, or replaying producers                            |
| File memory `read_conflict` or `version_mismatch`     | Returns structured JSON error with `current` file snapshot; `read_conflict` never retries         |
| Record memory timeout/failure during automatic recall | Marks mount `timeout` / `failed` in `memory_recall`; Run continues normally                       |
| Record memory uncertain write (5xx / transport loss)  | Returns `write_unconfirmed`; never retried                                                        |
| Oversized or corrupt raster image                     | Replaced in detached attempt request with bounded explanatory text; canonical history untouched   |
| Lowered `FileFormat` size limit on existing file      | Existing file remains readable and is marked truncated when viewed                                |

## Conformance Vectors

1. **Store Namespace Isolation:** Save a blob in `StateBlobStore` and verify `ObjectStore::read` rejects its ID; put an object in `ObjectStore` and verify `StateBlobStore::load` rejects its reference.
2. **ObjectRef Pattern Precedence & Zero-Read on Deny:** Configure `object_ref_tools = {"*": true, "img_*": false, "img_upload": true, "a*b": true, "ab*": false}`; verify `img_upload` expands, `img_crop` refuses expansion, equal-literal tie resolves to `false`, and permission-denied or deferred calls execute zero `ObjectStore::read` calls.
3. **Single-Read Substitution Without Re-Validation:** Pass the same `owlagent-object://obj_*` in two fields of one authorized tool call; verify `ObjectStore::read` runs once, custom validators run once on the ref (never on expanded base64), and history retains the ref string.
4. **File Memory Read-Set Guard & Batch Isolation:** Observe `a.md` at v1, modify `a.md` externally to v2, then in one model batch call `[memory_file_view("a.md"), memory_file_edit("b.md", ...)]`; verify `edit` fails with `read_conflict` because the same-batch reread cannot refresh that batch's guard.
5. **Record Memory Degradation & Unconfirmed Write:** Timeout mount `A` while mount `B` succeeds during recall; verify Run proceeds with `B` and emits `timeout` for `A`. Return HTTP 502 from `memory_record_add` and verify `write_unconfirmed` with zero retries.
6. **ImageFilter Batch Eviction & Screenshot Protection:** Supply 21 ordinary images plus one pixel-mode `computer_observe` image and one actionable `browser_screenshot`; verify eviction drops exactly 9 oldest images (retaining 12) and neither actionable screenshot is split or rotated.
7. **ColdStartFilter Skill Preservation:** Elapse idle threshold with one large ordinary tool result and one large Skill read tagged `owlagent.cold-start = "preserve"`; verify only the untagged historical tool result is shortened while canonical `HarnessState` stays intact.
