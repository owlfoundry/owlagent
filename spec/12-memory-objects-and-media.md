# Memory, objects, and media

Objects let tools exchange immutable bytes. Memory carries untrusted knowledge across Threads.
Media projection adapts the current request to its serving Model. The Host binds each store and
authorizes each use, including disclosure to another tool or provider.

| Boundary            | Owner and lifetime                                                                   |
| ------------------- | ------------------------------------------------------------------------------------ |
| `StateBlobStore`    | Private bytes retained with a [checkpoint](07-checkpoints-context-and-compaction.md) |
| `ObjectStore`       | Host-scoped catalog with explicit admission, promotion and removal                   |
| `FileMemoryStore`   | Named text trees with guarded writes and change cursors                              |
| `RecordMemoryStore` | Named collections of records with optional automatic recall                          |
| Media projection    | Harness capabilities preparing a detached request per attempt                        |

`owlagent-storage` defines the store contracts and portable reference stores. The Host chooses
backends, retention and access scopes. Harness capabilities expose the authorized tools and
context. A `BlobRef` and an `ObjectRef` belong to disjoint namespaces even when the Host stores
both on one backend.

## Local checkpoint blobs

`LocalDirStateBlobStore` stores immutable payloads at `payloads/{sha256}` within the private
state scope. The content digest is 64 lowercase hexadecimal characters. A reference uses
`blob_{scope_hash}{domain}{sha256}`, where `scope_hash` is the SHA-256 of the scope and `domain`
is the persistent namespace identifier. Identical bytes in one namespace share a reference and
payload file. A `put` that finds the indexed digest with the expected file size only attaches a
pin; `load` verifies the length and digest under current Host authorization.

The store durably publishes new payload bytes before appending a length-framed, SHA-256-checked
`Put`, `Pin`, or `Release` record to `pins.wal`. Each record applies its complete pin change once.
The namespace owner compacts the WAL into `manifest.json` at 64 records or 256 KiB, and during
sweep and reopen. A durable manifest records the last included sequence before the WAL is
truncated. Recovery skips sequences already in the manifest, discards an incomplete final frame,
and rejects a complete frame with an invalid checksum or invalid operation.

An uncertain publication fences the owner with `OutcomeUnknown` until reopen. Releasing a pin
retires it; all other pins keep their payloads. The local store preserves the last 4,096
released pin IDs in release order across WAL replay and compaction. Within that window it rejects
publication under a released ID; repeated releases succeed without refreshing an existing fence.
The Host issues a globally unique ID for each cut and releases it only once no further publication
can use it, including after the local window expires. A sweep durably removes unpinned payloads
from the index before unlinking their files. Power-loss ordering requires a local filesystem with durable
same-directory replacement and directory sync. On Windows, the reference store flushes published
files and recovers from process interruption; it does not guarantee namespace durability across
power loss. This local format requires a fresh namespace in place of the previous UUID-based
layout.

## Object catalog

`ObjectStoreCapability` requires `RunBindings.object_store`. Missing required stores and orphan
bindings fail Run preparation. The Host selects a catalog identity and access scope for each
Run. The model sees `owlagent-object://obj_<opaque-id>`. Within a catalog the store never
reassigns an issued ID, including after expiry or deletion.

A continuation or fork needs a fresh authorized binding to the original catalog to resolve a
retained reference. Preserve the catalog association outside the URI. A missing association or
same-spelled ID in a replacement catalog cannot redirect an existing reference. A Host importing
bytes into a different catalog issues a new reference under that catalog's admission policy.

### Operations and retention

| Operation                       | Observable result                                            |
| ------------------------------- | ------------------------------------------------------------ |
| `put(bytes, media_type, name?)` | Admit an immutable temporary entry and return `ObjectInfo`   |
| `read(object_id)`               | Acquire call-local bytes and refresh temporary LRU access    |
| `info(object_id)`               | Return current metadata without refreshing temporary access  |
| `store(object_id)`              | Promote an available entry to stored retention, idempotently |
| `list(offset, limit)`           | Page through visible metadata without refreshing access      |
| `delete(object_id)`             | Remove the entry from future lookups                         |

`ObjectInfo` carries ID, media type, byte size, SHA-256, optional name and retention
(`temporary` or `stored`). List pages default to 50 entries and allow at most 100. Apply current
scope checks to every operation, including metadata and pagination.

The Host bounds temporary retention by idle TTL, entry count and total bytes. Admission,
promotion, quota accounting and any associated eviction have one atomic outcome. A failed
admission leaves the catalog unchanged. Stored entries leave the temporary eviction pool.
A promotion that loses to expiry or deletion fails; repeated promotion cannot resurrect bytes.
A read that wins the race keeps its acquired bytes independently of later removal. A later read
must qualify again. Approval does not pin a temporary entry.

### Capture and management

With `capture_media = true`, capture `BinaryContent` from user input and ordinary tool returns
into temporary storage. `max_object_bytes` defaults to 100 MiB with a 512 MiB ceiling. Attach
compact reference metadata beside native media, preserving its order and screenshot geometry.
Capture operates on supplied bytes. If the Host rejects the size, mark capture unavailable and
keep the original content usable. URL acquisition is a separate operation.

| Tool                                   | Contract                                                   |
| -------------------------------------- | ---------------------------------------------------------- |
| `asset_ref(path, alias?, media_type?)` | Import an authorized regular Environment file as temporary |
| `asset_store(ref?, path?, alias?)`     | Promote one reference or import and promote one file       |
| `asset_info(ref)`                      | Return metadata and the canonical reference                |
| `asset_list(offset=0, limit=50)`       | Return a bounded metadata page                             |
| `asset_delete(ref)`                    | Delete from the bound catalog                              |

An alias selects the source of a path import only. Reference-only promotion rejects `alias`.
`asset_store` requires exactly one input. Imports pin an authorized
[Environment file scope](09-environments-and-operations.md) through acquisition. Management
tools consume references directly and report partial import or promotion effects separately.

### Object reference transport

A tool can accept reference-valued inputs for declared base64 string fields. Registration
identifies each compatible field or supplies an adapter that accepts the reference form and
encodes the dispatch form. Reject a declared substitution without such a compatible binding at
composition. The final encoding step runs after semantic validation.

The trusted default is off. A native declaration can set `owlagent.supports_object_refs`.
`object_ref_tools` overrides it for matching tools:

1. Select the registered source and original unprefixed name, before renaming or grouping.
   Scope MCP export rules to the full percent-encoded `mcp/<source-id>/<native-name>` identity
   from [tool preparation](05-tools-permissions-and-deferred.md). A bare name cannot authorize
   a second server. An external server's own metadata cannot opt itself in.
2. Match case-sensitively. An exact entry wins. In patterns `*` matches zero or more characters;
   all other characters are literal. The pattern with the most literal characters wins.
3. Equal-specificity pattern ties resolve to `false` regardless of order. Without a match use
   the trusted declaration. Tool opt-in never substitutes for per-object disclosure rights.

```mermaid
flowchart LR
    A[Reference-valued proposal] --> B[Permission and review]
    B -->|Authorized| C[Validate once]
    C --> D[Check effective target and operands]
    D -->|Covered| E[Authorize reads and bound expansion]
    E --> F[Encode final arguments and dispatch]
    B -->|Denied or deferred| G[Stop before reads]
    D -->|New approval needed| G
```

Check the effective target and arguments against approval after validation. An unresolved,
denied or deferred proposal performs no payload read. A changed proposal needs renewed coverage.
Resolve only surviving references and authorize each object's export to that specific target.
Missing support reports `object_refs_disabled` or `object_refs_not_supported`; an expired,
denied or unavailable object stops dispatch before any target call.

Replace only complete reference strings at declared positions in a call-local argument copy,
including eligible map values, array items and typed fields. Leave keys, substrings, proxy
envelopes, management inputs and CodeAct source untouched. Read each distinct reference at most
once per invocation. Verify the acquired bytes against the authorized size and digest.

Require a finite aggregate dispatch budget from the binding and respect any smaller target
limit. Count every occurrence at its expanded base64 length, `4 * ceil(byte_size / 3)`, plus
the rest of the encoded arguments. Reject overflow or excess before allocating the expansion.
Recheck the actual encoded size before dispatch. Encoding runs no validators, factories or
hooks again. Keep expanded values out of history, approvals, diagnostics and telemetry.

## File memory

File memory mounts named UTF-8 text trees with `read` or `write` access. Each mount has a
unique name and a stable `cursor_key` identifying its memory and visibility scope. The Host
uses a new identity when changing tenant, namespace or visible scope. Reject a restored guard
or cursor bound to a different scope. Only memory tools address this namespace.

### Store and format

| Operation         | Contract                                                                        |
| ----------------- | ------------------------------------------------------------------------------- |
| `list()`          | Return path, version, size and description for each visible entry               |
| `read(path)`      | Return text and version from the same observation                               |
| `changes(since)`  | Return a pre-read cursor with changed paths or a full-resync indication         |
| Optional `search` | Return matching lines with the version of the content searched                  |
| `write`           | Compare the target version or require absence for creation                      |
| `move`            | Compare the source version and require an absent destination; rename atomically |
| `delete`          | Require the supplied target version                                             |

Each mutation carries its origin and the observed dependencies for that memory. Check the
complete dependency set and target preconditions and publish the mutation as one atomic
transition. A failed condition leaves all paths unchanged. Report `read_conflict` for a changed
dependency even on a no-op; report `version_mismatch` for an independent target mismatch.
Include an authorized bounded `current` snapshot, or `null` for absence, in the structured error.

Defaults limit a file to 64 KiB, an NFC relative path to 256 UTF-8 bytes and YAML frontmatter
to 2 KiB. Reject empty, dot and parent components, leading or trailing slashes, backslashes and
control characters. On a create or content-changing write, extract the description from the new
text. An opening `---` line starts YAML frontmatter. Frontmatter is a mapping; only `description`
is interpreted, up to 200 characters. Unclosed or malformed frontmatter is rejected. If there is
no description, use the first visible body line. Skip blank lines and Markdown thematic breaks,
strip leading heading markers and surrounding whitespace, and truncate to 200 Unicode characters.
A body without a visible line has no description. Lowering a write limit preserves readable
existing files; mark clipped views as truncated.

`LocalDirFileStore` exposes content-based versions, rejects symlinks, serializes publication
across processes and makes each mutation atomic. A listing-digest cursor can request full
resync on change. Stores without native search use bounded listing and reads.

### Tools and version guards

| Tool                 | Access | Precondition or behavior                                 |
| -------------------- | ------ | -------------------------------------------------------- |
| `memory_file_view`   | Read   | View a file or directory                                 |
| `memory_file_grep`   | Read   | Literal, case-insensitive search by default              |
| `memory_file_create` | Write  | Require absence                                          |
| `memory_file_edit`   | Write  | Match `old_string` exactly once                          |
| `memory_file_append` | Write  | Require an existing file; insert a missing separating LF |
| `memory_file_move`   | Write  | Require an existing source and absent destination        |
| `memory_file_delete` | Write  | Require the exact version supplied from a view           |

Record observed file versions and explicit absences per conversation and memory identity.
Individually listed, matched, viewed or injected files count, including a truncated view with
its source version. Collapsed directories, omitted files and a search with no matches supply no
path-level evidence. Bound the set to 2,048 paths per memory without eviction. Refuse new tool
reads with `read_set_full` at capacity; omit untrackable automatic context and retain its cursor.

Stage newly delivered observations until the primary response that used them commits. Promote
them before running that response's tools. A reread within the resulting batch cannot refresh
the guard for a write already chosen by the same response. Confirmed own mutations advance
already tracked versions or absences, including both sides of a move. Retain active and pending
guards separately in [capability state](02-sdk-composition-and-capabilities.md) across ordinary
checkpoint restoration. A primary history replacement clears both sets and the context cursors.

`write_retries = 3` permits up to three local rereads and precondition checks after a proven
CAS rejection on a previously unobserved target for a read-modify-write or move. The operation
must still meet its original condition and every guarded dependency. Exhaustion reports
`conflict_retries_exhausted`. Never retry `read_conflict`, an explicit versioned delete or an
uncertain mutation. Only read tools declare replay eligibility for general tool recovery.

### Context delivery

On the first ordinary primary input of a logical Run, project escaped `<memory-context>` blocks
as untrusted preamble data. Steering, deferred feedback, retries and compaction do not trigger a
second injection. A primary history replacement requests fresh context on the next eligible Run.

1. Obtain the change cursor before reading the content. A missing cursor or `FullResync` selects
   configured `always_load` files and an index. Otherwise report changed and deleted paths and
   changed always-loaded content. Omit unchanged trees.
2. Reserve wrappers and view hints from the 32 KiB context budget. Allocate up to 8 KiB for
   `always_load`, then share remaining space among indexes and change lists. Collapse deepest
   directories first. If even wrappers exceed the budget, use a single bounded view reminder.
3. Advance only the pre-read cursor represented by a delivered projection. A clipped but
   delivered block carries its own boundary; a failed, suppressed or undelivered block leaves
   its prior cursor intact. A generic reminder alone cannot acknowledge unseen changes. The Host
   persists `MemoryCursors` with the corresponding checkpoint and guarded observations.
4. Emit `memory_context` with per-mount status (`full`, `changes`, `unchanged`, `omitted` or
   `unavailable`), applicable cursor and SHA-256 of each delivered always-loaded UTF-8 prefix.
   Limit source details to 32 KiB and mark truncation. The observation carries no file text.

### Detached file-memory session

A Host bridge can bind a `FileMemorySession` to existing mounts without running an Agent. The
session uses the same command decoder, path scope, read-before-write guards and response limits
as the file tools. The bridge explicitly acknowledges delivered projections or read results.
Dropping them leaves cursors and read observations unchanged. Confirmed mutations update session
observations immediately; dropping their reply does not undo the mutation. Cursors and guards
belong to the current session; if the session is lost, rebuild the peer's memory context.

## Record memory

`RecordMemoryStore` exposes named, scope-isolated collections with `read` or `write` access.
Records are unversioned; the last accepted write wins. Mutations require explicit tool calls.

| Tool                   | Operands and limits                                         |
| ---------------------- | ----------------------------------------------------------- |
| `memory_record_search` | Query and 1–20 matches, default 5                           |
| `memory_record_list`   | Scoped page of 1–100 entries, default 20                    |
| `memory_record_add`    | Nonblank text, 1–8,000 characters                           |
| `memory_record_update` | Record ID and nonblank replacement text, 1–8,000 characters |
| `memory_record_delete` | Record ID in the selected namespace                         |

Bind pagination to the namespace and query. Validate each returned record's scope and reject a
mismatched or non-advancing page. Updates and deletes must authorize the pair of namespace and
record ID at mutation time. A prior ownership lookup alone is insufficient. Require a scoped
backend operation or equivalent enforced isolation; withhold unsupported mutations.

Mounts with `recall = true` follow the file-memory first-input rule. Search in bounded parallel
using at most 2,000 input characters, five records per mount by default, an 8,192-byte recall
budget and a shared two-second deadline. Inject escaped, untrusted `<memory-recall>` blocks.
`memory_recall` reports delivery, record IDs and digests. A failed or timed-out mount reports
`failed` or `timeout`; other results remain usable.

### Optional REST adapters

`owlagent-storage/mem0` supports `mem0_platform` with Token authorization and pages up to 200,
and `mem0_oss` with `X-API-Key` and at most 1,000 unpaged records. Limit responses to 8 MiB.
Validate `user_id` as 1–256 printable characters excluding spaces and `*`. Bind credentials to
the intended backend and namespace. Send `infer = false` on add.

Verify each mutation by scoped readback. A mismatched, incomplete or indeterminate readback,
server 5xx or transport uncertainty yields `write_unconfirmed`. Missing data on a partial page
cannot confirm deletion. Reconcile the original action without reissuing the write.

## Media and request projection

Prepare a detached request for each serving attempt. Preserve the canonical messages, source
bytes, annotations and order. `MediaProfileOverride` can override support for image, document,
audio-file and video inputs and their accepted types. An unset field inherits `ModelProfile`.
The effective route still needs authorization and a compatible representation.

```mermaid
flowchart LR
    H[Canonical history] --> I[Integrity and cold-start projection]
    I --> P[Classify profile support and disclosure]
    P -->|Native| F[Content limits]
    P -->|Eligible fallback| U[File understanding]
    U --> F
    F --> A[Audio and video policy]
    A --> B[Image preparation]
    B --> M[Final request validation]
```

Determine whether fallback is needed before `ContentFilter` removes unsupported media. Enforce
disclosure rules, credential-free URLs and acquisition bounds before reading or forwarding any
source. The filter then limits `accepted_media`, `max_media_items` and `max_binary_bytes` on the
projected request. Check the final encoded form against the route limits. Only explicitly lossy
projections may replace content with a bounded notice. If required meaning cannot be preserved,
fail before dispatch under the [message contract](01-messages-content-and-history.md).

### Cold start and file understanding

After the configured idle interval since the latest `ModelResponse`, `ColdStartFilter` shortens
oversized string leaves in already consumed tool results preceding that response. Preserve
results tagged `owlagent.cold_start = "preserve"`, including selected Skill reads.

`FileUnderstanding` applies only to an explicit serving-profile rejection. It can inline up to
64 KiB of unsupported text, or use `RunBindings.file_media_understanding` for images up to
100 MiB and PDFs, audio or video up to 16 MiB. Process files newest first. The Host configures
`max_files_per_request` (default four), `max_output_chars` (default 16,384 per description)
and the reader's `intent`. Retain source provenance for each returned description.

A reader uses a separate authorized route, never the serving Model or a compaction request.
Apply [generation admission and accounting](14-usage-pricing-and-observability.md) to each
actual inference. Reuse a successful result only within the Run, keyed by source digest, media
type, requested interpretation, reader identity, profile and disclosure scope. Recheck current
authority on reuse. A failed reader follows the required-versus-optional rule above.

### Audio and video

`AudioInputPolicy` budgets 10 MiB after base64 encoding across audio inputs, newest first.
Normalize aliases for `wav`, `mpeg`, `ogg`, `flac`, `aiff`, `aac`, `mp4` and `webm`. An audio
URL without an admitted upload path receives a `read_media_url` notice when omission is allowed.

`VideoInputPolicy` uses a separate 10 MiB post-encoding budget in encounter order. Direct
YouTube input requires explicit `url_input.video: [youtube]` support and unrestricted
`allowed_hosts`. Other video URLs receive an acquisition notice under the same omission rule.

### Media URLs and provider files

`read_media_url` acquires direct HTTP(S) images up to 100 MiB and audio or video up to 16 MiB.
Apply the frozen address policy and Host endpoint and `allowed_hosts` checks before every hop.
The fetcher enforces the policy at its actual dial. Limit redirects to five and total time to
120 seconds. Reject HTTPS downgrade and redirects into YouTube. For provider-native URLs, validate
syntax and host policy even without a `MediaProjection` binding. A `ProviderFile` does not use
ordinary URL fetch; its disclosure requires current route-specific Host authorization.

### Images and actionable coordinates

`ImageFilter` bounds decoding to 80 million pixels and keeps expensive work off the execution
loop. For ordinary rasters, honor EXIF orientation on re-encoding. Default limits are 8,000
pixels per dimension and 5 MiB per image after base64 encoding. Vertical slices have a maximum
height of 4,096 and overlap by 50 pixels. Animated and multipage images bypass slicing and
conversion but remain subject to limits. Replace optional corrupt or oversized images with a
bounded notice in the request only.

- A pixel-mode `computer_observe` image keeps its exact size, orientation and extent. Request a
  smaller `max_dimension` capture when it exceeds limits.
- An actionable `browser_screenshot` may change format or scale proportionally. Preserve clip
  geometry and aspect ratio. Never rotate or split either kind of actionable screenshot.
- With `max_images = 20` and `image_retention_ratio = 0.6`, evict the oldest eligible ordinary
  images in batches of `max_images - ceil(max_images * image_retention_ratio) + 1`. The first
  overflow evicts nine. Repeat only while over the limit. If protected content alone exceeds
  the budget, require recapture or fail the required projection.

### Duplicate image references

`MediaProjection.reference_duplicate_images` defaults to `false` and is independent of `ImageFilter`.
When enabled, scan ordinary inline user and tool-reply images in encounter order, after any
transcoding and slicing. Use ordered MIME, byte digest and wire metadata to assign `[image:img-N]`
anchors and replace duplicates with their reference. Without `ImageFilter` compare the original
inline bytes without decoding. A duplicate refreshes the anchor's recency and consumes no image
slot. On overflow evict least-recent eligible segments toward `ceil(3/5 * max_images)`; an anchor
with duplicates is indivisible. The final content limit counts its segments and bytes together.
If it does not fit, lossy projection removes the entire anchor and its references without using
any quota; strict projection fails. An incomplete unreferenced image cannot become an anchor.
A later occurrence after eviction gets a new ID.
Protected images, URLs and output images are not anchors. Tool-reply markers belong in the
reply's text output before media; the canonical conversation and its saved bytes are unchanged.

### Generated images

`NativeImageGeneration` passes a completed generated image to the Host's `NativeImageSaver`
before output validation. Bind each save to the generation, output occurrence and digest. Keep
its confirmed text reference with that occurrence. If validation rejects the response, retries
and restore reuse recorded evidence for the original occurrence. A new generation has its own
identity. A save failure fails the Run; reconcile uncertain publication before any replacement
under [effect recovery](06-execution-ownership-and-effect-recovery.md).

## Conformance vectors

1. **Catalog isolation.** Neither store resolves the other's reference. Delete an object after
   a successful read. Its acquired bytes survive; the ID cannot be reassigned or promoted.
2. **Transport.** Deny or defer a call before any object read. On approval, two occurrences
   share one read and one validation pass but both consume the aggregate expansion budget.
   A same-named tool on another MCP source gets no export permission.
3. **Batch guard.** Observe `a.md` at v1 and change it externally to v2. A same-batch reread
   cannot unblock a write to `b.md`. Restore preserves the dependency and `read_conflict`.
4. **Cursor.** Suppress a projected block and restore the checkpoint. The unseen change remains
   available. A different tenant cannot inherit the cursor or its read set.
5. **Record outcomes.** Let one recall time out while another succeeds. Lose an add response or
   receive HTTP 502. Return `write_unconfirmed` without a second write.
6. **Image eviction.** With defaults, 21 ordinary images lose nine and retain 12. With 21
   ordinary images plus one pixel and one actionable browser screenshot, remove nine ordinary
   images and retain 12 ordinary plus both screenshots, 14 total. Neither is split or rotated.
7. **Fallback.** Route an unsupported image to an authorized metered reader before filtering.
   A changed disclosure scope cannot reuse the cached result. Preserve tagged Skill reads.
8. **Save recovery.** Reject output after the image saver succeeds. Recover that same image
   occurrence and reference without a second save.
