# Provider cassettes

The `cassette` integration target drives real adapters against `127.0.0.1:0`. Every
adapter is bound to the exact loopback authority and a fake credential. The replay
server checks each request before sending its response, and `finish()` rejects
unfinished scripts, handler failures, and extra connections. The existing
`tests/fixtures/wire` corpus remains separate.

## Version 1 format

Each `<route>/<scenario>.json` has `version`, `source`, and ordered `interactions`.
An interaction has a `request` (`method`, `path`, ordered `query` pairs, `headers`
pairs, and JSON `body`; `null` means no body for a GET). Its `response` contains
`status`, `headers`, and exactly one of:

- `http`: UTF-8 `body`, increasing interior byte offsets in `cuts`, and `end`
  (`eof` writes the final HTTP chunk; `loss` drops the connection first). A cut
  may split a UTF-8 character or CRLF. Preserve SSE record delimiters and `[DONE]`.
- `ws`: ordered `dir` (`client` or `server`), `opcode` (`text`, `close`, `loss`),
  and `payload` (a JSON object for text; otherwise `null`). The opening HTTP
  upgrade and the directed script are distinct; close or loss is explicit.

Compare JSON by structure: object key order is immaterial, but array order,
missing fields, `null`, zero, model/deployment, roles, schemas, locators, cache,
and streaming options remain significant. Retain values of duplicate headers in
wire order. Store authentication only as header name plus `Bearer` or `key`.
An explicit `@id:<domain>:<fixture-id>` binds one-to-one within that domain.
Client-first bindings are substituted into server frames (including realtime
metadata and result ACKs); server-first bindings use the fixture spelling.

- `synthetic`: deliberately authored or captured from a fake local provider.
- `recorded`: captured from an actual provider through the sanitized relay.
- `derived`: a fault variant of a registered case; include `derived_from` and
  `fault_note`. State the mutation without claiming it was observed live.

Register each checked-in cassette with its adapter scenario. Snapshots project
semantic events, public parts, failure/dispatch evidence and normalized usage;
private bytes, wire envelopes, and packet boundaries stay out of snapshots.

## One-case live recording

The ignored test runs only with explicit opt-in and refuses to run in CI. Supply
`OWLAGENT_RECORD_API_KEY` from a secure local source. Choose exactly one recipe:
`openai_chat/text`, `openai_responses/ws_text`, or `google/gla_text`. These are
fixed text probes with hard-coded routes, models, and prompts. The command
creates a new scratch `.json` file; it never overwrites the synthetic cases.

```bash
OWLAGENT_RECORD_CASSETTES=1 \
OWLAGENT_RECORD_CASE=openai_chat/text \
OWLAGENT_RECORD_OUTPUT=/tmp/owlagent-chat-review.json \
  cargo test -p owlagent-model --test cassette --locked \
  recorder::record_one -- --ignored --exact
```

The real adapter still connects to loopback with a fake key. The relay checks
its fixed HTTP envelope and JSON input (including the WS create frame) before
injecting the real key on the allowlisted HTTPS/WSS hop. It joins HTTP chunks in
bounded memory, parses complete SSE events or WS JSON frames, and applies a
closed recording schema before re-cutting SSE. It drops credential, cookie,
account/project and handshake metadata, masks free text and private reasoning,
and replaces thought signatures with distinct legal base64 fixtures. Routes
with account or project IDs in their paths are not recordable recipes. Unknown
fields, malformed/duplicate JSON, upstream errors, incomplete transcripts,
size violations, and residual secret markers abort before any file is opened.
Review the sanitized output and add a matching registered scenario before
checking in a new cassette. The offline tests exercise both HTTP/SSE and WS
record/scrub/replay with local fake upstreams, without a real key.
