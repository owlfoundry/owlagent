# Application architecture and packaging

The `app/` workspace ships one BSD-3-Clause executable, `owlagent`. The root workspace owns the [embeddable SDK](../../spec/README.md) and its eight crates. The application owns processes, authentication, persistence and transport. Application crates are private, inherit the development version `0.0.0-dev`, and resolve the SDK by path at the repository revision. The application commits its own lockfile.

```mermaid
flowchart LR
    CLI[owlagent CLI] --> Client
    CLI --> Server
    CLI --> Worker[CodeAct worker]
    Client --> Protocol
    Server --> Protocol
    Worker --> Protocol
    Server --> SDK[OwlAgent SDK]
    Server -. framed stdio .-> Worker
    Worker --> Monty
```

The CLI selects worker mode before starting Tokio. The server receives a worker command and never links an interpreter. The client and server share serialized contracts, never SQLite handles. See [lifecycle](01-daemon-lifecycle-and-security.md), [storage](02-configuration-and-storage.md), [credentials](03-oauth-and-credential-stores.md), [transport](04-http-ws-and-multi-surface-sync.md), [workers](05-codeact-monty-worker.md), [surfaces](06-tui-webui-and-desktop-seams.md), [upgrades](07-upgrade-and-distribution.md), and [inbound ACP](08-inbound-acp.md).

## Size and dependency budget

The initial review budget is **50 MiB per stripped executable**, including at most **5 MiB of embedded UI assets**. Measure each target before publication and review any increase beyond its budget. These are engineering limits, not measured sizes. Release builds use size optimization (`z`), fat LTO, one codegen unit, symbol stripping and unwinding. Enable SDK features only as their callers ship. OpenAPI generation is opt-in; the executable embeds the checked-in snapshot instead of linking its generator. HTTPS uses rustls with ring; do not add another TLS backend.

Build the WebUI once per release. Precompress text assets with Brotli or gzip; serve negotiated encodings with `Vary: Accept-Encoding` and provide identity responses by decoding as needed. Keep source maps, uncompressed duplicates, development dependencies and the Node runtime out of the binary. Backend-only builds require no frontend toolchain.

## Distribution contract

`vX.Y.Z` remains the SDK release namespace. Application releases use `app-vX.Y.Z` with optional SemVer prerelease identifiers. In a disposable release checkout, `app/scripts/prepare_app_release.py` checks the development sentinel and substitutes only the nested workspace version. Refresh application lock entries separately before building with `--locked`. Prereleases never replace the stable latest release.

Publish `owlagent-{version}-{target}.tar.gz` on Unix and `.zip` on Windows, containing the executable and license. Targets:

- `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`
- `x86_64-apple-darwin`, `aarch64-apple-darwin`
- `x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc`

Publish `SHA256SUMS`, `install.sh` and `install.ps1` alongside the archives. Installers select the native target, verify the exact asset against the release checksum manifest and check `owlagent --version` and `owlagent __codeact-worker --self-test`.

## Self-update contract

`owlagent update` verifies signed release metadata and installs a compatible replacement through the [upgrade transaction](07-upgrade-and-distribution.md). Bootstrap installers use the origin's checksum list and validate the staged executable before promoting it.

Restart only a verified, idle local daemon through the instance-fenced shutdown protocol. Defer restart while Runs are active. Operators maintain foreground and remote servers. The updater, installers and embedded UI are distribution contracts; the foundation binary exposes server, daemon, Thread and worker operations.
