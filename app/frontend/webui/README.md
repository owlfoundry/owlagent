# Embedded OwlAgent WebUI

The daemon serves the owner workbench at `/` and grants at `/share/{share_id}`. Open the local URL printed by OwlAgent. Owner sign-in exchanges `#api_key` for a session; a share exchanges `#key` for a guest session scoped to that grant. The bootstrap removes the fragment before starting either application. Do not put credentials in query parameters.

## Build and test

From the repository root, with Node 24 and Corepack:

```sh
make app-webui-install app-webui-check app-webui-build
OWLAGENT_REQUIRE_WEBUI_DIST=1 cargo build --release --locked --manifest-path app/Cargo.toml --bin owlagent
```

Run `corepack pnpm -C app/frontend/webui generate` after exporting a changed `app/spec/openapi.json`. The WebUI checks compare the generated TypeScript with that contract, run type checking, lint and tests, and check runtime and tool licenses separately.

The packer stores one Brotli copy of each text file, keeps PNGs raw and records SHA-256 digests and weak validators in `dist/webui-manifest.json`. The JavaScript entry must be under 350 KiB gzip and the stored assets may occupy at most 5 MiB. The Rust build verifies the manifest and embeds a verified copy from `OUT_DIR`. Rebuild the binary after changing the frontend. A Rust-only checkout without a manifest uses a small development page and the same HTTP routes. Set `OWLAGENT_REQUIRE_WEBUI_DIST=1` for distribution builds so a missing manifest fails the build.

## Workbench

Use Ctrl+K (Command+K on macOS) for commands and conversations. Press Ctrl+B to toggle the right dock or Ctrl+1 through Ctrl+6 to select Work, Host files, Git changes, Terminal, Browser or Context and shares. Terminals start in read-only mode. Take control explicitly before typing. Hand the browser back when finished.

The composer synchronizes with the daemon. A suggestion is not part of the draft until you press Tab or use the suggestion button. Escape dismisses it. Use `@` for workspace files or `$` for skills. Long pastes become text attachments. Editing and rewinding replaces later history; fork instead to preserve both branches.

## Extensions and recovery

Put trusted frontend extensions in `plugins/<id>/` and theme stylesheets in `themes/<id>.css` beside `owlagent.yaml`. Reload after installing the [DeskBot example](../../examples/plugins/desktop-pet/README.md). Open `/?theme=core&plugins=off` to recover without custom styles or plugin execution. Guest pages never load the owner application, plugins or custom themes.

An ES module exports `mount(container, sdk)` and may return a cleanup function. The host creates a shadow root per slot and aborts `sdk.signal` on disposal. Use the signal to release event listeners and cancel requests. Shadow DOM isolates styles, not script privileges. An owner plugin runs with the authority of the owner page; install only code you trust. MCP Apps instead run on a separate sandbox origin.

The [SDK types](src/plugins/host.tsx) describe `sdkVersion: 1`, the five slot contexts, activity and environment subscriptions, revision-fenced settings, namespaced storage, `assetUrl`, translation and navigation actions. A plugin can contribute a `composer-action`, `message-renderer`, `dock-panel`, `status-bar`, or `overlay-companion`. Keep each mount independent and handle repeated mounting when conversations change.
