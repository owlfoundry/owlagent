---
title: Frontend ESM plugins (DeskBot) and theme customization
description: Install the official DeskBot desktop companion plugin, build zero-build ES2022 WebUI plugins, recover with safe mode, and customize CSS themes.
---

# ESM plugins (DeskBot) and themes

OwlAgent keeps its core binary lean and extensible by shipping an owner-only ES2022 frontend plugin host and CSS theme loader alongside the official **DeskBot** companion example (`app/examples/plugins/desktop-pet`). Plugins need no build pipeline and run directly in modern browsers.

## Security boundary and safe-mode recovery

Plugins and custom themes live beside `owlagent.yaml` in `plugins/<id>/` and `themes/` respectively. Control active plugins with `webui.plugins.enabled` (optional allowlist) and `webui.plugins.disabled` (denylist), and select the default theme with `webui.theme`.

- **Isolation:** Each plugin slot mounts inside an open Shadow DOM root (`data-plugin`, `data-slot`) wrapped in a React error boundary with a 10-second module import timeout. Shadow DOM isolates CSS styles; JavaScript executes as trusted owner UI code. Install only local plugins you trust.
- **Guest exclusion:** Guest share routes and the sign-in screen load neither plugins nor owner extensions.
- **Safe-mode URLs:** Append `?plugins=off` to bypass all ESM plugins during recovery, or `?theme=core` to load the built-in core stylesheet without custom theme CSS.

## Install and use DeskBot

DeskBot is the official reference plugin in [`app/examples/plugins/desktop-pet`](https://github.com/owlfoundry/owlagent/tree/main/app/examples/plugins/desktop-pet). It contains four plain files and requires no compilation:

- `plugin.toml` — manifest declaring `name`, `version`, `entry`, and `slots`
- `index.js` — zero-build ES2022 module exporting `mount(container, sdk)`
- `style.css` — shadow-scoped stylesheet loaded via `sdk.assetUrl('style.css')`
- `README.md` — usage notes

Copy the directory into your configuration folder and reload the owner WebUI:

```bash
mkdir -p ~/.owlagent/plugins
cp -r app/examples/plugins/desktop-pet ~/.owlagent/plugins/desktop-pet
```

Once loaded, DeskBot mounts into both `overlay-companion` and `status-bar`:

- **Drag** the visor anywhere in the viewport (position persists in namespaced plugin storage).
- **Click** the visor to inspect the latest daemon activity (`idle`, `busy`, `waiting`, `stale`) or open foreground notices directly to `/threads/<id>` or `/inbox`.
- **Right-click** the visor for a quick menu (**Reset position** and **Settings**).
- **Sidebar controls:** Toggle **Show DeskBot / Hide DeskBot** or **Reset** from the status bar. On narrow screens (`<= 600px`), DeskBot starts hidden to preserve reading space, and eye tracking honors `prefers-reduced-motion`.

## Build a custom ESM plugin

Create a directory under `~/.owlagent/plugins/<id>/` with a `plugin.toml` manifest and an ES2022 entry module:

```toml
name = "Quick Notes"
version = "1.0.0"
entry = "index.js"
slots = ["composer-action", "dock-panel"]
```

### Supported mount slots

| Slot                | Placement                                   | `sdk.slotContext` fields                       |
| ------------------- | ------------------------------------------- | ---------------------------------------------- |
| `composer-action`   | Action bar inside the Thread composer       | `{ slot, threadId, insertText(value) }`        |
| `dock-panel`        | Additional tab after panel `6` in the Dock  | `{ slot, threadId, pluginId }`                 |
| `message-renderer`  | Inline renderer for conversation items      | `{ slot, threadId, message }`                  |
| `status-bar`        | Footer bar at the bottom of the sidebar     | `{ slot }`                                     |
| `overlay-companion` | Floating overlay layer across the workbench | `{ slot }`                                     |

### `mount(container, sdk)` contract

Export `mount(container, sdk)` (sync or async) and optionally return a cleanup callback invoked before unmount or reload:

```js
export function mount(container, sdk) {
  const button = document.createElement("button");
  button.textContent = sdk.t("Insert checklist", "插入检查清单");
  button.addEventListener(
    "click",
    () => {
      if (sdk.slotContext.slot === "composer-action") {
        sdk.slotContext.insertText("- [ ] Review diff\n- [ ] Run checks\n");
      }
    },
    { signal: sdk.signal },
  );
  container.append(button);
  return () => button.remove();
}
```

### Plugin SDK v1 reference

| Member                                                               | Description                                                                                  |
| -------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `sdkVersion`, `signal`, `slot`, `slotContext`                        | Protocol version (`1`), lifecycle `AbortSignal`, active slot name, and frozen context object |
| `getEnvironment()`, `subscribeEnvironment(fn)`                       | Read and subscribe to `{ theme, locale, reducedMotion }`                                     |
| `getActivity()`, `subscribeActivity(fn)`                             | Read and subscribe to `{ state, threadId?, notice? }` (`idle`, `busy`, `waiting`, `stale`)   |
| `getSettings()`, `subscribeSettings(fn)`, `updateSettings(v)`        | Read and revision-fenced update of schema-validated plugin settings stored in SQLite         |
| `storage.get(key)`, `storage.set(key, value)`, `storage.remove(key)` | Namespaced `localStorage` under `owl.plugin.<id>.`                                           |
| `assetUrl(file)`                                                     | Builds `/api/v1/plugins/<id>/assets?path=<encoded>` for loading stylesheets or static assets |
| `t(en, zh?)`                                                         | Helper returning `zh` when the owner UI language is `zh-CN`                                  |
| `actions.navigate(path)`                                             | Client-side navigation to allowed owner paths (rejects external origins and `/share`)        |
| `actions.openPluginSettings()`, `actions.toast(msg)`                 | Open `/settings/plugins?plugin=<id>` or display a transient workbench toast                  |

If your plugin includes a settings schema, edit its JSON configuration from **Settings → Plugins & themes** (`/settings/plugins`). The daemon validates updates against the schema digest and revision fence in SQLite.

## Customize CSS themes

Switch between the built-in `core:light` and `core:dark` themes (or follow system preference) from **Settings → Preferences** (`/settings`). To add a custom theme, drop a CSS stylesheet at `~/.owlagent/themes/<id>.css` (the daemon scans `themes/*.css` directly with no separate manifest) and select it in `webui.theme` or the Preferences panel:

- Custom themes override CSS custom properties to restyle colors, surfaces, and typography.
- Theme stylesheets cannot load external network resources.
- Open `/?theme=core` at any time to bypass custom theme styles immediately.

Next: run OwlAgent as a user service, inspect live runtime health, and apply signed atomic upgrades in [Service management, diagnostics, and atomic upgrades](./app-operations-and-upgrades).
