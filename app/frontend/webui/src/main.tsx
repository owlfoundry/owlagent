import { createRoot } from "react-dom/client";
import { boot } from "./transport/wire";
import "./style.css";
const { shared, key, path } = boot(new URL(location.href));
if (location.hash) history.replaceState(null, "", path);
const viewport = window.visualViewport;
const fit = () =>
  document.documentElement.style.setProperty(
    "--height",
    `${viewport?.height ?? innerHeight}px`,
  );
fit();
viewport?.addEventListener("resize", fit);
const root = createRoot(document.getElementById("root")!);
async function start() {
  const { default: App } = shared
    ? await import("./guest")
    : await import("./owner");
  root.render(<App initialKey={key} />);
}
void start().catch(() =>
  root.render(<main>Unable to load OwlAgent. Reload this page.</main>),
);
