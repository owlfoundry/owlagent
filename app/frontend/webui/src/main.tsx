import { createRoot } from "react-dom/client";
import { boot } from "./transport/wire";
import "./style.css";
function consumeFragment() {
  const auth = boot(new URL(location.href));
  if (location.hash) history.replaceState(history.state, "", auth.path);
  return auth;
}
const initial = consumeFragment();
const sharedSurface = initial.shared;
const viewport = window.visualViewport;
const fit = () =>
  document.documentElement.style.setProperty(
    "--height",
    `${viewport?.height ?? innerHeight}px`,
  );
fit();
viewport?.addEventListener("resize", fit);
const root = createRoot(document.getElementById("root")!);
let generation = 0;
async function start({ shared, key }: ReturnType<typeof boot>) {
  const session = ++generation;
  const { default: App } = shared
    ? await import("./guest")
    : await import("./owner");
  if (session === generation)
    root.render(<App key={session} initialKey={key} />);
}
window.addEventListener("hashchange", () => {
  const auth = consumeFragment();
  if (auth.key && auth.shared === sharedSurface) void start(auth);
});
void start(initial).catch(() =>
  root.render(<main>Unable to load OwlAgent. Reload this page.</main>),
);
