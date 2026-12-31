import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { brotliCompressSync, constants, gzipSync } from "node:zlib";
import { build } from "vite";
execFileSync("pnpm", ["generate:check"], { stdio: "inherit" });
await build({ build: { sourcemap: false } });
const files = [];
let total_stored_bytes = 0;
const entry = readFileSync("dist/index.html", "utf8").match(
  /src="\/(assets\/index-[\w-]+\.js)"/,
)?.[1];
if (!entry) throw Error("Missing WebUI entry");
const entry_js_gzip_bytes = gzipSync(readFileSync(`dist/${entry}`)).length;
for (const file of readdirSync("dist", {
  recursive: true,
  withFileTypes: true,
})) {
  if (file.isDirectory()) continue;
  const source = `${file.parentPath}/${file.name}`.replaceAll("\\", "/");
  const raw = readFileSync(source);
  let dest = source;
  let data = raw;
  if (!source.endsWith(".png")) {
    if (!/\.(css|html|js|webmanifest)$/.test(source))
      throw Error(`Unexpected file: ${source}`);
    dest += ".br";
    data = brotliCompressSync(raw, {
      params: { [constants.BROTLI_PARAM_QUALITY]: 11 },
    });
    writeFileSync(dest, data, { flag: "wx" });
    unlinkSync(source);
  }
  const sha256 = createHash("sha256").update(data).digest("hex");
  total_stored_bytes += data.length;
  files.push({
    path: dest.slice("dist/".length),
    sha256,
    etag: `W/"${sha256}"`,
  });
}
console.log({ entry, entry_js_gzip_bytes, total_stored_bytes });
if (entry_js_gzip_bytes >= 350 * 1024 || total_stored_bytes > 5 * 1024 * 1024)
  throw Error("WebUI size budget exceeded");
files.sort((a, b) => a.path.localeCompare(b.path, "en"));
writeFileSync(
  "dist/webui-manifest.json",
  JSON.stringify(
    { entry, entry_js_gzip_bytes, total_stored_bytes, files },
    null,
    2,
  ) + "\n",
);
