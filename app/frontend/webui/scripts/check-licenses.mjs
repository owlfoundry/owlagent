import { execFileSync } from "node:child_process";
const runtime = new Set(["MIT", "BSD-3-Clause", "ISC", "0BSD"]);
// openapi-typescript -> Redocly -> js-yaml uses argparse (PSF) at build time only.
const tools = new Set([
  ...runtime,
  "Apache-2.0",
  "Python-2.0",
  "(MIT OR CC0-1.0)",
]);
for (const [label, args, allowed] of [
  ["runtime", ["--prod"], runtime],
  ["including tools", [], tools],
]) {
  const graph = JSON.parse(
    execFileSync("pnpm", ["licenses", "list", "--json", ...args], {
      encoding: "utf8",
      maxBuffer: 16 * 1024 * 1024,
    }),
  );
  for (const [license, packages] of Object.entries(graph)) {
    if (!allowed.has(license))
      throw Error(
        `Unexpected ${label} license ${license}: ${packages.map((p) => p.name).join(", ")}`,
      );
  }
  const count = Object.values(graph).flat().length;
  if (!count) throw Error("Missing dependency license metadata");
  console.log(`${count} packages (${label}): ${Object.keys(graph).join(", ")}`);
}
