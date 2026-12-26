// Shiki and the interactive Rust samples resolve the same live CSS palette.
export function datasheet(type: "light" | "dark") {
  return {
    name: `foundry-${type}`,
    type,
    fg: "var(--vp-c-text-1)",
    bg: "var(--vp-c-bg-soft)",
    settings: [
      { scope: ["comment", "punctuation.definition.comment"], settings: { foreground: "var(--vp-c-text-3)" } },
      { scope: ["keyword", "storage", "variable.language"], settings: { foreground: "var(--oa-keyword)" } },
      { scope: "keyword.operator", settings: { foreground: "var(--vp-c-text-1)" } },
      { scope: ["entity.name.type", "support.type", "support.class", "storage.type.numeric", "storage.type.primitive", "entity.name.tag", "variable.other.enummember"], settings: { foreground: "var(--oa-symbol)" } },
      { scope: ["entity.name.function", "support.function", "entity.name.macro", "meta.function-call", "entity.other.attribute-name"], settings: { foreground: "var(--oa-call)" } },
      { scope: ["string", "constant.numeric", "constant.language", "constant.character"], settings: { foreground: "var(--oa-literal)" } },
    ],
  };
}
