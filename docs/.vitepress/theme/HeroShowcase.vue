<script setup lang="ts">
import { computed, ref } from "vue";
import CopyButton from "./CopyButton.vue";
import program from "./quickstart.txt?raw";

const { zh } = defineProps<{ zh: boolean }>();
const samples = [
  {
    name: zh ? "快速入门" : "Quickstart", file: "main.rs", requirements: "OPENAI_API_KEY", guide: "getting-started",
    output: zh ? "Rust 是一门系统编程语言。" : "Rust is a systems programming language.",
    code: program,
  },
  {
    name: zh ? "工具与依赖" : "Tools & Deps", file: "issues.rs", requirements: "OPENAI_API_KEY · serde (derive) · schemars", guide: "tools-and-connectors",
    output: "issue(42) → owl#42",
    code: `use owlagent::{Agent, OpenAiResponses};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[derive(Deserialize, Serialize, JsonSchema)]
    struct Issue { id: u32 }
    struct Deps { repo: String }
    let agent = Agent::builder("issues").deps::<Deps>()
        .tool_with_deps("issue", "Format ID",
            |d: Arc<Deps>, i: Issue| async move {
                format!("{}#{}", d.repo, i.id)
            })
        .build()?;
    let model = OpenAiResponses::from_env("gpt-5.4")?;
    let reply = agent.run("Use issue for 42")
        .deps(Deps { repo: "owl".into() })
        .embedded(model.into_binding()).await?.into_output()?;
    println!("{reply}");
    Ok(())
}`,
  },
  {
    name: zh ? "结构化输出" : "Structured Output", file: "summary.rs", requirements: "serde (derive) · schemars", guide: "agents-and-outputs",
    output: "Summary { fixes: 3 }",
    code: `use owlagent::{Agent, BuildError};
use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Deserialize, JsonSchema)]
struct Summary { fixes: u32 }

type Report = Agent<(), Summary>;

fn build() -> Result<Report, BuildError> {
    Agent::builder("report")
        .instructions("Count fixes.")
        .output_json::<Summary>()
        .build()
}`,
  },
  {
    name: zh ? "宿主与流式运行" : "Host & Streaming", file: "service.rs", requirements: "RunBindings · CheckpointBinding", guide: "app-hosted-service",
    output: "RunStream<String> + SteeringHandle",
    code: `use owlagent::{Agent, RunBindings, CheckpointBinding, RunStream};
use owlagent::harness::steering::SteeringHandle;

fn start(
    agent: &Agent,
    host: RunBindings<'_>,
    cut: CheckpointBinding,
) -> (RunStream<String>, SteeringHandle) {
    let host = host.with_checkpoint(cut);
    let stream = agent.run("Review")
        .host(host)
        .stream();
    let handle = stream.steering();
    (stream, handle)
}`,
  },
];
const active = ref(0);
const sample = computed(() => samples[active.value]);
const tokens = computed(() => {
  const { code } = sample.value;
  const body = code.match(/async fn main\(\).*?\{\n([\s\S]*?)    Ok\(\(\)\)/);
  const source = body ? body[1].replace(/^    /gm, "") : code.slice(code.indexOf("\n\n") + 2);
  const parts = source.trim().split(/("[^"]*"|\b(?:async|fn|let|struct|move|await|type|use|pub|u32|u64|i32|i64|usize|str|bool)\b|\b[A-Z]\w*\b|\b\w+!?(?=\(|::<))/g);
  return parts.map((text, i) => {
    if (i % 2 === 0) return { text, kind: "" };
    if (text.startsWith('"')) return { text, kind: "literal" };
    if (/^[A-Z]|^(?:u32|u64|i32|i64|usize|str|bool)$/.test(text)) return { text, kind: "symbol" };
    return { text, kind: /^(?:\(|::<)/.test(parts[i + 1]) ? "call" : "keyword" };
  });
});
function navigate(event: KeyboardEvent) {
  const count = samples.length;
  const index = ({ ArrowLeft: (active.value + count - 1) % count,
    ArrowRight: (active.value + 1) % count, Home: 0, End: count - 1 } as Record<string, number>)[event.key];
  if (index === undefined) return;
  event.preventDefault();
  active.value = index;
  document.getElementById(`sample-${index}`)?.focus();
}
</script>

<template>
  <div class="sample code-panel">
    <div class="tabs" role="tablist" :aria-label="zh ? 'Rust 示例' : 'Rust examples'" @keydown="navigate">
      <button v-for="(item, i) in samples" :id="`sample-${i}`" :key="item.file" type="button" role="tab"
        aria-controls="example" :tabindex="active === i ? 0 : -1" :aria-selected="active === i" @click="active = i">{{ item.name }}</button>
    </div>
    <div id="example" role="tabpanel" :aria-labelledby="`sample-${active}`" tabindex="0">
      <div class="bar">
        <a :href="(zh ? '/zh/guide/' : '/guide/') + sample.guide">{{ sample.file }} · {{ zh ? '配置指南' : 'Setup' }} →</a>
        <CopyButton :zh="zh" :text="sample.code" :label="zh ? '复制完整代码' : 'Copy with imports'" />
      </div>
      <p class="requirements"><span>REQ //</span> {{ sample.requirements }}</p>
      <pre :key="sample.file" tabindex="0"><code><span v-for="({ text, kind }, i) in tokens" :key="i" :class="kind">{{ text }}</span></code></pre>
      <div class="output" aria-live="polite"><span>OUT //</span><code>{{ sample.output }}</code></div>
    </div>
  </div>
</template>
