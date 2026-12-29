//! Offline model metadata. Limits apply to named families; unknown models retain unknown limits.
use crate::config::ModelPreset;
use owlagent::{
    ModelProfile,
    model::{ModelCapabilities, Support},
};
use std::collections::BTreeSet;

#[expect(
    clippy::too_many_lines,
    reason = "keep the provider profile decision table together"
)]
pub(super) fn infer_model_capabilities(
    family: &str,
    dialect: &str,
    model_id: &str,
) -> ModelCapabilities {
    let name = model_id.rsplit('/').next().unwrap_or(model_id);
    let images = || strings(["image/png", "image/jpeg", "image/webp", "image/gif"]);
    let pdf = || strings(["application/pdf"]);
    let mut caps = ModelCapabilities::default();
    let limits =
        if name.starts_with("gpt-6") || name.starts_with("gpt-5") || name.starts_with("codex-") {
            caps.media_bytes = Support::Yes;
            caps.image_mime = images();
            caps.reasoning_control = Support::Yes;
            caps.parallel_tools = Support::Yes;
            caps.tool_choice = Support::Yes;
            caps.strict_tools = Support::Yes;
            if matches!(dialect, "responses" | "codex" | "chatgpt") {
                caps.document_mime = pdf();
                if family == "openai" && dialect == "responses" {
                    caps.native_tools = Support::Yes;
                    caps.native_tool_kinds = strings(["web_search", "image_generation"]);
                }
            }
            let context = if name.contains("-chat") || name == "codex-mini-latest" {
                128_000
            } else if name.starts_with("gpt-5.4-mini") || name.starts_with("gpt-5.4-nano") {
                400_000
            } else if ["gpt-6", "gpt-5.4", "gpt-5.5", "gpt-5.6"]
                .iter()
                .any(|p| name.starts_with(p))
            {
                if dialect == "codex" {
                    272_000
                } else {
                    1_050_000
                }
            } else {
                400_000
            };
            Some((
                context,
                if name.contains("-chat") {
                    16_384
                } else if name == "codex-mini-latest" {
                    100_000
                } else {
                    128_000
                },
            ))
        } else if name.starts_with("claude-") {
            caps.media_bytes = Support::Yes;
            caps.image_mime = images();
            if dialect == "anthropic-messages" {
                caps.document_mime = pdf();
                caps.cache_breakpoints = Support::Yes;
                caps.max_cache_breakpoints = Some(4);
                caps.thinking_control = Support::Yes;
            }
            caps.parallel_tools = Support::Yes;
            caps.tool_choice = Support::Yes;
            let long = [
                "claude-opus-4-6",
                "claude-opus-4-7",
                "claude-opus-4-8",
                "claude-sonnet-4-6",
                "claude-opus-5",
                "claude-sonnet-5",
                "claude-haiku-5",
                "claude-fable-5",
                "claude-mythos",
            ]
            .iter()
            .any(|p| name.starts_with(p));
            let output = if long {
                128_000
            } else if name.starts_with("claude-3-") {
                8_192
            } else if name.starts_with("claude-opus-4-0") || name.starts_with("claude-opus-4-1") {
                32_000
            } else {
                64_000
            };
            Some((if long { 1_000_000 } else { 200_000 }, output))
        } else if name.starts_with("gemini-")
            && !["image", "live", "tts", "embedding"]
                .iter()
                .any(|v| name.contains(v))
        {
            caps.media_bytes = Support::Yes;
            caps.image_mime = strings([
                "image/png",
                "image/jpeg",
                "image/webp",
                "image/heic",
                "image/heif",
            ]);
            caps.tool_choice = Support::Yes;
            caps.parallel_tools = Support::Yes;
            if matches!(dialect, "google-gla" | "google-ai-plan") {
                caps.document_mime = pdf();
                caps.thinking_control = Support::Yes;
                caps.native_tools = Support::Yes;
                caps.native_tool_kinds = strings(["google_search", "url_context"]);
            }
            if name.starts_with("gemini-2.0") {
                Some((1_048_576, 8_192))
            } else if ["gemini-2.5", "gemini-3", "gemini-4"]
                .iter()
                .any(|p| name.starts_with(p))
            {
                Some((1_048_576, 65_536))
            } else {
                None
            }
        } else if name.starts_with("grok-")
            && !["image", "video", "voice"].iter().any(|v| name.contains(v))
        {
            caps.media_bytes = Support::Yes;
            caps.image_mime = strings(["image/png", "image/jpeg", "image/webp"]);
            caps.parallel_tools = Support::Yes;
            caps.tool_choice = Support::Yes;
            if !name.contains("non-reasoning") {
                caps.reasoning_control = Support::Yes;
            }
            if name.starts_with("grok-code-fast") || name.starts_with("grok-4-0709") {
                Some((256_000, 32_768))
            } else if name.starts_with("grok-4.7") {
                Some((500_000, 64_000))
            } else if name.contains("fast") {
                Some((2_000_000, 32_768))
            } else {
                None
            }
        } else {
            None
        };
    if let Some((context, output)) = limits {
        caps.context_limit = Some(context);
        caps.output_limit = Some(output);
    }
    caps
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "the profile fields distinguish a known set from an unknown set"
)]
fn strings<const N: usize>(values: [&str; N]) -> Option<BTreeSet<String>> {
    Some(values.into_iter().map(str::to_owned).collect())
}

pub(super) fn enrich(
    mut profile: ModelProfile,
    family: &str,
    preset: Option<&ModelPreset>,
) -> ModelProfile {
    let learned = infer_model_capabilities(
        family,
        &profile.route.origin.api_family,
        &profile.route.model_id,
    );
    let caps = &mut profile.capabilities;
    macro_rules! extend {
        (flags: $($flag:ident),+; metadata: $($field:ident),+) => {
            $(if caps.$flag == Support::Unknown { caps.$flag = learned.$flag; })+
            $(if caps.$field.is_none() { caps.$field = learned.$field; })+
        };
    }
    extend!(flags: media_bytes, reasoning_control, thinking_control, parallel_tools,
        tool_choice, strict_tools, cache_breakpoints, native_tools;
        metadata: image_mime, document_mime, context_limit, output_limit, max_cache_breakpoints, native_tool_kinds);
    if let Some(preset) = preset {
        caps.context_limit = preset.context_window.or(caps.context_limit);
        if let Some(retained) = preset
            .prompt_cache
            .as_ref()
            .and_then(|cache| cache.retained.as_ref())
        {
            caps.prompt_cache_retentions
                .get_or_insert_default()
                .insert(retained.clone());
        }
        profile = profile.narrowed(&preset.capabilities_override);
    }
    profile
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_families_keep_limits_and_native_tools_dialect_specific() {
        let api = infer_model_capabilities("openai", "responses", "gpt-6.2-sol");
        assert_eq!(api.context_limit, Some(1_050_000));
        assert!(api.native_tool_kinds.unwrap().contains("image_generation"));
        let codex = infer_model_capabilities("codex", "codex", "gpt-6.2-sol");
        assert_eq!(codex.context_limit, Some(272_000));
        assert_eq!(codex.native_tools, Support::Unknown);
        let gemini = infer_model_capabilities("google", "google-gla", "gemini-3.1-pro-preview");
        assert_eq!(gemini.output_limit, Some(65_536));
        assert_eq!(gemini.thinking_control, Support::Yes);
        let routed = infer_model_capabilities("openrouter", "chat", "anthropic/claude-haiku-4-5");
        assert_eq!(routed.context_limit, Some(200_000));
        assert_eq!(routed.cache_breakpoints, Support::Unknown);
        let unknown = infer_model_capabilities("openai", "responses", "fixture");
        assert_eq!(unknown, ModelCapabilities::default());
    }
}
