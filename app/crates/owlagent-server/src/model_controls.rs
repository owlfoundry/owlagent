//! Resolve model controls once at admission and project only supported route axes.
use crate::{
    config::RootConfig,
    http::{ApiResult, Shared, require},
    threads,
};
use anyhow::Result;
use axum::{
    Json,
    extract::{Query, State},
    http::StatusCode as Code,
};
use owlagent::{
    harness::run::ModelSettingsPatch,
    model::{ModelProfile, Support},
};
use owlagent_protocol::{
    AcpOptionValue, AgentRuntime, ControlSource as Source, ModelControlAxis, ModelControlView,
    ModelControls,
};
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

const AXES: [&str; 4] = ["thinking", "fast", "reasoning_mode", "service_tier"];
pub(crate) type Resolved = BTreeMap<String, (String, Source)>;

pub(crate) fn validate_layer(layer: &ModelControls) -> Result<()> {
    require(
        !(matches!(&layer.fast, Some(Some(_))) && matches!(&layer.service_tier, Some(Some(_))))
            && layer
                .service_tier
                .as_ref()
                .and_then(Option::as_ref)
                .is_none_or(|tier| {
                    !tier.is_empty()
                        && tier.len() <= 32
                        && tier
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                }),
        Code::UNPROCESSABLE_ENTITY,
    )
}

pub(crate) fn patch(layer: &mut ModelControls, update: &ModelControls) -> Result<()> {
    validate_layer(update)?;
    if let Some(value) = update.thinking {
        layer.thinking = value.map(Some);
    }
    if let Some(value) = update.reasoning_mode {
        layer.reasoning_mode = value.map(Some);
    }
    if let Some(value) = update.fast {
        layer.fast = value.map(Some);
        if value.is_some() {
            layer.service_tier = None;
        }
    }
    if let Some(value) = &update.service_tier {
        layer.service_tier = value.clone().map(Some);
        if value.is_some() {
            layer.fast = None;
        }
    }
    Ok(())
}

fn apply(out: &mut Resolved, layer: &ModelControls, source: Source) -> Result<()> {
    validate_layer(layer)?;
    for (key, value) in [
        (
            "thinking",
            layer
                .thinking
                .flatten()
                .map(owlagent_protocol::Thinking::as_str),
        ),
        (
            "fast",
            layer.fast.flatten().map(owlagent_protocol::Fast::as_str),
        ),
        (
            "reasoning_mode",
            layer
                .reasoning_mode
                .flatten()
                .map(owlagent_protocol::ReasoningMode::as_str),
        ),
        (
            "service_tier",
            layer.service_tier.as_ref().and_then(Option::as_deref),
        ),
    ] {
        if let Some(value) = value {
            set_axis(out, key.to_owned(), value.to_owned(), source);
        }
    }
    Ok(())
}

fn set_axis(out: &mut Resolved, axis: String, value: String, source: Source) {
    if axis == "fast" {
        out.remove("service_tier");
    } else if axis == "service_tier" {
        out.remove("fast");
    }
    out.insert(axis, (value, source));
}

pub(crate) fn resolve(
    root: &RootConfig,
    thread: &owlagent_protocol::ThreadConfig,
    model: Option<&str>,
    overrides: Option<&ModelControls>,
) -> Result<Resolved> {
    resolve_layers(root, thread, model, overrides, None)
}

pub(crate) fn resolve_child(
    root: &RootConfig,
    thread: &owlagent_protocol::ThreadConfig,
    model: Option<&str>,
    overrides: Option<&ModelControls>,
    profile: &ModelProfile,
) -> Result<Resolved> {
    resolve_layers(root, thread, model, overrides, Some(profile))
}

fn resolve_layers(
    root: &RootConfig,
    thread: &owlagent_protocol::ThreadConfig,
    model: Option<&str>,
    overrides: Option<&ModelControls>,
    child_profile: Option<&ModelProfile>,
) -> Result<Resolved> {
    let mut out = Resolved::new();
    if let Some(preset) = model.and_then(|id| root.models.get(id)) {
        if preset.model_controls.thinking.is_none()
            && let Some(value) = &preset.thinking
        {
            out.insert("thinking".into(), (value.clone(), Source::ModelPreset));
        }
        if preset.model_controls.service_tier.is_none()
            && let Some(value) = &preset.service_tier
        {
            out.insert("service_tier".into(), (value.clone(), Source::ModelPreset));
        }
        apply(&mut out, &preset.model_controls, Source::ModelPreset)?;
    }
    apply(
        &mut out,
        &root.defaults.model_controls,
        Source::GlobalDefaults,
    )?;
    if let Some(profile) = child_profile {
        let mut inherited = Resolved::new();
        apply(&mut inherited, &thread.model_controls, Source::Thread)?;
        for (axis, (value, source)) in inherited {
            if choices(profile, &axis).contains(&value.as_str()) {
                set_axis(&mut out, axis, value, source);
            }
        }
    }
    if let Some(agent) = root.agents.get(&thread.agent_id) {
        apply(&mut out, &agent.model_controls, Source::Agent)?;
    }
    if child_profile.is_none() {
        apply(&mut out, &thread.model_controls, Source::Thread)?;
    }
    if let Some(layer) = overrides {
        apply(&mut out, layer, Source::Run)?;
    }
    Ok(out)
}

fn official(profile: &ModelProfile, host: &str) -> bool {
    url::Url::parse(&profile.route.origin.endpoint_or_deployment).is_ok_and(|url| {
        url.scheme() == "https"
            && url.host_str() == Some(host)
            && url.port_or_known_default() == Some(443)
    })
}

fn choices(profile: &ModelProfile, axis: &str) -> &'static [&'static str] {
    let origin = &profile.route.origin;
    let model = profile.route.model_id.as_str();
    let direct_openai = origin.adapter == "openai" && official(profile, "api.openai.com");
    let direct_responses = direct_openai && origin.api_family == "responses";
    let tiers: &[&str] = match (origin.adapter.as_str(), origin.api_family.as_str()) {
        ("openai", "codex") => &["auto", "flex", "priority"],
        ("openai", "responses" | "chat") if direct_openai => {
            if direct_responses
                && matches!(
                    model,
                    "gpt-6.2-astra" | "gpt-6.2-sol" | "gpt-6-astra" | "gpt-6.1-sol"
                )
            {
                &["auto", "flex", "scale", "priority", "fast", "ultrafast"]
            } else {
                &["auto", "flex", "scale", "priority", "fast"]
            }
        }
        ("google", "google-gla") if official(profile, "generativelanguage.googleapis.com") => {
            &["unspecified", "standard", "flex", "priority"]
        }
        ("anthropic", "anthropic-messages") if official(profile, "api.anthropic.com") => {
            if matches!(
                model,
                "claude-fable-5-2" | "claude-mythos-5-2" | "claude-opus-5-5" | "claude-opus-5"
            ) {
                &["standard", "fast"]
            } else {
                &["standard"]
            }
        }
        _ => &[],
    };
    match axis {
        "service_tier" => tiers,
        "fast" if tiers.contains(&"ultrafast") => &["on", "off", "ultrafast"],
        "fast" if tiers.iter().any(|v| matches!(*v, "fast" | "priority")) => &["on", "off"],
        "reasoning_mode"
            if direct_responses && profile.capabilities.reasoning_mode_control == Support::Yes =>
        {
            &["standard", "pro"]
        }
        "thinking"
            if profile.capabilities.thinking_control == Support::Yes
                && origin.adapter == "anthropic" =>
        {
            &["off"]
        }
        "thinking"
            if profile.capabilities.thinking_control == Support::Yes
                && origin.adapter == "google" =>
        {
            &["minimal", "low", "medium", "high"]
        }
        "thinking" if profile.capabilities.reasoning_control == Support::Yes => {
            &["off", "minimal", "low", "medium", "high", "xhigh"]
        }
        _ => &[],
    }
}

pub(crate) fn lower(
    profile: &ModelProfile,
    resolved: &Resolved,
    settings: &mut ModelSettingsPatch,
) -> Result<()> {
    for (axis, (value, source)) in resolved {
        let legacy_thinking = axis == "thinking"
            && *source == Source::ModelPreset
            && profile.capabilities.thinking_control == Support::Yes
            && (matches!(value.as_str(), "adaptive" | "disabled") || value.parse::<i64>().is_ok());
        require(
            legacy_thinking || choices(profile, axis).contains(&value.as_str()),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        match axis.as_str() {
            "thinking" if profile.capabilities.thinking_control == Support::Yes => {
                settings.thinking = Some(
                    if value == "off" && profile.route.origin.adapter == "anthropic" {
                        "disabled".into()
                    } else {
                        value.clone()
                    },
                );
            }
            "thinking" => {
                settings.reasoning = Some(if value == "off" {
                    "none".into()
                } else {
                    value.clone()
                });
            }
            "reasoning_mode" => {
                settings.reasoning_mode = Some(if value == "pro" {
                    owlagent::model::ReasoningMode::Pro
                } else {
                    owlagent::model::ReasoningMode::Standard
                });
            }
            "service_tier" => settings.service_tier = Some(value.clone()),
            "fast" => {
                let tiers = choices(profile, "service_tier");
                let tier = match value.as_str() {
                    "ultrafast" => "ultrafast",
                    "on" if tiers.contains(&"fast") => "fast",
                    "on" => "priority",
                    _ if tiers.contains(&"standard") => "standard",
                    _ => "default",
                };
                settings.service_tier = Some(tier.into());
            }
            _ => unreachable!("resolved control name"),
        }
    }
    Ok(())
}

fn select_values(spec: &Value) -> Vec<String> {
    let Some(items) = spec["options"].as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .flat_map(|item| {
            if let Some(items) = item["options"].as_array() {
                items
                    .iter()
                    .filter_map(|member| member["value"].as_str())
                    .map(str::to_owned)
                    .collect()
            } else {
                item["value"]
                    .as_str()
                    .map(str::to_owned)
                    .into_iter()
                    .collect::<Vec<_>>()
            }
        })
        .collect()
}

fn peer_axis<'a>(specs: &'a [Value], axis: &str) -> Option<&'a Value> {
    let mut items = specs
        .iter()
        .filter(|spec| spec["id"] == axis || spec["category"] == axis);
    let spec = items.next()?;
    items.next().is_none().then_some(spec)
}

fn acp_choices(spec: &Value, axis: &str) -> Vec<String> {
    match spec["type"].as_str() {
        Some("select") => select_values(spec),
        Some("boolean") if axis == "fast" => vec!["on".into(), "off".into()],
        _ => Vec::new(),
    }
}

pub(crate) fn peer_options(
    specs: &[Value],
    resolved: &Resolved,
) -> Result<BTreeMap<String, AcpOptionValue>> {
    let mut values = BTreeMap::new();
    for (axis, (value, _)) in resolved {
        let Some(spec) = peer_axis(specs, axis) else {
            return Err(crate::http::fail(Code::UNPROCESSABLE_ENTITY));
        };
        require(
            acp_choices(spec, axis).contains(value),
            Code::UNPROCESSABLE_ENTITY,
        )?;
        let id = spec["id"]
            .as_str()
            .ok_or_else(|| crate::http::fail(Code::UNPROCESSABLE_ENTITY))?;
        let option = if spec["type"] == "boolean" {
            AcpOptionValue::Boolean(value == "on")
        } else {
            AcpOptionValue::Select(value.clone())
        };
        require(
            values.insert(id.to_owned(), option).is_none(),
            Code::UNPROCESSABLE_ENTITY,
        )?;
    }
    Ok(values)
}

pub(crate) fn validate_thread_patch(
    app: &Shared,
    db: &rusqlite::Connection,
    snapshot: &crate::config::Config,
    thread: &owlagent_protocol::Thread,
    next: &owlagent_protocol::ThreadConfig,
    update: &ModelControls,
) -> Result<()> {
    if next.agent_runtime == AgentRuntime::Native {
        return validate_native_patch(app, snapshot, thread, next, update);
    }
    let mut edited = Resolved::new();
    apply(&mut edited, update, Source::Thread)?;
    if !edited.is_empty() {
        peer_options(&advertised(db, &thread.thread_id)?, &edited)?;
    }
    Ok(())
}

pub(crate) fn validate_native_patch(
    app: &Shared,
    snapshot: &crate::config::Config,
    thread: &owlagent_protocol::Thread,
    next: &owlagent_protocol::ThreadConfig,
    update: &ModelControls,
) -> Result<()> {
    // Clears remain possible even if the old route is gone.
    let mut edited = Resolved::new();
    apply(&mut edited, update, Source::Thread)?;
    if edited.is_empty() {
        return Ok(());
    }
    let model = next
        .default_model_id
        .as_deref()
        .or_else(|| snapshot.default_model(&next.agent_id, thread.project_id.as_deref()))
        .or_else(|| app.credentials.fixture_model_id())
        .ok_or_else(|| crate::http::fail(Code::UNPROCESSABLE_ENTITY))?;
    let binding = app
        .credentials
        .model(
            &snapshot.resolved.root,
            model,
            &owlagent::ThreadId::new(&thread.thread_id),
        )?
        .into_iter()
        .next()
        .ok_or_else(|| crate::http::fail(Code::SERVICE_UNAVAILABLE))?;
    lower(
        binding.adapter().profile(),
        &edited,
        &mut ModelSettingsPatch::default(),
    )
}

pub(crate) fn advertised(db: &rusqlite::Connection, id: &str) -> Result<Vec<Value>> {
    Ok(advertisement(db, id)?.unwrap_or_default())
}

pub(crate) fn advertisement(db: &rusqlite::Connection, id: &str) -> Result<Option<Vec<Value>>> {
    let data = db
        .query_row(
            "SELECT options_json FROM acp_sessions WHERE thread_id=?",
            [id],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    Ok(data.map(|data| serde_json::from_str(&data)).transpose()?)
}

#[derive(Deserialize)]
#[expect(clippy::struct_field_names, reason = "wire query identifiers")]
pub(crate) struct QueryControls {
    thread_id: Option<String>,
    agent_id: Option<String>,
    project_id: Option<String>,
    model_id: Option<String>,
}

async fn control_context(
    app: &Shared,
    root: &RootConfig,
    query: &QueryControls,
) -> Result<(
    owlagent_protocol::ThreadConfig,
    Option<String>,
    Vec<Value>,
    bool,
)> {
    Ok(if let Some(id) = query.thread_id.clone() {
        app.db
            .read(move |db| {
                let thread = threads::find_visible(db, &id)?;
                let specs = if thread.config.agent_runtime == AgentRuntime::Acp {
                    advertised(db, &id)?
                } else {
                    Vec::new()
                };
                Ok((
                    thread.config,
                    thread.project_id,
                    specs,
                    thread.kind == owlagent_protocol::ThreadKind::AsyncChild,
                ))
            })
            .await?
    } else {
        let project = query
            .project_id
            .as_ref()
            .map(|id| {
                root.projects
                    .get(id)
                    .ok_or_else(|| crate::http::fail(Code::UNPROCESSABLE_ENTITY))
            })
            .transpose()?;
        let agent_id = query
            .agent_id
            .clone()
            .or_else(|| project.and_then(|p| p.agent.clone()))
            .unwrap_or_else(|| root.defaults.agent.clone());
        let agent_runtime = root
            .agents
            .get(&agent_id)
            .ok_or_else(|| crate::http::fail(Code::UNPROCESSABLE_ENTITY))?
            .runtime();
        (
            owlagent_protocol::ThreadConfig {
                agent_id,
                agent_runtime,
                default_model_id: project.and_then(|p| p.model.clone()),
                ..Default::default()
            },
            query.project_id.clone(),
            Vec::new(),
            false,
        )
    })
}

pub(crate) async fn get(
    State(app): State<Shared>,
    Query(query): Query<QueryControls>,
) -> ApiResult<Json<ModelControlView>> {
    let snapshot = app.config.borrow().clone();
    let root = &snapshot.resolved.root;
    let (config, project_id, specs, child) = control_context(&app, root, &query).await?;
    let native = config.agent_runtime == AgentRuntime::Native;
    let model_id = if native {
        query
            .model_id
            .or(config.default_model_id.clone())
            .or_else(|| {
                snapshot
                    .default_model(&config.agent_id, project_id.as_deref())
                    .map(str::to_owned)
            })
            .or_else(|| app.credentials.fixture_model_id().map(str::to_owned))
    } else {
        None
    };
    let binding = model_id
        .as_ref()
        .map(|id| {
            app.credentials.model(
                root,
                id,
                &owlagent::ThreadId::new(query.thread_id.as_deref().unwrap_or("new")),
            )
        })
        .transpose()?
        .and_then(|models| models.into_iter().next());
    let selected = match &binding {
        Some(binding) if child => resolve_child(
            root,
            &config,
            model_id.as_deref(),
            None,
            binding.adapter().profile(),
        )?,
        _ => resolve(root, &config, model_id.as_deref(), None)?,
    };
    let controls = AXES
        .into_iter()
        .map(|axis| {
            let peer = peer_axis(&specs, axis);
            let choices = if native {
                binding.as_ref().map_or_default(|b| {
                    choices(b.adapter().profile(), axis)
                        .iter()
                        .map(|v| (*v).to_owned())
                        .collect()
                })
            } else {
                peer.map_or_default(|spec| acp_choices(spec, axis))
            };
            let (value, source) = selected
                .get(axis)
                .map_or((None, None), |(v, s)| (Some(v.clone()), Some(*s)));
            let value = value.or_else(|| {
                peer.and_then(|spec| match &spec["currentValue"] {
                    Value::String(value) => Some(value.clone()),
                    Value::Bool(value) if axis == "fast" => {
                        Some(if *value { "on" } else { "off" }.into())
                    }
                    _ => None,
                })
            });
            let available = !choices.is_empty();
            let reason = (!available).then(|| {
                if native {
                    "unsupported_by_model_route"
                } else {
                    "not_advertised_by_peer"
                }
                .into()
            });
            (
                axis.to_owned(),
                ModelControlAxis {
                    available,
                    reason,
                    choices,
                    value,
                    source,
                },
            )
        })
        .collect();
    Ok(Json(ModelControlView { model_id, controls }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json};

    #[test]
    fn clearing_only_one_layer_restores_inherited_settings() {
        let root: RootConfig = from_value(json!({
            "models":{"preset":{"route":"openai/gpt-5","model_controls":{"thinking":"minimal","service_tier":"flex"}}},
            "defaults":{"model_controls":{"thinking":"low"}},
            "agents":{"agent":{"model_controls":{"thinking":"medium"}}}
        })).unwrap();
        let mut thread = owlagent_protocol::ThreadConfig {
            agent_id: "agent".into(),
            model_controls: from_value(json!({"thinking":"high","fast":"on"})).unwrap(),
            ..owlagent_protocol::ThreadConfig::default()
        };
        let once = from_value(json!({"thinking":"xhigh","service_tier":"priority"})).unwrap();
        let view = resolve(&root, &thread, Some("preset"), Some(&once)).unwrap();
        assert_eq!(view["thinking"], ("xhigh".into(), Source::Run));
        assert_eq!(view["service_tier"], ("priority".into(), Source::Run));
        assert!(!view.contains_key("fast"));
        let clear = from_value(json!({"thinking":"default","fast":null})).unwrap();
        patch(&mut thread.model_controls, &clear).unwrap();
        let view = resolve(&root, &thread, Some("preset"), None).unwrap();
        assert_eq!(view["thinking"], ("medium".into(), Source::Agent));
        assert_eq!(view["service_tier"], ("flex".into(), Source::ModelPreset));
        assert!(!view.contains_key("fast"));
    }

    #[test]
    fn child_controls_override_supported_inheritance_and_ignore_unsupported_hints() {
        let root: RootConfig =
            from_value(json!({"agents":{"child":{"model_controls":{"thinking":"medium"}}}}))
                .unwrap();
        let thread = owlagent_protocol::ThreadConfig {
            agent_id: "child".into(),
            model_controls: from_value(json!({"thinking":"high","fast":"ultrafast"})).unwrap(),
            ..owlagent_protocol::ThreadConfig::default()
        };
        let mut profile = owlagent::model::testing::fixture_profile();
        profile.capabilities.reasoning_control = Support::Yes;
        let resolved = resolve_child(&root, &thread, None, None, &profile).unwrap();
        assert_eq!(
            resolved,
            Resolved::from([("thinking".into(), ("medium".into(), Source::Agent))])
        );
        let mut settings = ModelSettingsPatch::default();
        lower(&profile, &resolved, &mut settings).unwrap();
        assert_eq!(settings.reasoning.as_deref(), Some("medium"));
        assert!(settings.service_tier.is_none());
        let inherited =
            resolve_child(&RootConfig::default(), &thread, None, None, &profile).unwrap();
        assert_eq!(
            inherited,
            Resolved::from([("thinking".into(), ("high".into(), Source::Thread))])
        );
        profile.capabilities.reasoning_control = Support::No;
        assert!(
            resolve_child(&RootConfig::default(), &thread, None, None, &profile)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn peer_choices_match_advertised_values_without_guessing() {
        let mut specs = vec![
            json!({"id":"peer-priority","category":"fast","type":"boolean","currentValue":false}),
        ];
        let mut controls = Resolved::from([("fast".into(), ("on".into(), Source::Thread))]);
        assert_eq!(
            peer_options(&specs, &controls).unwrap()["peer-priority"],
            AcpOptionValue::Boolean(true)
        );
        controls.insert("fast".into(), ("ultrafast".into(), Source::Run));
        assert!(peer_options(&specs, &controls).is_err());
        controls.insert("fast".into(), ("on".into(), Source::Run));
        specs.push(json!({"id":"fast","type":"boolean","currentValue":true}));
        assert!(peer_options(&specs, &controls).is_err());
    }
}
