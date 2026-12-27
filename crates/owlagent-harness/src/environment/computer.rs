use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use owlagent_core::{
    BytesValue, Content, EffectDisposition, ErrorKind, MediaSource, OperationId, SafeFailure,
};
use owlagent_model::CancellationToken;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    capability::{Capability, CapabilityId, CapabilityRequirements, ResourceRequirement},
    tools::{Tool, ToolDeclaration, ToolSource, Toolset},
};

use super::{
    Action, Environment, EnvironmentError, MountId, Result,
    catalog::Pinned,
    desktop::{
        ComputerActionResult, ComputerAnchor, ComputerImage, ComputerInput, CoordinateSpace,
        DEFAULT_DIMENSION, KEYS, MAX_TEXT_BYTES, Region, ScrollUnit,
    },
    readiness::Ready,
};

/// Explicit opt-in for Computer tools on configured mounts. This does not grant mount access.
pub struct ComputerCapability {
    id: CapabilityId,
    coordinates: CoordinateSpace,
}

impl Default for ComputerCapability {
    fn default() -> Self {
        Self {
            id: CapabilityId::new("computer"),
            coordinates: CoordinateSpace::Pixels,
        }
    }
}

impl ComputerCapability {
    #[must_use]
    pub const fn with_coordinate_space(mut self, coordinates: CoordinateSpace) -> Self {
        self.coordinates = coordinates;
        self
    }
}

impl Capability for ComputerCapability {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            environment: ResourceRequirement::Optional,
            ..Default::default()
        }
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: crate::run::BindContext<'_>,
    ) -> std::result::Result<crate::capability::Binding, owlagent_core::SafeFailure> {
        Ok(crate::capability::Binding::default().with_hooks(self))
    }
}
impl crate::capability::BoundCapability for ComputerCapability {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for ComputerCapability {
    fn id(&self) -> &'static str {
        "ComputerCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            let Some(environment) = context.environment() else {
                return Ok(Toolset::default());
            };
            let actions = environment.visible_actions();
            let tools = Action::COMPUTER
                .iter()
                .copied()
                .filter(|action| actions.contains(action))
                .map(|action| register(action, self.coordinates))
                .chain(super::accessibility::registered(&actions, self.coordinates))
                .collect::<Vec<_>>();
            Ok(tools.into_iter().collect())
        })
    }
}

const MAX_IMAGE_BYTES: usize = 4_194_304;
const MAX_OBSERVATIONS: usize = 16;
const OBSERVATION_TTL: Duration = Duration::from_secs(90);

#[derive(Clone, Default)]
pub(super) struct ComputerScope(
    Arc<Mutex<VecDeque<ObservationReference>>>,
    pub(super) super::accessibility::References,
);

#[derive(Clone)]
pub(super) struct ObservationReference {
    pub id: String,
    pub mount: MountId,
    pub alias: String,
    ready: Weak<Ready>,
    pub anchor: ComputerAnchor,
    coordinates: CoordinateSpace,
    expires: Instant,
    #[cfg(feature = "realtime")]
    pub(super) stamp: Option<crate::realtime::desktop::Stamp>,
}

impl ObservationReference {
    fn current(&self, pin: &Pinned) -> bool {
        self.expires > Instant::now()
            && self.mount == pin.route.mount.id
            && self
                .ready
                .upgrade()
                .is_some_and(|ready| Arc::ptr_eq(&ready, &pin.lease.ready))
    }
}

impl ComputerScope {
    pub(super) fn get(&self, id: &str) -> Result<ObservationReference> {
        self.0
            .lock()
            .expect("computer observations")
            .iter()
            .find(|item| item.id == id && item.expires > Instant::now())
            .cloned()
            .ok_or(EnvironmentError::Stale)
    }

    fn remember(
        &self,
        pin: &Pinned,
        anchor: ComputerAnchor,
        coordinates: CoordinateSpace,
        started: Instant,
        #[cfg(feature = "realtime")] stamp: Option<crate::realtime::desktop::Stamp>,
    ) -> ObservationReference {
        let reference = ObservationReference {
            id: Uuid::new_v4().to_string(),
            mount: pin.route.mount.id,
            alias: pin.route.mount.config.alias.clone(),
            ready: Arc::downgrade(&pin.lease.ready),
            anchor,
            coordinates,
            expires: started + OBSERVATION_TTL,
            #[cfg(feature = "realtime")]
            stamp,
        };
        let mut observations = self.0.lock().expect("computer observations");
        if observations.len() == MAX_OBSERVATIONS {
            observations.pop_front();
        }
        observations.push_back(reference.clone());
        reference
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ComputerCommand {
    Atomic(Action),
    Accessibility(super::accessibility::Facet),
}

pub(super) struct DecodedComputer {
    pub alias: Option<String>,
    pub reference: Option<String>,
    pub task: ComputerTask,
    pub effective: Value,
}

pub(super) enum ComputerTask {
    Accessibility(super::accessibility::Prepared),
    Describe,
    Observe {
        target: Option<String>,
        dimension: u16,
    },
    Zoom {
        region: Region,
        dimension: u16,
    },
    Input(ComputerInput),
    ReadClipboard(usize),
    WriteClipboard(String),
}

pub(super) struct ComputerOperation {
    pub task: ComputerTask,
    pub reference: Option<ObservationReference>,
    pub coordinates: CoordinateSpace,
    pub scope: ComputerScope,
    #[cfg(feature = "realtime")]
    pub live: Option<LiveComputerOperation>,
}

#[cfg(feature = "realtime")]
#[derive(Clone)]
pub(super) struct LiveComputerOperation {
    pub control: crate::realtime::desktop::ControlScope,
    pub live_anchor: bool,
}

impl ComputerOperation {
    #[expect(
        clippy::too_many_lines,
        reason = "single dispatch table for standalone typed desktop operations"
    )]
    pub(super) async fn run(
        self,
        view: Environment,
        pins: Arc<Vec<Pinned>>,
        operation: OperationId,
        cancel: CancellationToken,
        mut effect: Option<super::desktop::InputPermit>,
        authorize: impl Fn() -> Result<()> + Send + Sync + 'static,
    ) -> std::result::Result<crate::tools::registration::ToolResult, SafeFailure> {
        use crate::{environment::desktop::InputPermit, tools::registration::ToolResult};
        let pin = &pins[0];
        #[cfg(feature = "realtime")]
        let action = pin.route.action;
        #[cfg(feature = "realtime")]
        let live_check = self.live.clone();
        #[cfg(feature = "realtime")]
        let check_view = view.clone();
        #[cfg(feature = "realtime")]
        let required = pins[1..]
            .iter()
            .map(|pin| pin.route.action)
            .collect::<Vec<_>>();
        let authorized = Arc::new(move || {
            authorize()?;
            #[cfg(feature = "realtime")]
            if let Some(live) = &live_check {
                live.control
                    .check(action, live.live_anchor)
                    .map_err(desktop_refusal)?;
                for action in &required {
                    live.control
                        .check(*action, false)
                        .map_err(desktop_refusal)?;
                }
                if live.live_anchor {
                    live.control.verify_basis_execution(&check_view, action)?;
                }
            }
            Ok::<_, EnvironmentError>(())
        });
        authorized().map_err(|error| error.safe())?;
        let execution = &*pin.lease.ready.execution;
        let alias = &pin.route.mount.config.alias;
        let reference = self.reference;
        if reference
            .as_ref()
            .is_some_and(|reference| !reference.current(pin))
        {
            return Err(EnvironmentError::Stale.safe());
        }
        let coordinate_space = reference
            .as_ref()
            .map_or(self.coordinates, |reference| reference.coordinates);
        #[cfg(feature = "realtime")]
        let live_anchor = if let Some(live) = &self.live
            && live.live_anchor
        {
            let started = Instant::now();
            let anchor = live
                .control
                .fresh_anchor(&view, cancel.clone())
                .await
                .map_err(|error| desktop_refusal(error).safe())?;
            Some((anchor, started + OBSERVATION_TTL))
        } else {
            None
        };
        let anchor = reference.as_ref().map(|reference| &reference.anchor);
        #[cfg(feature = "realtime")]
        let anchor = anchor.or_else(|| live_anchor.as_ref().map(|(anchor, _)| anchor));
        let mut settlement = Settlement {
            operation: operation.clone(),
            dispatched: Arc::new(AtomicBool::new(false)),
            settled: false,
            #[cfg(feature = "realtime")]
            live: self.live.as_ref().map(|live| live.control.clone()),
        };
        let dispatched = settlement.dispatched.clone();
        #[cfg(feature = "realtime")]
        let stamp = self.live.as_ref().map(|live| live.control.stamp);
        let access_guard = if let ComputerTask::Accessibility(access) = &self.task {
            let guard = access.guard(
                #[cfg(feature = "realtime")]
                stamp,
            );
            guard(pin).map_err(|error| error.safe())?;
            Some(guard)
        } else {
            None
        };
        let permit = || {
            let authorized = authorized.clone();
            let pins = pins.clone();
            let access_guard = access_guard.clone();
            let view = view.clone();
            let reference = reference.clone();
            #[cfg(feature = "realtime")]
            let live = self.live.clone();
            #[cfg(feature = "realtime")]
            let expires = live_anchor.as_ref().map(|(_, expires)| *expires);
            let dispatched = dispatched.clone();
            InputPermit::new(move |send| {
                authorized()?;
                let pin = &pins[0];
                if let Some(guard) = &access_guard {
                    guard(pin)?;
                }
                if reference
                    .as_ref()
                    .is_some_and(|reference| !reference.current(pin))
                {
                    return Err(EnvironmentError::Stale);
                }
                let dispatch = || {
                    effect
                        .as_mut()
                        .expect("owned computer mutation permit")
                        .try_commit(|| {
                            let sent = send()?;
                            if sent {
                                dispatched.store(true, Ordering::Release);
                            }
                            Ok(sent)
                        })
                };
                #[cfg(feature = "realtime")]
                if let Some(live) = &live {
                    if expires.is_some_and(|expires| expires <= Instant::now()) {
                        return Err(EnvironmentError::Stale);
                    }
                    return view.commit_computer(&pins, || {
                        live.control.commit(action, live.live_anchor, dispatch)
                    });
                }
                view.commit_computer(&pins, dispatch)
            })
        };
        let result = match self.task {
            ComputerTask::Accessibility(access) => {
                let max_bytes = access.max_result;
                let mutation = access.action().is_computer_mutation();
                let public_observation = access.observation.clone();
                let projection = anchor
                    .zip(public_observation.as_deref())
                    .map(|(anchor, public)| (anchor.id.as_str(), public));
                let request = access
                    .wire(anchor, coordinate_space)
                    .map_err(|error| error.safe())?;
                let readback = request.arguments()["readback"].as_bool() == Some(true);
                let (mut content, failure) = if mutation {
                    settlement.finish_accessibility(
                        execution
                            .mutate_accessibility(request, &operation, permit(), cancel)
                            .await,
                    )?
                } else {
                    let reply = execution
                        .read_accessibility(request, cancel)
                        .await
                        .map_err(|error| error.safe())?;
                    (reply, None)
                };
                if !mutation {
                    authorized().map_err(|error| error.safe())?;
                } else if content
                    .get("observation")
                    .is_some_and(|part| !part.is_null())
                    && !(readback
                        && authorized().is_ok()
                        && pins[1..].iter().any(|inspect| {
                            inspect.route.action == super::Action::ComputerA11YInspect
                                && view
                                    .commit_computer(std::slice::from_ref(inspect), || Ok(()))
                                    .is_ok()
                        }))
                {
                    // Readback is a subsequent observation. Revocation withholds it without
                    // changing the original mutation's terminal result.
                    content["observation"] = Value::Null;
                }
                let disclosure = (|| {
                    if crate::json_size::compact_bytes(&content, max_bytes).is_none() {
                        return Err(EnvironmentError::Limit.safe());
                    }
                    self.scope
                        .1
                        .project(
                            &mut content,
                            pin,
                            projection,
                            #[cfg(feature = "realtime")]
                            stamp,
                        )
                        .map_err(|error| error.safe())?;
                    if crate::json_size::compact_bytes(&content, max_bytes).is_none() {
                        return Err(EnvironmentError::Limit.safe());
                    }
                    Ok(vec![Content::Structured {
                        role: "computer".into(),
                        value: content,
                    }])
                })();
                return if mutation {
                    // Result projection must not overwrite known native terminal evidence.
                    Ok(match failure {
                        Some(error) => ToolResult::Partial(error, disclosure.unwrap_or_default()),
                        None => ToolResult::Succeeded(disclosure),
                    })
                } else {
                    disclosure.map(|content| ToolResult::Succeeded(Ok(content)))
                };
            }
            ComputerTask::Describe => {
                let description = execution
                    .describe_computer(cancel)
                    .await
                    .map_err(|error| error.safe())?;
                authorized().map_err(|error| error.safe())?;
                let mut description = json!(description);
                description["alias"] = json!(alias);
                description["coordinate_space"] = json!(coordinate_space);
                description
            }
            ComputerTask::Observe { target, dimension } => {
                let started = Instant::now();
                let observed = execution
                    .observe_computer(target.as_deref(), dimension, cancel)
                    .await
                    .map_err(|error| error.safe())?;
                authorized().map_err(|error| error.safe())?;
                if observed.anchor.image_size != observed.image.size
                    || observed.anchor.id.is_empty()
                    || observed.anchor.target_id.is_empty()
                    || target
                        .as_ref()
                        .is_some_and(|target| *target != observed.anchor.target_id)
                    || started + OBSERVATION_TTL <= Instant::now()
                {
                    return Err(EnvironmentError::Io.safe());
                }
                check_image(&observed.image, dimension)?;
                let reference = self.scope.remember(
                    pin,
                    observed.anchor,
                    coordinate_space,
                    started,
                    #[cfg(feature = "realtime")]
                    self.live.as_ref().map(|live| live.control.stamp),
                );
                return Ok(ToolResult::Succeeded(Ok(image_content(
                    observed.image,
                    json!({
                        "alias":alias,"target_id":reference.anchor.target_id,"observation_id":reference.id,
                        "coordinate_space":coordinate_space,
                    }),
                ))));
            }
            ComputerTask::Zoom { region, dimension } => {
                let anchor = anchor.ok_or_else(|| EnvironmentError::Stale.safe())?;
                let reference_id = reference
                    .as_ref()
                    .map_or("live", |reference| reference.id.as_str());
                let region_pixels = coordinate_space
                    .region(region, anchor.image_size)
                    .map_err(|_| bad("region"))?;
                let image = execution
                    .zoom_computer(anchor, region_pixels, dimension, cancel)
                    .await
                    .map_err(|error| error.safe())?;
                authorized().map_err(|error| error.safe())?;
                check_image(&image, dimension)?;
                return Ok(ToolResult::Succeeded(Ok(image_content(
                    image,
                    json!({
                        "alias":alias,"target_id":anchor.target_id,"source_observation_id":reference_id,
                        "coordinate_space":coordinate_space,"region":region,"source_size":anchor.image_size,
                    }),
                ))));
            }
            ComputerTask::Input(input) => {
                let input = if let Some(anchor) = anchor {
                    input
                        .into_pixels(coordinate_space, anchor.image_size)
                        .map_err(|_| bad("point/start/end"))?
                } else {
                    input
                };
                let result = execution
                    .input_computer(anchor, &input, &operation, permit(), cancel)
                    .await;
                settlement.finish(&result)?
            }
            ComputerTask::ReadClipboard(limit) => {
                let read = execution
                    .read_computer_clipboard(limit, cancel)
                    .await
                    .map_err(|error| error.safe())?;
                authorized().map_err(|error| error.safe())?;
                if let super::desktop::ClipboardRead::Text { text } = &read
                    && text.len() > limit
                {
                    return Err(EnvironmentError::Io.safe());
                }
                json!(read)
            }
            ComputerTask::WriteClipboard(text) => {
                let result = execution
                    .write_computer_clipboard(&text, &operation, permit(), cancel)
                    .await;
                settlement.finish(&result)?
            }
        };
        Ok(ToolResult::Succeeded(Ok(vec![Content::Structured {
            role: "computer".into(),
            value: result,
        }])))
    }
}

#[cfg(feature = "realtime")]
fn desktop_refusal(error: crate::realtime::DesktopError) -> EnvironmentError {
    match error {
        crate::realtime::DesktopError::Denied => EnvironmentError::Denied,
        crate::realtime::DesktopError::Unsupported => EnvironmentError::Unsupported,
        _ => EnvironmentError::Stale,
    }
}

struct Settlement {
    operation: OperationId,
    dispatched: Arc<AtomicBool>,
    settled: bool,
    #[cfg(feature = "realtime")]
    live: Option<crate::realtime::desktop::ControlScope>,
}

impl Settlement {
    fn finish_accessibility(
        &mut self,
        result: Result<super::AccessibilityMutationResult>,
    ) -> std::result::Result<(Value, Option<SafeFailure>), SafeFailure> {
        use super::desktop::ComputerEffect;
        use owlagent_core::TerminalEffectOutcome;

        let sent = self.dispatched.load(Ordering::Acquire);
        let exact = result
            .as_ref()
            .is_ok_and(|reply| sent && reply.receipt.operation_id == self.operation);
        let (effect, output) = match result {
            Ok(reply)
                if sent
                    && reply.receipt.operation_id == self.operation
                    && reply.dispatch_complete
                    && !matches!(
                        reply.effect,
                        ComputerEffect::Partial | ComputerEffect::Unknown
                    ) =>
            {
                let outcome = reply.receipt.outcome;
                let effect = EffectDisposition::Terminal { outcome };
                let output = if outcome == TerminalEffectOutcome::Succeeded
                    && reply.effect == ComputerEffect::Executed
                {
                    Ok((reply.content, None))
                } else {
                    let mut error = EnvironmentError::EffectFailed.safe();
                    error.effect = Some(effect);
                    Ok((reply.content, Some(error)))
                };
                (effect, output)
            }
            Ok(_) if sent => (
                EffectDisposition::UnknownEffect,
                Err(EnvironmentError::UnknownEffect.safe()),
            ),
            Ok(_) => (
                EffectDisposition::NotDispatched,
                Err(EnvironmentError::Io.safe()),
            ),
            Err(error) => {
                let error = error.safe();
                (
                    error.effect.unwrap_or(EffectDisposition::UnknownEffect),
                    Err(error),
                )
            }
        };
        #[cfg(feature = "realtime")]
        self.publish(effect, None);
        #[cfg(not(feature = "realtime"))]
        let _ = effect;
        self.settled = true;
        output.map_err(|error| self.input_failure(exact, error))
    }

    fn finish(
        &mut self,
        result: &Result<ComputerActionResult>,
    ) -> std::result::Result<Value, SafeFailure> {
        let sent = self.dispatched.load(Ordering::Acquire);
        let receipt = result
            .as_ref()
            .ok()
            .filter(|result| sent && result.receipt.operation_id == self.operation);
        let unknown = EffectDisposition::UnknownEffect;
        let not_dispatched = EffectDisposition::NotDispatched;
        let (effect, failure) = if let Some(result) = receipt {
            if result.input_uncertain() {
                (unknown, Some(EnvironmentError::UnknownEffect.safe()))
            } else if result.succeeded() {
                (
                    EffectDisposition::Terminal {
                        outcome: result.receipt.outcome,
                    },
                    None,
                )
            } else {
                let mut failure = EnvironmentError::EffectFailed.safe();
                let effect = EffectDisposition::Terminal {
                    outcome: result.receipt.outcome,
                };
                failure.effect = Some(effect);
                (effect, Some(failure))
            }
        } else if let Err(error) = result {
            // The provider can authenticate a native pre-dispatch rejection even after
            // the request itself reached its transport. Do not turn that into an effect.
            let failure = error.safe();
            (failure.effect.unwrap_or(unknown), Some(failure))
        } else if sent {
            (unknown, Some(EnvironmentError::UnknownEffect.safe()))
        } else {
            (not_dispatched, Some(EnvironmentError::Io.safe()))
        };
        #[cfg(feature = "realtime")]
        self.publish(effect, receipt.cloned());
        #[cfg(not(feature = "realtime"))]
        let _ = effect;
        self.settled = true;
        failure.map_or_else(
            || Ok(json!(receipt.expect("successful input receipt"))),
            |error| Err(self.input_failure(receipt.is_some(), error)),
        )
    }

    fn input_failure(&self, exact: bool, error: SafeFailure) -> SafeFailure {
        #[cfg(feature = "realtime")]
        if exact && self.live.is_some() && error.effect == Some(EffectDisposition::UnknownEffect) {
            return super::input_frozen_failure();
        }
        #[cfg(not(feature = "realtime"))]
        let _ = (self, exact);
        error
    }

    #[cfg(feature = "realtime")]
    fn publish(&self, effect: EffectDisposition, result: Option<ComputerActionResult>) {
        if let Some(live) = &self.live {
            live.report(
                crate::realtime::InputSettlement {
                    operation_id: self.operation.clone(),
                    effect,
                    result,
                },
                effect == EffectDisposition::UnknownEffect,
            );
        }
    }
}

impl Drop for Settlement {
    fn drop(&mut self) {
        #[cfg(feature = "realtime")]
        if !self.settled && self.dispatched.load(Ordering::Acquire) {
            self.publish(EffectDisposition::UnknownEffect, None);
        }
    }
}

fn check_image(image: &ComputerImage, dimension: u16) -> std::result::Result<(), SafeFailure> {
    if image.jpeg.is_empty()
        || image.jpeg.len() > MAX_IMAGE_BYTES
        || image
            .size
            .iter()
            .any(|size| !(1..=u32::from(dimension)).contains(size))
        || super::desktop::jpeg_size(&image.jpeg) != Some(image.size)
    {
        return Err(EnvironmentError::Io.safe());
    }
    Ok(())
}

fn image_content(image: ComputerImage, mut geometry: Value) -> Vec<Content> {
    geometry["screenshot"] = json!(Uuid::new_v4().to_string());
    geometry["width"] = json!(image.size[0]);
    geometry["height"] = json!(image.size[1]);
    vec![
        Content::Structured {
            role: "computer".into(),
            value: geometry,
        },
        Content::Image {
            media_type: "image/jpeg".into(),
            source: MediaSource::Bytes(BytesValue::Inline(image.jpeg)),
            detail: None,
        },
    ]
}

pub(super) fn decode(
    action: Action,
    raw: &Value,
) -> std::result::Result<DecodedComputer, SafeFailure> {
    let (_, schema) = contract(action);
    let mut effective = raw.as_object().cloned().ok_or_else(|| bad("arguments"))?;
    let properties = schema["properties"]
        .as_object()
        .expect("computer properties");
    if effective.keys().any(|key| !properties.contains_key(key)) {
        return Err(bad("unexpected field"));
    }
    if effective.get("alias").is_some_and(Value::is_null) {
        effective.remove("alias");
    }
    for (field, property) in properties {
        if let Some(default) = property.get("default") {
            effective
                .entry(field.clone())
                .or_insert_with(|| default.clone());
        }
    }
    let get = |field: &str| effective.get(field).cloned().unwrap_or(Value::Null);
    let alias = optional_string(&effective, "alias")?;
    let reference = optional_string(&effective, "observation_id")?;
    if properties.contains_key("observation_id") && reference.is_none() {
        return Err(bad("observation_id"));
    }
    let dimension = || number(&get("max_dimension"), "max_dimension", 256_u16, 2048);
    let text = |empty: bool| {
        let field = get("text");
        field
            .as_str()
            .filter(|text| {
                (empty || !text.is_empty())
                    && text.len() <= MAX_TEXT_BYTES
                    && (!empty || !text.contains('\0'))
            })
            .map(str::to_owned)
            .ok_or_else(|| bad("text"))
    };
    let button = || field(&get("button"), "button");
    let point = |name: &'static str| strict_coordinates(&get(name), name, &["x", "y"]);
    let task = match action {
        Action::ComputerDescribe => ComputerTask::Describe,
        Action::ComputerObserve => ComputerTask::Observe {
            target: optional_string(&effective, "target_id")?,
            dimension: dimension()?,
        },
        Action::ComputerZoom => ComputerTask::Zoom {
            region: strict_coordinates(
                &get("region"),
                "region",
                &["left", "top", "right", "bottom"],
            )?,
            dimension: dimension()?,
        },
        Action::ComputerClick => ComputerTask::Input(ComputerInput::Click {
            point: point("point")?,
            button: button()?,
            count: number(&get("count"), "count", 1_u8, 2)?,
        }),
        Action::ComputerMove => ComputerTask::Input(ComputerInput::Move {
            point: point("point")?,
        }),
        Action::ComputerDrag => ComputerTask::Input(ComputerInput::Drag {
            start: strict_coordinates(&get("start"), "start", &["x", "y"])?,
            end: strict_coordinates(&get("end"), "end", &["x", "y"])?,
            button: button()?,
            duration_ms: number(&get("duration_ms"), "duration_ms", 100_u16, 3000)?,
        }),
        Action::ComputerScroll => {
            let unit: ScrollUnit = field(&get("unit"), "unit")?;
            ComputerTask::Input(ComputerInput::Scroll {
                point: point("point")?,
                delta_x: number(&get("delta_x"), "delta_x", -unit.limit(), unit.limit())?,
                delta_y: number(&get("delta_y"), "delta_y", -unit.limit(), unit.limit())?,
                unit,
            })
        }
        Action::ComputerTypeText => {
            ComputerTask::Input(ComputerInput::TypeText { text: text(false)? })
        }
        Action::ComputerPressKeys => {
            let keys: Vec<String> = field(&get("keys"), "keys")?;
            if !(1..=8).contains(&keys.len())
                || keys.iter().any(|key| !KEYS.contains(&key.as_str()))
            {
                return Err(bad("keys"));
            }
            ComputerTask::Input(ComputerInput::PressKeys { keys })
        }
        Action::ComputerReadClipboard => {
            ComputerTask::ReadClipboard(number(&get("max_bytes"), "max_bytes", 1, MAX_TEXT_BYTES)?)
        }
        Action::ComputerWriteClipboard => ComputerTask::WriteClipboard(text(true)?),
        _ => unreachable!("registered computer action"),
    };
    Ok(DecodedComputer {
        alias,
        reference,
        task,
        effective: Value::Object(effective),
    })
}

fn optional_string(
    args: &Map<String, Value>,
    name: &str,
) -> std::result::Result<Option<String>, SafeFailure> {
    args.get(name)
        .map(|value| {
            value
                .as_str()
                .filter(|value| !value.is_empty() && value.len() <= 256)
                .map(str::to_owned)
                .ok_or_else(|| bad(name))
        })
        .transpose()
}

fn field<T: DeserializeOwned>(value: &Value, name: &str) -> std::result::Result<T, SafeFailure> {
    T::deserialize(value).map_err(|_| bad(name))
}

fn number<T: DeserializeOwned + PartialOrd + Copy>(
    value: &Value,
    name: &str,
    min: T,
    max: T,
) -> std::result::Result<T, SafeFailure> {
    let v = field(value, name)?;
    if v < min || v > max {
        return Err(bad(name));
    }
    Ok(v)
}

fn strict_coordinates<T: DeserializeOwned>(
    value: &Value,
    outer: &str,
    axes: &[&str],
) -> std::result::Result<T, SafeFailure> {
    let values = value.as_object().ok_or_else(|| bad(outer))?;
    if values.keys().any(|key| !axes.contains(&key.as_str())) {
        return Err(bad(outer));
    }
    for axis in axes {
        if values
            .get(*axis)
            .and_then(Value::as_u64)
            .is_none_or(|v| u32::try_from(v).is_err())
        {
            return Err(bad(&format!("{outer}.{axis}")));
        }
    }
    field(value, outer)
}

fn bad(field: &str) -> SafeFailure {
    crate::failure(
        ErrorKind::InputOrBinding,
        "computer_arguments_invalid",
        &format!("Invalid Computer argument: {field}."),
    )
}

fn register(action: Action, coordinates: CoordinateSpace) -> Tool<()> {
    let (description, schema) = contract(action);
    let mut declaration = ToolDeclaration::new(action.name(), schema);
    declaration.source = ToolSource::Named("computer".into());
    declaration.description = Some(description.into());
    declaration.version = "1".into();
    declaration.retry_limit = 0;
    declaration.max_result_bytes = MAX_IMAGE_BYTES * 2;
    #[cfg(feature = "codeact")]
    {
        declaration.codeact = crate::capability::codeact::CodeActToolPolicy::Inline;
    }
    crate::tools::Tool::<()>::adapted(
        declaration,
        crate::tools::adapter::Transport::Environment {
            action,
            shell_review: None,
            coordinates: Some(coordinates),
        },
    )
}

fn contract(action: Action) -> (&'static str, Value) {
    const POINT: &str = "A point in the observation's coordinate_space. Pixels are zero-based within the image; normalized_1000 uses 0..=1000 on each axis.";
    let coordinate = json!({"type":"integer","minimum":0,"maximum":u32::MAX});
    let point = object(
        json!({"x":coordinate,"y":coordinate}),
        &["x", "y"],
        Some(POINT),
    );
    let region = object(
        json!({"left":coordinate,"top":coordinate,"right":coordinate,"bottom":coordinate}),
        &["left", "top", "right", "bottom"],
        Some("A nonempty, half-open box in the source observation's coordinate_space."),
    );
    let mount_alias = json!({"type":["string","null"],"minLength":1,"maxLength":256});
    let target_id = json!({"type":"string","minLength":1,"maxLength":256});
    let observation = json!({"type":"string","minLength":1,"maxLength":256,"description":"Opaque reference returned by observe; Live Control can also use live."});
    let long_edge =
        json!({"type":"integer","minimum":256,"maximum":2048,"default":DEFAULT_DIMENSION});
    let button = json!({"type":"string","enum":["left","right","middle"],"default":"left"});
    let delta = json!({"type":"integer","minimum":-10000,"maximum":10000,"default":0});
    let text = json!({"type":"string","maxLength":MAX_TEXT_BYTES,"description":"Up to 16,384 UTF-8 bytes."});
    let (description, properties, required): (_, _, &[&str]) = match action {
        Action::ComputerDescribe => (
            "Describe displays, readiness and supported scroll units on one mount.",
            json!({"alias":mount_alias}),
            &[],
        ),
        Action::ComputerObserve => (
            "Capture one bounded desktop screenshot and create a Run-local reference for its coordinates.",
            json!({"alias":mount_alias,"target_id":target_id,"max_dimension":long_edge}),
            &[],
        ),
        Action::ComputerZoom => (
            "Inspect a crop of the original observation. The crop does not create or refresh a pointer reference.",
            json!({"observation_id":observation,"region":region,"max_dimension":long_edge}),
            &["observation_id", "region"],
        ),
        Action::ComputerClick => (
            "Click one point on the observed desktop.",
            json!({"observation_id":observation,"point":point,"button":button,"count":{"type":"integer","minimum":1,"maximum":2,"default":1}}),
            &["observation_id", "point"],
        ),
        Action::ComputerMove => (
            "Move the pointer to one point on the observed desktop.",
            json!({"observation_id":observation,"point":point}),
            &["observation_id", "point"],
        ),
        Action::ComputerDrag => (
            "Drag between two points on the observed desktop.",
            json!({"observation_id":observation,"start":point,"end":point,"button":button,"duration_ms":{"type":"integer","minimum":100,"maximum":3000,"default":500}}),
            &["observation_id", "start", "end"],
        ),
        Action::ComputerScroll => (
            "Scroll at a point; positive deltas go right and down. Each axis is limited to ±10,000 pixels or ±100 steps.",
            json!({"observation_id":observation,"point":point,"delta_x":delta,"delta_y":delta,"unit":{"type":"string","enum":["pixels","steps"],"default":"pixels"}}),
            &["observation_id", "point"],
        ),
        Action::ComputerTypeText => (
            "Type 1 to 16,384 UTF-8 bytes into the selected desktop's current focus.",
            json!({"alias":mount_alias,"text":{"type":"string","minLength":1,"maxLength":MAX_TEXT_BYTES}}),
            &["text"],
        ),
        Action::ComputerPressKeys => (
            "Press and release one chord of canonical lowercase physical keys on the selected mount.",
            json!({"alias":mount_alias,"keys":{"type":"array","minItems":1,"maxItems":8,"items":{"type":"string","enum":KEYS}}}),
            &["keys"],
        ),
        Action::ComputerReadClipboard => (
            "Read clipboard text without truncation; report if the clipboard is empty or not text.",
            json!({"alias":mount_alias,"max_bytes":{"type":"integer","minimum":1,"maximum":MAX_TEXT_BYTES,"default":MAX_TEXT_BYTES}}),
            &[],
        ),
        Action::ComputerWriteClipboard => (
            "Replace clipboard text without pasting. Empty strings are allowed; NUL is not.",
            json!({"alias":mount_alias,"text":text}),
            &["text"],
        ),
        _ => unreachable!("registered computer action"),
    };
    (description, object(properties, required, Some(description)))
}

fn object(properties: Value, required: &[&str], description: Option<&str>) -> Value {
    let mut schema = json!({"type":"object","required":required,"additionalProperties":false});
    schema["properties"] = properties;
    if let Some(description) = description {
        schema["description"] = json!(description);
    }
    schema
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_arguments_share_defaults_and_reject_unrecognized_fields() {
        let click = decode(
            Action::ComputerClick,
            &json!({"observation_id":"id","point":{"x":0,"y":1000}}),
        )
        .unwrap();
        assert_eq!(click.effective["button"], "left");
        assert_eq!(click.effective["count"], 1);
        assert!(
            decode(
                Action::ComputerClick,
                &json!({"observation_id":"id","alias":"other","point":{"x":0,"y":0}})
            )
            .is_err()
        );
        assert!(
            decode(
                Action::ComputerMove,
                &json!({"observation_id":"id","point":{"x":0,"y":0,"unit":"pixels"}})
            )
            .is_err()
        );
        let missing = decode(
            Action::ComputerMove,
            &json!({"observation_id":"id","point":{"x":0}}),
        )
        .err()
        .unwrap();
        assert!(missing.message.contains("point.y"));
        assert!(decode(Action::ComputerPressKeys, &json!({"keys":["Ctrl","a"]})).is_err());
        assert!(
            decode(
                Action::ComputerPressKeys,
                &json!({"keys":["control","page_up","f12","\\"]})
            )
            .is_ok()
        );
    }

    #[test]
    fn verified_pre_dispatch_refusal_remains_known_after_carrier_send() {
        let mut settlement = Settlement {
            operation: OperationId::new("original"),
            dispatched: Arc::new(AtomicBool::new(true)),
            settled: false,
            #[cfg(feature = "realtime")]
            live: None,
        };
        let error = settlement
            .finish(&Err(EnvironmentError::Stale))
            .unwrap_err();
        assert_eq!(error.effect, Some(EffectDisposition::NotDispatched));
        let error = settlement
            .finish(&Err(EnvironmentError::UnknownEffect))
            .unwrap_err();
        assert_eq!(error.effect, Some(EffectDisposition::UnknownEffect));
    }

    #[test]
    fn text_and_scroll_use_byte_and_unit_limits() {
        for (count, ok) in [(8192, true), (8193, false)] {
            let text = "é".repeat(count);
            assert_eq!(
                decode(Action::ComputerTypeText, &json!({"text":text})).is_ok(),
                ok
            );
            assert_eq!(
                decode(Action::ComputerWriteClipboard, &json!({"text":text})).is_ok(),
                ok
            );
        }
        assert!(decode(Action::ComputerWriteClipboard, &json!({"text":""})).is_ok());
        assert!(decode(Action::ComputerWriteClipboard, &json!({"text":"a\0b"})).is_err());
        assert!(
            decode(
                Action::ComputerScroll,
                &json!({"observation_id":"id","point":{"x":0,"y":0},"delta_x":101,"unit":"steps"})
            )
            .is_err()
        );
        assert!(
            decode(
                Action::ComputerScroll,
                &json!({"observation_id":"id","point":{"x":0,"y":0},"delta_x":-10000})
            )
            .is_ok()
        );
    }
}
