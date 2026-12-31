//! Bounded live history; no sample or connection starts the local runtime.
use super::{
    ApiResult, Code, Duration, Json, Mutex, Router, Shared, State, Value, fail, get, json,
};
use axum::extract::Path;
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    num::NonZeroU64,
};
use tokio::time::{Instant, sleep_until};

const TARGETS: usize = 64;
const WINDOW: usize = 60;
const SAMPLE_BYTES: usize = 2048;

#[derive(Default)]
pub(super) struct Monitor(Mutex<BTreeMap<String, History>>);

#[derive(Default)]
struct History {
    generation: Option<NonZeroU64>,
    online: bool,
    slots: VecDeque<Sample>,
}

#[derive(Serialize)]
struct Sample {
    minute: i64,
    gap: bool,
    generation: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    report: Option<Box<serde_json::value::RawValue>>,
}

impl History {
    fn prune(&mut self, minute: i64) {
        self.slots
            .retain(|sample| minute.saturating_sub(sample.minute) < 60);
    }

    fn observe(&mut self, minute: i64, generation: Option<NonZeroU64>, report: Option<Value>) {
        self.prune(minute);
        let gap = self.generation.is_some() && generation != self.generation
            || self
                .slots
                .back()
                .is_some_and(|last| last.minute < minute - 1);
        if generation.is_some() {
            self.generation = generation;
        }
        self.online = generation.is_some();
        let report = report
            .filter(|report| report["sample"].is_object())
            .and_then(|value| serde_json::value::to_raw_value(&value["sample"]).ok())
            .filter(|sample| sample.get().len() <= SAMPLE_BYTES);
        let previous = self
            .slots
            .back_mut()
            .filter(|sample| sample.minute == minute);
        if let Some(previous) = previous {
            previous.gap |= gap;
            previous.generation = generation;
            previous.report = report;
        } else {
            if self.slots.len() == WINDOW {
                self.slots.pop_front();
            }
            self.slots.push_back(Sample {
                minute,
                gap,
                generation,
                report,
            });
        }
    }
}

pub(super) fn routes() -> Router<Shared> {
    Router::new()
        .route("/monitoring/environments", get(summary))
        .route("/monitoring/environments/{id}", get(history))
}

fn minute() -> i64 {
    time::OffsetDateTime::now_utc()
        .unix_timestamp()
        .div_euclid(60)
}

async fn summary(State(app): State<Shared>) -> Json<Value> {
    let monitor = app.envd.monitor.0.lock().unwrap();
    Json(
        json!({"environments":monitor.iter().map(|(id, h)| json!({"id":id,"online":h.online,"generation":h.generation})).collect::<Vec<_>>() }),
    )
}

async fn history(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let mut monitor = app.envd.monitor.0.lock().unwrap();
    let history = monitor.get_mut(&id).ok_or_else(|| fail(Code::NOT_FOUND))?;
    history.prune(minute());
    Ok(Json(
        json!({"id":id,"online":history.online,"samples":history.slots}),
    ))
}

pub(crate) async fn drive(app: Shared) {
    let mut samples = FuturesUnordered::new();
    let mut in_flight = HashSet::new();
    let mut next_tick = Instant::now();
    loop {
        tokio::select! {
            biased;
            // These futures are owned here, so shutdown drops even stalled requests.
            () = app.stop.cancelled() => return,
            () = sleep_until(next_tick) => {
                let current = app.config.borrow();
                let root = &current.resolved.root;
                let interval = root.envd.as_ref().map_or_else(crate::config::monitor_interval,
                    |envd| envd.monitoring_interval_seconds);
                let cadence = Duration::from_secs(u64::from(interval));
                next_tick = (next_tick + cadence).max(Instant::now() + Duration::from_millis(1));
                let mut ids = root.devices.iter().filter(|(_, config)| !config.revoked()).collect::<Vec<_>>();
                ids.sort_unstable_by_key(|(id, _)| *id);
                ids.truncate(TARGETS - 1);
                app.envd.monitor.0.lock().unwrap().retain(|id, _| {
                    id == "envd" || ids.iter().any(|(target, _)| *target == id)
                });
                for (id, config) in std::iter::once(("envd", None))
                    .chain(ids.into_iter().map(|(id, config)| (id.as_str(), Some(config))))
                {
                    if in_flight.insert(id.to_owned()) {
                        samples.push(sample(&app, id.to_owned(), config.cloned()));
                    }
                }
            }
            Some((id, config, sample)) = samples.next(), if !samples.is_empty() => {
                in_flight.remove(&id);
                let current = app.config.borrow();
                if current.resolved.root.devices.get(&id) == config.as_ref() {
                    let (generation, report) = sample.unzip();
                    app.envd.monitor.0.lock().unwrap().entry(id).or_default()
                        .observe(minute(), generation, report);
                }
            }
        }
    }
}

async fn sample(
    app: &Shared,
    id: String,
    config: Option<super::DeviceConfig>,
) -> (
    String,
    Option<super::DeviceConfig>,
    Option<(NonZeroU64, Value)>,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let device = tokio::time::timeout_at(deadline, async {
        if let Some(config) = config.as_ref() {
            let (carrier, device) = app
                .envd
                .device_carrier(&app.credentials, &id, config)
                .await
                .ok()?;
            Some((Some(carrier), device))
        } else {
            let local = app.envd.local.lock().await;
            Some((None, local.as_ref()?.device.clone()))
        }
    })
    .await
    .ok()
    .flatten();
    let report = if let Some((carrier, device)) = device {
        if let Ok(Ok(report)) = tokio::time::timeout_at(deadline, device.metrics()).await {
            Some((device.identity().generation, report))
        } else {
            if let Some(carrier) = carrier {
                app.envd.evict_failed_http(&id, carrier);
            }
            None
        }
    } else {
        None
    };
    (id, config, report)
}

#[test]
fn minute_slots_bound_history_and_flag_generation_discontinuity() {
    let mut history = History::default();
    let generation = NonZeroU64::new(1);
    for minute in 0..100 {
        history.observe(minute, generation, None);
    }
    assert_eq!(history.slots.front().unwrap().minute, 40);
    assert_eq!(history.slots.len(), 60);
    history.observe(99, NonZeroU64::new(2), Some(json!({"sample":{"cpu":1}})));
    history.observe(99, NonZeroU64::new(2), None);
    assert!(history.slots.back().unwrap().gap);
    assert_eq!(history.slots.len(), 60);
}
