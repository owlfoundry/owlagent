//! Bounded live history; no sample or connection starts the local runtime.
use super::{
    ApiResult, Code, Duration, Json, Mutex, Result, Router, Shared, State, Value, fail, get, json,
};
use axum::extract::Path;
use futures_util::{StreamExt, stream};
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroU64,
};
use tokio::time::{sleep, timeout};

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
    loop {
        let config = app.config.borrow().resolved.clone();
        let interval = config
            .root
            .envd
            .as_ref()
            .map_or_else(crate::config::monitor_interval, |envd| {
                envd.monitoring_interval_seconds
            });
        sample(&app, &config.root).await;
        tokio::select! {
            () = app.stop.cancelled() => return,
            () = sleep(Duration::from_secs(u64::from(interval))) => (),
        }
    }
}

async fn sample(app: &Shared, root: &crate::config::RootConfig) {
    let mut ids = root
        .devices
        .iter()
        .filter(|(_, config)| !config.revoked())
        .collect::<Vec<_>>();
    ids.sort_unstable_by_key(|(id, _)| *id);
    ids.truncate(TARGETS - 1);
    let local = app
        .envd
        .local
        .lock()
        .await
        .as_ref()
        .map(|l| l.device.clone());
    let requests = ids
        .iter()
        .map(|(id, cfg)| ((*id).clone(), (*cfg).clone()))
        .collect::<Vec<_>>();
    let rows = stream::iter(requests.into_iter().map(|(id, config)| async move {
        let result = timeout(Duration::from_secs(5), async {
            let device = app.envd.device(&app.credentials, &id, &config).await.ok()?;
            let report = device.metrics().await.ok();
            Some((device.identity().generation, report))
        })
        .await
        .ok()
        .flatten();
        (id, result)
    }))
    .buffer_unordered(4)
    .collect::<Vec<_>>();
    let local_sample = async {
        let device = local?;
        let report = timeout(Duration::from_secs(5), device.metrics())
            .await
            .ok()
            .and_then(Result::ok);
        Some((device.identity().generation, report))
    };
    // At most four remote requests run in a pass; local waits for those to finish.
    let rows = rows.await;
    let local = local_sample.await;
    let captured = minute();
    let current = app.config.borrow();
    let mut cache = app.envd.monitor.0.lock().unwrap();
    cache.retain(|id, _| {
        id == "envd"
            || ids.iter().any(|(candidate, cfg)| {
                *candidate == id && current.resolved.root.devices.get(id) == Some(*cfg)
            })
    });
    let mut observe = |id: &str, row: Option<(NonZeroU64, Option<Value>)>| {
        let (generation, report) = row.map_or((None, None), |(generation, report)| {
            (Some(generation), report)
        });
        cache
            .entry(id.into())
            .or_default()
            .observe(captured, generation, report);
    };
    observe("envd", local);
    for (id, report) in rows {
        if current.resolved.root.devices.get(&id) == root.devices.get(&id) {
            observe(&id, report);
        }
    }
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
