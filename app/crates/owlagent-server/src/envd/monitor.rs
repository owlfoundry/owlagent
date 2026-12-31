//! Bounded live history; no sample or connection starts the local runtime.
use super::{
    ApiResult, CancellationToken, Code, Duration, Json, Mutex, Router, Shared, State, Value, fail,
    get, json,
};
use axum::extract::Path;
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    future::Future,
    num::NonZeroU64,
};
use tokio::time::{Instant, sleep_until};

const TARGETS: usize = 64;
const CONCURRENCY: usize = 4;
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
    schedule(
        &app.stop,
        || {
            let current = app.config.borrow();
            let root = &current.resolved.root;
            let interval = root
                .envd
                .as_ref()
                .map_or_else(crate::config::monitor_interval, |envd| {
                    envd.monitoring_interval_seconds
                });
            let mut ids = root
                .devices
                .iter()
                .filter(|(_, config)| !config.revoked())
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids.truncate(TARGETS - 1);
            ids.insert(0, "envd".into());
            app.envd
                .monitor
                .0
                .lock()
                .unwrap()
                .retain(|id, _| ids.contains(id));
            (Duration::from_secs(u64::from(interval)), ids)
        },
        |id| sample(&app, id),
        |(id, (config, sample))| {
            let current = app.config.borrow();
            if current.resolved.root.devices.get(&id) == config.as_ref() {
                let (generation, report) = sample.unzip();
                app.envd
                    .monitor
                    .0
                    .lock()
                    .unwrap()
                    .entry(id)
                    .or_default()
                    .observe(minute(), generation, report);
            }
        },
    )
    .await;
}

async fn schedule<T, F: Future<Output = (String, T)>>(
    stop: &CancellationToken,
    mut targets: impl FnMut() -> (Duration, Vec<String>),
    sample: impl Fn(String) -> F,
    mut observe: impl FnMut((String, T)),
) {
    let mut samples = FuturesUnordered::<F>::new();
    let mut in_flight = HashSet::new();
    let mut active = HashSet::new();
    let mut queued = VecDeque::new();
    let mut next_tick = Instant::now();
    loop {
        tokio::select! {
            biased;
            // Dropping the scheduler drops queued work and every active probe together.
            () = stop.cancelled() => return,
            () = sleep_until(next_tick) => {
                let (cadence, ids) = targets();
                next_tick = (next_tick + cadence).max(Instant::now() + Duration::from_millis(1));
                active = ids.iter().cloned().collect();
                queued.retain(|id| active.contains(id));
                for id in ids {
                    if !in_flight.contains(&id) && !queued.contains(&id) {
                        queued.push_back(id);
                    }
                }
            }
            Some(outcome) = samples.next(), if !samples.is_empty() => {
                in_flight.remove(&outcome.0);
                if active.contains(&outcome.0) {
                    observe(outcome);
                }
            }
        }
        while samples.len() < CONCURRENCY
            && let Some(id) = queued.pop_front()
        {
            in_flight.insert(id.clone());
            samples.push(sample(id));
        }
    }
}

type Readout = (Option<super::DeviceConfig>, Option<(NonZeroU64, Value)>);

async fn sample(app: &Shared, id: String) -> (String, Readout) {
    let config = app.config.borrow().resolved.root.devices.get(&id).cloned();
    if id != "envd" && config.as_ref().is_none_or(super::DeviceConfig::revoked) {
        return (id, (config, None));
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let device = tokio::time::timeout_at(deadline, async {
        if let Some(config) = config.as_ref() {
            app.envd.device_access(app, &id, config).await.ok()
        } else {
            let local = app.envd.local.lock().await;
            Some(super::http_access::Access {
                device: local.as_ref()?.device.clone(),
                http: None,
            })
        }
    })
    .await
    .ok()
    .flatten();
    let report = if let Some(access) = device {
        if let Ok(Ok(report)) = tokio::time::timeout_at(deadline, access.device.metrics()).await {
            Some((access.device.identity().generation, report))
        } else {
            access.evict();
            None
        }
    } else {
        None
    };
    (id, (config, report))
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

#[tokio::test]
async fn scheduler_bounds_overlapping_samples_and_drops_them_on_stop() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::{
        sync::{Semaphore, mpsc},
        time::timeout,
    };

    let stop = CancellationToken::new();
    let (started, mut arrivals) = mpsc::unbounded_channel();
    let (tick, mut ticks) = mpsc::unbounded_channel();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let driver = tokio::spawn({
        let (stop, active, peak, release) =
            (stop.clone(), active.clone(), peak.clone(), release.clone());
        async move {
            schedule(
                &stop,
                || {
                    tick.send(()).unwrap();
                    (
                        Duration::from_millis(10),
                        (0..7).map(|id| id.to_string()).collect(),
                    )
                },
                |id| async {
                    struct Count<'a>(&'a AtomicUsize);
                    impl Drop for Count<'_> {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                    let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                    let _count = Count(&active);
                    peak.fetch_max(count, Ordering::SeqCst);
                    started.send(id.clone()).unwrap();
                    release.acquire().await.unwrap().forget();
                    (id, ())
                },
                |_| {},
            )
            .await;
        }
    });

    timeout(Duration::from_secs(1), async {
        let mut unique = HashSet::new();
        for _ in 0..4 {
            assert!(unique.insert(arrivals.recv().await.unwrap()));
        }
        ticks.recv().await.unwrap();
        ticks.recv().await.unwrap();
        assert!(arrivals.try_recv().is_err());
        release.add_permits(1);
        assert!(unique.insert(arrivals.recv().await.unwrap()));
        stop.cancel();
        driver.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(peak.load(Ordering::SeqCst), 4);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert!(arrivals.try_recv().is_err());
}

#[tokio::test]
async fn late_probe_cannot_reinsert_an_evicted_target() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::sync::{Notify, mpsc};

    let stop = CancellationToken::new();
    let changed = Arc::new(AtomicBool::new(false));
    let history = Arc::new(Mutex::new(HashSet::new()));
    let release = Arc::new(Notify::new());
    let (events, mut seen) = mpsc::unbounded_channel();
    let driver = tokio::spawn({
        let (stop, changed, history, release) = (
            stop.clone(),
            changed.clone(),
            history.clone(),
            release.clone(),
        );
        async move {
            schedule(
                &stop,
                || {
                    let shifted = usize::from(changed.load(Ordering::SeqCst));
                    let ids: Vec<String> = std::iter::once("envd".into())
                        .chain((1 - shifted..TARGETS - shifted).map(|n| format!("device_{n:02}")))
                        .collect();
                    history.lock().unwrap().retain(|id| ids.contains(id));
                    (Duration::from_millis(5), ids)
                },
                |id| async {
                    if id == "device_63" {
                        events.send("old-started").unwrap();
                        release.notified().await;
                        events.send("old-completed").unwrap();
                    }
                    (id, ())
                },
                |(id, ())| {
                    if id == "device_00" {
                        events.send("new-observed").unwrap();
                    }
                    let mut history = history.lock().unwrap();
                    history.insert(id);
                    assert!(history.len() <= TARGETS);
                },
            )
            .await;
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(seen.recv().await, Some("old-started"));
        changed.store(true, Ordering::SeqCst);
        while seen.recv().await != Some("new-observed") {}
        release.notify_one();
        while seen.recv().await != Some("old-completed") {}
        while seen.recv().await != Some("new-observed") {}
        assert!(!history.lock().unwrap().contains("device_63"));
    })
    .await
    .unwrap();
    stop.cancel();
    driver.await.unwrap();
}
