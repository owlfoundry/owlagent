//! Release-only open-loop load through the real daemon, authenticated HTTP and WebSocket.
use super::*;
use owlagent::model::PartDelta;
use rusqlite::{Connection, params};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Mutex,
        atomic::{AtomicU32, Ordering},
    },
};
use tokio::{task::JoinSet, time::Instant};

const ROOTS: usize = 5_000;
const TURNS: usize = 1_000;
const SECONDS: usize = 8;
const PAGE_COUNT: usize = 100;
const HISTORY: &str = "load_history";
const SINGLE: &str = "load_single";
const DB: &str = "data/state.db";
const WAL: &str = "data/state.db-wal";

type Metrics = BTreeMap<&'static str, Vec<u64>>;
static SAMPLES: Mutex<Option<Metrics>> = Mutex::new(None);
static WRITER_SYNCHRONOUS: AtomicU32 = AtomicU32::new(0);

pub(crate) fn writer_mode(mode: u32) {
    WRITER_SYNCHRONOUS.store(mode, Ordering::Relaxed);
}

pub(crate) fn record(class: &'static str, value: u64) {
    if let Some(samples) = SAMPLES.lock().unwrap().as_mut() {
        samples.entry(class).or_default().push(value);
    }
}

pub(crate) fn measure(class: &'static str, elapsed: Duration) {
    record(class, u64::try_from(elapsed.as_micros()).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "fixed-rate, real transport and SQLite load; run in release mode"]
async fn open_loop_sqlite() {
    println!(
        "sqlite={} os={} arch={} tokio_workers=8",
        rusqlite::version(),
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    for (threads, period_ms) in [(50, 20), (80, 16)] {
        scenario(threads, period_ms).await;
    }
}

fn stream_script(thread: usize, count: usize) -> (Vec<Step>, Vec<StepBarrier>) {
    let mut waits = Vec::with_capacity(count);
    let mut steps = vec![Step::Emit(ProviderEvent::PartStart {
        id: 0,
        kind: PartKind::Text,
    })];
    for sequence in 0..count {
        let (barrier, wait) = StepBarrier::pair();
        waits.push(barrier);
        steps.push(Step::Pause(wait));
        steps.push(Step::Emit(ProviderEvent::PartDelta {
            id: 0,
            delta: PartDelta::Text(format!("load-{thread:03}-{sequence:04} ")),
        }));
    }
    steps.extend([
        Step::Emit(ProviderEvent::PartEnd { id: 0, value: None }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]);
    (steps, waits)
}

fn sealed_pages(
    thread: &str,
    run: &str,
    count: usize,
) -> Vec<Arc<owlagent::stream_protocol::display::SealedDisplayPage>> {
    use owlagent::stream_protocol::display::{
        DisplayFold, DisplayIdentity, FrameCorrelation, FramePosition,
    };
    let mut display = DisplayFold::new(DisplayIdentity {
        thread: owlagent::ThreadId::new(thread),
        run: owlagent::RunId::new(run),
        producer_incarnation: "load-fixture".into(),
        audience: "owner".into(),
        processor_version: "1".into(),
        retention_version: "1".into(),
    });
    for pos in 1..=(count * 64 + 2) {
        let event = if pos == 1 {
            json!({"type":"RUN_STARTED","threadId":thread,"runId":run,"protocolVersion":"1.0"})
        } else {
            json!({"type":"CUSTOM","name":"load.note","value":{"ordinal":pos,"text":"x".repeat(80),"run":run}})
        };
        display
            .apply(
                FramePosition::Durable(u64::try_from(pos).unwrap()),
                serde_json::from_value(event).unwrap(),
                &FrameCorrelation::default(),
            )
            .unwrap();
    }
    let pages = display.export_paged_snapshot().sealed_pages;
    assert_eq!(pages.len(), count);
    pages
}

fn seed(root: &Path) -> Vec<String> {
    let pages = sealed_pages(SINGLE, "load-single", PAGE_COUNT);
    let distributed = (1..=PAGE_COUNT)
        .map(|index| {
            let run = format!("load-turn-{:04}", index * (TURNS / PAGE_COUNT));
            sealed_pages(HISTORY, &run, 1).pop().unwrap()
        })
        .collect::<Vec<_>>();
    for page in pages.iter().chain(&distributed) {
        let path = root.join(format!(
            "data/cas/display_pages/{}.json",
            page.digest_sha256
        ));
        fs::write(path, serde_json::to_vec(page).unwrap()).unwrap();
    }
    let mut db = Connection::open(root.join(DB)).unwrap();
    db.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;")
        .unwrap();
    let tx = db.transaction().unwrap();
    let now = crate::now().unwrap();
    {
        let mut insert = tx.prepare("INSERT INTO threads(thread_id,lineage_id,kind,title,created_at,updated_at,activity_at,touched_at)
            VALUES(?1,?1,'root',?2,?3,?3,?3,?3)").unwrap();
        let mut config = tx.prepare("INSERT INTO thread_configs(thread_id,agent_id,environment_profile_id) VALUES(?,'default','default')").unwrap();
        for i in 0..ROOTS {
            let id = format!("load_root_{i:05}");
            insert
                .execute(params![id, format!("Root {i}"), now])
                .unwrap();
            config.execute([id]).unwrap();
        }
        for id in [HISTORY, SINGLE] {
            insert.execute(params![id, id, now]).unwrap();
            config.execute([id]).unwrap();
        }
    }
    {
        let mut run = tx.prepare("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,input_excerpt,started_at,ended_at)
            VALUES(?1,?2,'load-fixture',?3,'fixture','completed','Real display history',?4,?4)").unwrap();
        let mut head = tx.prepare("INSERT INTO display_runs(run_id,thread_id,run_ordinal,producer_incarnation,watermark,
            sealed_page_count,active_tail_json,continuation_json,updated_at) VALUES(?1,?2,?3,'load-fixture',?4,?5,'[]','null',?6)").unwrap();
        let mut reference = tx.prepare("INSERT INTO display_pages(run_id,page_index,first_ordinal,last_ordinal,digest_sha256)
            VALUES(?1,?2,?3,?4,?5)").unwrap();
        for ordinal in 1..=TURNS {
            let has_page = ordinal % (TURNS / PAGE_COUNT) == 0;
            let id = format!("load-turn-{ordinal:04}");
            run.execute(params![id, HISTORY, ordinal, now]).unwrap();
            let count = usize::from(has_page);
            head.execute(params![id, HISTORY, ordinal, count * 66, count, now])
                .unwrap();
            if has_page {
                let page = &distributed[ordinal / (TURNS / PAGE_COUNT) - 1];
                assert_eq!(page.page_index, 0);
                reference
                    .execute(params![
                        id,
                        0,
                        page.first_ordinal,
                        page.last_ordinal,
                        page.digest_sha256
                    ])
                    .unwrap();
            }
        }
        run.execute(params!["load-single", SINGLE, 1, now]).unwrap();
        head.execute(params![
            "load-single",
            SINGLE,
            1,
            PAGE_COUNT * 64 + 2,
            PAGE_COUNT,
            now
        ])
        .unwrap();
        for page in &pages {
            reference
                .execute(params![
                    "load-single",
                    page.page_index,
                    page.first_ordinal,
                    page.last_ordinal,
                    page.digest_sha256
                ])
                .unwrap();
        }
    }
    tx.commit().unwrap();
    distributed
        .into_iter()
        .map(|page| page.digest_sha256.clone())
        .collect()
}

fn approval_proposal() -> Vec<Step> {
    turn(
        PartKind::FunctionCall {
            name: "note_write".into(),
            provider_call_id: None,
        },
        PartValue::Arguments(json!({"key":"load","value":"test"}).to_string()),
        FinishReason::ToolRequest,
    )
}

struct ApprovalOffer {
    path: String,
    body: Value,
    class: &'static str,
    ws: Socket,
}

async fn prepare_approvals(server: &Server, root: &Path, count: usize) -> VecDeque<ApprovalOffer> {
    let mut offers = VecDeque::new();
    for index in 0..count {
        let thread = format!("load_root_{:05}", ROOTS - 1 - index);
        let path = format!("threads/{thread}/runs");
        let mut ws = server.focus(&thread).await;
        let native = index % 2 == 0;
        if !native {
            let config = data(server.get(&format!("threads/{thread}"))).await;
            data(
                server
                    .client
                    .patch(server.url(&format!("threads/{thread}/config")))
                    .bearer_auth(&server.file.api_key)
                    .json(&json!({
                        "expected_config_version":config["config_version"],"agent_id":"load-peer"
                    })),
            )
            .await;
        }
        let run = data(server.post(&path, &json!({"parts":["Prepare a tool approval"]}))).await;
        let (_, waiting) = segment(&mut ws, "waiting_approval").await;
        let run = run["run_id"].as_str().unwrap();
        if native {
            enlarge_checkpoint(root, &thread, run, if index % 10 == 0 { 10 } else { 30 });
        }
        offers.push_back(ApprovalOffer {
            path: format!("{path}/{run}/approvals"),
            body: json!({"expected_approval_revision":waiting["approval_revision"],
                "expected_cut_id":waiting["latest_cut_id"],"decision":"deny"}),
            class: if native {
                "native_approval_us"
            } else {
                "acp_live_approval_us"
            },
            ws,
        });
    }
    offers
}

fn enlarge_checkpoint(root: &Path, thread: &str, run: &str, mib: usize) {
    use crate::cas::{Cas, Kind};
    use owlagent::harness::checkpoint::CheckpointCandidate;
    let cas = Cas::new(&root.join("data"));
    let mut db = Connection::open(root.join(DB)).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let digest: String = db
        .query_row(
            "SELECT selected_checkpoint_digest FROM threads WHERE thread_id=?",
            [thread],
            |row| row.get(0),
        )
        .unwrap();
    let payload = cas.lease(Kind::Checkpoint, digest).unwrap().read().unwrap();
    // Expand one authored input inside a real SDK waiting cut; preserve all identity,
    // frontier, approval, composition and pin data from the live admission.
    let mut wire: Value = serde_json::from_slice(&payload).unwrap();
    let history = wire["state"]["history"]["messages"].as_array_mut().unwrap();
    let input = history
        .iter_mut()
        .filter_map(|message| message.pointer_mut("/request/parts"))
        .filter_map(Value::as_array_mut)
        .flatten()
        .find_map(|part| part.pointer_mut("/user_input/content/0/text"))
        .unwrap();
    *input = json!("benchmark archive text ".repeat(mib * 1024 * 1024 / 23));
    let cut: CheckpointCandidate = serde_json::from_value(wire).expect("valid waiting checkpoint");
    let bytes = serde_json::to_vec(&cut).unwrap();
    assert!((mib * 1024 * 1024..(mib * 1024 * 1024 + 64 * 1024)).contains(&bytes.len()));
    let lease = cas.store(Kind::Checkpoint, &bytes).unwrap();
    let tx = db.transaction().unwrap();
    tx.execute(
        "UPDATE threads SET selected_checkpoint_digest=?1 WHERE thread_id=?2",
        params![lease.digest(), thread],
    )
    .unwrap();
    tx.execute(
        "UPDATE runs SET latest_checkpoint_digest=?1 WHERE run_id=?2",
        params![lease.digest(), run],
    )
    .unwrap();
    tx.commit().unwrap();
}

async fn scenario(threads: usize, period_ms: usize) {
    let root = tempfile::tempdir().unwrap();
    app_config(root.path());
    let count = SECONDS * 1_000 / period_ms;
    let approvals = SECONDS * 5;
    let mut scripts = Vec::new();
    let mut producers = Vec::new();
    for thread in 0..threads {
        let (steps, barriers) = stream_script(thread, count);
        scripts.push(steps);
        producers.push(barriers);
    }
    scripts.extend((0..approvals / 2).map(|_| approval_proposal()));
    scripts.extend((0..approvals / 2).map(|_| done()));
    let model = Arc::new(ScriptedModel::from_steps(scripts));
    let server = Server::start(root.path(), move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    })
    .await;
    let digests = seed(root.path());
    let start = Instant::now();
    let mut sockets = Vec::new();
    for (thread, barriers) in producers.iter_mut().enumerate() {
        let id = format!("load_root_{thread:05}");
        let ws = server.focus(&id).await;
        data(server.post(
            &format!("threads/{id}/runs"),
            &json!({"parts":["Start the stream"]}),
        ))
        .await;
        // Ensure the shared scripted adapter assigned this stream before the next admission.
        barriers[0].arrived().await.unwrap();
        sockets.push(ws);
    }
    let prepared = prepare_approvals(&server, root.path(), approvals).await;
    println!("setup threads={threads} took={:?}", start.elapsed());
    *SAMPLES.lock().unwrap() = Some(BTreeMap::new());
    let start = Instant::now() + Duration::from_millis(250);
    let mut receivers = JoinSet::new();
    for (thread, socket) in sockets.into_iter().enumerate() {
        receivers.spawn(read_stream(
            socket, thread, count, start, period_ms, threads,
        ));
    }
    let traffic = open_loop_http(&server, prepared, &digests, start);
    let output = open_loop_streams(producers, count, period_ms, start);
    let stop_monitor = tokio_util::sync::CancellationToken::new();
    let sample = monitor(root.path(), start, &stop_monitor);
    let workload = async {
        let ((), traffic) = tokio::join!(output, traffic);
        let mut drained = 0;
        while let Some(result) = receivers.join_next().await {
            drained += result.unwrap();
        }
        stop_monitor.cancel();
        (traffic, drained)
    };
    let (((http, ws_reconnect), drained), (peak_wal, peak_rss)) = tokio::join!(workload, sample);
    let offered = threads * count;
    let mode = WRITER_SYNCHRONOUS.load(Ordering::Relaxed);
    assert_eq!(
        mode, 2,
        "benchmark must report the real writer's FULL setting"
    );
    println!(
        "threads={threads} rate={} source_events/s offered={offered} drained={drained} http={http} ws_reconnect={ws_reconnect} peak_wal_bytes={peak_wal} peak_rss_kib={peak_rss} synchronous={mode} (writer FULL)",
        1000.0 / f64::from(u32::try_from(period_ms).unwrap())
    );
    let samples = SAMPLES.lock().unwrap().take().unwrap();
    let flushes = samples.get("frames_per_flush").map_or(0, Vec::len);
    let batches = samples.get("writer_batch_jobs").map_or(0, Vec::len);
    println!(
        "display_flushes={flushes} grouped_writer_batches={batches} raw_events_per_flush={:.2}",
        f64::from(u32::try_from(offered).unwrap())
            / f64::from(u32::try_from(flushes.max(1)).unwrap())
    );
    for (class, values) in samples {
        print_distribution(class, values);
    }
    assert_eq!(drained, offered);
    server.stop().await;
    let after = fs::metadata(root.path().join(WAL)).map_or(0, |metadata| metadata.len());
    assert_eq!(after, 0, "shutdown did not truncate WAL");
    println!("post_shutdown_wal_bytes={after}");
}

fn app_config(root: &Path) {
    fs::create_dir(root.join("agents")).unwrap();
    fs::write(
        root.join("agents/default.yaml"),
        "tool_permissions:\n  tool/native/note_write: ask\n",
    )
    .unwrap();
    fs::write(
        root.join("owlagent.yaml"),
        serde_json::to_vec(&json!({"pricing":{"auto_refresh":false},
            "agents":{"load-peer":{"runtime":"acp","preset":"custom","command":"/bin/sh",
                "args":[root.join("peer.sh")]}}
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(root.join("peer.sh"), LOAD_PEER).unwrap();
}

const LOAD_PEER: &str = r#"
while IFS= read -r line; do
    id=${line#*'"id":'}
    id=${id%%,*}
    case "$line" in
        *'"method":"initialize"'*) printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}\n' "$id" ;;
        *'"method":"session/new"'*) printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"load"}}\n' "$id" ;;
        *'"method":"session/prompt"'*)
            prompt=$id
            printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"load","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Load approval"}}}}'
            printf '%s\n' '{"jsonrpc":"2.0","id":"approval","method":"session/request_permission","params":{"sessionId":"load","toolCall":{"toolCallId":"load","title":"Load approval"},"options":[{"optionId":"deny","name":"Deny","kind":"reject_once"}]}}'
            ;;
        *'"id":"approval"'*'"optionId":"deny"'*)
            printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"load","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Approval "}}}}'
            printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"load","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"denied."}}}}'
            printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$prompt"
            ;;
        *) exit 8 ;;
    esac
done
"#;

fn schedule(start: Instant, sequence: usize, period_ms: usize) -> Instant {
    start + Duration::from_millis(u64::try_from(sequence * period_ms).unwrap())
}

fn source_time(
    start: Instant,
    thread: usize,
    sequence: usize,
    period_ms: usize,
    threads: usize,
) -> Instant {
    // Independent providers burst and pause over the same cycle at different phases.
    const PHASE: [usize; 10] = [0, 3, 7, 12, 17, 23, 37, 47, 68, 83];
    let cycle_us = PHASE.len() * period_ms * 1_000;
    let offset = thread * cycle_us / threads;
    let mut arrivals = PHASE.map(|phase| (phase * period_ms * 100 + offset) % cycle_us);
    arrivals.sort_unstable();
    let us = sequence / PHASE.len() * cycle_us + arrivals[sequence % PHASE.len()];
    start + Duration::from_micros(u64::try_from(us).unwrap())
}

async fn open_loop_streams(
    mut producers: Vec<Vec<StepBarrier>>,
    count: usize,
    period_ms: usize,
    start: Instant,
) {
    let threads = producers.len();
    let mut arrivals: Vec<_> = (0..threads)
        .flat_map(|thread| {
            (0..count).map(move |sequence| {
                (
                    source_time(start, thread, sequence, period_ms, threads),
                    thread,
                    sequence,
                )
            })
        })
        .collect();
    arrivals.sort_unstable();
    for (at, thread, sequence) in arrivals {
        tokio::time::sleep_until(at).await;
        assert!(
            producers[thread][sequence].release(),
            "offer {thread}/{sequence} lost its provider"
        );
    }
}

async fn read_stream(
    mut ws: Socket,
    thread: usize,
    count: usize,
    start: Instant,
    period: usize,
    threads: usize,
) -> usize {
    let mut watermark = 0;
    let mut next = 0;
    loop {
        let frame = recv(&mut ws).await;
        match frame["op"].as_str() {
            Some("focus.frame") => {
                if let Some(pos) = frame["position"]["durable"].as_u64() {
                    assert_eq!(pos, watermark + 1, "gap/duplicate for stream {thread}");
                    watermark = pos;
                }
                if let Some(delta) = frame["event"]["delta"].as_str()
                    && delta.starts_with("load-")
                {
                    assert_eq!(delta, format!("load-{thread:03}-{next:04} "));
                    measure(
                        "delta_to_ws_us",
                        Instant::now().saturating_duration_since(source_time(
                            start, thread, next, period, threads,
                        )),
                    );
                    next += 1;
                }
            }
            Some("focus.approval_state") if frame["status"] != "running" => {
                assert_eq!(frame["status"], "completed", "{frame}");
                assert_eq!(next, count);
                return next;
            }
            Some("focus.reset" | "summary.reset") => panic!("unexpected reset: {frame}"),
            _ => (),
        }
    }
}

async fn open_loop_http(
    server: &Server,
    mut approvals: VecDeque<ApprovalOffer>,
    digests: &[String],
    start: Instant,
) -> (usize, usize) {
    let mut jobs = JoinSet::new();
    for tick in 0..(SECONDS * 20) {
        let at = schedule(start, tick, 50);
        tokio::time::sleep_until(at).await;
        let sidebar = if tick % 2 == 0 {
            "threads?limit=100".into()
        } else {
            format!("threads?limit=100&before=load_root_{:05}", 1_000 + tick)
        };
        offer(&mut jobs, at, "sidebar_us", server.get(&sidebar));
        let draft = server
            .client
            .put(server.url(&format!("drafts/thread:load_root_{:05}", 200 + tick)))
            .bearer_auth(&server.file.api_key)
            .json(&json!({"base_revision":0,"draft_text":"open loop draft","client_id":"load"}));
        offer(&mut jobs, at, "draft_us", draft);
        let (class, url) = match tick % 5 {
            0 => (
                "raw_us",
                format!(
                    "threads/{HISTORY}/display?view=raw&limit=20&before={}",
                    700 + tick
                ),
            ),
            1 => (
                "conversation_us",
                format!(
                    "threads/{HISTORY}/display?view=conversation&limit=20&before={}",
                    700 + tick
                ),
            ),
            2 => (
                "page_us",
                format!(
                    "threads/{HISTORY}/display/pages/{}",
                    digests[tick % digests.len()]
                ),
            ),
            3 => (
                "single_run_100_pages_us",
                format!("threads/{SINGLE}/display?view=conversation&limit=1"),
            ),
            _ => (
                "raw_us",
                format!("threads/{HISTORY}/display?view=raw&limit=20"),
            ),
        };
        offer(&mut jobs, at, class, server.get(&url));
        if tick % 4 == 0 {
            let approval = approvals.pop_front().unwrap();
            let request = server.post(&approval.path, &approval.body);
            jobs.spawn(async move {
                finish_approval(approval, request, at).await;
                false
            });
        }
        if tick % 20 == 0 {
            let file = server.file.clone();
            jobs.spawn(async move {
                let mut request = format!("{}/api/v1/realtime/ws", file.url).replacen("http:", "ws:", 1).into_client_request().unwrap();
                request.headers_mut().insert("Authorization", format!("Bearer {}", file.api_key).parse().unwrap());
                let mut ws = connect_async(request).await.unwrap().0;
                send(&mut ws, json!({"op":"subscribe","stream":"focus","channel":"focus","thread_id":"load_root_00000"})).await;
                until(&mut ws, "focus.ready").await;
                measure("reconnect_us", at.elapsed());
                true
            });
        }
    }
    assert!(approvals.is_empty());
    let mut http = 0;
    let mut reconnect = 0;
    while let Some(result) = jobs.join_next().await {
        if result.unwrap() {
            reconnect += 1;
        } else {
            http += 1;
        }
    }
    (http, reconnect)
}

fn offer(work: &mut JoinSet<bool>, at: Instant, class: &'static str, request: RequestBuilder) {
    work.spawn(async move {
        let response = request.send().await.unwrap();
        let status = response.status();
        let payload = response.bytes().await.unwrap();
        assert!(
            status.is_success(),
            "{class}: {status} {}",
            String::from_utf8_lossy(&payload)
        );
        measure(class, at.elapsed());
        false
    });
}

async fn finish_approval(mut approval: ApprovalOffer, request: RequestBuilder, at: Instant) {
    let run = data(request).await;
    measure(approval.class, at.elapsed());
    loop {
        let event = recv(&mut approval.ws).await;
        assert_ne!(event["op"], "focus.reset", "{event}");
        if event["op"] == "focus.approval_state"
            && event["run_id"] == run["run_id"]
            && event["status"] != "running"
        {
            assert_eq!(event["status"], "completed", "{event}");
            return;
        }
    }
}

async fn monitor(
    root: &Path,
    start: Instant,
    stop: &tokio_util::sync::CancellationToken,
) -> (u64, u64) {
    let mut wal = 0;
    let mut rss = 0;
    let mut tick = tokio::time::interval_at(start, Duration::from_millis(50));
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            _ = tick.tick() => (),
        }
        wal = wal.max(fs::metadata(root.join(WAL)).map_or(0, |meta| meta.len()));
        rss = rss.max(
            fs::read_to_string("/proc/self/status")
                .ok()
                .and_then(|raw| {
                    raw.lines().find_map(|line| {
                        line.strip_prefix("VmRSS:")?
                            .split_whitespace()
                            .next()?
                            .parse()
                            .ok()
                    })
                })
                .unwrap_or(0),
        );
    }
    (wal, rss)
}

fn print_distribution(class: &str, mut values: Vec<u64>) {
    values.sort_unstable();
    let n = values.len();
    let p = |percent: usize| values[(n * percent).div_ceil(100) - 1];
    let sum: u64 = values.iter().sum();
    println!(
        "{class:27} n={n:6} p50={:8} p95={:8} p99={:8} max={:8} sum={sum}",
        p(50),
        p(95),
        p(99),
        p(100)
    );
}
