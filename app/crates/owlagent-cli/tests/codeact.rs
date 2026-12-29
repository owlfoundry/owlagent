//! Drive real SDK admissions with deterministic model turns. The adapter only observes
//! evaluation boundaries and injects cancellation independently of the SDK's own timeout.
use owlagent::{
    AgentBuilder, BoxFuture, Content, RunInput,
    core::{InputId, InputKey, InputSource},
    harness::{
        capability::codeact::{
            CodeActCapability, CodeActFault as Fault, CodeActLimits as Limits, CodeActRequest,
            CodeActRunner, CodeActRuntime, CodeActSession, CodeActToolPolicy,
        },
        environment::direct_local::LocalEnvironmentSource,
        testing::{TestExecution, TestHost},
        tools::{OrderingPolicy, Tool, ToolDeclaration},
    },
    model::{
        FinishReason, PartKind, PartValue, ProviderEvent,
        testing::{ScriptedModel, Step},
    },
};
use owlagent_protocol::worker::{self, Body, Catalog, Method, Mode};
use owlagent_server::codeact::{SubprocessCodeActRuntime, WorkerCommand};
use serde_json::{Value, json};
use std::{
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Barrier, Notify};
use tokio_util::sync::CancellationToken;

const BIN: &str = env!("CARGO_BIN_EXE_owlagent");
type Outcome = Result<Value, Fault>;
#[derive(Default)]
struct Events {
    replies: Mutex<Vec<Outcome>>,
    started: Notify,
    elapsed: Mutex<Option<Duration>>,
    count: AtomicUsize,
}

struct Recording {
    runtime: SubprocessCodeActRuntime,
    events: Arc<Events>,
}

struct Observed {
    session: Arc<dyn CodeActSession>,
    events: Arc<Events>,
}

impl CodeActRuntime for Recording {
    fn supports(&self, l: Limits) -> bool {
        self.runtime.supports(l)
    }

    fn open(&self, l: Limits) -> Result<Arc<dyn CodeActSession>, Fault> {
        Ok(Arc::new(Observed {
            session: self.runtime.open(l)?,
            events: self.events.clone(),
        }))
    }
}

impl CodeActSession for Observed {
    fn evaluate(&self, mut req: CodeActRequest) -> BoxFuture<'static, Outcome> {
        let session = self.session.clone();
        let events = self.events.clone();
        Box::pin(async move {
            let looping = req.source.contains("while True");
            let deadline = req.source.contains("# deadline");
            if looping {
                req.cancellation = CancellationToken::new();
            }
            let token = req.cancellation.clone();
            if deadline {
                req.deadline = Instant::now() + Duration::from_secs(2);
            }
            let end = req.deadline;
            let task = session.evaluate(req);
            tokio::pin!(task);
            let start = if looping {
                tokio::select! {
                    () = events.started.notified() => (),
                    answer = &mut task => panic!("loop exited early: {answer:?}"),
                }

                if deadline {
                    end
                } else {
                    token.cancel();
                    Instant::now()
                }
            } else {
                Instant::now()
            };
            let result = task.await;
            if looping {
                session.close().await;
                *events.elapsed.lock().unwrap() = Some(start.elapsed());
            }
            events.replies.lock().unwrap().push(result.clone());
            result
        })
    }

    fn close(&self) -> BoxFuture<'static, ()> {
        self.session.close()
    }
}

fn turn(name: &str, args: &Value) -> Vec<Step> {
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::FunctionCall {
                name: name.into(),
                provider_call_id: None,
            },
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Arguments(args.to_string())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::ToolRequest,
            safe_detail: None,
        }),
    ]
}

fn code(source: &str) -> Vec<Step> {
    turn("run_code", &json!({"code":source}))
}

async fn exercise(mut turns: Vec<Vec<Step>>, width: usize) -> Arc<Events> {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("task.py"),
        "async def main(inputs):\n    return inputs['n'] + 2",
    )
    .unwrap();
    turns.push(vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text("done".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]);
    let host = TestHost::new(Arc::new(ScriptedModel::from_steps(turns)))
        .with_execution(Arc::new(TestExecution::default()), false);
    let events = Arc::new(Events::default());
    let seen = events.clone();
    let barrier = Arc::new(Barrier::new(width));
    let mut tool = ToolDeclaration::new("probe", json!({"type":"object"}));
    tool.codeact = CodeActToolPolicy::Inline;
    tool.ordering = OrderingPolicy::Independent;
    let probe = Tool::raw_standalone(
        tool,
        Ok,
        None,
        move |_: Value, _| {
            let barrier = barrier.clone();
            let seen = seen.clone();
            Box::pin(async move {
                seen.count.fetch_add(1, Ordering::SeqCst);
                seen.started.notify_one();
                barrier.wait().await;
                Ok(())
            })
        },
        |()| Ok(vec![Content::Text("settled".into())]),
    );
    let agent = AgentBuilder::<(), String>::new("app-test")
        .default_dependencies(|| ())
        .unpriced()
        .output_text()
        .capability_arc(Arc::new(CodeActCapability::new([
            CodeActRunner::Program,
            CodeActRunner::Inline,
        ])))
        .tool(probe)
        .build()
        .unwrap();
    let runtime = Arc::new(Recording {
        runtime: SubprocessCodeActRuntime::new(WorkerCommand {
            program: BIN.into(),
            args: vec!["__codeact-worker".into()],
        }),
        events: events.clone(),
    });
    let (bindings, _owner) = host
        .bindings()
        .0
        .with_codeact_runtime(runtime.clone())
        .bind_mounts(LocalEnvironmentSource::workspace(root.path()).unwrap());
    let input = RunInput {
        key: InputKey {
            source: InputSource::new("app"),
            input_id: InputId::new("id"),
        },
        content: vec![Content::Text("run".into())],
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        Box::pin(agent.run(input).host(bindings)),
    )
    .await
    .expect("worker stalled")
    .unwrap();
    runtime.runtime.shutdown().await;
    events
}

#[tokio::test]
async fn repl_reuses_then_discards_failed_heap_but_preserves_explicit_writes() {
    let e = exercise(
        vec![
            code("x = 40\nstore('s', x)\nprint('hello')\nx"),
            code("x + 2"),
            code("x = 9\n1/0"),
            code("x"),
            code("[load('s'), forget('s')]"),
        ],
        1,
    )
    .await;
    assert_eq!(
        *e.replies.lock().unwrap(),
        [
            Ok(json!(40)),
            Ok(json!(42)),
            Err(Fault::Script),
            Err(Fault::Script),
            Ok(json!([40, true]))
        ]
    );
}

#[tokio::test]
async fn file_program_uses_bound_environment_and_inputs() {
    let e = exercise(
        vec![turn(
            "run_program",
            &json!({"path":"task.py","inputs":{"n":40}}),
        )],
        1,
    )
    .await;
    assert_eq!(*e.replies.lock().unwrap(), [Ok(json!(42))]);
}

#[tokio::test]
async fn gather_reaches_sixteen_party_barrier() {
    let e = exercise(
        vec![code(
            "import asyncio\nlen(await asyncio.gather(*[probe() for i in range(16)]))",
        )],
        16,
    )
    .await;
    assert_eq!(e.count.load(Ordering::SeqCst), 16);
    assert_eq!(*e.replies.lock().unwrap(), [Ok(json!(16))]);
}

#[tokio::test]
async fn first_completed_releases_a_blocked_sibling() {
    let script = r"import asyncio
async def work():
    return await probe()
async def first():
    await asyncio.sleep(0)
    return 42
a = asyncio.create_task(work())
b = asyncio.create_task(first())
done, pending = await asyncio.wait([a,b], timeout=10, return_when=asyncio.FIRST_COMPLETED)
n = len(done)
await probe()
await a
await b
n";
    let e = exercise(vec![code(script)], 2).await;
    assert_eq!(*e.replies.lock().unwrap(), [Ok(json!(1))]);
}

#[tokio::test]
async fn cancellation_and_deadline_kill_and_join_non_yielding_worker() {
    for mode in ["cancel", "deadline"] {
        let e = exercise(
            vec![code(&format!("# {mode}\nprobe()\nwhile True: pass"))],
            1,
        )
        .await;
        assert_eq!(*e.replies.lock().unwrap(), [Err(Fault::Script)]);
        let elapsed = e.elapsed.lock().unwrap().unwrap();
        eprintln!("{mode} kill + join: {elapsed:?}");
    }
}

const OOM: &str = "['a' * (1024 * 1024)] * 160";
#[tokio::test]
async fn allocator_oom_is_a_memory_limit_and_host_continues() {
    let e = exercise(vec![code(OOM), code("42")], 1).await;
    assert_eq!(
        *e.replies.lock().unwrap(),
        [Err(Fault::MemoryLimit), Ok(json!(42))]
    );
}

#[test]
fn worker_self_test_succeeds_in_a_fresh_process() {
    let output = Command::new(BIN)
        .args(["__codeact-worker", "--self-test"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "worker self-test failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn hard_allocator_ceiling_uses_dedicated_exit_status() {
    use std::io::Write;
    let mut child = Command::new(BIN)
        .arg("__codeact-worker")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let init = Method::Init {
        mode: Mode::Repl,
        limits: worker::Limits {
            memory_bytes: 100 * 1024 * 1024,
            recursion_depth: 1000,
            wall_time: Duration::from_secs(5),
            frame_bytes: 16384,
        },
    };
    let evaluate = Method::Evaluate {
        source: OOM.into(),
        inputs: Value::Null,
        catalog: Catalog {
            functions: std::collections::BTreeMap::new(),
            outputs: std::collections::BTreeMap::new(),
        },
    };
    for method in [init, evaluate] {
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(&worker::encode(1, Body::Request(method), 16384).unwrap())
            .unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(monty_types::OOM_EXIT_CODE),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}
