use std::{
    collections::BTreeMap,
    path::PathBuf,
    pin::Pin,
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex},
};

use owlagent_model::CancellationToken;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    process::{Child, ChildStdin, Command},
    sync::{Mutex as AsyncMutex, watch},
};
use uuid::Uuid;

use super::{DRAIN_BUDGET, NativeShell};
use crate::environment::{
    EnvironmentError, NativeExit, OutputBuffer, ProcessControl, ProcessObservation, ProcessResult,
    ProcessTreeCleanup, Result, ShellRequest, provider::check_effect, shell::ProcessOperation,
};

const STREAM_CAPACITY: usize = 64 * 1024;
const RESULT_PAGE: usize = 8192;
const PROCESS_LIMIT: usize = 64;

#[derive(Default)]
pub(super) struct Processes(Mutex<BTreeMap<String, Arc<Process>>>);

impl Processes {
    pub(super) async fn start(
        &self,
        shell: &NativeShell,
        cwd: PathBuf,
        request: ShellRequest,
        cancel: CancellationToken,
        authorized: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<ProcessResult> {
        let id = Uuid::new_v4().to_string();
        let process = {
            let mut processes = self.0.lock().expect("process index");
            if processes.len() == PROCESS_LIMIT {
                return Err(EnvironmentError::Limit);
            }
            let mut command = Command::new(&shell.executable);
            command
                .args(&shell.argv)
                .arg(request.command)
                .current_dir(cwd)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            check_effect(&cancel, authorized)?;
            let mut child = command.spawn().map_err(|_| EnvironmentError::Io)?;
            let process = Arc::new(Process::new(child.stdin.take()));
            processes.insert(id.clone(), process.clone());
            tokio::spawn(supervise(child, process.clone(), cancel));
            process
        };
        self.observe_started(id, &process, request.foreground_wait)
            .await
    }

    async fn observe_started(
        &self,
        id: String,
        process: &Process,
        foreground_wait: Option<std::time::Duration>,
    ) -> Result<ProcessResult> {
        let ready = if let Some(wait) = foreground_wait {
            tokio::time::timeout(wait, process.settled()).await.is_ok()
        } else {
            process.settled().await;
            true
        };
        let observation = process.observe(Some((0, 0, RESULT_PAGE)))?;
        if ready || observation.settled {
            if !observation.child_reaped {
                // Keep unresolved native cleanup visible to the execution's closer.
                return Err(EnvironmentError::UnknownEffect);
            }
            self.0.lock().expect("process index").remove(&id);
            Ok(ProcessResult {
                process: None,
                observation: Some(observation),
                accepted: true,
            })
        } else {
            Ok(ProcessResult {
                process: Some(id),
                observation: Some(observation),
                accepted: true,
            })
        }
    }

    pub(super) async fn control(
        &self,
        request: ProcessControl,
        cancel: CancellationToken,
        authorized: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<ProcessResult> {
        let process = self
            .0
            .lock()
            .expect("process index")
            .get(&request.process)
            .cloned()
            .ok_or(EnvironmentError::Stale)?;
        check_effect(&cancel, authorized)?;
        let observation = match request.operation {
            ProcessOperation::Inspect => Some(process.observe(None)?),
            ProcessOperation::Wait {
                stdout_offset,
                stderr_offset,
                max_bytes,
                wait,
            } => {
                if max_bytes > RESULT_PAGE {
                    return Err(EnvironmentError::Limit);
                }
                let lane = (stdout_offset, stderr_offset, max_bytes);
                let mut changed = process.changed.subscribe();
                let initial = process.observe(Some(lane))?;
                let ready = changed.wait_for(|()| {
                    process.observe(Some(lane)).map_or_else(
                        |_| true,
                        |obs| {
                            obs.settled
                                || (obs.exit.is_some() && initial.exit.is_none())
                                || page_progress(
                                    obs.stdout.as_ref(),
                                    initial.stdout.as_ref(),
                                    stdout_offset,
                                )
                                || page_progress(
                                    obs.stderr.as_ref(),
                                    initial.stderr.as_ref(),
                                    stderr_offset,
                                )
                        },
                    )
                });
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                    _ = tokio::time::timeout(wait, ready) => (),
                }
                Some(process.observe(Some(lane))?)
            }
            ProcessOperation::Input(text) => {
                process.write_input(&text, &cancel, authorized).await?;
                None
            }
            ProcessOperation::Eof => {
                let mut stdin = process.stdin.lock().await;
                check_effect(&cancel, authorized)?;
                stdin.take();
                process.change(|state| state.stdin_open = false);
                None
            }
            ProcessOperation::Kill => {
                process.stop.cancel();
                None
            }
            ProcessOperation::Release => {
                {
                    let mut processes = self.0.lock().expect("process index");
                    check_effect(&cancel, authorized)?;
                    processes.remove(&request.process);
                }
                process.stop.cancel();
                process.settled().await;
                let observation = process.observe(None)?;
                if !observation.child_reaped {
                    return Err(EnvironmentError::Cleanup);
                }
                Some(observation)
            }
            ProcessOperation::Interrupt | ProcessOperation::Terminate => {
                return Err(EnvironmentError::Unsupported);
            }
        };
        Ok(ProcessResult {
            process: None,
            observation,
            accepted: true,
        })
    }

    pub(super) async fn close(&self) -> Result<()> {
        let owned = std::mem::take(&mut *self.0.lock().expect("process index"));
        for process in owned.values() {
            process.stop.cancel();
        }
        let mut complete = true;
        for process in owned.into_values() {
            process.settled().await;
            complete &= process.state.lock().expect("process state").child_reaped;
        }
        if complete {
            Ok(())
        } else {
            Err(EnvironmentError::Cleanup)
        }
    }
}

fn page_progress(
    current: Option<&crate::environment::OutputPage>,
    initial: Option<&crate::environment::OutputPage>,
    offset: u64,
) -> bool {
    current.is_some_and(|page| {
        page.next_offset != offset
            || (page.observation_closed && initial.is_some_and(|page| !page.observation_closed))
    })
}

struct Process {
    state: Mutex<State>,
    stdin: AsyncMutex<Option<ChildStdin>>,
    stop: CancellationToken,
    exited: CancellationToken,
    changed: watch::Sender<()>,
}

struct State {
    stdout: OutputBuffer,
    stderr: OutputBuffer,
    stdin_open: bool,
    exit: Option<NativeExit>,
    child_reaped: bool,
    settled: bool,
}

impl State {
    fn new() -> Self {
        Self {
            stdout: OutputBuffer::new(STREAM_CAPACITY),
            stderr: OutputBuffer::new(STREAM_CAPACITY),
            stdin_open: true,
            exit: None,
            child_reaped: false,
            settled: false,
        }
    }

    fn stream(&mut self, out: bool) -> &mut OutputBuffer {
        if out {
            &mut self.stdout
        } else {
            &mut self.stderr
        }
    }
}

impl Process {
    async fn write_input(
        &self,
        text: &str,
        cancel: &CancellationToken,
        authorized: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<()> {
        if text.len() > RESULT_PAGE {
            return Err(EnvironmentError::Limit);
        }
        let mut input = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
            lock = self.stdin.lock() => lock,
        };
        let writer = input.as_mut().ok_or(EnvironmentError::Stale)?;
        let mut remaining = text.as_bytes();
        while !remaining.is_empty() {
            let written = std::future::poll_fn(|cx| {
                if let Err(err) = check_effect(cancel, authorized) {
                    return std::task::Poll::Ready(Err(if remaining.len() == text.len() {
                        err
                    } else {
                        EnvironmentError::UnknownEffect
                    }));
                }
                Pin::new(&mut *writer)
                    .poll_write(cx, remaining)
                    .map(|result| {
                        result
                            .ok()
                            .filter(|&n| n != 0)
                            .ok_or(EnvironmentError::UnknownEffect)
                    })
            });
            let n = tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(if remaining.len() == text.len() { EnvironmentError::Cancelled } else { EnvironmentError::UnknownEffect }),
                () = self.exited.cancelled() => return Err(EnvironmentError::UnknownEffect),
                result = written => result?,
            };
            remaining = &remaining[n..];
        }
        Ok(())
    }

    fn new(stdin: Option<ChildStdin>) -> Self {
        Self {
            state: Mutex::new(State::new()),
            stdin: AsyncMutex::new(stdin),
            stop: CancellationToken::new(),
            exited: CancellationToken::new(),
            changed: watch::channel(()).0,
        }
    }

    fn publish_exit(&self, exit: Option<NativeExit>) {
        self.change(|state| {
            state.stdin_open = false;
            state.child_reaped = exit.is_some();
            state.exit = exit;
        });
    }

    fn change(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.state.lock().expect("process state"));
        self.changed.send_replace(());
    }

    fn observe(&self, lane: Option<(u64, u64, usize)>) -> Result<ProcessObservation> {
        let state = self.state.lock().expect("process state");
        let (stdout, stderr) = if let Some((out, err, max)) = lane {
            (
                Some(state.stdout.page(out, max)?),
                Some(state.stderr.page(err, max)?),
            )
        } else {
            (None, None)
        };
        Ok(ProcessObservation {
            exit: state.exit.clone(),
            stdout,
            stderr,
            stdin_open: state.stdin_open,
            settled: state.settled,
            child_reaped: state.child_reaped,
            process_tree_cleanup: if state.child_reaped {
                ProcessTreeCleanup::Unverified
            } else {
                ProcessTreeCleanup::Unknown
            },
        })
    }

    async fn settled(&self) {
        let _ = self
            .changed
            .subscribe()
            .wait_for(|()| self.state.lock().expect("process state").settled)
            .await;
    }
}

async fn supervise(mut child: Child, process: Arc<Process>, cancellation: CancellationToken) {
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let out = tokio::spawn(pump(process.clone(), stdout, true));
    let err = tokio::spawn(pump(process.clone(), stderr, false));
    let status = tokio::select! {
        result = child.wait() => result,
        () = process.stop.cancelled() => stop(&mut child).await,
        () = cancellation.cancelled() => stop(&mut child).await,
    };
    process.exited.cancel();
    process.stdin.lock().await.take();
    process.publish_exit(status.ok().map(exit));
    let deadline = tokio::time::Instant::now() + DRAIN_BUDGET;
    tokio::join!(
        drain(&process, deadline, out, true),
        drain(&process, deadline, err, false)
    );
    process.change(|state| state.settled = true);
}

async fn stop(child: &mut Child) -> std::io::Result<ExitStatus> {
    // Only this task owns the Child. Always wait, even if kill raced a natural exit.
    let _ = child.kill().await;
    child.wait().await
}

fn exit(status: ExitStatus) -> NativeExit {
    #[cfg(unix)]
    let signal = std::os::unix::process::ExitStatusExt::signal(&status);
    #[cfg(not(unix))]
    let signal = None;
    NativeExit {
        success: status.success(),
        code: status.code(),
        signal,
        signal_name: None,
        phase: None,
        termination_reason: None,
    }
}

async fn pump(process: Arc<Process>, mut pipe: impl AsyncRead + Unpin, stdout: bool) {
    let mut buffer = [0; 8192];
    loop {
        match pipe.read(&mut buffer).await {
            Ok(0) => {
                process.change(|s| s.stream(stdout).close(true));
                break;
            }
            Ok(count) => process.change(|s| s.stream(stdout).append(&buffer[..count])),
            Err(_) => {
                process.change(|s| s.stream(stdout).close(false));
                break;
            }
        }
    }
}

async fn drain(
    process: &Process,
    deadline: tokio::time::Instant,
    mut pump: tokio::task::JoinHandle<()>,
    output: bool,
) {
    if !matches!(
        tokio::time::timeout_at(deadline, &mut pump).await,
        Ok(Ok(()))
    ) {
        pump.abort();
        let _ = pump.await;
        process.change(|state| state.stream(output).close(false));
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead as _, Read as _, Write as _};
    use std::time::Duration;

    use super::*;
    use crate::checkpoint::PortableState;
    use crate::environment::{
        Action, EnvironmentBinding, EnvironmentCall, EnvironmentConnector, EnvironmentDescriptor,
        EnvironmentExecution, EnvironmentMount, EnvironmentSource, MountCatalog, Selector,
    };
    use owlagent_model::ModelFuture;
    use serde_json::json;
    use tokio::io::AsyncWriteExt;

    const TEST_FILTER: &str = "environment::direct_local::process::tests::native_child";

    #[test]
    fn native_child() {
        if !std::env::args().any(|arg| arg == TEST_FILTER) {
            return;
        }
        println!("ORIGINAL_READY");
        std::io::stdout().flush().unwrap();
        let mut input = std::io::stdin().lock();
        let mut ready = String::new();
        input.read_line(&mut ready).unwrap();
        if ready.is_empty() {
            return;
        }
        eprintln!("ORIGINAL_INPUT:{}", ready.trim_end());
        let mut bytes = Vec::new();
        input.read_to_end(&mut bytes).unwrap();
        println!("ORIGINAL_EOF");
    }

    fn native_shell() -> NativeShell {
        NativeShell {
            executable: std::env::current_exe().unwrap(),
            argv: ["--exact", TEST_FILTER, "--nocapture", "--color"]
                .map(str::to_owned)
                .to_vec(),
        }
    }

    async fn start(processes: &Processes) -> String {
        let result = processes
            .start(
                &native_shell(),
                std::env::current_dir().unwrap(),
                ShellRequest {
                    cwd: String::new(),
                    command: "never".into(),
                    hard_deadline: None,
                    foreground_wait: Some(Duration::ZERO),
                },
                CancellationToken::new(),
                &|| true,
            )
            .await
            .unwrap();
        result.process.expect("native child awaits stdin")
    }

    async fn control(processes: &Processes, id: &str, op: ProcessOperation) -> ProcessResult {
        processes
            .control(
                ProcessControl {
                    process: id.into(),
                    operation: op,
                },
                CancellationToken::new(),
                &|| true,
            )
            .await
            .unwrap()
    }

    async fn wait_output(processes: &Processes, id: &str, marker: &str, stdout: bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut offsets = [0, 0];
            let mut observed = String::new();
            loop {
                let wait = ProcessOperation::Wait {
                    stdout_offset: offsets[0],
                    stderr_offset: offsets[1],
                    max_bytes: RESULT_PAGE,
                    wait: Duration::from_secs(5),
                };
                let observation = control(processes, id, wait).await.observation.unwrap();
                let out = observation.stdout.unwrap();
                let err = observation.stderr.unwrap();
                offsets = [out.next_offset, err.next_offset];
                observed.push_str(if stdout { &out.text } else { &err.text });
                if observed.contains(marker) {
                    return;
                }
                assert!(!observation.settled, "did not see {marker}: {observed}");
            }
        })
        .await
        .unwrap();
    }

    #[derive(Clone)]
    struct UnreapedLocal(super::super::DirectLocal, Arc<Process>);

    impl EnvironmentSource for UnreapedLocal {
        fn descriptor(&self) -> EnvironmentDescriptor {
            self.0.descriptor()
        }

        fn validate_state(
            &self,
            binding: &EnvironmentBinding,
            state: Option<&PortableState>,
        ) -> Result<()> {
            self.0.validate_state(binding, state)
        }

        fn ensure_ready(
            &self,
            _: Option<PortableState>,
            _: CancellationToken,
        ) -> ModelFuture<'_, Result<Box<dyn EnvironmentConnector>>> {
            Box::pin(async { Ok(Box::new(self.clone()) as Box<dyn EnvironmentConnector>) })
        }
    }

    impl EnvironmentConnector for UnreapedLocal {
        fn open(
            self: Box<Self>,
            _: CancellationToken,
        ) -> ModelFuture<'static, Result<Box<dyn EnvironmentExecution>>> {
            Box::pin(async move {
                let index = BTreeMap::from([("unreaped".into(), self.1.clone())]);
                Ok(Box::new(UnreapedExecution {
                    descriptor: self.0.descriptor(),
                    processes: Processes(Mutex::new(index)),
                    child: self.1,
                }) as Box<dyn EnvironmentExecution>)
            })
        }
    }

    struct UnreapedExecution {
        descriptor: EnvironmentDescriptor,
        processes: Processes,
        child: Arc<Process>,
    }

    impl EnvironmentExecution for UnreapedExecution {
        fn descriptor(&self) -> EnvironmentDescriptor {
            self.descriptor.clone()
        }

        fn shell(
            &self,
            request: ShellRequest,
            _: CancellationToken,
        ) -> ModelFuture<'_, Result<ProcessResult>> {
            Box::pin(self.processes.observe_started(
                "unreaped".into(),
                &self.child,
                request.foreground_wait,
            ))
        }

        fn process(
            &self,
            request: ProcessControl,
            cancel: CancellationToken,
        ) -> ModelFuture<'_, Result<ProcessResult>> {
            Box::pin(self.processes.control(request, cancel, &|| true))
        }

        fn close(&self) -> ModelFuture<'_, Result<()>> {
            Box::pin(self.processes.close())
        }
    }

    fn unreaped_mount(native: &str, child: Arc<Process>) -> EnvironmentMount {
        let source = Arc::new(UnreapedLocal(
            super::super::DirectLocal::new(native, native, Some(native_shell())).unwrap(),
            child,
        ));
        let desc = source.descriptor();
        EnvironmentMount {
            alias: "work".into(),
            working_directory: None,
            ceiling: desc.actions,
            binding: EnvironmentBinding {
                target: desc.target,
                configuration_revision: "cfg".into(),
                authority_revision: "grant".into(),
                authority: Arc::new(|_| true),
            },
            source,
        }
    }

    #[tokio::test]
    async fn unreaped_child_fails_explicit_release_and_run_process_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let child = Arc::new(Process::new(None));
        child.publish_exit(None);
        child.change(|state| state.settled = true);
        let mount = unreaped_mount(root.path().to_str().unwrap(), child);
        for explicit in [true, false] {
            let (owner, _) = MountCatalog::new([mount.clone()], None).unwrap().bind();
            owner.stage(&BTreeMap::new()).unwrap();
            owner.activate();
            let view = owner.view();
            let selector = Selector::default();
            let routes = view
                .routes(&[(Action::Shell, selector.clone())], false)
                .unwrap();
            let token = CancellationToken::new();
            view.ready(Action::Shell, &selector, &routes[0], &token, false)
                .await
                .unwrap();
            let id = view.record_process(&routes[0], "unreaped".into()).unwrap();
            if explicit {
                let release = EnvironmentCall::decode(Action::Release, &json!({"process_id":id}))
                    .unwrap()
                    .review(view)
                    .unwrap();
                assert_eq!(
                    release.pin(false).unwrap().run(token).await,
                    Err(EnvironmentError::UnknownEffect)
                );
            }
            owner.freeze();
            let issues = owner
                .close(tokio::time::Instant::now() + Duration::from_secs(5))
                .await;
            assert_eq!(issues, [EnvironmentError::Cleanup]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unreaped_shell_start_reports_unknown_effect_for_foreground_and_retained_owners() {
        for retained in [false, true] {
            Box::pin(unreaped_shell_start(retained)).await;
        }
    }

    async fn unreaped_shell_start(retained: bool) {
        use crate::{
            HarnessBuilder, RunInput,
            composition::{ModelCostPolicy, OutputContract},
            environment::EnvironmentTools,
            run::RunOverrides,
            testing::{ExecutionEvent, TestExecution, TestHost},
            tools::{ExecutionControl, ExecutionObligation, ExecutionStatus, ToolExecutionRuntime},
        };
        use owlagent_core::{Content, EffectDisposition, InputId, InputKey, InputSource};
        use owlagent_model::testing::{CallTools, TestModel};

        let root = tempfile::tempdir().unwrap();
        let child = Arc::new(Process::new(None));
        child.publish_exit(None);
        child.change(|state| state.settled = !retained);
        let mount = unreaped_mount(root.path().to_str().unwrap(), child.clone());
        let model =
            Arc::new(TestModel::new().call_tools(CallTools::Selected(vec!["shell_exec".into()])));
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model).with_execution(execution.clone(), retained);
        let (bindings, controller) = host
            .checkpoint_bindings()
            .0
            .with_environment(MountCatalog::new([mount], None).unwrap());
        let runner = HarnessBuilder::new("unreaped-shell")
            .default_dependencies(|| ())
            .cost_policy(ModelCostPolicy::Disabled)
            .output(OutputContract::text())
            .capability(Arc::new(EnvironmentTools::default()))
            .build()
            .unwrap();
        let input = RunInput {
            key: InputKey {
                source: InputSource::new("environment"),
                input_id: InputId::new("fixture"),
            },
            content: vec![Content::Text("Run fixture tool.".into())],
        };
        let result = runner
            .run((), input, bindings, RunOverrides::default())
            .await
            .unwrap();
        if retained {
            let [ExecutionObligation::RetainedPending { execution: id, .. }] =
                result.execution_obligations.as_slice()
            else {
                panic!("expected a retained shell observation");
            };
            assert_eq!(
                controller.take_cleanup_issues(),
                [] as [EnvironmentError; 0]
            );
            child.change(|state| state.settled = true);
            let control = ExecutionControl {
                caller: result.outcome.identity().clone(),
                execution: id.clone(),
            };
            let deadline = tokio::time::Instant::now().into_std() + Duration::from_secs(5);
            assert_eq!(
                execution.wait(&control, deadline).await.unwrap(),
                ExecutionStatus::Lost
            );
            assert_eq!(
                controller.take_cleanup_issues(),
                [EnvironmentError::Cleanup]
            );
        } else {
            let [issue] = result.outcome.cleanup_issues() else {
                panic!("expected one cleanup issue for the unreaped child");
            };
            assert_eq!(issue.failure.code, "environment_cleanup_unsettled");
        }
        assert!(
            execution
                .events()
                .iter()
                .any(|event| matches!(event, ExecutionEvent::Record(_)))
        );
        assert_eq!(
            execution.gate_records()[0].1.disposition,
            EffectDisposition::UnknownEffect
        );
    }

    #[tokio::test]
    async fn real_child_poll_stdin_eof_kill_release_and_run_close_are_separate() {
        let processes = Processes::default();
        let id = start(&processes).await;
        let poll = control(
            &processes,
            &id,
            ProcessOperation::Wait {
                stdout_offset: 0,
                stderr_offset: 0,
                max_bytes: RESULT_PAGE,
                wait: Duration::ZERO,
            },
        )
        .await;
        assert!(!poll.observation.unwrap().settled);
        wait_output(&processes, &id, "ORIGINAL_READY", true).await;
        control(&processes, &id, ProcessOperation::Input("payload\n".into())).await;
        wait_output(&processes, &id, "ORIGINAL_INPUT:payload", false).await;
        control(&processes, &id, ProcessOperation::Eof).await;
        wait_output(&processes, &id, "ORIGINAL_EOF", true).await;
        let finished = control(&processes, &id, ProcessOperation::Release)
            .await
            .observation
            .unwrap();
        assert!(finished.child_reaped && finished.settled);
        assert_eq!(
            finished.process_tree_cleanup,
            ProcessTreeCleanup::Unverified
        );
        let killed = start(&processes).await;
        wait_output(&processes, &killed, "ORIGINAL_READY", true).await;
        assert!(
            control(&processes, &killed, ProcessOperation::Kill)
                .await
                .accepted
        );
        assert!(
            control(&processes, &killed, ProcessOperation::Release)
                .await
                .observation
                .unwrap()
                .child_reaped
        );
        let remaining = start(&processes).await;
        wait_output(&processes, &remaining, "ORIGINAL_READY", true).await;
        let child = processes.0.lock().unwrap().get(&remaining).unwrap().clone();
        processes.close().await.unwrap();
        assert!(child.observe(None).unwrap().child_reaped);
        assert!(matches!(
            processes
                .control(
                    ProcessControl {
                        process: remaining,
                        operation: ProcessOperation::Inspect
                    },
                    CancellationToken::new(),
                    &|| true,
                )
                .await,
            Err(EnvironmentError::Stale)
        ));
    }

    #[tokio::test]
    async fn child_exit_can_be_observed_before_an_independent_stream_closes() {
        // A controlled pipe stands in for one still held open after the child is reaped.
        let (mut writer, reader) = tokio::io::duplex(32);
        let process = Arc::new(Process::new(None));
        let pump = tokio::spawn(pump(process.clone(), reader, true));
        let processes = Processes(Mutex::new(BTreeMap::from([(
            "fixture".into(),
            process.clone(),
        )])));
        process.publish_exit(Some(NativeExit {
            success: true,
            code: Some(0),
            signal: None,
            signal_name: None,
            phase: None,
            termination_reason: None,
        }));
        let wait = || ProcessOperation::Wait {
            stdout_offset: 0,
            stderr_offset: 0,
            max_bytes: 32,
            wait: Duration::ZERO,
        };
        let early = control(&processes, "fixture", wait())
            .await
            .observation
            .unwrap();
        assert!(early.exit.is_some() && early.child_reaped && !early.settled);
        assert!(!early.stdout.unwrap().observation_closed);
        writer.write_all(b"tail").await.unwrap();
        drop(writer);
        pump.await.unwrap();
        let late = control(&processes, "fixture", wait())
            .await
            .observation
            .unwrap();
        let page = late.stdout.unwrap();
        assert_eq!(page.text, "tail");
        assert!(page.observation_closed && page.eof);
        assert!(!late.stderr.unwrap().observation_closed);
        assert_eq!(late.process_tree_cleanup, ProcessTreeCleanup::Unverified);
        // A deadline races with an already-published EOF; its cleanup does not revoke EOF.
        let finishing = tokio::spawn(std::future::pending());
        drain(&process, tokio::time::Instant::now(), finishing, true).await;
        let settled = control(&processes, "fixture", wait())
            .await
            .observation
            .unwrap();
        assert!(settled.stdout.unwrap().eof);
    }

    #[tokio::test]
    async fn native_shell_uses_the_host_executable_and_an_explicit_cwd() {
        let processes = Processes::default();
        #[cfg(unix)]
        let (executable, argv) = (PathBuf::from("/bin/sh"), vec!["-c".into()]);
        #[cfg(windows)]
        let (executable, argv) = (
            PathBuf::from(std::env::var_os("COMSPEC").unwrap()),
            vec!["/d".into(), "/c".into()],
        );
        let cwd = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        let (command, expected) = (
            "echo owl-native-shell; pwd -P",
            cwd.path().canonicalize().unwrap(),
        );
        #[cfg(windows)]
        let (command, expected) = ("echo owl-native-shell && cd", cwd.path().to_path_buf());
        let result = processes
            .start(
                &NativeShell { executable, argv },
                cwd.path().to_owned(),
                ShellRequest {
                    cwd: String::new(),
                    command: command.into(),
                    hard_deadline: None,
                    foreground_wait: None,
                },
                CancellationToken::new(),
                &|| true,
            )
            .await
            .unwrap();
        assert!(result.process.is_none());
        let observation = result.observation.unwrap();
        assert!(observation.exit.unwrap().success);
        let stdout = observation.stdout.unwrap().text;
        assert!(stdout.contains("owl-native-shell"));
        assert!(
            stdout
                .lines()
                .any(|line| std::path::Path::new(line) == expected)
        );
        assert!(observation.stderr.unwrap().eof);
    }
}
