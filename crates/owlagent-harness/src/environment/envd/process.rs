use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt as _, stream};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};
use tokio::time::{self, Instant};

use crate::environment::{
    Action, EffectContext, EnvironmentError, NativeExit, OutputPage, ProcessControl,
    ProcessObservation, ProcessOperation, ProcessResult, ProcessTreeCleanup, Result, ShellRequest,
    output::decode_page,
};
use owlagent_envd_client::{
    protocol::{DispatchStage, EncodedBytes, ErrorKind, ReceiptStage},
    session::{OriginalOperation, fresh_operation},
    transport::TransportError as Error,
};

use super::{
    Execution, authorize, millis, number, observation_error, request_digest, string, to_eip_path,
    unmanaged,
};

const OBSERVE_SLICE: Duration = Duration::from_millis(250);
const CLEANUP: Duration = Duration::from_secs(5);
const INITIAL_OUTPUT_BYTES: usize = 8 * 1024;

impl Execution {
    pub(super) async fn start(
        &self,
        request: ShellRequest,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<ProcessResult> {
        self.require(Action::Shell)?;
        let (profile, max_script) = self.profile.as_ref().ok_or(EnvironmentError::Unsupported)?;
        if request.command.len() as u64 > *max_script {
            return Err(EnvironmentError::Limit);
        }
        // Match the daemon's typed serialization, which omits default environment and limits.
        let mut params = json!({"context": {"operation_id": effect.operation}, "request": {
            "command": {"kind": "shell", "profile_id": profile, "script": request.command},
            "cwd": {"path": to_eip_path(self.descriptor.style, &request.cwd)?}, "keep_stdin_open": true
        }});
        if let Some(hard) = request.hard_deadline {
            if !self.descriptor.hard_deadline {
                return Err(EnvironmentError::Unsupported);
            }
            let wall = millis(hard)?;
            if hard.is_zero() || wall > self.native_limit("max_operation_duration_ms") {
                return Err(EnvironmentError::Limit);
            }
            params["request"]["limits"] = json!({"wall_time_ms": wall});
        }
        let digest = request_digest("process.start", params.clone())?;
        let original = OriginalOperation {
            id: effect.operation,
            method: "process.start",
            digest: Some(&digest),
        };
        authorize(cancel, effect)?;
        let start = match self
            .dispatch_mutation(
                effect.operation,
                cancel,
                self.session.call("process.start", params),
            )
            .await
        {
            Ok(start) => start,
            Err(error) => {
                let reason = self.mutation_error(&error, &original);
                if self.cleanup_start_error(&error, &original).await
                    || reason != EnvironmentError::UnknownEffect
                {
                    return Err(reason);
                }
                match self.session.resolve_start(&original).await {
                    Ok(start) => start,
                    Err(error) => {
                        self.cleanup_start_error(&error, &original).await;
                        let reason = self.mutation_error(&error, &original);
                        return Err(if reason == EnvironmentError::EffectFailed {
                            reason
                        } else {
                            EnvironmentError::UnknownEffect
                        });
                    }
                }
            }
        };
        self.check_receipt(&start, &original, ReceiptStage::ExecConfirmed)
            .or_else(|_| self.check_receipt(&start, &original, ReceiptStage::Completed))?;
        let native = start["process"].clone();
        let handle = string(&native, "handle")
            .map_err(|_| EnvironmentError::UnknownEffect)?
            .to_owned();
        self.check_process(&native, &handle)
            .map_err(|_| EnvironmentError::UnknownEffect)?;
        self.owned_processes
            .lock()
            .expect("owned Envd processes")
            .insert(handle.clone());
        let result = self
            .foreground_result(&handle, native, request.foreground_wait, cancel)
            .await;
        if let Err(error) = result {
            // Only clean up a handle acquired by this start, independently of the observer.
            let cleanup = self.cleanup_owned(&handle).await;
            if cleanup.is_err() {
                self.cleanup_failed();
            }
            return Err(match error {
                EnvironmentError::Cleanup => EnvironmentError::Cleanup,
                _ => EnvironmentError::UnknownEffect,
            });
        }
        result
    }

    async fn cleanup_start_error(&self, error: &Error, original: &OriginalOperation<'_>) -> bool {
        let Error::Remote(error) = error else {
            return false;
        };
        let Some((native, receipt)) = error.process.as_ref().zip(error.receipt.as_ref()) else {
            return false;
        };
        let Ok(handle) = string(native, "handle") else {
            return false;
        };
        if !self.error_matches(error, original)
            || error.dispatch_stage == DispatchStage::PreDispatch
            || receipt.stage == ReceiptStage::Accepted
            || self.session.verify_receipt(receipt, original).is_err()
            || self.check_process(native, handle).is_err()
        {
            return false;
        }
        self.owned_processes
            .lock()
            .expect("owned Envd processes")
            .insert(handle.to_owned());
        let cancel = CancellationToken::new();
        let operation = fresh_operation();
        let cleanup = self.release_known(handle, native.clone(), &cancel, unmanaged(&operation));
        if !matches!(time::timeout(CLEANUP, cleanup).await, Ok(Ok(_))) {
            self.cleanup_failed();
        }
        true
    }

    async fn foreground_result(
        &self,
        handle: &str,
        native: Value,
        wait: Option<Duration>,
        cancel: &CancellationToken,
    ) -> Result<ProcessResult> {
        let until = deadline(wait)?;
        let native = self.wait_until(handle, native, until, cancel).await?;
        let output = self.with_outputs(&native, 0, 0, INITIAL_OUTPUT_BYTES, cancel);
        let observation = if let Some(until) = until {
            match time::timeout_at(until, output).await {
                Ok(result) => result?,
                Err(_) => observation(&native),
            }
        } else {
            output.await?
        };
        let process = if observation.settled
            && observation.stdout.is_some()
            && observation.stderr.is_some()
        {
            let cleanup = CancellationToken::new();
            let operation = fresh_operation();
            let release = self.release_known(handle, native, &cleanup, unmanaged(&operation));
            if !matches!(time::timeout(CLEANUP, release).await, Ok(Ok(_))) {
                self.cleanup_failed();
            }
            None
        } else {
            Some(handle.to_owned())
        };
        Ok(ProcessResult {
            process,
            observation: Some(observation),
            accepted: true,
        })
    }

    pub(super) async fn control(
        &self,
        request: ProcessControl,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<ProcessResult> {
        let ProcessControl {
            process: handle,
            operation,
        } = request;
        let (accepted, observation) = match operation {
            ProcessOperation::Inspect => {
                self.require(Action::Inspect)?;
                (
                    true,
                    Some(observation(&self.inspect(&handle, cancel).await?)),
                )
            }
            ProcessOperation::Wait {
                stdout_offset,
                stderr_offset,
                max_bytes,
                wait,
            } => (
                true,
                Some(
                    self.wait_with_outputs(
                        &handle,
                        (stdout_offset, stderr_offset),
                        max_bytes,
                        wait,
                        cancel,
                        effect,
                    )
                    .await?,
                ),
            ),
            ProcessOperation::Input(data) => {
                self.require(Action::Input)?;
                let bytes = data.len() as u64;
                let reply = self.mutate("process.write_stdin", json!({"context": {}, "handle": handle, "data": EncodedBytes(Bytes::from(data))}), cancel, effect).await?;
                if reply["accepted_bytes"].as_u64() != Some(bytes) {
                    return Err(EnvironmentError::UnknownEffect);
                }
                (true, None)
            }
            ProcessOperation::Eof => {
                self.require(Action::Eof)?;
                let reply = self
                    .mutate(
                        "process.close_stdin",
                        json!({"context": {}, "handle": handle}),
                        cancel,
                        effect,
                    )
                    .await?;
                if reply["stdin_open"] != false {
                    return Err(EnvironmentError::UnknownEffect);
                }
                (true, None)
            }
            ProcessOperation::Kill => {
                self.require(Action::Kill)?;
                (true, Some(self.kill(&handle, cancel, effect).await?))
            }
            ProcessOperation::Interrupt | ProcessOperation::Terminate => {
                let interrupt = matches!(operation, ProcessOperation::Interrupt);
                self.require(if interrupt {
                    Action::Interrupt
                } else {
                    Action::Terminate
                })?;
                let signal = if interrupt { "interrupt" } else { "terminate" };
                let reply = self
                    .mutate(
                        "process.signal",
                        json!({"context": {}, "handle": handle, "signal": signal}),
                        cancel,
                        effect,
                    )
                    .await?;
                self.check_process(&reply["process"], &handle)
                    .map_err(|_| EnvironmentError::UnknownEffect)?;
                (
                    reply["accepted"] == true,
                    Some(observation(&reply["process"])),
                )
            }
            ProcessOperation::Release => {
                self.require(Action::Release)?;
                if !self.owns_process(&handle) {
                    return Err(EnvironmentError::Stale);
                }
                let native = self.inspect(&handle, cancel).await?;
                let terminal = self.release_known(&handle, native, cancel, effect).await?;
                (true, Some(observation(&terminal)))
            }
        };
        Ok(ProcessResult {
            process: None,
            observation,
            accepted,
        })
    }

    fn check_process(&self, native: &Value, handle: &str) -> Result<()> {
        let identity = self.session.device().identity();
        if native["device_id"] != identity.id
            || native["generation"].as_u64() != Some(identity.generation.get())
            || native["session_id"] != self.session.selector().id.as_str()
            || native["handle"] != handle
        {
            return Err(EnvironmentError::Stale);
        }
        Ok(())
    }

    async fn kill(
        &self,
        handle: &str,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<ProcessObservation> {
        let reply = self
            .mutate(
                "process.kill",
                json!({"context": {}, "handle": handle}),
                cancel,
                effect,
            )
            .await?;
        self.check_process(&reply["process"], handle)
            .map_err(|_| EnvironmentError::UnknownEffect)?;
        Ok(observation(&reply["process"]))
    }

    async fn inspect(&self, handle: &str, cancel: &CancellationToken) -> Result<Value> {
        let mut result = self
            .observe("process.inspect", json!({"handle": handle}), cancel)
            .await?;
        let native = result["process"].take();
        self.check_process(&native, handle)?;
        Ok(native)
    }

    async fn wait_with_outputs(
        &self,
        handle: &str,
        (stdout, stderr): (u64, u64),
        max_bytes: usize,
        wait: Duration,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<ProcessObservation> {
        self.require(Action::Wait)?;
        authorize(cancel, effect)?;
        let mut native = self.inspect(handle, cancel).await?;
        let initially_exited = phase_terminal(&native);
        let [stdout_closed, stderr_closed] =
            ["stdout", "stderr"].map(|lane| native["output"][lane]["producer_complete"] == true);
        let until = deadline(Some(wait))?.expect("bounded public wait");
        authorize(cancel, effect)?;
        let mut latest = self
            .with_outputs(&native, stdout, stderr, max_bytes, cancel)
            .await?;
        loop {
            if latest.settled
                || (latest.exit.is_some() && !initially_exited)
                || page_progress(latest.stdout.as_ref(), stdout_closed)
                || page_progress(latest.stderr.as_ref(), stderr_closed)
                || Instant::now() >= until
            {
                break;
            }
            // EIP process.wait observes exit/cleanup, not output progress. Inspect both
            // streams within the same wait deadline, without consuming their output.
            let pause = until.min(Instant::now() + Duration::from_millis(20));
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                () = time::sleep_until(pause) => (),
            }
            if pause == until {
                break;
            }
            let refresh = async {
                authorize(cancel, effect)?;
                let next = self.inspect(handle, cancel).await?;
                authorize(cancel, effect)?;
                latest = if next["output"] == native["output"] {
                    // An unchanged snapshot still carries new exit or cleanup evidence.
                    let mut current = observation(&next);
                    current.stdout = latest.stdout.take();
                    current.stderr = latest.stderr.take();
                    current
                } else {
                    self.with_outputs(&next, stdout, stderr, max_bytes, cancel)
                        .await?
                };
                native = next;
                Ok(())
            };
            match time::timeout_at(until, refresh).await {
                Ok(result) => result?,
                Err(_) => break,
            }
        }
        authorize(cancel, effect)?;
        Ok(latest)
    }

    async fn wait_for(
        &self,
        handle: &str,
        native: Value,
        wait: Option<Duration>,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        self.wait_until(handle, native, deadline(wait)?, cancel)
            .await
    }

    async fn wait_until(
        &self,
        handle: &str,
        mut native: Value,
        until: Option<Instant>,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        while !settled(&native) {
            let slice = until.map_or(OBSERVE_SLICE, |until| {
                OBSERVE_SLICE.min(until.saturating_duration_since(Instant::now()))
            });
            if slice.is_zero() {
                break;
            }
            let observe = self.wait_step(handle, &native, slice, cancel);
            native = if let Some(until) = until {
                match time::timeout_at(until, observe).await {
                    Ok(result) => result?,
                    Err(_) => break,
                }
            } else {
                observe.await?
            };
        }
        Ok(native)
    }

    async fn wait_step(
        &self,
        handle: &str,
        native: &Value,
        slice: Duration,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        if phase_terminal(native) && native["status"]["cleanup"] != "pending" {
            // Native exit/cleanup can precede final output observations.
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
                () = time::sleep(slice.min(Duration::from_millis(20))) => (),
            }
            return self.inspect(handle, cancel).await;
        }
        let timeout_ms = millis(slice)?.min(self.native_limit("max_operation_duration_ms"));
        let params = json!({"context": {"timeout_ms": timeout_ms}, "handle":handle,"condition":"tree_cleaned"});
        let mut result = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(EnvironmentError::Cancelled),
            reply = self.query("process.wait", params) => match reply {
                Ok(value) => value,
                Err(Error::Remote(error)) if error.kind == ErrorKind::Timeout => return self.inspect(handle, cancel).await,
                Err(error) => return Err(observation_error(error)),
            },
        };
        let native = result["process"].take();
        self.check_process(&native, handle)?;
        Ok(native)
    }

    async fn with_outputs(
        &self,
        native: &Value,
        stdout_offset: u64,
        stderr_offset: u64,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<ProcessObservation> {
        let mut observation = observation(native);
        let (stdout, stderr) = tokio::try_join!(
            self.output_page(&native["output"]["stdout"], stdout_offset, limit, cancel),
            self.output_page(&native["output"]["stderr"], stderr_offset, limit, cancel),
        )?;
        observation.stdout = Some(stdout);
        observation.stderr = Some(stderr);
        Ok(observation)
    }

    async fn output_page(
        &self,
        output: &Value,
        offset: u64,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<OutputPage> {
        let limit = limit
            .min(self.session.limits().response.saturating_sub(2048) / 4 * 3)
            .min(1_048_573);
        if limit == 0 {
            return Err(EnvironmentError::Limit);
        }
        let reference = string(output, "reference")?;
        let retained = number(output, "retained_bytes")?;
        let produced = number(output, "produced_bytes")?;
        if retained > produced {
            return Err(EnvironmentError::Io);
        }
        if offset > produced {
            return Err(EnvironmentError::InvalidOffset);
        }
        if offset > retained {
            return Ok(OutputPage {
                requested_offset: offset,
                start_offset: produced,
                next_offset: produced,
                retained_start: 0,
                observed_end: produced,
                omitted_before_bytes: produced - offset,
                decode_gap_bytes: 0,
                observation_closed: output["producer_complete"] == true,
                content_complete: false,
                eof: false,
                text: String::new(),
            });
        }
        let mut page = self
            .read_output(reference, offset, limit + 3, cancel)
            .await?;
        page.check_growth(retained, produced)?;
        // A short page can stop inside the first UTF-8 character. Only then read ahead,
        // retaining at most four bytes and never treating a short native page as EOF.
        let mut prefix = BytesMut::new();
        loop {
            let bytes = if prefix.is_empty() {
                &page.data[..]
            } else {
                &prefix[..]
            };
            let at_end = page.end == page.retained
                && (page.producer_complete || page.retained < page.produced);
            let (text, consumed, decode_gap_bytes) = decode_page(bytes, limit, at_end, true)?;
            if consumed > 0 || bytes.is_empty() || page.end == page.retained {
                return Ok(OutputPage {
                    requested_offset: offset,
                    start_offset: offset,
                    next_offset: offset + consumed as u64,
                    retained_start: 0,
                    observed_end: page.produced,
                    omitted_before_bytes: 0,
                    decode_gap_bytes,
                    observation_closed: page.producer_complete,
                    content_complete: page.content_complete,
                    eof: page.producer_complete && offset + consumed as u64 == page.retained,
                    text,
                });
            }
            let ahead = 4_usize
                .checked_sub(bytes.len())
                .filter(|need| *need > 0)
                .ok_or(EnvironmentError::Io)?;
            if prefix.is_empty() {
                prefix.extend_from_slice(&page.data);
            }
            let next = self.read_output(reference, page.end, ahead, cancel).await?;
            next.check_growth(page.retained, page.produced)?;
            prefix.extend_from_slice(&next.data);
            page = next;
        }
    }

    async fn read_output(
        &self,
        reference: &str,
        offset: u64,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<NativeOutput> {
        let mut result = self
            .observe(
                "output.read",
                json!({"reference": reference, "start_offset": offset, "max_bytes": limit}),
                cancel,
            )
            .await?;
        let data: EncodedBytes =
            serde_json::from_value(result["data"].take()).map_err(|_| EnvironmentError::Io)?;
        let info = &result["output"];
        let retained = number(info, "retained_bytes")?;
        let produced = number(info, "produced_bytes")?;
        let end = offset
            .checked_add(data.0.len() as u64)
            .ok_or(EnvironmentError::Io)?;
        if string(info, "reference")? != reference
            || retained > produced
            || number(&result, "start_offset")? != offset
            || number(&result, "next_offset")? != end
            || data.0.len() > limit
            || end > retained
            || end == offset && offset < retained
        {
            return Err(EnvironmentError::Io);
        }
        Ok(NativeOutput {
            data: data.0,
            end,
            retained,
            produced,
            producer_complete: info["producer_complete"] == true,
            content_complete: info["content_complete"] == true && retained == produced,
        })
    }

    fn owns_process(&self, handle: &str) -> bool {
        self.owned_processes
            .lock()
            .expect("owned Envd processes")
            .contains(handle)
    }

    async fn cleanup_owned(&self, handle: &str) -> Result<Value> {
        if !self.owns_process(handle) {
            return Err(EnvironmentError::Stale);
        }
        let cancel = CancellationToken::new();
        let id = fresh_operation();
        let cleanup = async {
            let native = self.inspect(handle, &cancel).await?;
            self.release_known(handle, native, &cancel, unmanaged(&id))
                .await
        };
        time::timeout(CLEANUP, cleanup)
            .await
            .map_err(|_| EnvironmentError::Cleanup)?
    }

    pub(super) async fn release_owned(&self, handle: &str) -> Result<ProcessResult> {
        let native = self.cleanup_owned(handle).await?;
        Ok(ProcessResult {
            process: None,
            observation: Some(observation(&native)),
            accepted: true,
        })
    }

    pub(super) async fn drain_processes(&self) -> Result<()> {
        let handles = self
            .owned_processes
            .lock()
            .expect("owned Envd processes")
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let cleanup = stream::iter(handles)
            .map(|handle| async move { self.cleanup_owned(&handle).await })
            .buffer_unordered(4)
            .fold(true, |confirmed, result| async move {
                confirmed && result.is_ok()
            });
        if matches!(time::timeout(CLEANUP, cleanup).await, Ok(true)) {
            Ok(())
        } else {
            Err(EnvironmentError::Cleanup)
        }
    }

    async fn release_known(
        &self,
        handle: &str,
        mut native: Value,
        cancel: &CancellationToken,
        effect: EffectContext<'_>,
    ) -> Result<Value> {
        if !self.owns_process(handle) {
            return Err(EnvironmentError::Cleanup);
        }
        if !settled(&native) {
            if !phase_terminal(&native) {
                let authorized = effect.authorized;
                let kill = EffectContext {
                    operation: &fresh_operation(),
                    authorized,
                };
                let mut reply = self
                    .mutate(
                        "process.kill",
                        json!({"context": {}, "handle": handle}),
                        cancel,
                        kill,
                    )
                    .await
                    .map_err(|_| EnvironmentError::Cleanup)?;
                native = reply["process"].take();
                self.check_process(&native, handle)
                    .map_err(|_| EnvironmentError::Cleanup)?;
            }
            native = self
                .wait_for(handle, native, Some(CLEANUP), cancel)
                .await
                .map_err(|_| EnvironmentError::Cleanup)?;
        }
        if !settled(&native)
            || !matches!(
                native["status"]["cleanup"].as_str(),
                Some("complete" | "residual_confined")
            )
        {
            return Err(EnvironmentError::Cleanup);
        }
        let output = &native["output"];
        let refs = [
            string(&output["stdout"], "reference")?,
            string(&output["stderr"], "reference")?,
        ];
        if refs[0] == refs[1] {
            return Err(EnvironmentError::Cleanup);
        }
        authorize(cancel, effect)?;
        if !self
            .owned_processes
            .lock()
            .expect("owned Envd processes")
            .remove(handle)
        {
            return Err(EnvironmentError::Cleanup);
        }
        let cleanup = CancellationToken::new();
        let release = self.mutate(
            "process.release",
            json!({"context": {}, "handle": handle}),
            cancel,
            effect,
        );
        let stdout_id = fresh_operation();
        let stderr_id = fresh_operation();
        let stdout = self.mutate(
            "output.release",
            json!({"context": {}, "reference": refs[0]}),
            &cleanup,
            unmanaged(&stdout_id),
        );
        let stderr = self.mutate(
            "output.release",
            json!({"context": {}, "reference": refs[1]}),
            &cleanup,
            unmanaged(&stderr_id),
        );
        // The daemon detaches both output references when the process is released.
        let release = time::timeout(Duration::from_secs(2), release)
            .await
            .unwrap_or(Err(EnvironmentError::Cleanup));
        let (stdout, stderr) = tokio::join!(stdout, stderr);
        if ![release, stdout, stderr]
            .into_iter()
            .all(|result| result.is_ok_and(|value| value["released"] == true))
        {
            self.cleanup_failed();
            return Err(EnvironmentError::Cleanup);
        }
        Ok(native)
    }
}

struct NativeOutput {
    data: Bytes,
    end: u64,
    retained: u64,
    produced: u64,
    producer_complete: bool,
    content_complete: bool,
}

impl NativeOutput {
    fn check_growth(&self, retained: u64, produced: u64) -> Result<()> {
        if self.retained < retained || self.produced < produced {
            return Err(EnvironmentError::Io);
        }
        Ok(())
    }
}

fn deadline(wait: Option<Duration>) -> Result<Option<Instant>> {
    wait.map(|wait| {
        Instant::now()
            .checked_add(wait)
            .ok_or(EnvironmentError::Limit)
    })
    .transpose()
}

fn page_progress(page: Option<&OutputPage>, initially_closed: bool) -> bool {
    page.is_some_and(|page| {
        page.next_offset != page.requested_offset || (page.observation_closed && !initially_closed)
    })
}

fn phase_terminal(native: &Value) -> bool {
    matches!(
        native["status"]["phase"].as_str(),
        Some("exited" | "signaled" | "timed_out" | "cancelled" | "failed")
    )
}

fn settled(native: &Value) -> bool {
    phase_terminal(native)
        && native["status"]["cleanup"] != "pending"
        && native["output"]["stdout"]["producer_complete"] == true
        && native["output"]["stderr"]["producer_complete"] == true
}

fn observation(native: &Value) -> ProcessObservation {
    let status = &native["status"];
    let code = status["exit_code"]
        .as_i64()
        .and_then(|code| i32::try_from(code).ok());
    let exited = phase_terminal(native) && (code.is_some() || !status["signal"].is_null());
    let exit = phase_terminal(native).then(|| NativeExit {
        success: code == Some(0) && status["phase"] == "exited",
        code,
        signal: None,
        signal_name: status["signal"].as_str().map(str::to_owned),
        phase: status["phase"].as_str().map(str::to_owned),
        termination_reason: status["termination_reason"].as_str().map(str::to_owned),
    });
    let process_tree_cleanup = match status["cleanup"].as_str() {
        Some("complete") => ProcessTreeCleanup::Verified,
        Some("failed" | "residual_confined") => ProcessTreeCleanup::Unverified,
        _ => ProcessTreeCleanup::Unknown,
    };
    ProcessObservation {
        exit,
        stdout: None,
        stderr: None,
        stdin_open: native["stdin_open"] == true,
        settled: settled(native),
        child_reaped: exited,
        process_tree_cleanup,
    }
}
