//! Prompt-scoped ACP callbacks backed by the normal pinned Environment routes.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_core::BoxFuture;
use owlagent_core::{Content, EffectDisposition, OperationId};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};

use crate::{
    environment::{
        AbsolutePath, Action, Environment, EnvironmentCall, EnvironmentError, EnvironmentFileRef,
        PathStyle,
    },
    tools::{EffectTarget, registration::ToolResult},
};

use super::{Callback, CallbackError, CallbackScope, PromptCallbacks};

const FILE_LIMIT: usize = 48 * 1024;
const TERMINAL_LIMIT: usize = 32;
const OUTPUT_LIMIT: usize = 16 * 1024;
const OUTPUT_PAGE: usize = 8192;

/// The authorized callback, mapped route, and fully resolved operation. The Host
/// correlates the gate using original request ID and prompt scope, not a pathname.
pub struct Authorization<'a> {
    pub callback: &'a Callback,
    pub action: Action,
    pub target: EffectTarget,
    /// Resolved mount roles and operation parameters. Terminal process actions
    /// include the Run-local `parameters.process_id` in this projection.
    pub operands: &'a Value,
}

pub struct Permit {
    pub operation: OperationId,
    pub current: Arc<dyn Fn() -> bool + Send + Sync>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathUse {
    Read,
    Write,
    Terminal,
}

pub trait EnvironmentHost: Send + Sync {
    fn permission(&self, callback: Callback) -> BoxFuture<'_, Option<String>>;
    /// Lexical style used by this peer. Local executable/session settings are separate.
    fn peer_path_style(&self, _scope: &CallbackScope) -> PathStyle {
        PathStyle::NATIVE
    }
    /// Map a validated peer path and exact callback use to a Host-selected mount.
    fn map_path(
        &self,
        scope: &CallbackScope,
        use_: PathUse,
        path: &str,
    ) -> Option<EnvironmentFileRef>;
    /// The trusted Host translates exactly the offered command, argv and env for
    /// its selected shell. There is no default shell quoting or env injection.
    fn terminal_command(&self, _callback: &Callback) -> Option<String> {
        None
    }
    fn authorize<'a>(&'a self, authorization: Authorization<'a>) -> BoxFuture<'a, Option<Permit>>;
    fn settle(&self, operation: OperationId, disposition: EffectDisposition) -> BoxFuture<'_, ()>;
}

struct Terminal {
    process: Option<String>,
    output: tokio::sync::Mutex<TerminalOutput>,
}

#[derive(Clone, Copy, Default)]
enum ReadState {
    #[default]
    Unfetched,
    More,
    Pending,
    End,
}

#[derive(Default)]
struct OutputStream {
    next: u64,
    observed_end: u64,
    state: ReadState,
    tail: String,
    truncated: bool,
}

impl OutputStream {
    fn ingest(&mut self, page: &Value, limit: usize) {
        let Some(next) = page["next_offset"].as_u64() else {
            return;
        };
        let advanced = next > self.next;
        self.next = next;
        self.observed_end = page["observed_end"].as_u64().unwrap_or(next);
        let closed = page["observation_closed"] == true || page["eof"] == true;
        let below_end = next < self.observed_end;
        self.state = if below_end && advanced {
            // LocalEnvironmentSource's EOF can accompany a page with more retained data.
            // Envd's EOF can fall short of the produced end after native truncation.
            ReadState::More
        } else if closed {
            ReadState::End
        } else {
            // An open stream may have bytes beyond the cursor that do not yet
            // form a decodable character. Wait at the same source offset.
            ReadState::Pending
        };
        if let Some(text) = page["text"].as_str() {
            self.tail.push_str(text);
        }
        let start = tail_start(&self.tail, limit);
        self.tail.drain(..start);
        self.truncated |= start > 0
            || page["omitted_before_bytes"].as_u64().unwrap_or(0) > 0
            || page["decode_gap_bytes"].as_u64().unwrap_or(0) > 0
            || (matches!(self.state, ReadState::End)
                && (below_end || page["content_complete"] == false));
    }
}

struct TerminalOutput {
    streams: [OutputStream; 2],
    limit: usize,
    exit: Option<Value>,
    settled: bool,
}

impl TerminalOutput {
    fn ingest(&mut self, observation: &Value) {
        for (stream, key) in self.streams.iter_mut().zip(["stdout", "stderr"]) {
            stream.ingest(&observation[key], self.limit);
        }
        if let Some(exit) = exit_status(observation) {
            self.exit = Some(exit);
        }
        self.settled = observation["settled"] == true;
    }

    fn page(&self, retained: bool) -> Value {
        let combined = format!("{}{}", self.streams[0].tail, self.streams[1].tail);
        let start = tail_start(&combined, self.limit);
        let truncated = start > 0
            || self
                .streams
                .iter()
                .any(|stream| stream.truncated || (!retained && stream.next < stream.observed_end));
        json!({"output":&combined[start..],"truncated":truncated,"exitStatus":self.exit})
    }
}

fn tail_start(text: &str, limit: usize) -> usize {
    text.ceil_char_boundary(text.len().saturating_sub(limit))
}

#[derive(Default)]
struct Terminals {
    scope: Option<CallbackScope>,
    values: BTreeMap<String, Arc<Terminal>>,
    creating: usize,
}

/// Create one callback owner per prompt. A fresh scope cannot adopt earlier
/// terminal IDs, even if the same Environment mount is reused.
pub struct EnvironmentCallbacks {
    view: Environment,
    host: Arc<dyn EnvironmentHost>,
    terminals: Mutex<Terminals>,
    // Keep original native invocation owners available to finish after transport fault.
    unsettled: Mutex<BTreeMap<OperationId, crate::environment::EnvironmentInvocation>>,
}

impl EnvironmentCallbacks {
    #[must_use]
    pub fn new(view: Environment, host: Arc<dyn EnvironmentHost>) -> Self {
        Self {
            view,
            host,
            terminals: Mutex::default(),
            unsettled: Mutex::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn terminal_process(&self, id: &str) -> Option<String> {
        self.terminals
            .lock()
            .expect("ACP terminals")
            .values
            .get(id)?
            .process
            .clone()
    }

    async fn execute(
        &self,
        callback: &Callback,
        action: Action,
        args: Value,
    ) -> Result<Value, CallbackError> {
        let mut reviewed = EnvironmentCall::decode(action, &args)
            .map_err(|error| map_error(&error))?
            .review(self.view.clone())
            .map_err(|error| map_error(&error))?;
        let cancel = CancellationToken::new();
        reviewed
            .ready(&cancel)
            .await
            .map_err(|error| map_error(&error))?;
        reviewed
            .capture_sessions()
            .map_err(|error| map_error(&error))?;
        let target = reviewed.target(format!("acp/{}", action.name()));
        let operands = reviewed.authorization_operands();
        let permit = self
            .host
            .authorize(Authorization {
                callback,
                action,
                target,
                operands: &operands,
            })
            .await
            .ok_or(CallbackError::Denied)?;
        let invocation = reviewed
            .invocation(false)
            .map_err(|error| map_error(&error))?;
        let operation = permit.operation;
        if !callback.admit() {
            self.host
                .settle(operation, EffectDisposition::NotDispatched)
                .await;
            return Err(CallbackError::Denied);
        }
        {
            let mut unsettled = self.unsettled.lock().expect("ACP environment effects");
            if unsettled.contains_key(&operation) {
                return Err(CallbackError::Unknown);
            }
            unsettled.insert(operation.clone(), invocation.clone());
        }
        let result = invocation
            .dispatch(
                reviewed,
                false,
                cancel,
                operation.clone(),
                None,
                move || (permit.current)(),
            )
            .await;
        let (result, disposition) = match result {
            ToolResult::Succeeded(Ok(content)) => {
                let value = match content.as_slice() {
                    [Content::Text(text)] => {
                        serde_json::from_str(text).map_err(|_| CallbackError::Unknown)
                    }
                    _ => Err(CallbackError::Unknown),
                };
                (
                    value,
                    EffectDisposition::Terminal {
                        outcome: owlagent_core::TerminalEffectOutcome::Succeeded,
                    },
                )
            }
            ToolResult::Failed(error)
            | ToolResult::Succeeded(Err(error))
            | ToolResult::Partial(error, _) => {
                let disposition = error.effect.unwrap_or(EffectDisposition::NotDispatched);
                (
                    Err(if disposition == EffectDisposition::UnknownEffect {
                        CallbackError::Unknown
                    } else {
                        CallbackError::Denied
                    }),
                    disposition,
                )
            }
            _ => (
                Err(CallbackError::Unknown),
                EffectDisposition::UnknownEffect,
            ),
        };
        self.host.settle(operation.clone(), disposition).await;
        self.unsettled
            .lock()
            .expect("ACP environment effects")
            .remove(&operation);
        result
    }

    fn path(
        &self,
        callback: &Callback,
        key: &str,
        use_: PathUse,
    ) -> Result<EnvironmentFileRef, CallbackError> {
        let raw = callback.params[key]
            .as_str()
            .ok_or(CallbackError::InvalidParameters)?;
        let path = AbsolutePath::parse(self.host.peer_path_style(&callback.scope), raw)
            .map_err(|_| CallbackError::InvalidParameters)?;
        self.host
            .map_path(&callback.scope, use_, &path.to_string())
            .ok_or(CallbackError::Denied)
    }

    async fn read(&self, callback: &Callback) -> Result<Value, CallbackError> {
        let path = self.path(callback, "path", PathUse::Read)?;
        let read = self
            .execute(
                callback,
                Action::Read,
                json!({"alias":path.alias,"path":path.path,"limit":FILE_LIMIT}),
            )
            .await?;
        if read["has_more"] != false {
            return Err(CallbackError::Denied);
        }
        let bytes = STANDARD
            .decode(read["base64"].as_str().ok_or(CallbackError::Unknown)?)
            .map_err(|_| CallbackError::Unknown)?;
        let content = std::str::from_utf8(&bytes).map_err(|_| CallbackError::InvalidParameters)?;
        let line = number(&callback.params, "line", 1)?;
        let limit = number(&callback.params, "limit", usize::MAX)?;
        if line == 0 {
            return Err(CallbackError::InvalidParameters);
        }
        let content = content
            .split_inclusive('\n')
            .skip(line - 1)
            .take(limit)
            .collect::<String>();
        Ok(json!({"content":content}))
    }

    async fn terminal_create(&self, callback: &Callback) -> Result<Value, CallbackError> {
        let cwd = self.path(callback, "cwd", PathUse::Terminal)?;
        let command = self
            .host
            .terminal_command(callback)
            .ok_or(CallbackError::Denied)?;
        let output_limit =
            number(&callback.params, "outputByteLimit", OUTPUT_LIMIT)?.min(OUTPUT_LIMIT);
        {
            let mut terminals = self.terminals.lock().expect("ACP terminals");
            if terminals.values.len() + terminals.creating >= TERMINAL_LIMIT {
                return Err(CallbackError::Denied);
            }
            terminals.creating += 1;
        }
        let value = self
            .execute(
                callback,
                Action::Shell,
                json!({"alias":cwd.alias,"cwd":cwd.path,"command":command}),
            )
            .await;
        let mut terminals = self.terminals.lock().expect("ACP terminals");
        terminals.creating -= 1;
        let value = value?;
        if value["accepted"] != true {
            return Err(CallbackError::Denied);
        }
        let mut output = TerminalOutput {
            streams: Default::default(),
            limit: output_limit,
            exit: None,
            settled: false,
        };
        output.ingest(&value["observation"]);
        let terminal = Arc::new(Terminal {
            process: value["process_id"].as_str().map(str::to_owned),
            output: tokio::sync::Mutex::new(output),
        });
        let terminal_id = uuid::Uuid::new_v4().to_string();
        terminals.values.insert(terminal_id.clone(), terminal);
        Ok(json!({"terminalId":terminal_id}))
    }

    async fn terminal(&self, callback: &Callback) -> Result<Value, CallbackError> {
        let terminal_id = callback.params["terminalId"]
            .as_str()
            .ok_or(CallbackError::InvalidParameters)?;
        let terminal = self
            .terminals
            .lock()
            .expect("ACP terminals")
            .values
            .get(terminal_id)
            .cloned()
            .ok_or(CallbackError::Denied)?;
        match callback.method.as_str() {
            "terminal/output" | "terminal/wait_for_exit" => {
                self.terminal_output(callback, &terminal).await
            }
            "terminal/release" | "terminal/kill" => {
                let release = callback.method == "terminal/release";
                if let Some(process) = &terminal.process {
                    let value = self
                        .execute(
                            callback,
                            if release {
                                Action::Release
                            } else {
                                Action::Kill
                            },
                            json!({"process_id":process}),
                        )
                        .await?;
                    if value["accepted"] != true {
                        return Err(CallbackError::Denied);
                    }
                }
                if release {
                    self.terminals
                        .lock()
                        .expect("ACP terminals")
                        .values
                        .remove(terminal_id);
                }
                Ok(json!({}))
            }
            _ => Err(CallbackError::Unsupported),
        }
    }
    async fn terminal_output(
        &self,
        callback: &Callback,
        terminal: &Terminal,
    ) -> Result<Value, CallbackError> {
        let wait = callback.method == "terminal/wait_for_exit";
        let mut snapshot: Option<[u64; 2]> = None;
        loop {
            // Serialize each fetch with its cursor update, but let other callbacks
            // observe the terminal between waits for a running process.
            let mut output = terminal.output.lock().await;
            let [stdout, stderr] = output.streams.each_ref().map(|stream| stream.next);
            let ready = output
                .streams
                .iter()
                .enumerate()
                .any(|(i, stream)| match stream.state {
                    ReadState::Unfetched => snapshot.is_none(),
                    ReadState::More => wait || snapshot.is_none_or(|end| stream.next < end[i]),
                    ReadState::Pending | ReadState::End => false,
                });
            let observe_live = !output.settled && (wait || snapshot.is_none());
            if let Some(process) = &terminal.process
                && (ready || observe_live)
            {
                let value = self
                    .execute(
                        callback,
                        Action::Wait,
                        json!({
                            "process_id":process, "stdout_offset":stdout, "stderr_offset":stderr,
                            "wait_ms":if wait && !ready {500} else {0}, "limit":OUTPUT_PAGE,
                        }),
                    )
                    .await?;
                if value["accepted"] != true {
                    return Err(CallbackError::Denied);
                }
                output.ingest(&value["observation"]);
                // `terminal/output` drains the first snapshot; only `wait_for_exit`
                // keeps following a live producer as its observed offsets grow.
                snapshot.get_or_insert_with(|| output.streams.each_ref().map(|s| s.observed_end));
                continue;
            }
            return if wait {
                output.exit.clone().ok_or(CallbackError::Unknown)
            } else {
                Ok(output.page(terminal.process.is_some()))
            };
        }
    }
}

impl PromptCallbacks for EnvironmentCallbacks {
    fn permission(&self, callback: Callback) -> BoxFuture<'_, Option<String>> {
        self.host.permission(callback)
    }

    fn dispatch(&self, callback: Callback) -> BoxFuture<'_, Result<Value, CallbackError>> {
        Box::pin(async move {
            {
                let mut terminals = self.terminals.lock().expect("ACP terminals");
                if terminals
                    .scope
                    .get_or_insert_with(|| callback.scope.clone())
                    != &callback.scope
                {
                    return Err(CallbackError::Denied);
                }
            }
            match callback.method.as_str() {
                "fs/read_text_file" => self.read(&callback).await,
                "fs/write_text_file" => {
                    let path = self.path(&callback, "path", PathUse::Write)?;
                    let content = callback.params["content"]
                        .as_str()
                        .filter(|text| text.len() <= FILE_LIMIT)
                        .ok_or(CallbackError::InvalidParameters)?;
                    self.execute(
                        &callback,
                        Action::Write,
                        json!({"alias":path.alias,"path":path.path,"text":content,"overwrite":true}),
                    )
                    .await?;
                    Ok(json!({}))
                }
                "terminal/create" => self.terminal_create(&callback).await,
                method if method.starts_with("terminal/") => self.terminal(&callback).await,
                _ => Err(CallbackError::Unsupported),
            }
        })
    }

    fn finish(&self, scope: &CallbackScope) -> BoxFuture<'_, Result<(), CallbackError>> {
        let scope = scope.clone();
        Box::pin(async move {
            // A dropped callback future may have started an effect. Recover its
            // native owner and report uncertainty without replaying the function.
            let pending = self
                .unsettled
                .lock()
                .expect("ACP environment effects")
                .clone();
            let mut unknown = !pending.is_empty();
            for (operation, invocation) in pending {
                self.host
                    .settle(operation.clone(), EffectDisposition::UnknownEffect)
                    .await;
                if invocation.cleanup().await {
                    self.unsettled
                        .lock()
                        .expect("ACP environment effects")
                        .remove(&operation);
                }
            }
            let terminals = self.terminals.lock().expect("ACP terminals").values.clone();
            for (id, terminal) in terminals {
                if let Some(process) = &terminal.process {
                    let callback = Callback {
                        scope: scope.clone(),
                        request_id: json!(uuid::Uuid::new_v4().to_string()),
                        method: "terminal/release".into(),
                        params: json!({"sessionId":scope.session_id,"terminalId":id}),
                        admissions: CancellationToken::new(),
                    };
                    if !self
                        .execute(&callback, Action::Release, json!({"process_id":process}))
                        .await
                        .is_ok_and(|result| result["accepted"] == true)
                    {
                        unknown = true;
                        continue;
                    }
                }
                self.terminals
                    .lock()
                    .expect("ACP terminals")
                    .values
                    .remove(&id);
            }
            if unknown {
                Err(CallbackError::Unknown)
            } else {
                Ok(())
            }
        })
    }
}

fn number(params: &Value, key: &str, default: usize) -> Result<usize, CallbackError> {
    params
        .get(key)
        .filter(|value| !value.is_null())
        .map_or(Ok(default), |value| {
            value
                .as_u64()
                .and_then(|count| usize::try_from(count).ok())
                .ok_or(CallbackError::InvalidParameters)
        })
}

fn map_error(error: &EnvironmentError) -> CallbackError {
    match error {
        EnvironmentError::Denied | EnvironmentError::Stale | EnvironmentError::Unavailable => {
            CallbackError::Denied
        }
        EnvironmentError::UnknownEffect => CallbackError::Unknown,
        EnvironmentError::Unsupported => CallbackError::Unsupported,
        _ => CallbackError::InvalidParameters,
    }
}

fn exit_status(observation: &Value) -> Option<Value> {
    let exit = observation.get("exit").filter(|exit| exit.is_object())?;
    Some(json!({"exitCode":exit["code"],"signal":exit["signal_name"]}))
}
