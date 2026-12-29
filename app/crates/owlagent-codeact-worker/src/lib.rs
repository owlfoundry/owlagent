//! Synchronous interpreter entrypoint. Only the parent can perform host operations.
mod value;
use monty::{MontyRepl, MontyRun, ReplProgress, RunProgress};
use monty_types::{
    CallArgs, CompileOptions, ExcType, ExtFunctionResult as Answer, MontyException,
    MontyObject as Object, NameLookupResult, OsFunctionCall, PrintWriter, PrintWriterCallback,
    ResourceLimits, ResourceTracker, memory_limit_with_headroom,
};
use owlagent_protocol::worker::{
    self, Body, Catalog, Failure, Fault, Limits, Method, Mode, Rpc, Settlement,
};
use serde_json::Value;
use std::{
    borrow::Cow,
    io::{self, Write},
    process::ExitCode,
};
use value::{json, python};

type Result<T> = std::result::Result<T, Failure>;

struct Bridge {
    limit: usize,
    id: u64,
}

impl Bridge {
    fn send(&self, id: u64, body: Body) -> Result<()> {
        let frame = worker::encode(id, body, self.limit).map_err(|_| Failure::OutputLimit)?;
        let mut out = io::stdout().lock();
        out.write_all(&frame)
            .and_then(|()| out.flush())
            .map_err(|_| Failure::Script)
    }

    fn read(&self) -> Result<Rpc> {
        worker::read(io::stdin().lock(), self.limit).map_err(|_| Failure::Script)
    }

    fn call(&mut self, method: Method) -> Result<Value> {
        self.id += 1;
        self.send(self.id, Body::Request(method))?;
        match self.read()? {
            Rpc {
                id,
                body: Body::Reply { result },
                ..
            } if id == self.id => Ok(result),
            _ => Err(Failure::Script),
        }
    }

    fn function(
        &mut self,
        catalog: &Catalog,
        name: &str,
        args: &CallArgs,
        id: u32,
    ) -> Result<Answer> {
        let mut kwargs = args
            .kwargs()
            .map(|(k, v)| Ok((k.as_str().ok_or(Failure::Script)?.to_owned(), json(v, 96)?)))
            .collect::<Result<serde_json::Map<_, _>>>()?;
        let parameters: &[&str] = match name {
            "store" => &["key", "value"],
            "load" | "forget" => &["key"],
            _ => &[],
        };
        for (i, arg) in args.args().enumerate() {
            let Some(key) = parameters.get(i) else {
                return Ok(type_error());
            };
            if kwargs.insert((*key).into(), json(arg, 96)?).is_some() {
                return Ok(type_error());
            }
        }
        if let Some(tool) = catalog.functions.get(name) {
            self.call(Method::StartCall {
                monty_call_id: id,
                name: tool.clone(),
                kwargs: Value::Object(kwargs),
            })?;
            return Ok(Answer::Future(id));
        }
        if let Some(output) = catalog.outputs.get(name) {
            self.call(Method::SubmitOutput {
                name: output.clone(),
                kwargs: Value::Object(kwargs),
            })?;
            return Err(Failure::Script); // A successful submission ends the process from the host.
        }
        let key = kwargs
            .remove("key")
            .map(|v| v.as_str().map(str::to_owned).ok_or(Failure::Script))
            .transpose()?;
        let call = match name {
            "load" => Method::Load { key },
            "forget" => Method::Forget {
                key: key.ok_or(Failure::Script)?,
            },
            "store" => Method::Store {
                key: key.ok_or(Failure::Script)?,
                value: kwargs.remove("value").ok_or(Failure::Script)?,
            },
            _ => return Err(Failure::Script),
        };
        if !kwargs.is_empty() {
            return Ok(type_error());
        }
        Ok(Answer::Return(python(self.call(call)?)?))
    }

    fn os(&mut self, op: &OsFunctionCall, id: u32) -> Result<Answer> {
        match op {
            OsFunctionCall::AsyncSleep(delay) | OsFunctionCall::AsyncSystemSleep(delay) => {
                self.call(Method::StartSleep {
                    monty_call_id: id,
                    seconds: delay.as_secs_f64(),
                })?;
                Ok(Answer::Future(id))
            }
            _ => Err(Failure::Script),
        }
    }

    fn settle(&mut self, ids: &[u32]) -> Result<Vec<(u32, Answer)>> {
        let result = self.call(Method::AwaitFutures {
            monty_call_ids: ids.to_vec(),
        })?;
        let settled: Vec<Settlement> =
            serde_json::from_value(result).map_err(|_| Failure::Script)?;
        settled
            .into_iter()
            .map(|s| {
                Ok((
                    s.monty_call_id,
                    match s.outcome {
                        Ok(v) => Answer::Return(python(v)?),
                        Err(_) => Answer::Error(MontyException::new(
                            ExcType::RuntimeError,
                            Some("Host call failed".into()),
                        )),
                    },
                ))
            })
            .collect()
    }
}

fn type_error() -> Answer {
    Answer::Error(MontyException::new(
        ExcType::TypeError,
        Some("Use named arguments".into()),
    ))
}

impl PrintWriterCallback for Bridge {
    fn stdout_write(&mut self, text: Cow<'_, str>) -> std::result::Result<(), MontyException> {
        self.call(Method::Print {
            text: text.into_owned(),
        })
        .map(|_| ())
        .map_err(|_| MontyException::new(ExcType::RuntimeError, None))
    }

    fn stdout_push(&mut self, c: char) -> std::result::Result<(), MontyException> {
        self.stdout_write(Cow::Owned(c.to_string()))
    }
}

fn lookup(catalog: &Catalog, name: &str) -> NameLookupResult {
    if matches!(name, "store" | "load" | "forget")
        || catalog.functions.contains_key(name)
        || catalog.outputs.contains_key(name)
    {
        Object::function(name, None).into()
    } else {
        NameLookupResult::Undefined
    }
}

fn failure(e: &MontyException) -> Failure {
    match e.exc_type() {
        ExcType::MemoryError => Failure::MemoryLimit,
        ExcType::RecursionError => Failure::RecursionLimit,
        _ => Failure::Script,
    }
}

// Monty exposes parallel typed continuation enums, with different completion and error types.
macro_rules! drive {
    ($kind:ident,$initial:expr,$bridge:ident,$catalog:ident,$error:expr,$done:pat=>$result:expr) => {{
        let mut progress = $initial.map_err($error)?;
        loop {
            progress = match progress {
                $kind::NameLookup(call) => {
                    let answer = lookup($catalog, &call.name);
                    call.resume(answer, PrintWriter::Callback($bridge))
                }
                $kind::FunctionCall(call) => {
                    let answer = $bridge.function(
                        $catalog,
                        &call.function_name,
                        &call.args,
                        call.call_id,
                    )?;
                    call.resume(answer, PrintWriter::Callback($bridge))
                }
                $kind::OsCall(call) => {
                    let answer = $bridge.os(&call.function_call, call.call_id)?;
                    call.resume(answer, PrintWriter::Callback($bridge))
                }
                $kind::ResolveFutures(call) => {
                    let settled = $bridge.settle(call.pending_call_ids())?;
                    call.resume(settled, PrintWriter::Callback($bridge))
                }
                $done => break $result,
            }
            .map_err($error)?;
        }
    }};
}

fn validate_program(source: &str) -> Result<()> {
    if !monty::source_within_nesting_bound(source, 0) {
        return Err(Failure::Script);
    }
    let module = ruff_python_parser::parse_module(source).map_err(|_| Failure::Script)?;
    let mut mains = module
        .suite()
        .iter()
        .filter_map(|stmt| stmt.as_function_def_stmt())
        .filter(|f| f.name.as_str() == "main");
    let entry = mains.next().ok_or(Failure::Script)?;
    if mains.next().is_some()
        || !entry.is_async
        || entry.parameters.len() != 1
        || !entry
            .parameters
            .args
            .first()
            .is_some_and(|arg| arg.parameter.name.as_str() == "inputs" && arg.default.is_none())
    {
        return Err(Failure::Script);
    }
    Ok(())
}

fn evaluate(
    bridge: &mut Bridge,
    repl: &mut Option<MontyRepl>,
    tracker: &ResourceLimits,
    source: &str,
    inputs: Value,
    catalog: &Catalog,
) -> Result<Value> {
    if let Some(session) = repl.take() {
        drive!(
            ReplProgress,
            session.feed_start(source, vec![], PrintWriter::Callback(bridge)),
            bridge, catalog, |e| failure(&e.error),
            ReplProgress::Complete { repl: next, value } => {
                *repl = Some(next);
                json(value.as_ref(), 96)
            }
        )
    } else {
        validate_program(source)?;
        let run = MontyRun::new(
            format!("{source}\nawait main(__inputs)"),
            "program.py",
            vec!["__inputs".into()],
            CompileOptions::default(),
        )
        .map_err(|e| failure(&e))?;
        drive!(
            RunProgress,
            run.start(vec![python(inputs)?], ResourceTracker::new(tracker.clone()), PrintWriter::Callback(bridge)),
            bridge, catalog, |e| failure(&e),
            RunProgress::Complete(value) => json(value.as_ref(), 96)
        )
    }
}

fn arm(memory: usize) -> std::result::Result<(), &'static str> {
    let budget = memory_limit_with_headroom(Some(memory), false);
    monty_alloc::set_hard_limit(budget).or_else(|_| {
        // Monty detects the installed allocator via live bytes. Keep a nonzero
        // allocation alive when retrying on a fresh worker with an empty heap.
        let _live = std::hint::black_box(Box::new(0u8));
        monty_alloc::set_hard_limit(budget)
    })
}

fn serve() -> Result<()> {
    let mut bridge = Bridge {
        limit: 16 * 1024,
        id: 0,
    };
    let Rpc {
        id,
        body:
            Body::Request(Method::Init {
                mode,
                limits:
                    Limits {
                        memory_bytes,
                        recursion_depth,
                        wall_time,
                        frame_bytes,
                    },
            }),
        ..
    } = bridge.read()?
    else {
        return Err(Failure::Script);
    };
    arm(memory_bytes).map_err(|_| Failure::MemoryLimit)?;
    bridge.limit = frame_bytes;
    let tracker = ResourceLimits {
        max_memory: Some(memory_bytes),
        max_feed_duration: Some(wall_time),
        max_recursion_depth: recursion_depth,
        ..ResourceLimits::default()
    };
    let mut repl = (mode == Mode::Repl).then(|| {
        MontyRepl::new(
            "inline.py",
            ResourceTracker::new(tracker.clone()),
            CompileOptions::default(),
        )
    });
    bridge.send(
        id,
        Body::Reply {
            result: Value::Bool(true),
        },
    )?;
    loop {
        let Rpc {
            id,
            body:
                Body::Request(Method::Evaluate {
                    source,
                    inputs,
                    catalog,
                }),
            ..
        } = bridge.read()?
        else {
            return Err(Failure::Script);
        };
        match evaluate(&mut bridge, &mut repl, &tracker, &source, inputs, &catalog) {
            Ok(result) => bridge.send(id, Body::Reply { result })?,
            Err(message) => {
                return bridge.send(
                    id,
                    Body::Failure {
                        error: Fault {
                            code: -32000,
                            message,
                        },
                    },
                );
            }
        }
        if mode == Mode::Program {
            return Ok(());
        }
        arm(memory_bytes).map_err(|_| Failure::MemoryLimit)?;
    }
}

fn self_test() -> std::result::Result<(), String> {
    arm(100 * 1024 * 1024).map_err(|error| format!("arming hard memory limit: {error}"))?;
    let mut run = MontyRun::new(
        "6 * 7".into(),
        "self_test.py",
        vec![],
        CompileOptions::default(),
    )
    .map_err(|error| format!("compiling Monty test expression: {error}"))?;
    let result = run
        .run_no_limits(vec![])
        .map_err(|error| format!("evaluating Monty test expression: {error}"))?;
    if result == Object::int(42) {
        Ok(())
    } else {
        Err(format!(
            "Monty test expression returned {result:?} instead of 42"
        ))
    }
}

/// Enter the worker before initializing any runtime or application services.
pub fn run_stdio() -> ExitCode {
    if std::env::args_os().nth(2).as_deref() == Some(std::ffi::OsStr::new("--self-test")) {
        return match self_test() {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("CodeAct worker self-test failed: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if serve().is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[test]
fn self_test_requires_the_limited_allocator() {
    // The worker library's test binary uses the default allocator, unlike the CLI.
    assert_eq!(
        self_test().unwrap_err(),
        "arming hard memory limit: monty-alloc is not installed as the global allocator"
    );
}
