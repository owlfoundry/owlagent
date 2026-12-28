//! The native EIP peer drives the real Envd source, carrier, Session and Harness effect gate.
use std::{
    collections::HashSet,
    num::NonZeroU64,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize},
    },
};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use owlagent_envd_client::{
    eipd::{Frame, Kind},
    inventory::{Capabilities, METHODS},
    protocol::{EncodedBytes, decode_request, request_digest},
    session::{
        Acquire, Acquisition, AcquisitionStore, Cleanup, Device, DeviceIdentity, Recovery,
        SessionPolicy,
    },
    transport::{Config, stdio},
};
use sha2::{Digest as _, Sha256};
use tokio::{
    io::{
        AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream,
        ReadHalf, WriteHalf,
    },
    sync::Notify,
    task::JoinHandle,
};

use super::*;
use crate::environment::{
    ProcessTreeCleanup,
    envd::{EnvdAccess, EnvdConfig, EnvdEnvironmentSource, EnvdReferences},
};

const ID: &str = "envd-loopback";
const SESSION: &str = "session-a";
const CLOCK: &str = "2026-12-24T00:00:00Z";
const FRAME: usize = 131_072;
const FILE: &[u8] = b"wire bytes";
const DESKTOP_JPEG: &[u8] = include_bytes!("../fixtures/desktop.jpg");
const DESKTOP_ESF1: &[u8] = include_bytes!("../fixtures/desktop.esf1");
const RUNNING_STDOUT_BYTES: usize = 32 * 1024;
const SUCCEEDED: EffectDisposition = EffectDisposition::Terminal {
    outcome: TerminalEffectOutcome::Succeeded,
};

struct Store(Mutex<Acquisition>);

impl AcquisitionStore for Store {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let mut current = self.0.lock().unwrap();
            if *current != previous {
                return false;
            }
            *current = next;
            true
        })
    }
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Start {
    #[default]
    Terminal,
    Running,
    Lost,
    Cancelled,
    ErrorResource,
    ErrorResourceOnResolve,
    MismatchedResource,
    Contradiction,
}

#[derive(Clone, Copy)]
enum Cwd {
    Posix,
    Drive,
    Unc,
    Outside,
}

impl Cwd {
    fn layout(self) -> (PathStyle, &'static str, &'static str, &'static str) {
        match self {
            Self::Posix => (PathStyle::Posix, "/mount", "/native", "/native/default"),
            Self::Drive => (
                PathStyle::Windows,
                r"M:\mount",
                r"C:\native",
                "/C:/native/default",
            ),
            Self::Unc => (
                PathStyle::Windows,
                r"M:\mount",
                r"\\host\share\native",
                "/UNC/host/share/native/default",
            ),
            Self::Outside => (PathStyle::Posix, "/mount", "/native", "/outside"),
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Capture {
    Full,
    Truncated,
    Incomplete,
}

#[derive(Clone, Copy, PartialEq)]
enum RangeEvent {
    None,
    Grow,
    Revoke,
    PauseAttach,
}

#[derive(Clone, Copy, PartialEq)]
enum WaitPhase {
    Running,
    Exited,
    TreeCleaned,
}

#[derive(Clone, Copy)]
struct WaitStep {
    stdout_tail: &'static [u8],
    stderr_bytes: usize,
    phase: WaitPhase,
    stdout_closed: bool,
    stderr_closed: bool,
}

impl WaitStep {
    const RUNNING: Self = Self {
        stdout_tail: b"",
        stderr_bytes: 0,
        phase: WaitPhase::Running,
        stdout_closed: false,
        stderr_closed: false,
    };
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum DesktopReply {
    #[default]
    Normal,
    Lost,
    Disconnect,
    ExplicitNoScroll,
    CorruptDigest,
    WithoutZoom,
}

#[derive(Clone, Copy)]
struct Scenario {
    cwd: Cwd,
    start: Start,
    lost_commit: bool,
    revoke_on_seal: bool,
    lost_release: Option<&'static str>,
    terminal_cleanup: &'static str,
    capture: Capture,
    transfer_ceiling: usize,
    range_event: RangeEvent,
    wait_steps: &'static [WaitStep],
    desktop: DesktopReply,
}

impl Default for Scenario {
    fn default() -> Self {
        Self {
            cwd: Cwd::Posix,
            start: Start::Terminal,
            lost_commit: false,
            revoke_on_seal: false,
            lost_release: None,
            terminal_cleanup: "complete",
            capture: Capture::Full,
            transfer_ceiling: 10_000_000,
            range_event: RangeEvent::None,
            wait_steps: &[],
            desktop: DesktopReply::Normal,
        }
    }
}

impl Scenario {
    fn output(self, reference: &str, length: usize, complete: bool) -> Value {
        let mut info = output(reference, length, complete);
        if reference == "out-a" && self.capture != Capture::Full {
            info["content_complete"] = json!(false);
            if self.capture == Capture::Truncated {
                info["produced_bytes"] = json!(length + 9);
            }
        }
        info
    }

    fn process(self, running: bool, length: usize) -> Value {
        let mut process = process(running, length);
        process["output"]["stdout"] = self.output("out-a", length, !running);
        if !running {
            process["status"]["cleanup"] = json!(self.terminal_cleanup);
            if self.terminal_cleanup == "residual_confined" {
                process["status"]["phase"] = json!("signaled");
                process["status"]["signal"] = json!("terminate");
                process["status"]["termination_reason"] = json!("signal");
            }
        }
        process
    }
}

struct Wire {
    reader: BufReader<ReadHalf<DuplexStream>>,
    writer: WriteHalf<DuplexStream>,
}

impl Wire {
    async fn packet(&mut self) -> Option<(bool, Bytes)> {
        let mut length = String::new();
        if self.reader.read_line(&mut length).await.unwrap() == 0 {
            return None;
        }
        let size: usize = length
            .strip_prefix("Content-Length: ")
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let mut kind = String::new();
        let mut boundary = String::new();
        self.reader.read_line(&mut kind).await.unwrap();
        self.reader.read_line(&mut boundary).await.unwrap();
        assert_eq!(boundary, "\r\n");
        let binary = kind == "Content-Type: application/vnd.a13n.eip-data\r\n";
        assert!(binary || kind == "Content-Type: application/json; charset=utf-8\r\n");
        let mut body = vec![0; size];
        self.reader.read_exact(&mut body).await.unwrap();
        Some((binary, body.into()))
    }

    async fn send(&mut self, body: &[u8], content_type: &str) {
        self.writer
            .write_all(
                format!(
                    "Content-Length: {}\r\nContent-Type: {content_type}\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        self.writer.write_all(body).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn reply(&mut self, request: &Value, field: &str, result: Value) {
        let mut response = json!({"jsonrpc":"2.0", "id":request["id"]});
        response[field] = result;
        if let Some(session) = request.get("eip_session") {
            response["eip_session"] = session.clone();
        }
        self.send(&serde_json::to_vec(&response).unwrap(), "application/json")
            .await;
    }

    async fn frame(&mut self, from: &Frame, kind: Kind, offset: u64, payload: Bytes) {
        let frame = Frame {
            selectors: from.selectors.clone(),
            kind,
            offset,
            payload,
            reset: from.reset,
        };
        self.send(
            &frame.encode(FRAME).unwrap(),
            "application/vnd.a13n.eip-data",
        )
        .await;
    }
}

fn descriptor(settings: Scenario, session: bool) -> Value {
    let (style, _, _, path) = settings.cwd.layout();
    let mut value = json!({
        "device_id":ID, "generation":7, "path_style": style, "directory_discovery":false,
        "available_methods":METHODS.iter().map(|method| method.name).filter(|name| settings.desktop != DesktopReply::WithoutZoom || *name != "computer.zoom").collect::<Vec<_>>(),
        "lifecycle":{"idle_timeout_ms":20000},
        "boundary":{"sandbox":{"mode":"disabled"},"egress":"inherit", "privilege_gain_blocked":false,
            "backend":"native", "policy_digest":"0".repeat(64)},
        "limits":{"max_request_bytes":16384,"max_response_bytes":32768,"max_transfer_frame_bytes":FRAME,
            "max_concurrent_operations":32,"max_processes":16,"max_operation_duration_ms":30000,
            "max_output_preview_bytes":32768,"max_output_bytes_per_stream":100_000,
            "max_concurrent_file_transfers":16,"max_file_transfer_bytes":settings.transfer_ceiling,"max_file_bytes":10_000_000}
    });
    if session {
        value["session_id"] = json!(SESSION);
        value["owner_epoch"] = json!(1);
        value["working_directory"] = json!(path);
        value["system_info"] =
            json!({"os": if style == PathStyle::Posix { "linux" } else { "windows" }});
        value["shell_profiles"] = json!([{"profile_id":"fixture", "display_name":"Fixture", "max_script_bytes":8192, "supports_login_mode":false}]);
        value["execution_features"] = json!({"process_count_limit":false,"memory_bytes_limit":false,
            "cpu_time_limit":false,"signal_interrupt":true,"signal_terminate":true});
    } else {
        value["default_working_directory"] = json!(path);
    }
    value
}

fn proof(request: &Value, outcome: &str, stage: &str) -> Value {
    let method = request["method"].as_str().unwrap();
    // Vectors use the daemon's typed defaults and canonical JSON from upstream 583ebb8e.
    let pinned = match method {
        "process.start"
            if request["params"]["request"]["command"]["script"] == "canonical start" =>
        {
            Some(if request["params"]["request"].get("limits").is_some() {
                "c97d42f451ca2fe7c2f9c08e719d6616401e5cc2e7add5261eadf66a4ced641a"
            } else {
                "fe581aa60133b9e47006182bb8719646ce7b571bf68d42c790316502664aa46d"
            })
        }
        "file.commit_writer" => {
            Some("d7aa55f56a8313ba830a94ffde564406a8b2ab483808b3648ea000fdf4176fdc")
        }
        "computer.click" => {
            Some("ab11adb4de9bd5eef4614a01c24a76ea0f94e112f21cdfcc9acfad6419c8f51c")
        }
        "process.signal" if request["params"]["signal"] == "interrupt" => {
            Some("74b8643e1d95a7cb144cd6de7dfa06b6f2d2106d651a9af0f865723408c6d8a4")
        }
        _ => None,
    };
    let digest = pinned.map_or_else(
        || request_digest(method, request["params"].clone()).unwrap(),
        str::to_owned,
    );
    json!({"device_id":ID,"generation":7,"session_id":SESSION,"method":method,
        "operation_id":request["params"]["context"]["operation_id"],"request_digest":digest,
        "outcome":outcome,"stage":stage,"observed_at":CLOCK})
}

fn file_info(path: &Value) -> Value {
    json!({"kind":"file","path":path,"size_bytes":FILE.len()})
}

fn output(reference: &str, length: usize, complete: bool) -> Value {
    json!({"reference":reference,"producer_complete":complete,"content_complete":complete,
        "produced_bytes":length,"retained_bytes":length})
}

fn process(running: bool, length: usize) -> Value {
    json!({"handle":"process-a","device_id":ID,"generation":7,"session_id":SESSION,
        "stdin_open":running,"status":if running { json!({"phase":"running","cleanup":"pending"}) }
            else { json!({"phase":"timed_out","termination_reason":"timeout","cleanup":"complete"}) },
        "output":{"stdout":output("out-a",length,!running),"stderr":output("err-a",0,!running)}})
}

#[allow(
    clippy::too_many_lines,
    reason = "one auditable wire transcript for both frame classes"
)]
async fn serve(
    mut wire: Wire,
    settings: Scenario,
    observed: Arc<Mutex<Vec<Value>>>,
    allowed: Arc<AtomicBool>,
    started: Arc<Notify>,
) {
    let mut start_request = Value::Null;
    let mut commit = Value::Null;
    let mut desktop_input = Value::Null;
    let mut running = settings.start == Start::Running;
    let length = if running { RUNNING_STDOUT_BYTES } else { 3 };
    let mut reader = 0;
    let mut range: &[u8] = FILE;
    let mut inspections = 0;
    let mut wait_step = WaitStep::RUNNING;
    let mut reset = 0;
    let mut uploaded = Vec::new();
    let mut writer_path = Value::Null;
    let mut process_released = false;
    while let Some((binary, data)) = wire.packet().await {
        if binary {
            let frame = Frame::decode(&data, FRAME).unwrap();
            assert_eq!(frame.selectors.session(), SESSION);
            let writer = frame.selectors.handle() == "writer-a";
            match frame.kind {
                Kind::Attach if !writer && settings.range_event == RangeEvent::PauseAttach => {
                    observed
                        .lock()
                        .unwrap()
                        .push(json!({"method":"reader_attach"}));
                    started.notify_one();
                }
                Kind::Attach => {
                    wire.frame(&frame, Kind::Attached, 0, Bytes::new()).await;
                    if !writer {
                        if range.is_empty() {
                            wire.frame(&frame, Kind::End, 0, Bytes::new()).await;
                        } else {
                            wire.frame(&frame, Kind::Chunk, 0, Bytes::from_static(range))
                                .await;
                        }
                    }
                }
                Kind::Chunk if writer => {
                    assert_eq!(frame.offset, uploaded.len() as u64);
                    uploaded.extend_from_slice(&frame.payload);
                    wire.frame(&frame, Kind::Credit, uploaded.len() as u64, Bytes::new())
                        .await;
                }
                Kind::Credit if !writer => {
                    wire.frame(&frame, Kind::End, range.len() as u64, Bytes::new())
                        .await;
                }
                Kind::End if writer => {
                    if settings.revoke_on_seal {
                        allowed.store(false, SeqCst);
                    }
                    wire.frame(&frame, Kind::EndAck, frame.offset, Bytes::new())
                        .await;
                }
                Kind::Reset => {
                    reset += 1;
                    observed
                        .lock()
                        .unwrap()
                        .push(json!({"method":"reset","count":reset,"writer":writer}));
                    tokio::task::yield_now().await;
                    wire.frame(&frame, Kind::Reset, frame.offset, Bytes::new())
                        .await;
                }
                kind => panic!("unexpected wire frame {kind:?}"),
            }
            continue;
        }
        decode_request(&data, 1 << 20).unwrap();
        let request: Value = serde_json::from_slice(&data).unwrap();
        let method = request["method"].as_str().unwrap();
        let p = &request["params"];
        if !matches!(method, "initialize" | "session.open") {
            assert_eq!(request["eip_session"], SESSION);
            assert_eq!(request["eip_owner_epoch"], 1);
        }
        observed.lock().unwrap().push(request.clone());
        let result = match method {
            "initialize" => {
                json!({"server":{"name":"a13n-envd","version":"1.1.0"},"descriptor":descriptor(settings,false)})
            }
            "session.open" => json!({"descriptor":descriptor(settings,true)}),
            "environment.readiness" => {
                json!({"ready":true,"device_id":ID,"generation":7,"session_id":SESSION})
            }
            "session.keepalive" => json!({"alive":true}),
            "session.detach" => json!({"detached":true}),
            "file.stat" => json!({"info":file_info(&p["path"])}),
            "computer.describe" => {
                let mut description = json!({"targets":[],"observe_ready":true,"input_ready":true});
                if settings.desktop == DesktopReply::ExplicitNoScroll {
                    description["scroll_units"] = json!([]);
                }
                description
            }
            "computer.observe" => {
                assert_eq!(p["target_id"], "display-a");
                range = DESKTOP_JPEG;
                json!({"reader":"observation-reader","size_bytes":range.len(),"expires_at":CLOCK,
                    "observation":{"observation_id":"native-observation","target_id":"display-a","width":20,"height":10,"mime_type":"image/jpeg","captured_at":CLOCK}})
            }
            "computer.zoom" => {
                assert_eq!(p["observation_id"], "native-observation");
                range = DESKTOP_JPEG;
                json!({"reader":"zoom-reader","size_bytes":range.len(),"expires_at":CLOCK,
                    "image":{"source_observation_id":"native-observation","target_id":"display-a","source_width":20,"source_height":10,"image_width":20,"image_height":10,"region":p["region"],"mime_type":"image/jpeg","captured_at":CLOCK}})
            }
            "computer.close_observation" => {
                assert!(matches!(
                    p["reader"].as_str(),
                    Some("observation-reader" | "zoom-reader")
                ));
                let digest = if settings.desktop == DesktopReply::CorruptDigest {
                    "0".repeat(64)
                } else {
                    hex::encode(Sha256::digest(range))
                };
                json!({"completion":{"produced_bytes":range.len(),"digest":{"algorithm":"sha256","value":digest}}})
            }
            "computer.open_screen_stream" => {
                assert_eq!(p["target_id"], "display-a");
                range = DESKTOP_ESF1;
                json!({"reader":"screen-reader","target_id":"display-a","display_width":200,"display_height":100,"mime_type":"image/jpeg"})
            }
            "computer.close_screen_stream" => {
                assert_eq!(p["reader"], "screen-reader");
                json!({"closed":true})
            }
            "computer.click" => {
                assert_eq!(p["observation_id"], "native-observation");
                assert_eq!(p["point"], json!({"x":3,"y":2}));
                assert!(p.get("count").is_none());
                desktop_input = request.clone();
                match settings.desktop {
                    DesktopReply::Disconnect => return,
                    DesktopReply::Lost => continue,
                    _ => (),
                }
                json!({"receipt":proof(&request,"succeeded","completed"),"effect":"executed","input_cleanup_complete":true})
            }
            "file.open_reader" => {
                reader += 1;
                let contents = if reader > 1 && settings.range_event == RangeEvent::Grow {
                    &b"wire bytes!"[..]
                } else {
                    FILE
                };
                let offset = usize::try_from(p["byte_range"]["offset"].as_u64().unwrap())
                    .unwrap()
                    .min(contents.len());
                let limit = usize::try_from(p["byte_range"]["length"].as_u64().unwrap()).unwrap();
                assert!(limit <= settings.transfer_ceiling);
                range = &contents[offset..offset.saturating_add(limit).min(contents.len())];
                let mut info = file_info(&p["path"]);
                info["size_bytes"] = json!(contents.len());
                json!({"reader":format!("reader-{reader}"),"info":info,"expires_at":CLOCK})
            }
            "file.close_reader" => {
                if settings.range_event == RangeEvent::Revoke {
                    allowed.store(false, SeqCst);
                }
                json!({"completion":{"produced_bytes":range.len(),"digest":{"algorithm":"sha256","value":hex::encode(Sha256::digest(range))}}})
            }
            "file.search" => {
                let root = p["root"]["path"].as_str().unwrap();
                json!({"offset":p["offset"],"has_more":false,"omitted_unrepresentable_entries":0,
                    "matches":[{"path":{"path":format!("{root}/file")},"line_number":1,"preview":"ééx","preview_truncated":false}]})
            }
            "file.list" => {
                let root = p["path"]["path"].as_str().unwrap();
                json!({"offset":p["offset"],"has_more":false,"omitted_unrepresentable_entries":0,
                    "entries":[{"relative_path":"file","info":file_info(&json!({"path":format!("{root}/file")}))}]})
            }
            "file.open_writer" => {
                writer_path = p["path"].clone();
                json!({"writer":"writer-a","max_transfer_bytes":100,"expires_at":CLOCK})
            }
            "file.commit_writer" => {
                commit = request.clone();
                assert_eq!(uploaded, b"written");
                assert_eq!(
                    p["transfer_digest"]["value"],
                    hex::encode(Sha256::digest(&uploaded))
                );
                if settings.lost_commit {
                    continue;
                }
                json!({"info":file_info(&writer_path),"transferred_bytes":uploaded.len(),"transfer_digest":p["transfer_digest"],"receipt":proof(&request,"succeeded","completed")})
            }
            "process.start" => {
                start_request = request.clone();
                started.notify_one();
                match settings.start {
                    Start::Lost | Start::Cancelled | Start::ErrorResourceOnResolve => continue,
                    Start::ErrorResource | Start::MismatchedResource => {
                        send_start_error(
                            &mut wire,
                            &request,
                            &start_request,
                            length,
                            settings.start == Start::MismatchedResource,
                        )
                        .await;
                        continue;
                    }
                    Start::Contradiction => {
                        wire.reply(&request, "error", json!({"code":-32041,"message":"conflict",
                            "data":{"error_type":"cancelled","dispatch_stage":"pre_dispatch","retry_hint":"never",
                                "receipt":proof(&start_request,"cancelled","dispatched")}})).await;
                        continue;
                    }
                    _ => (),
                }
                json!({"process":settings.process(running,length),"receipt":proof(&request,"succeeded","exec_confirmed")})
            }
            "operation.cancel" => {
                assert_eq!(
                    p["target_operation_id"],
                    start_request["params"]["context"]["operation_id"]
                );
                wire.reply(
                    &request,
                    "result",
                    json!({"status":"cancellation_requested"}),
                )
                .await;
                send_start_error(&mut wire, &start_request, &start_request, length, false).await;
                continue;
            }
            "process.resolve_start" => {
                assert_eq!(
                    p["target_operation_id"],
                    start_request["params"]["context"]["operation_id"]
                );
                if settings.start == Start::ErrorResourceOnResolve {
                    send_start_error(&mut wire, &request, &start_request, length, false).await;
                    continue;
                }
                json!({"process":settings.process(false,length),"receipt":proof(&start_request,"succeeded","exec_confirmed")})
            }
            "receipt.get" => {
                let (original, outcome, stage) = if !desktop_input.is_null() {
                    (&desktop_input, "succeeded", "completed")
                } else if !commit.is_null() {
                    (&commit, "succeeded", "completed")
                } else if settings.start == Start::ErrorResourceOnResolve {
                    (&start_request, "cancelled", "completed")
                } else {
                    (&start_request, "succeeded", "exec_confirmed")
                };
                assert_eq!(
                    p["operation_id"],
                    original["params"]["context"]["operation_id"]
                );
                json!({"receipt":proof(original,outcome,stage)})
            }
            "process.inspect" | "process.wait" => {
                assert_eq!(p["handle"], "process-a");
                if method == "process.inspect" {
                    if let Some(step) = settings.wait_steps.get(inspections) {
                        wait_step = *step;
                    }
                    inspections += 1;
                }
                let available = length + wait_step.stdout_tail.len();
                let mut process =
                    settings.process(running && wait_step.phase == WaitPhase::Running, available);
                if running {
                    if wait_step.phase == WaitPhase::Exited {
                        process["status"]["cleanup"] = json!("pending");
                    }
                    process["output"]["stdout"] =
                        settings.output("out-a", available, wait_step.stdout_closed);
                }
                process["output"]["stderr"] = output(
                    "err-a",
                    wait_step.stderr_bytes,
                    !running || wait_step.stderr_closed,
                );
                json!({"process":process})
            }
            "process.signal" => {
                assert_eq!(p["handle"], "process-a");
                json!({"accepted":p["signal"]=="interrupt","process":settings.process(running,length),"receipt":proof(&request,"succeeded","dispatched")})
            }
            "process.kill" => {
                assert_eq!(p["handle"], "process-a");
                running = false;
                json!({"process":settings.process(false,length),"receipt":proof(&request,"succeeded","completed")})
            }
            "process.release" => {
                assert_eq!(p["handle"], "process-a");
                assert!(!running || wait_step.phase == WaitPhase::TreeCleaned);
                process_released = true;
                if settings.lost_release == Some(method) {
                    continue;
                }
                json!({"released":true,"receipt":proof(&request,"succeeded","completed")})
            }
            "output.release" => {
                assert!(process_released);
                assert!(matches!(p["reference"].as_str(), Some("out-a" | "err-a")));
                if settings.lost_release == Some(method) && p["reference"] == "out-a" {
                    continue;
                }
                json!({"released":true,"receipt":proof(&request,"succeeded","completed")})
            }
            "output.read" => {
                let reference = p["reference"].as_str().unwrap();
                let stdout = reference == "out-a";
                let (available, closed) = if stdout {
                    (
                        length + wait_step.stdout_tail.len(),
                        wait_step.stdout_closed,
                    )
                } else {
                    (wait_step.stderr_bytes, wait_step.stderr_closed)
                };
                let offset = usize::try_from(p["start_offset"].as_u64().unwrap()).unwrap();
                let len = (available - offset)
                    .min(usize::try_from(p["max_bytes"].as_u64().unwrap()).unwrap());
                let data = (offset..offset + len)
                    .map(|index| {
                        if stdout && index >= length {
                            wait_step.stdout_tail[index - length]
                        } else {
                            b'a'
                        }
                    })
                    .collect::<Vec<_>>();
                json!({"start_offset":offset,"next_offset":offset+len,"data":EncodedBytes(Bytes::from(data)),"output":settings.output(reference,available,!running || closed)})
            }
            "port.inspect" => {
                json!({"observation":{"target":p["target"],"status":"listening","observed_at":CLOCK}})
            }
            other => panic!("unexpected wire method {other}"),
        };
        wire.reply(&request, "result", result).await;
    }
}

async fn send_start_error(
    wire: &mut Wire,
    request: &Value,
    original: &Value,
    length: usize,
    mismatch: bool,
) {
    let mut native = process(false, length);
    if mismatch {
        native["session_id"] = json!("sibling");
        native["handle"] = json!("sibling-process");
    }
    wire.reply(request,"error",json!({"code":-32041,"message":"cancelled","data":{"error_type":"cancelled",
        "dispatch_stage":"completed","retry_hint":"never","receipt":proof(original,"cancelled","completed"),"process":native}})).await;
}

struct Fixture {
    device: Device,
    store: Arc<Store>,
    opened: Arc<AtomicUsize>,
    allowed: Arc<AtomicBool>,
    observed: Arc<Mutex<Vec<Value>>>,
    started: Arc<Notify>,
    scenario: Scenario,
    task: JoinHandle<()>,
}

impl Fixture {
    async fn new(scenario: Scenario) -> Self {
        let (local, remote) = tokio::io::duplex(128 * 1024);
        let (read, write) = tokio::io::split(local);
        let client = stdio::bind(
            read,
            write,
            Config {
                deadline: Duration::from_millis(350),
                ..Config::default()
            },
        )
        .unwrap();
        let (read, writer) = tokio::io::split(remote);
        let wire = Wire {
            reader: BufReader::new(read),
            writer,
        };
        let observed = Arc::new(Mutex::new(Vec::new()));
        let allowed = Arc::new(AtomicBool::new(true));
        let started = Arc::new(Notify::new());
        let task = tokio::spawn(serve(
            wire,
            scenario,
            observed.clone(),
            allowed.clone(),
            started.clone(),
        ));
        let device = Device::initialize(
            client,
            DeviceIdentity {
                id: ID.into(),
                generation: NonZeroU64::new(7).unwrap(),
            },
            Capabilities::all(),
        )
        .await
        .unwrap();
        Self {
            device,
            store: Arc::new(Store(Mutex::new(Acquisition::Vacant))),
            opened: Arc::new(AtomicUsize::new(0)),
            allowed,
            observed,
            started,
            scenario,
            task,
        }
    }

    fn mount(&self, actions: &[Action], commands: bool) -> EnvironmentMount {
        self.envd_mount(actions, commands).0
    }

    fn envd_mount(
        &self,
        actions: &[Action],
        commands: bool,
    ) -> (EnvironmentMount, Arc<EnvdEnvironmentSource>) {
        self.envd_mount_with_native_paths(actions, commands, false)
    }

    fn envd_mount_with_native_paths(
        &self,
        actions: &[Action],
        commands: bool,
        discover_paths: bool,
    ) -> (EnvironmentMount, Arc<EnvdEnvironmentSource>) {
        let (style, _, root, _) = self.scenario.cwd.layout();
        let target = TargetEvidence {
            namespace: "envd".into(),
            target: ID.into(),
            generation: "7".into(),
        };
        let actions = actions.iter().copied().collect::<BTreeSet<_>>();
        let device = self.device.clone();
        let store = self.store.clone();
        let opened = self.opened.clone();
        let source = EnvdEnvironmentSource::new(
            EnvdConfig {
                descriptor: EnvironmentDescriptor {
                    target: target.clone(),
                    style: if discover_paths {
                        PathStyle::Posix
                    } else {
                        style
                    },
                    root: if discover_paths {
                        String::new()
                    } else {
                        root.into()
                    },
                    cwd: String::new(),
                    actions: actions.clone(),
                    shell_egress: EgressPolicy::Unrestricted,
                    hard_deadline: true,
                },
                policy: SessionPolicy {
                    path_style: if discover_paths {
                        ""
                    } else if style == PathStyle::Posix {
                        "posix"
                    } else {
                        "windows"
                    }
                    .into(),
                    configuration: json!({"commands":commands}),
                    required_methods: vec!["file.stat".into()],
                    check: Arc::new(|_| true),
                },
                shell_profile: Some("fixture".into()),
            },
            Arc::new(move |_, _| {
                opened.fetch_add(1, SeqCst);
                let state = store.0.lock().unwrap().clone();
                let access = EnvdAccess {
                    device: device.clone(),
                    recovery: Recovery {
                        state,
                        close: Cleanup::Detach,
                        store: store.clone(),
                    },
                    previous_owner: None,
                    references: Arc::new(|_| {
                        Ok(EnvdReferences {
                            effect_session: "gate-session".into(),
                            recovery_key: None,
                        })
                    }),
                };
                Box::pin(async move { Ok(access) })
            }),
        )
        .unwrap();
        let allowed = self.allowed.clone();
        let source = Arc::new(source);
        (
            EnvironmentMount {
                alias: "remote".into(),
                working_directory: None,
                ceiling: actions,
                binding: EnvironmentBinding {
                    target,
                    configuration_revision: "config".into(),
                    authority_revision: "auth".into(),
                    authority: Arc::new(move |_| allowed.load(SeqCst)),
                },
                source: source.clone(),
            },
            source,
        )
    }

    fn requests(&self, method: &str) -> Vec<Value> {
        self.observed
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == method)
            .cloned()
            .collect()
    }

    fn unique_operations(&self) {
        let mut ids = HashSet::new();
        for request in self.observed.lock().unwrap().iter() {
            if let Some(id) = request["params"]["context"]["operation_id"].as_str() {
                assert!(
                    ids.insert(id),
                    "duplicate operation ID for {}",
                    request["method"]
                );
            }
        }
    }

    async fn execution(&self, actions: &[Action]) -> Box<dyn EnvironmentExecution> {
        self.mount(actions, true)
            .source
            .ensure_ready(None, CancellationToken::new())
            .await
            .unwrap()
            .open(CancellationToken::new())
            .await
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn run(
    fixture: &Fixture,
    mode: PermissionMode,
    scripted: Arc<ScriptedModel>,
    actions: &[Action],
) -> (TestHost, Arc<TestExecution>, RunResult<String>) {
    let gate = Arc::new(TestExecution::default());
    let host = TestHost::new(scripted).with_execution(gate.clone(), false);
    let bindings = host
        .checkpoint_bindings()
        .0
        .replace_host_configuration(host_config())
        .with_model_reviewer(ModelToolReviewer::default())
        .bind_mounts(MountCatalog::new([fixture.mount(actions, true)], None).unwrap())
        .0;
    let run = agent(mode)
        .run(input())
        .overrides(overrides())
        .host(bindings)
        .await
        .unwrap();
    (host, gate, run)
}

#[tokio::test]
async fn loopback_lost_start_and_commit_use_original_ids_without_replaying_effects() {
    let fixture = Fixture::new(Scenario {
        start: Start::Lost,
        lost_commit: true,
        ..Scenario::default()
    })
    .await;
    let script = model([
        tool("file_read", &json!({"path":"f"})),
        tool("shell_exec", &json!({"command":"test shell"})),
        tool("file_write", &json!({"path":"written","text":"written"})),
        text("done"),
    ]);
    let (_, gate, result) = run(
        &fixture,
        PermissionMode::Allow,
        script,
        &[Action::Read, Action::Shell, Action::Write],
    )
    .await;
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(fixture.opened.load(SeqCst), 1);
    assert!(
        fixture.requests("session.open")[0]["params"]["configuration"]
            .get("working_directory")
            .is_none()
    );
    assert_eq!(
        fixture.requests("file.open_reader")[0]["params"]["path"]["path"],
        "/native/default/f"
    );
    assert_eq!(fixture.requests("file.close_reader").len(), 1);
    let start = fixture.requests("process.start");
    let commit = fixture.requests("file.commit_writer");
    assert_eq!((start.len(), commit.len()), (1, 1));
    assert_eq!(
        start[0]["params"]["request"]["cwd"]["path"],
        "/native/default"
    );
    let records = gate.gate_records();
    assert_eq!(records.len(), 3);
    for r in &records {
        assert_eq!(r.1.disposition, SUCCEEDED);
    }
    for original in [&start[0], &commit[0]] {
        let id = &original["params"]["context"]["operation_id"];
        let intent = &records
            .iter()
            .find(|(intent, _)| json!(intent.effect.operation) == *id)
            .unwrap()
            .0;
        let evidence: DurableEnvironmentEvidence =
            serde_json::from_value((*intent.effect.operands).clone()).unwrap();
        if original["method"] == "process.start" {
            assert_eq!(
                evidence.roles[0].cwd,
                Some(crate::environment::DurableOperand::Path(
                    "/native/default".into()
                ))
            );
        } else {
            assert_eq!(
                evidence.roles[0].path,
                Some(crate::environment::DurableOperand::Path(
                    "/native/default/written".into()
                ))
            );
        }
        assert_eq!(evidence.roles[0].session.as_deref(), Some("gate-session"));
        assert_eq!(
            fixture
                .requests("receipt.get")
                .iter()
                .filter(|request| request["params"]["operation_id"] == *id)
                .count(),
            1
        );
    }
    assert_eq!(fixture.requests("output.release").len(), 2);
    assert_eq!(fixture.requests("session.detach").len(), 1);
    assert_eq!(result.outcome.cleanup_issues().len(), 0);
    fixture.unique_operations();
}

#[tokio::test]
async fn loopback_revocation_after_seal_resets_candidate_without_commit() {
    let fixture = Fixture::new(Scenario {
        revoke_on_seal: true,
        ..Scenario::default()
    })
    .await;
    let script = model([
        tool("file_write", &json!({"path":"file","text":"written"})),
        text("done"),
    ]);
    let (_, gate, result) = run(&fixture, PermissionMode::Allow, script, &[Action::Write]).await;
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(fixture.requests("file.open_writer").len(), 1);
    assert_eq!(fixture.requests("reset").len(), 1);
    assert_eq!(fixture.requests("file.commit_writer"), [] as [Value; 0]);
    assert_eq!(
        gate.gate_records()[0].1.disposition,
        EffectDisposition::NotDispatched
    );
}

#[tokio::test]
async fn loopback_windows_drive_and_unc_paths_round_trip_on_any_host() {
    for cwd in [Cwd::Drive, Cwd::Unc] {
        let fixture = Fixture::new(Scenario {
            cwd,
            ..Scenario::default()
        })
        .await;
        let (owner, _) = live(
            [fixture.mount(
                &[
                    Action::Stat,
                    Action::List,
                    Action::Search,
                    Action::Read,
                    Action::Shell,
                    Action::PortInspect,
                ],
                true,
            )],
            None,
        );
        let view = owner.view();
        assert_eq!(view.outline().mounts[0].working_directory, None);
        let stat = call(view.clone(), Action::Stat, json!({"path":"File.TXT"}))
            .await
            .unwrap();
        let (_, _, _, default) = cwd.layout();
        let native = default
            .strip_prefix("/UNC/")
            .map_or_else(|| default[1..].to_string(), |unc| format!("//{unc}"));
        assert_eq!(stat["path"], format!("{native}/File.TXT"));
        let listed = call(view.clone(), Action::List, json!({})).await.unwrap();
        assert_eq!(listed["entries"][0]["path"], format!("{native}/file"));
        let search = call(
            view.clone(),
            Action::Search,
            json!({"literal":"é","line_bytes":3}),
        )
        .await
        .unwrap();
        assert_eq!(
            search["matches"][0],
            json!({"alias":"remote","path":format!("{native}/file"),"line":1,"text":"é","truncated":true})
        );
        assert_eq!(
            fixture.requests("file.search")[0]["params"]["max_line_length"],
            3
        );
        let read = call(view.clone(), Action::Read, json!({"path":"file"}))
            .await
            .unwrap();
        assert!(read.to_string().contains("d2lyZSBieXRlcw"));
        let shell = call(
            view.clone(),
            Action::Shell,
            json!({"command":"echo hi","cwd":format!("{}/override", native.rsplit_once('/').unwrap().0)}),
        )
        .await
        .unwrap();
        assert_eq!(
            shell["observation"]["exit"]["termination_reason"],
            "timeout"
        );
        let port = call(view.clone(), Action::PortInspect, json!({"port":8080}))
            .await
            .unwrap();
        assert_eq!(port["listening"], true);
        assert_eq!(
            view.outline().mounts[0].working_directory.as_deref(),
            Some(native.as_str())
        );
        close(&owner).await;
        let (_, _, _, default) = cwd.layout();
        assert_eq!(
            fixture.requests("file.stat")[0]["params"]["path"]["path"],
            format!("{default}/File.TXT")
        );
        let base = default.rsplit_once('/').unwrap().0;
        assert_eq!(
            fixture.requests("process.start")[0]["params"]["request"]["cwd"]["path"],
            format!("{base}/override")
        );
        assert_eq!(
            fixture.requests("port.inspect")[0]["params"]["target"],
            json!({"protocol":"tcp","address":"loopback","port":8080})
        );
    }
}

#[tokio::test]
async fn loopback_ask_and_review_leave_unknown_defaults_inert_until_authorized() {
    let fixture = Fixture::new(Scenario::default()).await;
    let (host, gate, ask) = run(
        &fixture,
        PermissionMode::Ask,
        model([tool("file_write", &json!({"path":"file","text":"written"}))]),
        &[Action::Write],
    )
    .await;
    assert_eq!(ask.outcome.disposition(), &RunDisposition::Suspended);
    assert_eq!(fixture.opened.load(SeqCst), 0);
    assert_eq!(gate.gate_records().len(), 0);
    assert_eq!(fixture.requests("session.open"), [] as [Value; 0]);
    let cut = head(&host, &ask);
    let proposal = &cut.state().deferred.as_ref().unwrap().targets[0]
        .environment
        .as_ref()
        .unwrap()
        .roles[0];
    assert_eq!(
        proposal.path,
        Some(crate::environment::DurableOperand::Deferred {
            relative_to_working_directory: "file".into()
        })
    );

    let (mut barrier, pause) = StepBarrier::pair();
    let mut review = text(r#"{"risk":"low"}"#);
    review.insert(0, Step::Pause(pause));
    let scripted = model([
        tool("file_read", &json!({"path":"file"})),
        review,
        text("done"),
    ]);
    let ((_, _, result), ()) = tokio::join!(
        run(&fixture, PermissionMode::Review, scripted, &[Action::Read]),
        async {
            tokio::time::timeout(Duration::from_secs(5), barrier.arrived())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(fixture.opened.load(SeqCst), 0);
            assert_eq!(fixture.requests("session.open"), [] as [Value; 0]);
            assert!(barrier.release());
        }
    );
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(
        fixture.requests("file.open_reader")[0]["params"]["path"]["path"],
        "/native/default/file"
    );
}

#[tokio::test]
async fn loopback_mount_working_directory_is_independent_of_lazy_session_default() {
    let fixture = Fixture::new(Scenario::default()).await;
    let mut mount = fixture.mount(&[Action::Stat, Action::Shell], true);
    mount.working_directory = Some("/native/override".into());
    let (owner, _) = live([mount], None);
    let view = owner.view();
    assert_eq!(
        view.outline().mounts[0].working_directory.as_deref(),
        Some("/native/override")
    );
    assert_eq!(fixture.opened.load(SeqCst), 0);
    let stat = call(view.clone(), Action::Stat, json!({"path":"file"}))
        .await
        .unwrap();
    assert_eq!(stat["path"], "/native/override/file");
    call(
        view,
        Action::Shell,
        json!({"command":"literal command", "cwd":"child"}),
    )
    .await
    .unwrap();
    let starts = fixture.requests("process.start");
    let request = &starts[0]["params"]["request"];
    assert_eq!(request["cwd"]["path"], "/native/override/child");
    assert_eq!(request["command"]["script"], "literal command");
    assert_eq!(fixture.opened.load(SeqCst), 1);
    close(&owner).await;
}

#[tokio::test]
async fn loopback_range_ceiling_distinguishes_exact_fit_growth_and_revocation() {
    for range_event in [RangeEvent::None, RangeEvent::Grow, RangeEvent::Revoke] {
        let fixture = Fixture::new(Scenario {
            transfer_ceiling: FILE.len(),
            range_event,
            ..Scenario::default()
        })
        .await;
        let local = tempfile::tempdir().unwrap();
        let (owner, _) = live(
            [
                fixture.mount(&[Action::CopySource], true),
                local_mount(&local, "local"),
            ],
            None,
        );
        let result = call(
            owner.view(),
            Action::CopyDestination,
            json!({
                "src_alias":"remote", "src":"file", "dst_alias":"local", "dst":"copied",
            }),
        )
        .await;
        let requests = fixture.requests("file.open_reader");
        assert_eq!(
            requests[0]["params"]["byte_range"],
            json!({"offset":0, "length":FILE.len()})
        );
        if range_event == RangeEvent::Revoke {
            assert!(result.is_err());
            assert_eq!(requests.len(), 1);
        } else {
            assert_eq!(requests.len(), 2);
            assert_eq!(
                requests[1]["params"]["byte_range"],
                json!({"offset":FILE.len(), "length":1})
            );
            assert_eq!(fixture.requests("file.close_reader").len(), 2);
            if range_event == RangeEvent::Grow {
                assert_eq!(result, Err(EnvironmentError::Limit));
            } else {
                let change = result.unwrap();
                assert_eq!(change["destination_alias"], "local");
                assert_eq!(std::fs::read(local.path().join("copied")).unwrap(), FILE);
            }
        }
        if range_event != RangeEvent::None {
            assert!(!local.path().join("copied").exists());
        }
        close(&owner).await;
    }
}

#[tokio::test]
async fn loopback_closes_invalid_live_defaults_before_native_file_access() {
    {
        let cwd = Cwd::Outside;
        let fixture = Fixture::new(Scenario {
            cwd,
            ..Scenario::default()
        })
        .await;
        let (owner, _) = live([fixture.mount(&[Action::Stat], true)], Some("remote"));
        assert_eq!(
            call(owner.view(), Action::Stat, json!({"path":"file"})).await,
            Err(EnvironmentError::Stale)
        );
        assert_eq!(fixture.requests("session.detach").len(), 1);
        assert_eq!(fixture.requests("file.stat"), [] as [Value; 0]);
        close(&owner).await;
    }
}

#[tokio::test]
async fn loopback_commands_disabled_rejects_existing_command_session_before_attach() {
    let fixture = Fixture::new(Scenario::default()).await;
    let execution = fixture.execution(&[Action::Shell]).await;
    execution.close().await.unwrap();
    drop(execution);
    let old = fixture.store.0.lock().unwrap().clone();
    assert!(matches!(old, Acquisition::Bound(_)));
    let (owner, _) = live([fixture.mount(&[Action::Stat, Action::Shell], false)], None);
    assert!(
        !owner.view().outline().mounts[0]
            .actions
            .contains(&Action::Shell)
    );
    assert_eq!(
        call(owner.view(), Action::Stat, json!({"path":"f"})).await,
        Err(EnvironmentError::Stale)
    );
    assert_eq!(fixture.requests("session.open").len(), 1);
    assert_eq!(fixture.requests("session.attach"), [] as [Value; 0]);
    assert_eq!(fixture.requests("file.stat"), [] as [Value; 0]);
    assert!(*fixture.store.0.lock().unwrap() == old);
    close(&owner).await;
}

#[tokio::test]
async fn loopback_signal_ack_is_not_exit_and_output_eof_is_at_the_retained_tail() {
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        ..Scenario::default()
    })
    .await;
    let execution = fixture
        .execution(&[
            Action::Shell,
            Action::Interrupt,
            Action::Terminate,
            Action::Kill,
            Action::Wait,
        ])
        .await;
    let token = CancellationToken::new();
    let request = ShellRequest {
        cwd: "/native/default".into(),
        command: "long shell".into(),
        hard_deadline: None,
        foreground_wait: Some(Duration::ZERO),
    };
    let result = execution.shell(request, token.clone()).await.unwrap();
    let handle = result.process.unwrap();
    let control = |operation| {
        execution.process(
            ProcessControl {
                process: handle.clone(),
                operation,
            },
            token.clone(),
        )
    };
    for (action, accepted) in [
        (ProcessOperation::Interrupt, true),
        (ProcessOperation::Terminate, false),
    ] {
        let result = control(action).await.unwrap();
        assert_eq!(result.accepted, accepted);
        assert!(result.observation.unwrap().exit.is_none());
    }
    let terminal = control(ProcessOperation::Kill)
        .await
        .unwrap()
        .observation
        .unwrap();
    assert_eq!(terminal.process_tree_cleanup, ProcessTreeCleanup::Verified);
    let exit = terminal.exit.unwrap();
    assert_eq!(exit.phase.as_deref(), Some("timed_out"));
    assert_eq!(exit.termination_reason.as_deref(), Some("timeout"));
    assert_eq!((exit.code, exit.signal), (None, None));
    let page = |stdout_offset| {
        control(ProcessOperation::Wait {
            stdout_offset,
            stderr_offset: 0,
            max_bytes: 8192,
            wait: Duration::ZERO,
        })
    };
    let out = page(0).await.unwrap().observation.unwrap();
    let first = out.stdout.unwrap();
    assert_eq!(first.next_offset, 8192);
    assert_eq!(first.observed_end, 32768);
    assert!(!first.eof);
    assert!(out.stderr.unwrap().eof);
    assert!(
        page(24576)
            .await
            .unwrap()
            .observation
            .unwrap()
            .stdout
            .unwrap()
            .eof
    );
    assert!(matches!(
        execution
            .process_for(
                ProcessControl {
                    process: handle.clone(),
                    operation: ProcessOperation::Release
                },
                token.clone(),
                EffectContext {
                    operation: &OperationId::new("forbidden"),
                    authorized: &|| true
                }
            )
            .await,
        Err(EnvironmentError::Unsupported)
    ));
    assert!(control(ProcessOperation::Release).await.unwrap().accepted);
    assert_eq!(fixture.requests("output.release").len(), 2);
    execution.close().await.unwrap();
    fixture.unique_operations();
}

async fn start_public_wait(fixture: &Fixture) -> (Box<dyn EnvironmentExecution>, String) {
    let execution = fixture.execution(&[Action::Shell, Action::Wait]).await;
    let result = execution
        .shell(
            ShellRequest {
                cwd: "/native/default".into(),
                command: "long shell".into(),
                hard_deadline: None,
                foreground_wait: Some(Duration::ZERO),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    (execution, result.process.unwrap())
}

async fn public_wait(
    execution: &dyn EnvironmentExecution,
    handle: &str,
    stdout_offset: u64,
    wait: Duration,
) -> ProcessObservation {
    execution
        .process(
            ProcessControl {
                process: handle.to_owned(),
                operation: ProcessOperation::Wait {
                    stdout_offset,
                    stderr_offset: 0,
                    max_bytes: 8192,
                    wait,
                },
            },
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .observation
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn loopback_public_wait_returns_new_stderr_while_the_process_is_running() {
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        wait_steps: &[
            WaitStep::RUNNING,
            WaitStep {
                stderr_bytes: 1,
                ..WaitStep::RUNNING
            },
        ],
        ..Scenario::default()
    })
    .await;
    let (execution, handle) = start_public_wait(&fixture).await;
    let waited = public_wait(
        &*execution,
        &handle,
        RUNNING_STDOUT_BYTES as u64,
        Duration::from_secs(5),
    )
    .await;
    assert!(waited.exit.is_none());
    assert_eq!(waited.stderr.unwrap().next_offset, 1);
    assert_eq!(fixture.requests("process.inspect").len(), 2);
    assert_eq!(fixture.requests("process.wait"), Vec::<Value>::new());
    execution.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn loopback_public_wait_returns_only_when_split_utf8_can_advance() {
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        wait_steps: &[
            WaitStep::RUNNING,
            WaitStep {
                stdout_tail: b"\xe2\x82",
                ..WaitStep::RUNNING
            },
            WaitStep {
                stdout_tail: b"\xe2\x82\xac",
                ..WaitStep::RUNNING
            },
        ],
        ..Scenario::default()
    })
    .await;
    let (execution, handle) = start_public_wait(&fixture).await;
    let offset = RUNNING_STDOUT_BYTES as u64;
    let waited = public_wait(&*execution, &handle, offset, Duration::from_secs(5)).await;
    let stdout = waited.stdout.unwrap();
    assert_eq!(
        (stdout.text.as_str(), stdout.next_offset),
        ("€", offset + 3)
    );
    assert!(!stdout.observation_closed);
    assert_eq!(fixture.requests("process.inspect").len(), 3);
    execution.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn loopback_public_wait_polls_and_times_out_with_an_incomplete_character() {
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        wait_steps: &[WaitStep {
            stdout_tail: b"\xe2\x82",
            ..WaitStep::RUNNING
        }],
        ..Scenario::default()
    })
    .await;
    let (execution, handle) = start_public_wait(&fixture).await;
    let offset = RUNNING_STDOUT_BYTES as u64;
    let poll = public_wait(&*execution, &handle, offset, Duration::ZERO).await;
    assert_eq!(fixture.requests("process.inspect").len(), 1);
    let wait = Duration::from_millis(65);
    let started = tokio::time::Instant::now();
    let waited = public_wait(&*execution, &handle, offset, wait).await;
    assert!(started.elapsed() >= wait);
    assert_eq!(waited, poll);
    let stdout = waited.stdout.unwrap();
    assert_eq!(stdout.next_offset, offset);
    assert_eq!(stdout.observed_end, offset + 2);
    assert_eq!(stdout.text, "");
    assert!(!stdout.observation_closed);
    execution.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn loopback_public_wait_wakes_once_per_exit_and_close_while_draining() {
    const EXITED: WaitStep = WaitStep {
        phase: WaitPhase::Exited,
        ..WaitStep::RUNNING
    };
    const DRAINED: WaitStep = WaitStep {
        stdout_tail: b"z",
        ..EXITED
    };
    const STDOUT_CLOSED: WaitStep = WaitStep {
        stdout_closed: true,
        ..DRAINED
    };
    const BOTH_CLOSED: WaitStep = WaitStep {
        stderr_closed: true,
        ..STDOUT_CLOSED
    };
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        wait_steps: &[
            WaitStep::RUNNING,
            EXITED,
            EXITED,
            EXITED,
            DRAINED,
            DRAINED,
            STDOUT_CLOSED,
            STDOUT_CLOSED,
            BOTH_CLOSED,
            BOTH_CLOSED,
            BOTH_CLOSED,
            WaitStep {
                phase: WaitPhase::TreeCleaned,
                ..BOTH_CLOSED
            },
        ],
        ..Scenario::default()
    })
    .await;
    let (execution, handle) = start_public_wait(&fixture).await;
    let observe = |offset| public_wait(&*execution, &handle, offset, Duration::from_secs(5));
    let offset = RUNNING_STDOUT_BYTES as u64;

    let exited = observe(offset).await;
    assert!(exited.exit.is_some());
    assert!(!exited.settled);
    assert_eq!(exited.stdout.unwrap().next_offset, offset);
    assert_eq!(fixture.requests("process.inspect").len(), 2);

    let drained = observe(offset).await;
    assert!(!drained.settled);
    let tail = drained.stdout.unwrap();
    assert_eq!((tail.text.as_str(), tail.next_offset), ("z", offset + 1));
    assert!(!tail.observation_closed);
    assert_eq!(fixture.requests("process.inspect").len(), 5);

    let stdout_closed = observe(offset + 1).await;
    assert!(!stdout_closed.settled);
    assert!(stdout_closed.stdout.unwrap().observation_closed);
    assert!(!stdout_closed.stderr.unwrap().observation_closed);
    assert_eq!(fixture.requests("process.inspect").len(), 7);

    let both_closed = observe(offset + 1).await;
    assert!(!both_closed.settled);
    assert!(both_closed.stderr.unwrap().observation_closed);
    assert_eq!(fixture.requests("process.inspect").len(), 9);

    let settled = observe(offset + 1).await;
    assert!(settled.settled);
    assert_eq!(fixture.requests("process.inspect").len(), 12);
    let again = observe(offset + 1).await;
    assert_eq!(again, settled);
    assert_eq!(fixture.requests("process.inspect").len(), 13);
    execution.close().await.unwrap();
}

#[tokio::test]
async fn loopback_shell_only_retirement_drains_owned_process_before_detach() {
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        ..Scenario::default()
    })
    .await;
    let (owner, controller) = live([fixture.mount(&[Action::Shell], true)], None);
    let launch = call(owner.view(), Action::Shell, json!({"command":"long shell"}))
        .await
        .unwrap();
    assert!(launch["process_id"].as_str().is_some());
    controller.unmount("remote").unwrap();
    close(&owner).await;
    let recorded = fixture.observed.lock().unwrap();
    let methods = recorded
        .iter()
        .map(|r| r["method"].as_str().unwrap())
        .filter(|name| {
            matches!(
                *name,
                "process.kill" | "process.release" | "output.release" | "session.detach"
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        methods,
        [
            "process.kill",
            "process.release",
            "output.release",
            "output.release",
            "session.detach"
        ]
    );
}

#[tokio::test]
async fn loopback_start_error_cleans_only_correlated_native_evidence() {
    for start in [
        Start::ErrorResource,
        Start::ErrorResourceOnResolve,
        Start::MismatchedResource,
        Start::Contradiction,
    ] {
        let fixture = Fixture::new(Scenario {
            start,
            ..Scenario::default()
        })
        .await;
        let script = model([
            tool("shell_exec", &json!({"command":"echo fixture"})),
            text("done"),
        ]);
        let (_, gate, result) =
            run(&fixture, PermissionMode::Allow, script, &[Action::Shell]).await;
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(fixture.requests("process.start").len(), 1);
        if start == Start::MismatchedResource {
            let released = fixture.requests("process.release");
            assert!(
                released
                    .iter()
                    .all(|req| req["params"]["handle"] != "sibling-process")
            );
        } else if start == Start::Contradiction {
            assert_eq!(fixture.requests("process.resolve_start").len(), 1);
            assert_eq!(gate.gate_records()[0].1.disposition, SUCCEEDED);
        } else {
            assert_eq!(fixture.requests("process.release").len(), 1);
            assert_eq!(fixture.requests("output.release").len(), 2);
            assert_eq!(
                gate.gate_records()[0].1.disposition,
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed
                }
            );
        }
        fixture.unique_operations();
    }
}

#[tokio::test]
async fn loopback_cancellation_targets_original_start_once_and_cleans_returned_handles() {
    let fixture = Fixture::new(Scenario {
        start: Start::Cancelled,
        ..Scenario::default()
    })
    .await;
    let execution = fixture.execution(&[Action::Shell]).await;
    let cancel = CancellationToken::new();
    let request = ShellRequest {
        cwd: "/native/default".into(),
        command: "long shell".into(),
        hard_deadline: None,
        foreground_wait: None,
    };
    let (result, ()) = tokio::join!(execution.shell(request, cancel.clone()), async {
        fixture.started.notified().await;
        cancel.cancel();
    });
    assert!(matches!(result, Err(EnvironmentError::EffectFailed)));
    let start = fixture.requests("process.start");
    let cancel = fixture.requests("operation.cancel");
    assert_eq!((start.len(), cancel.len()), (1, 1));
    assert_eq!(
        cancel[0]["params"]["target_operation_id"],
        start[0]["params"]["context"]["operation_id"]
    );
    assert_eq!(fixture.requests("process.release").len(), 1);
    assert_eq!(fixture.requests("output.release").len(), 2);
    fixture.unique_operations();
    execution.close().await.unwrap();
}

#[tokio::test]
async fn loopback_process_start_matches_independent_daemon_digest_vectors() {
    let fixture = Fixture::new(Scenario::default()).await;
    let (_, gate, result) = run(
        &fixture,
        PermissionMode::Allow,
        model([
            tool("shell_exec", &json!({"command":"canonical start"})),
            tool(
                "shell_exec",
                &json!({"command":"canonical start","execution_timeout_ms":750}),
            ),
            text("done"),
        ]),
        &[Action::Shell],
    )
    .await;
    let starts = fixture.requests("process.start");
    assert_eq!(starts.len(), 2);
    let mut expected = json!({
        "command":{"kind":"shell","profile_id":"fixture","script":"canonical start"},
        "cwd":{"path":"/native/default"},"keep_stdin_open":true
    });
    assert_eq!(starts[0]["params"]["request"], expected);
    expected["limits"] = json!({"wall_time_ms":750});
    assert_eq!(starts[1]["params"]["request"], expected);
    assert_eq!(result.outcome.cleanup_issues(), []);
    assert_eq!(fixture.requests("process.release").len(), 2);
    let records = gate.gate_records();
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|(_, result)| result.disposition == SUCCEEDED)
    );
}

#[tokio::test(start_paused = true)]
async fn loopback_retained_shell_keeps_live_default_after_run_close() {
    for (change, cwd, expected) in [
        (GateChange::None, json!({}), "/native/default"),
        (
            GateChange::None,
            json!({"cwd":"child"}),
            "/native/default/child",
        ),
        (GateChange::Replace, json!({}), "/native/default"),
        (GateChange::Revoke, json!({}), "/native/default"),
    ] {
        let fixture = Fixture::new(Scenario::default()).await;
        let mut shell = cwd;
        shell["command"] = json!("run");
        let gate = Arc::new(TestExecution::default());
        gate.fault_gate(GateFault::PauseBeforeClaim);
        let host = TestHost::new(model([tool("shell_exec", &shell), text("done")]))
            .with_execution(gate.clone(), true);
        let (bindings, controller) = host
            .checkpoint_bindings()
            .0
            .bind_mounts(MountCatalog::new([fixture.mount(&[Action::Shell], true)], None).unwrap());
        let runner = agent(PermissionMode::Allow);
        let (result, ()) = tokio::join!(Box::pin(runner.run(input()).host(bindings)), async {
            gate.wait_for_gate().await;
            match change {
                GateChange::None => (),
                GateChange::Replace => {
                    controller
                        .replace(fixture.mount(&[Action::Shell], true))
                        .unwrap();
                }
                GateChange::Revoke => fixture.allowed.store(false, SeqCst),
                GateChange::Unmount => unreachable!(),
            }
            tokio::time::advance(crate::environment::tools::FOREGROUND_WAIT).await;
        });
        let result = result.unwrap();
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(result.outcome.cleanup_issues(), []);
        assert_eq!(fixture.requests("process.start"), [] as [Value; 0]);
        assert_eq!(fixture.requests("session.detach"), [] as [Value; 0]);
        let control = retained_control(&result);
        gate.resume_gate();
        let executes = matches!(change, GateChange::None);
        let expected_status = if executes {
            ExecutionStatus::Succeeded
        } else {
            ExecutionStatus::Failed
        };
        assert_eq!(wait_execution(&gate, &control).await, expected_status);
        let starts = fixture.requests("process.start");
        assert_eq!(starts.len(), usize::from(executes));
        if let Some(start) = starts.first() {
            assert_eq!(start["params"]["request"]["cwd"]["path"], expected);
        }
        assert_eq!(
            gate.gate_records()[0].1.disposition,
            if executes {
                SUCCEEDED
            } else {
                EffectDisposition::NotDispatched
            }
        );
        assert_eq!(fixture.requests("session.detach").len(), 1);
    }
}

#[tokio::test]
async fn loopback_automatic_release_keeps_observation_and_reports_cleanup_separately() {
    for (lost_release, terminal_cleanup, released) in [
        (Some("process.release"), "complete", true),
        (Some("output.release"), "complete", true),
        (None, "residual_confined", true),
        (None, "failed", false),
    ] {
        let fixture = Fixture::new(Scenario {
            lost_release,
            terminal_cleanup,
            ..Scenario::default()
        })
        .await;
        let (host, gate, result) = run(
            &fixture,
            PermissionMode::Allow,
            model([
                tool("shell_exec", &json!({"command":"terminal shell"})),
                text("done"),
            ]),
            &[Action::Shell],
        )
        .await;
        assert_eq!(gate.gate_records()[0].1.disposition, SUCCEEDED);
        let history = serde_json::to_string(&head(&host, &result).state().history).unwrap();
        assert!(history.contains("aaa"));
        assert!(history.contains("stdout") && history.contains("stderr"));
        if terminal_cleanup == "residual_confined" {
            assert!(history.contains("unverified") && history.contains("signaled"));
            assert!(history.contains("signal_name") && history.contains("terminate"));
        } else {
            assert!(history.contains("timed_out"));
        }
        assert_eq!(
            fixture.requests("process.release").len(),
            usize::from(released)
        );
        assert_eq!(
            fixture.requests("output.release").len(),
            2 * usize::from(released)
        );
        assert_eq!(
            result.outcome.cleanup_issues().len(),
            usize::from(lost_release.is_some() || terminal_cleanup == "failed")
        );
    }
}

#[tokio::test]
async fn loopback_explicit_release_still_reports_lost_ack() {
    let fixture = Fixture::new(Scenario {
        start: Start::Running,
        lost_release: Some("process.release"),
        ..Scenario::default()
    })
    .await;
    let execution = fixture.execution(&[Action::Shell, Action::Release]).await;
    let token = CancellationToken::new();
    let handle = execution
        .shell(
            ShellRequest {
                cwd: "/native/default".into(),
                command: "run".into(),
                hard_deadline: None,
                foreground_wait: Some(Duration::ZERO),
            },
            token.clone(),
        )
        .await
        .unwrap()
        .process
        .unwrap();
    let context = EffectContext {
        operation: &OperationId::new("explicit-release"),
        authorized: &|| true,
    };
    assert!(matches!(
        execution
            .process_for(
                ProcessControl {
                    process: handle,
                    operation: ProcessOperation::Release
                },
                token,
                context
            )
            .await,
        Err(EnvironmentError::Cleanup)
    ));
    assert_eq!(fixture.requests("process.release").len(), 1);
    assert_eq!(fixture.requests("output.release").len(), 2);
    assert_eq!(execution.close().await, Err(EnvironmentError::Cleanup));
}

#[tokio::test]
async fn loopback_truncated_and_incomplete_output_reach_the_retained_tail() {
    for (capture, omitted) in [(Capture::Truncated, 9), (Capture::Incomplete, 0)] {
        let fixture = Fixture::new(Scenario {
            start: Start::Running,
            capture,
            ..Scenario::default()
        })
        .await;
        let execution = fixture
            .execution(&[Action::Shell, Action::Kill, Action::Wait])
            .await;
        let token = CancellationToken::new();
        let handle = execution
            .shell(
                ShellRequest {
                    cwd: "/native/default".into(),
                    command: "run".into(),
                    hard_deadline: None,
                    foreground_wait: Some(Duration::ZERO),
                },
                token.clone(),
            )
            .await
            .unwrap()
            .process
            .unwrap();
        let control = |operation| {
            execution.process(
                ProcessControl {
                    process: handle.clone(),
                    operation,
                },
                token.clone(),
            )
        };
        control(ProcessOperation::Kill).await.unwrap();
        for (offset, next, eof) in [
            (0, 8192, false),
            (24_576, 32_768, true),
            (32_768, 32_768, true),
        ] {
            let observation = control(ProcessOperation::Wait {
                stdout_offset: offset,
                stderr_offset: 0,
                max_bytes: 8192,
                wait: Duration::ZERO,
            })
            .await
            .unwrap()
            .observation
            .unwrap();
            let stdout = observation.stdout.unwrap();
            assert_eq!(
                (stdout.next_offset, stdout.observed_end),
                (next, 32_768 + omitted)
            );
            assert_eq!(stdout.eof, eof);
            assert!(stdout.observation_closed && !stdout.content_complete);
            assert_eq!(stdout.text.is_empty(), offset == next);
            let stderr = observation.stderr.unwrap();
            assert!(stderr.eof && stderr.content_complete && stderr.text.is_empty());
        }
        execution.close().await.unwrap();
    }
}

#[tokio::test]
async fn loopback_cancel_after_reader_attach_awaits_one_reset_and_closes_cleanly() {
    let fixture = Fixture::new(Scenario {
        range_event: RangeEvent::PauseAttach,
        ..Scenario::default()
    })
    .await;
    let execution = fixture.execution(&[Action::Read]).await;
    let cancel = CancellationToken::new();
    let (result, ()) = tokio::join!(
        execution.files(
            FileRequest {
                path: "/native/default/file".into(),
                operation: FileOperation::Read {
                    offset: 0,
                    limit: 1024
                },
            },
            cancel.clone()
        ),
        async {
            fixture.started.notified().await;
            cancel.cancel();
        }
    );
    assert!(matches!(result, Err(EnvironmentError::Cancelled)));
    assert_eq!(fixture.requests("reader_attach").len(), 1);
    let resets = fixture.requests("reset");
    assert_eq!(resets.len(), 1);
    assert_eq!(resets[0]["writer"], false);
    assert_eq!(fixture.requests("file.close_reader"), [] as [Value; 0]);
    execution.close().await.unwrap();
    assert_eq!(fixture.requests("session.detach").len(), 1);
}

#[tokio::test]
async fn loopback_native_desktop_images_and_terminal_input_proof() {
    use crate::environment::desktop::{Button, ComputerInput, InputPermit, Point, Region};

    for lost_desktop_reply in [false, true] {
        let fixture = Fixture::new(Scenario {
            desktop: if lost_desktop_reply {
                DesktopReply::Lost
            } else {
                DesktopReply::Normal
            },
            ..Scenario::default()
        })
        .await;
        let execution = fixture
            .execution(&[
                Action::ComputerObserve,
                Action::ComputerZoom,
                Action::ComputerClick,
            ])
            .await;
        let cancel = CancellationToken::new();
        let observed = execution
            .observe_computer(Some("display-a"), 1280, cancel.clone())
            .await
            .unwrap();
        assert_eq!(observed.image.jpeg, DESKTOP_JPEG);
        assert_eq!(observed.anchor.image_size, [20, 10]);
        assert_eq!(observed.anchor.native, None);
        let zoom = execution
            .zoom_computer(
                &observed.anchor,
                Region {
                    left: 0,
                    top: 0,
                    right: 20,
                    bottom: 10,
                },
                1280,
                cancel.clone(),
            )
            .await
            .unwrap();
        assert_eq!(zoom.jpeg, DESKTOP_JPEG);
        assert_eq!(fixture.requests("computer.close_observation").len(), 2);
        let operation = OperationId::new("desktop-operation");
        let input = ComputerInput::Click {
            point: Point { x: 3, y: 2 },
            button: Button::Left,
            count: 1,
        };
        let permit = InputPermit::new(|send| send());
        let receipt = execution
            .input_computer(Some(&observed.anchor), &input, &operation, permit, cancel)
            .await
            .unwrap();
        assert_eq!(receipt.receipt.operation_id, operation);
        assert_eq!(receipt.succeeded(), !lost_desktop_reply);
        assert_eq!(receipt.input_uncertain(), lost_desktop_reply);
        assert_eq!(fixture.requests("computer.click").len(), 1);
        let queries = fixture.requests("receipt.get");
        assert_eq!(queries.len(), usize::from(lost_desktop_reply));
        if let Some(query) = queries.first() {
            assert_eq!(query["params"]["operation_id"], "desktop-operation");
        }
        execution.close().await.unwrap();
        fixture.unique_operations();
    }
}

#[tokio::test]
async fn loopback_desktop_receipt_survives_exact_reattach_without_replay() {
    use owlagent_envd_client::protocol::ReceiptOutcome;

    let scenario = Scenario {
        desktop: DesktopReply::Disconnect,
        ..Scenario::default()
    };
    let fixture = Fixture::new(scenario).await;
    let (mount, source) =
        fixture.envd_mount(&[Action::ComputerObserve, Action::ComputerClick], true);
    let cancel = CancellationToken::new();
    let execution = mount
        .source
        .ensure_ready(None, cancel.clone())
        .await
        .unwrap()
        .open(cancel.clone())
        .await
        .unwrap();
    let operation = OperationId::new("disconnected-click");
    click_before_disconnect(execution.as_ref(), &operation, cancel).await;
    let mut original = fixture.requests("computer.click");
    assert_eq!(original.len(), 1);
    assert_eq!(fixture.requests("receipt.get"), [] as [Value; 0]);
    let original = original.pop().unwrap();
    let expected_digest = request_digest("computer.click", original["params"].clone()).unwrap();
    let (local, remote) = tokio::io::duplex(128 * 1024);
    let (read, write) = tokio::io::split(local);
    let client = stdio::bind(read, write, Config::default()).unwrap();
    let peer = tokio::spawn(serve_desktop_reattach(remote, scenario, original));
    let device = Device::initialize(
        client,
        fixture.device.identity().clone(),
        Capabilities::all(),
    )
    .await
    .unwrap();
    let state = fixture.store.0.lock().unwrap().clone();
    let session = device
        .acquire(
            &SessionPolicy {
                path_style: "posix".into(),
                configuration: json!({"commands":true}),
                required_methods: vec!["file.stat".into()],
                check: Arc::new(|_| true),
            },
            Recovery {
                state,
                close: Cleanup::Detach,
                store: fixture.store.clone(),
            },
            Acquire::Exact,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        source
            .reconcile_computer_receipt(&session, &operation)
            .await,
        Err(EnvironmentError::UnknownEffect)
    ));
    let receipt = source
        .reconcile_computer_receipt(&session, &operation)
        .await
        .unwrap();
    assert_eq!(receipt.operation_id, operation);
    assert_eq!(receipt.method, "computer.click");
    assert_eq!(receipt.request_digest, expected_digest);
    assert_eq!(receipt.outcome, Some(ReceiptOutcome::Succeeded));
    source
        .acknowledge_computer_cleanup(&session, &receipt)
        .unwrap();
    assert!(matches!(
        source
            .reconcile_computer_receipt(&session, &operation)
            .await,
        Err(EnvironmentError::UnknownEffect)
    ));
    session.close().await.unwrap();
    peer.await.unwrap();
    assert_eq!(fixture.requests("computer.click").len(), 1);
}

async fn click_before_disconnect(
    execution: &dyn EnvironmentExecution,
    operation: &OperationId,
    cancel: CancellationToken,
) {
    use crate::environment::desktop::{
        Button, ComputerActionResult, ComputerInput, InputPermit, Point,
    };

    let observed = execution
        .observe_computer(Some("display-a"), 1280, cancel.clone())
        .await
        .unwrap();
    let input = ComputerInput::Click {
        point: Point { x: 3, y: 2 },
        button: Button::Left,
        count: 1,
    };
    let result = execution
        .input_computer(
            Some(&observed.anchor),
            &input,
            operation,
            InputPermit::new(|send| send()),
            cancel,
        )
        .await;
    assert!(
        matches!(result, Err(EnvironmentError::UnknownEffect))
            || result
                .as_ref()
                .is_ok_and(ComputerActionResult::input_uncertain)
    );
}

async fn serve_desktop_reattach(
    remote: tokio::io::DuplexStream,
    scenario: Scenario,
    original: Value,
) {
    let (read, writer) = tokio::io::split(remote);
    let mut wire = Wire {
        reader: BufReader::new(read),
        writer,
    };
    let mut queries = 0;
    let mut attached = descriptor(scenario, true);
    attached["owner_epoch"] = json!(2);
    while let Some((false, data)) = wire.packet().await {
        decode_request(&data, 1 << 20).unwrap();
        let request: Value = serde_json::from_slice(&data).unwrap();
        let method = request["method"].as_str().unwrap();
        if method != "initialize" {
            assert_eq!(request["eip_session"], SESSION);
            assert_eq!(request["eip_owner_epoch"], 2);
        }
        let result = match method {
            "initialize" => {
                json!({"server":{"name":"a13n-envd","version":"1.1.0"},"descriptor":descriptor(scenario,false)})
            }
            "session.attach" => json!({"descriptor":attached}),
            "environment.readiness" => {
                json!({"ready":true,"device_id":ID,"generation":7,"session_id":SESSION})
            }
            "receipt.get" => {
                assert_eq!(request["params"]["operation_id"], "disconnected-click");
                let mut receipt = proof(&original, "succeeded", "completed");
                if queries == 0 {
                    receipt["request_digest"] = json!("0".repeat(64));
                }
                queries += 1;
                json!({"receipt":receipt})
            }
            "session.detach" => json!({"detached":true}),
            other => panic!("unexpected reattach request: {other}"),
        };
        wire.reply(&request, "result", result).await;
        if method == "session.detach" {
            break;
        }
    }
    assert_eq!(queries, 2);
}

#[tokio::test]
async fn loopback_desktop_distinguishes_omitted_and_empty_scroll_units() {
    use crate::environment::desktop::ScrollUnit;
    for (desktop, expected) in [
        (DesktopReply::Normal, vec![ScrollUnit::Pixels]),
        (DesktopReply::ExplicitNoScroll, vec![]),
    ] {
        let fixture = Fixture::new(Scenario {
            desktop,
            ..Scenario::default()
        })
        .await;
        let execution = fixture.execution(&[Action::ComputerDescribe]).await;
        let description = execution
            .describe_computer(CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(description.scroll_units, expected);
        execution.close().await.unwrap();
    }
}

#[tokio::test]
async fn loopback_desktop_checks_image_integrity_and_negotiated_zoom() {
    for desktop in [DesktopReply::CorruptDigest, DesktopReply::WithoutZoom] {
        let fixture = Fixture::new(Scenario {
            desktop,
            ..Scenario::default()
        })
        .await;
        let execution = fixture
            .execution(&[Action::ComputerObserve, Action::ComputerZoom])
            .await;
        let observed = execution
            .observe_computer(Some("display-a"), 1280, CancellationToken::new())
            .await;
        if desktop == DesktopReply::CorruptDigest {
            assert!(matches!(observed, Err(EnvironmentError::Io)));
        } else {
            assert!(
                !execution
                    .descriptor()
                    .actions
                    .contains(&Action::ComputerZoom)
            );
            assert!(matches!(
                execution
                    .zoom_computer(
                        &observed.unwrap().anchor,
                        crate::environment::desktop::Region {
                            left: 0,
                            top: 0,
                            right: 20,
                            bottom: 10
                        },
                        1280,
                        CancellationToken::new()
                    )
                    .await,
                Err(EnvironmentError::Unsupported)
            ));
            assert_eq!(fixture.requests("computer.zoom"), [] as [Value; 0]);
        }
        assert_eq!(fixture.requests("computer.close_observation").len(), 1);
        execution.close().await.unwrap();
    }
}

#[cfg(feature = "realtime")]
#[tokio::test]
async fn loopback_esf1_frames_close_their_original_screen_reader() {
    use crate::environment::desktop::{FrameGeometry, ScreenCapture};

    let fixture = Fixture::new(Scenario::default()).await;
    let execution = fixture.execution(&[Action::ComputerObserve]).await;
    let cancel = CancellationToken::new();
    let mut stream = execution
        .open_screen_stream(
            "display-a",
            ScreenCapture {
                max_fps: 1,
                max_long_edge: 1280,
                suppress_unchanged: true,
            },
            cancel.clone(),
        )
        .await
        .unwrap();
    let frame = stream.next(cancel).await.unwrap().unwrap();
    assert_eq!(frame.jpeg, DESKTOP_JPEG);
    assert_eq!(frame.geometry.image_size, [20, 10]);
    assert!(matches!(
        frame.geometry.evidence,
        FrameGeometry::Envd { .. }
    ));
    stream.close().await.unwrap();
    assert_eq!(
        fixture.requests("computer.close_screen_stream")[0]["params"]["reader"],
        "screen-reader"
    );
    execution.close().await.unwrap();
}

#[tokio::test]
async fn loopback_discovers_windows_paths_and_forwards_a_shallow_offset_once() {
    let fixture = Fixture::new(Scenario {
        cwd: Cwd::Drive,
        ..Scenario::default()
    })
    .await;
    let (mount, _) =
        fixture.envd_mount_with_native_paths(&[Action::Stat, Action::List], true, true);
    let (owner, _) = live([mount], None);
    let view = owner.view();
    assert_eq!(fixture.opened.load(SeqCst), 0);
    assert_eq!(view.outline().mounts[0].path_style, None);
    assert_eq!(view.outline().mounts[0].working_directory, None);
    let result = call(
        view.clone(),
        Action::List,
        json!({"path":"D:/data","offset":1024,"limit":7}),
    )
    .await
    .unwrap();
    assert_eq!(result["entries"][0]["path"], "D:/data/file");
    let requests = fixture.requests("file.list");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["params"]["offset"], 1024);
    assert_eq!(requests[0]["params"]["max_results"], 7);
    assert_eq!(
        view.outline().mounts[0].path_style,
        Some(PathStyle::Windows)
    );
    assert_eq!(
        view.outline().mounts[0].working_directory.as_deref(),
        Some("C:/native/default")
    );
    let relative = call(view, Action::Stat, json!({"path":"file"}))
        .await
        .unwrap();
    assert_eq!(relative["path"], "C:/native/default/file");
    assert_eq!(fixture.opened.load(SeqCst), 1);
    close(&owner).await;
}

#[tokio::test]
async fn deferred_approval_resolves_envd_native_paths_after_activation() {
    for discover_after_resume in [true, false] {
        let fixture = Fixture::new(Scenario {
            cwd: Cwd::Drive,
            ..Scenario::default()
        })
        .await;
        let catalog = |discover| {
            let (mount, _) = fixture.envd_mount_with_native_paths(&[Action::Write], true, discover);
            MountCatalog::new([mount], None).unwrap()
        };
        let gate = Arc::new(TestExecution::default());
        let host = TestHost::new(model([
            tool("file_write", &json!({"path":"file","text":"written"})),
            text("done"),
        ]))
        .with_execution(gate.clone(), false);
        host.checkpoints().set_deferred_incarnation("envd-fixture");
        host.checkpoints()
            .allow_deferred_environment_continuity(true);
        let agent = agent(PermissionMode::Ask);
        let result = agent
            .run(input())
            .overrides(overrides())
            .host(
                host.checkpoint_bindings()
                    .0
                    .replace_host_configuration(host_config())
                    .bind_mounts(catalog(true))
                    .0,
            )
            .await
            .unwrap();
        assert_eq!(result.outcome.disposition(), &RunDisposition::Suspended);
        assert_eq!(fixture.opened.load(SeqCst), 0);
        let cut = head(&host, &result);
        let saved = &cut.state().deferred.as_ref().unwrap().targets[0]
            .environment
            .as_ref()
            .unwrap()
            .roles[0];
        assert_eq!(saved.style, None);
        assert_eq!(saved.root, "");
        assert_eq!(
            saved.path,
            Some(DurableOperand::UnresolvedNative {
                operand: "file".into()
            })
        );

        let result = agent
            .resume(approved(&cut, None))
            .overrides(overrides())
            .host(
                host.successor_bindings(&cut)
                    .unwrap()
                    .0
                    .replace_host_configuration(host_config())
                    .bind_mounts(catalog(discover_after_resume))
                    .0,
            )
            .await
            .unwrap();
        if !discover_after_resume {
            assert_eq!(failed(&result), "deferred_environment_changed");
            assert_eq!(host.checkpoints().deferred_claims(), 0);
            assert_eq!(fixture.opened.load(SeqCst), 0);
            assert_eq!(fixture.requests("file.open_writer"), [] as [Value; 0]);
            continue;
        }
        assert_eq!(result.output.as_deref(), Some("done"));
        assert_eq!(host.checkpoints().deferred_claims(), 1);
        assert_eq!(fixture.opened.load(SeqCst), 1);
        let writer = fixture.requests("file.open_writer");
        assert_eq!(writer.len(), 1);
        assert_eq!(
            writer[0]["params"]["path"]["path"],
            "/C:/native/default/file"
        );
        assert_eq!(fixture.requests("file.commit_writer").len(), 1);
        assert_eq!(gate.gate_records().len(), 1);
    }
}
