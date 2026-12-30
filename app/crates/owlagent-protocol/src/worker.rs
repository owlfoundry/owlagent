//! Bidirectional, one outstanding request per direction. Lengths count UTF-8 bytes.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    time::Duration,
};

#[derive(Serialize, Deserialize)]
pub struct Rpc {
    pub jsonrpc: Version,
    pub id: u64,
    #[serde(flatten)]
    pub body: Body,
}

#[derive(Serialize, Deserialize)]
pub enum Version {
    #[serde(rename = "2.0")]
    V2,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum Body {
    Request(Method),
    Reply { result: Value },
    Failure { error: Fault },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum Failure {
    Script,
    MemoryLimit,
    RecursionLimit,
    OutputLimit,
}

#[derive(Serialize, Deserialize)]
pub struct Fault {
    pub code: i32,
    pub message: Failure,
}

#[derive(Serialize, Deserialize)]
pub struct Limits {
    pub memory_bytes: usize,
    pub recursion_depth: usize,
    pub wall_time: Duration,
    pub frame_bytes: usize,
}

#[derive(Serialize, Deserialize)]
pub struct Catalog {
    pub functions: BTreeMap<String, String>,
    pub outputs: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "method", content = "params")]
pub enum Method {
    #[serde(rename = "worker.init")]
    Init { limits: Limits, mode: Mode },
    #[serde(rename = "worker.evaluate")]
    Evaluate {
        source: String,
        inputs: Value,
        catalog: Catalog,
    },
    #[serde(rename = "host.print")]
    Print { text: String },
    #[serde(rename = "host.store")]
    Store { key: String, value: Value },
    #[serde(rename = "host.load")]
    Load { key: Option<String> },
    #[serde(rename = "host.forget")]
    Forget { key: String },
    #[serde(rename = "host.start_call")]
    StartCall {
        monty_call_id: u32,
        name: String,
        kwargs: Value,
    },
    #[serde(rename = "host.start_sleep")]
    StartSleep {
        monty_call_id: u32,
        #[serde(deserialize_with = "sleep_seconds")]
        seconds: f64,
    },
    #[serde(rename = "host.await_futures")]
    AwaitFutures { monty_call_ids: Vec<u32> },
    #[serde(rename = "host.submit_output")]
    SubmitOutput { name: String, kwargs: Value },
}

// The untagged RPC envelope buffers numbers when arbitrary-precision JSON is enabled.
fn sleep_seconds<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    serde_json::Number::deserialize(deserializer)?
        .as_f64()
        .ok_or_else(|| serde::de::Error::custom("sleep seconds must be finite"))
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Repl,
    Program,
}

#[derive(Serialize, Deserialize)]
pub struct Settlement {
    pub monty_call_id: u32,
    pub outcome: Result<Value, Failure>,
}

pub const HEADER_LIMIT: usize = 64;
/// # Errors
/// Rejects malformed headers or oversized payloads before allocating the body.
pub fn length(header: &[u8], limit: usize) -> io::Result<usize> {
    std::str::from_utf8(header)
        .ok()
        .and_then(|s| s.strip_prefix("Content-Length: "))
        .and_then(|s| s.strip_suffix("\r\n\r\n"))
        .and_then(|n| n.parse().ok())
        .filter(|n| *n <= limit)
        .ok_or(io::ErrorKind::InvalidData.into())
}

/// # Errors
/// Returns transport, framing and JSON errors.
pub fn read(mut input: impl Read, limit: usize) -> io::Result<Rpc> {
    let mut header = [0; HEADER_LIMIT];
    for end in 1..=HEADER_LIMIT {
        input.read_exact(&mut header[end - 1..end])?;
        if header[..end].ends_with(b"\r\n\r\n") {
            let mut data = vec![0; length(&header[..end], limit)?];
            input.read_exact(&mut data)?;
            return Ok(serde_json::from_slice(&data)?);
        }
    }
    Err(io::ErrorKind::InvalidData.into())
}

/// # Errors
/// Returns an error if the message exceeds its frame budget or serialization fails.
pub fn encode(id: u64, body: Body, limit: usize) -> io::Result<Vec<u8>> {
    let data = serde_json::to_vec(&Rpc {
        jsonrpc: Version::V2,
        id,
        body,
    })?;
    if data.len() > limit {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = Vec::new();
    write!(bytes, "Content-Length: {}\r\n\r\n", data.len())?;
    bytes.extend(data);
    Ok(bytes)
}

#[test]
fn reject_truncated_and_oversized_frames() {
    assert!(read(&b"Content-Length: 999999999\r\n\r\n"[..], 40).is_err());
    assert!(read(&b"Content-Length: 3\r\n\r\n{}"[..], 40).is_err());
}

#[test]
fn sleep_frame_accepts_fractional_seconds() {
    let bytes = encode(
        1,
        Body::Request(Method::StartSleep {
            monty_call_id: 0,
            seconds: 0.25,
        }),
        512,
    )
    .unwrap();
    let rpc = read(bytes.as_slice(), 512).unwrap();
    assert!(matches!(
        rpc.body,
        Body::Request(Method::StartSleep {
            monty_call_id: 0,
            seconds: 0.25
        })
    ));
}
