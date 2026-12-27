use std::{
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use futures_core::Stream;
use futures_util::StreamExt;
use reqwest::header::HeaderMap;
use serde_json::{Value, json};

use super::{McpLimits, PROTOCOL_VERSION};

pub(super) const TASKS: &str = "io.modelcontextprotocol/tasks";
pub(super) const SKILLS: &str = "io.modelcontextprotocol/skills";

#[derive(Clone, Copy)]
pub(super) enum Fault {
    Refused,
    AddressDenied { dispatched: bool },
    Disconnected,
    Invalid,
    Cancelled,
    Rpc(i64),
}

pub(super) type Frames = Pin<Box<dyn Stream<Item = Result<Value, Fault>> + Send>>;

pub(super) enum Channel {
    Http(Box<super::http::Http>),
    Stdio(super::stdio::Stdio),
}

pub(super) struct Client {
    channel: Channel,
    pub legacy: Option<String>,
    counter: AtomicU64,
    pub limits: McpLimits,
}

impl Client {
    pub fn new(channel: Channel, limits: McpLimits) -> Self {
        Self {
            channel,
            legacy: None,
            counter: AtomicU64::new(1),
            limits,
        }
    }

    pub fn http(&self) -> bool {
        matches!(self.channel, Channel::Http(_))
    }

    pub async fn close(&self) -> bool {
        match &self.channel {
            Channel::Http(_) => true,
            Channel::Stdio(stdio) => stdio.close().await,
        }
    }

    pub fn message(&self, method: &str, mut params: Value, caps: Value) -> Request {
        let id = self.counter.fetch_add(1, Ordering::Relaxed);
        if self.legacy.is_none() {
            params["_meta"] = json!({
                "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
                "io.modelcontextprotocol/clientInfo": {"name":"OwlAgent", "version":env!("CARGO_PKG_VERSION")}
            });
            params["_meta"]["io.modelcontextprotocol/clientCapabilities"] = caps;
        }
        Request {
            id,
            value: json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params}),
            headers: HeaderMap::new(),
            allow_redirects: false,
        }
    }

    pub async fn rpc(
        &self,
        request: Request,
        deadline: Instant,
        cancel: &owlagent_model::CancellationToken,
    ) -> Result<Value, Fault> {
        if cancel.is_cancelled() || tokio::time::Instant::now().into_std() >= deadline {
            return Err(Fault::Refused);
        }
        let id = request.id;
        let mut frames = tokio::select! {
            biased;
            // Opening the HTTP response includes the POST. Once polled, cancellation can
            // abandon a request whose server has already started work.
            () = cancel.cancelled() => return Err(Fault::Cancelled),
            result = tokio::time::timeout_at(deadline.into(), self.open(request)) => result.map_err(|_| Fault::Disconnected)??,
        };
        let work = async {
            while let Some(frame) = frames.next().await {
                let frame = frame?;
                if frame.get("method").is_some() && frame.get("id").is_none() {
                    continue;
                }
                return response(id, frame);
            }
            Err(Fault::Disconnected)
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => { self.cancel(id); Err(Fault::Cancelled) }
            result = tokio::time::timeout_at(deadline.into(), work) => if let Ok(result) = result { result } else {
                self.cancel(id);
                Err(Fault::Disconnected)
            },
        }
    }

    fn cancel(&self, id: u64) {
        if let Channel::Stdio(stdio) = &self.channel {
            stdio.cancel(id);
        }
    }

    pub async fn open(&self, mut request: Request) -> Result<Frames, Fault> {
        if let Some(version) = &self.legacy {
            request.headers.insert(
                "mcp-protocol-version",
                version.parse().map_err(|_| Fault::Invalid)?,
            );
        }
        match &self.channel {
            Channel::Http(http) => http.open(request, &self.limits).await,
            Channel::Stdio(stdio) => stdio.open(&request, &self.limits),
        }
    }
}

pub(super) struct Request {
    pub id: u64,
    pub value: Value,
    pub headers: HeaderMap,
    pub allow_redirects: bool,
}

pub(super) fn response(id: u64, mut value: Value) -> Result<Value, Fault> {
    if value["jsonrpc"] != "2.0"
        || value["id"].as_u64() != Some(id)
        || value.get("method").is_some()
    {
        return Err(Fault::Invalid);
    }
    match (value.get("result"), value.get("error")) {
        (Some(result), None) if result.is_object() => Ok(value["result"].take()),
        (None, Some(error)) if error["message"].is_string() => error["code"]
            .as_i64()
            .map_or(Err(Fault::Invalid), |code| Err(Fault::Rpc(code))),
        _ => Err(Fault::Invalid),
    }
}

pub(super) fn bytes(value: &Value, cap: usize) -> Result<Vec<u8>, Fault> {
    crate::json_size::compact_bytes(value, cap).ok_or(Fault::Refused)?;
    serde_json::to_vec(value).map_err(|_| Fault::Refused)
}

pub(super) fn subscription_frame(
    value: &Value,
    task_id: &str,
    acknowledged: &mut bool,
) -> Result<Option<Value>, Fault> {
    if value["jsonrpc"] != "2.0" || value.get("id").is_some() {
        return Err(Fault::Invalid);
    }
    match value["method"].as_str() {
        Some("notifications/subscriptions/acknowledged") if !*acknowledged => {
            let ids = &value["params"]["notifications"]["taskIds"];
            if !ids
                .as_array()
                .is_some_and(|ids| ids.len() == 1 && ids[0].as_str() == Some(task_id))
            {
                return Err(Fault::Invalid);
            }
            *acknowledged = true;
            Ok(None)
        }
        Some("notifications/tasks")
            if *acknowledged && value["params"]["taskId"].as_str() == Some(task_id) =>
        {
            Ok(Some(value["params"].clone()))
        }
        _ => Err(Fault::Invalid),
    }
}
