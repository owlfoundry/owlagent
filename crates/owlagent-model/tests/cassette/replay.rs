use std::{net::SocketAddr, time::Duration};

use futures_util::{SinkExt, StreamExt};
use owlagent_model::adapters::{EndpointPolicy, TransportLimits};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::tungstenite::{Error, Message, error::ProtocolError};

use super::schema::{
    Cassette, Direction, End, Ids, Interaction, Opcode, Request, Result, parse_json,
};
use crate::common::wire::{end_chunked, read_request, start_chunked, upgrade, write_chunk};

pub const WAIT: Duration = Duration::from_secs(5);

pub struct Replay {
    addr: SocketAddr,
    finish: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<usize>>,
}

impl Replay {
    pub async fn start(cassette: Cassette) -> Self {
        cassette.validate().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (finish, mut finished) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut ids = Ids::default();
            let mut script = cassette.interactions.into_iter().enumerate();
            let mut consumed = 0;
            loop {
                tokio::select! {
                    biased;
                    socket = listener.accept() => {
                        let (socket, _) = socket.map_err(|_| "loopback accept failed")?;
                        let (index, interaction) = script.next().ok_or("unexpected extra connection")?;
                        timeout(WAIT, serve(socket, interaction, &mut ids)).await
                            .map_err(|_| format!("interaction {index} timed out"))?
                            .map_err(|err| format!("interaction {index}: {err}"))?;
                        consumed += 1;
                    }
                    _ = &mut finished => {
                        if script.len() != 0 {
                            return Err(format!("{} unconsumed interactions", script.len()));
                        }
                        return Ok(consumed);
                    }
                }
            }
        });
        Self {
            addr,
            finish: Some(finish),
            task,
        }
    }

    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn http(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    pub fn ws(&self, path: &str) -> String {
        format!("ws://{}{path}", self.addr)
    }

    pub fn policy(&self) -> EndpointPolicy {
        policy(self.addr)
    }

    pub async fn finish(mut self) -> Result<usize> {
        let _ = self.finish.take().unwrap().send(());
        timeout(WAIT + Duration::from_secs(1), &mut self.task)
            .await
            .map_err(|_| "replay did not finish")?
            .map_err(|_| "replay task failed")?
    }
}

impl Drop for Replay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn policy(addr: SocketAddr) -> EndpointPolicy {
    EndpointPolicy {
        allowed_hosts: Some(vec![addr.to_string()]),
        allow_loopback_cleartext: true,
        private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
        ..EndpointPolicy::default()
    }
}

pub fn limits() -> TransportLimits {
    TransportLimits {
        deadline: WAIT,
        ..TransportLimits::default()
    }
}

async fn serve(mut socket: TcpStream, turn: Interaction, ids: &mut Ids) -> Result<()> {
    let wire = read_request(&mut socket)
        .await
        .map_err(|_| "invalid or incomplete HTTP request")?;
    let received = Request::from_wire(&wire)?;
    turn.request.check(&received, ids)?;
    let response = turn.response;
    if let Some(http) = response.http {
        start_chunked(&mut socket, response.status, &response.headers)
            .await
            .map_err(|_| "HTTP response head write failed")?;
        let body = http.body.as_bytes();
        let mut previous = 0;
        for cut in http.cuts.into_iter().chain([body.len()]) {
            write_chunk(&mut socket, &body[previous..cut])
                .await
                .map_err(|_| "HTTP chunk write failed")?;
            previous = cut;
        }
        if matches!(http.end, End::Eof) {
            end_chunked(&mut socket)
                .await
                .map_err(|_| "HTTP final chunk write failed")?;
        }
        socket
            .shutdown()
            .await
            .map_err(|_| "HTTP shutdown failed")?;
        let mut extra = [0];
        match socket.read(&mut extra).await {
            Ok(0) => (),
            Ok(_) => return Err("unexpected data after HTTP request".into()),
            Err(error) if crate::is_peer_disconnect(&error) => (),
            Err(_) => return Err("HTTP peer close failed".into()),
        }
    } else {
        let mut stream = upgrade(socket, &wire, &response.headers)
            .await
            .map_err(|_| "WS upgrade failed")?;
        for (index, step) in response.ws.unwrap().into_iter().enumerate() {
            match (step.dir, step.opcode) {
                (Direction::Server, Opcode::Text) => {
                    let mut payload = step.payload;
                    ids.materialize(&mut payload)?;
                    stream
                        .send(Message::Text(payload.to_string().into()))
                        .await
                        .map_err(|_| "WS text write failed")?;
                }
                (Direction::Client, Opcode::Text) => {
                    let Some(Ok(Message::Text(text))) = stream.next().await else {
                        return Err(format!("WS step {index}: expected client text"));
                    };
                    let actual = parse_json(&text)?;
                    ids.check(&step.payload, &actual)
                        .map_err(|err| format!("WS step {index}: {err}"))?;
                }
                (Direction::Server, Opcode::Close) => {
                    stream
                        .send(Message::Close(None))
                        .await
                        .map_err(|_| "WS close write failed")?;
                }
                (Direction::Client, Opcode::Close) => {
                    if !matches!(stream.next().await, Some(Ok(Message::Close(None)))) {
                        return Err(format!("WS step {index}: expected client close"));
                    }
                }
                (Direction::Server, Opcode::Loss) => return Ok(()),
                (Direction::Client, Opcode::Loss) => match stream.next().await {
                    None
                    | Some(Err(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake))) => {
                        return Ok(());
                    }
                    Some(Err(Error::Io(ref error))) if crate::is_peer_disconnect(error) => {
                        return Ok(());
                    }
                    _ => return Err(format!("WS step {index}: expected client disconnect")),
                },
            }
        }
        // A received Close queues the protocol reply; it may race with the peer dropping.
        let _ = stream.flush().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
