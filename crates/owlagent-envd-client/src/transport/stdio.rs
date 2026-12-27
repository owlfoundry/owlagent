//! Trusted EIP stdio. Supply protocol stdout and stdin from the Host; keep stderr separate.

use std::{collections::HashSet, future::poll_fn, pin::Pin, task::Poll};

use bytes::Bytes;
use tokio::io::{
    AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader,
};

use super::{
    Client, Config, TransportError,
    framed::{FirstWrite, Framed, ReadWire, Wire, WriteWire},
};
use crate::protocol::Limits;

const HEADER_LIMIT: usize = 8192;
const LINE_LIMIT: usize = 4096;
const HEADER_COUNT: usize = 32;
const BINARY: &str = "application/vnd.a13n.eip-data";
const JSON: &str = "application/json; charset=utf-8";

/// Start an EIP pipe binding without launching or owning any daemon process.
///
/// # Errors
/// Rejects invalid carrier configuration before starting the pump.
pub fn bind(
    stdout: impl AsyncRead + Unpin + Send + 'static,
    stdin: impl AsyncWrite + Unpin + Send + 'static,
    config: Config,
) -> Result<Client, TransportError> {
    let reader = Reader {
        input: BufReader::new(stdout),
        limits: config.checked()?,
        header: Vec::new(),
    };
    Client::new(Framed::start(reader, Writer(stdin), config, None)?, config)
}

struct Reader<R> {
    input: BufReader<R>,
    limits: Limits,
    header: Vec<u8>,
}

impl<R: AsyncRead + Unpin + Send + 'static> ReadWire for Reader<R> {
    async fn read(&mut self) -> Result<Wire, TransportError> {
        self.header.clear();
        let mut line_start = 0;
        let mut lines = 0;
        loop {
            let available = self
                .input
                .fill_buf()
                .await
                .map_err(|_| TransportError::Disconnected)?;
            let remaining = (HEADER_LIMIT - self.header.len())
                .min(LINE_LIMIT - (self.header.len() - line_start));
            let bounded = &available[..available.len().min(remaining)];
            let count = bounded
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(bounded.len(), |end| end + 1);
            if count == 0 || !bounded[..count].is_ascii() {
                return Err(TransportError::Disconnected);
            }
            self.header.extend_from_slice(&bounded[..count]);
            self.input.consume(count);
            if self.header.ends_with(b"\r\n\r\n") {
                break;
            }
            if self.header.ends_with(b"\r\n") {
                lines += 1;
                if lines > HEADER_COUNT {
                    return Err(TransportError::Disconnected);
                }
                line_start = self.header.len();
            }
        }
        let (length, binary) = headers(&self.header[..self.header.len() - 4], self.limits)?;
        let mut body = vec![0; length];
        self.input
            .read_exact(&mut body)
            .await
            .map_err(|_| TransportError::Disconnected)?;
        if binary {
            Ok(Wire::Binary(body.into()))
        } else {
            Ok(Wire::Control(body.into()))
        }
    }
}

fn headers(header: &[u8], limits: Limits) -> Result<(usize, bool), TransportError> {
    let header = std::str::from_utf8(header).map_err(|_| TransportError::Disconnected)?;
    let mut names = HashSet::new();
    let mut length = None;
    let mut binary = false;
    for line in header.split("\r\n") {
        let (name, value) = line.split_once(':').ok_or(TransportError::Disconnected)?;
        if name.is_empty()
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || !value
                .bytes()
                .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
        {
            return Err(TransportError::Disconnected);
        }
        let name = name.to_ascii_lowercase();
        if names.len() == HEADER_COUNT || !names.insert(name.clone()) {
            return Err(TransportError::Disconnected);
        }
        let value = value.trim_matches([' ', '\t']);
        if value.is_empty() || value.contains('\t') {
            return Err(TransportError::Disconnected);
        }
        match name.as_str() {
            "content-length" => {
                if !value.bytes().all(|b| b.is_ascii_digit())
                    || value.len() > 1 && value.starts_with('0')
                {
                    return Err(TransportError::Disconnected);
                }
                length = Some(
                    value
                        .parse::<usize>()
                        .map_err(|_| TransportError::Disconnected)?,
                );
            }
            "content-type" if value.eq_ignore_ascii_case(BINARY) => binary = true,
            "content-type"
                if value.eq_ignore_ascii_case(JSON)
                    || value.eq_ignore_ascii_case("application/json") => {}
            "content-type" | "authorization" | "content-encoding" | "transfer-encoding" => {
                return Err(TransportError::Disconnected);
            }
            _ if name.starts_with("eip-") => return Err(TransportError::Disconnected),
            _ => (),
        }
    }
    length
        .filter(|n| {
            (1..=if binary {
                limits.frame
            } else {
                limits.response
            })
                .contains(n)
        })
        .map(|n| (n, binary))
        .ok_or(TransportError::Disconnected)
}

struct Writer<W>(W);

impl<W: AsyncWrite + Unpin + Send + 'static> WriteWire for Writer<W> {
    async fn write(
        &mut self,
        packet: Wire,
        begin: &mut FirstWrite<'_>,
    ) -> Result<(), TransportError> {
        let (body, content_type): (Bytes, &str) = match packet {
            Wire::Control(body) => (body, JSON),
            Wire::Binary(body) => (body, BINARY),
            _ => return Err(TransportError::Disconnected),
        };
        let header = format!(
            "Content-Length: {}\r\nContent-Type: {content_type}\r\n\r\n",
            body.len()
        );
        // A successful partial header write also starts an indivisible frame on a pipe.
        // Pending preserves framing and permits another authority check on the next poll.
        let written = poll_fn(|cx| {
            let mut write = Poll::Pending;
            begin(&mut || {
                write = Pin::new(&mut self.0).poll_write(cx, header.as_bytes());
                matches!(write, Poll::Ready(Ok(count)) if count != 0)
            })?;
            match write {
                Poll::Ready(Ok(count)) if count != 0 => Poll::Ready(Ok(count)),
                Poll::Ready(_) => Poll::Ready(Err(TransportError::Disconnected)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await?;
        self.0
            .write_all(&header.as_bytes()[written..])
            .await
            .map_err(|_| TransportError::Disconnected)?;
        self.0
            .write_all(&body)
            .await
            .map_err(|_| TransportError::Disconnected)?;
        self.0
            .flush()
            .await
            .map_err(|_| TransportError::Disconnected)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

    #[tokio::test]
    async fn backpressured_first_pipe_write_rechecks_authority() {
        use crate::{
            protocol::{Outbound, RequestId, Route},
            transport::{Carrier, Dispatch},
        };
        use std::{
            sync::{
                Arc,
                atomic::{AtomicBool, Ordering},
            },
            time::Duration,
        };
        use tokio::{sync::Notify, time::timeout};

        let config = Config::default();
        let (mut pipe, mut peer) = tokio::io::duplex(64);
        let full = [0u8; 64];
        pipe.write_all(&full).await.unwrap();
        let (read, write) = tokio::io::split(pipe);
        let carrier = Framed::start(
            Reader {
                input: BufReader::new(read),
                limits: config.limits,
                header: Vec::new(),
            },
            Writer(write),
            config,
            None,
        )
        .unwrap();
        let current = Arc::new(AtomicBool::new(true));
        let sent = Arc::new(AtomicBool::new(false));
        let checked = Arc::new(Notify::new());
        let mut effect = carrier.control(
            Outbound {
                method: crate::inventory::method("computer.click").unwrap(),
                route: Route {
                    id: RequestId::Integer(1),
                    session: None,
                },
                response_limit: 4096,
                body: Bytes::from_static(b"unwritable while full"),
                expected_device: None,
                expected_generation: None,
                required_methods: Vec::new(),
            },
            Dispatch {
                guard: Some(Box::new({
                    let (current, sent, checked) = (current.clone(), sent.clone(), checked.clone());
                    move |send| {
                        if current.load(Ordering::Acquire) {
                            sent.store(send(), Ordering::Release);
                            checked.notify_one();
                        }
                    }
                })),
                ..Dispatch::default()
            },
        );
        tokio::select! {
            result = &mut effect => panic!("finished while pipe was full: {result:?}"),
            ready = timeout(Duration::from_secs(2), checked.notified()) => ready.unwrap(),
        }
        assert!(!sent.load(Ordering::Acquire));
        current.store(false, Ordering::Release);
        let mut drained = [1u8; 64];
        peer.read_exact(&mut drained).await.unwrap();
        assert_eq!(full, drained);
        assert!(matches!(effect.await, Err(TransportError::NotAdmitted)));
        assert!(
            timeout(Duration::from_millis(50), peer.read_u8())
                .await
                .is_err()
        );
    }

    #[test]
    fn headers_have_one_canonical_length_and_no_authority_or_encodings() {
        let limits = Config::default().limits;
        assert_eq!(headers(b"Content-Length: 42", limits).unwrap(), (42, false));
        assert_eq!(
            headers(
                b"content-length: 42\r\nContent-Type: application/vnd.a13n.eip-data",
                limits
            )
            .unwrap(),
            (42, true)
        );
        for bad in [
            b"Content-Length: +42".as_slice(),
            b"Content-Length: 042",
            b"Content-Length: 0",
            b"Content-Length: 999999999999999999999",
            b"Content-Length: 1048577",
            b"Content-Length: 1\r\ncontent-length: 1",
            b"Content-Length: 1\r\nAuthorization: secret",
            b"Content-Length: 1\r\nEIP-Session: secret",
            b"Content-Length: 1\r\nContent-Encoding: identity",
            b"Content-Length: 1\r\nTransfer-Encoding: chunked",
            b"Content-Length: 1\r\nContent-Type: text/plain",
        ] {
            assert!(headers(bad, limits).is_err());
        }
        let mut many = String::new();
        for i in 0..32 {
            write!(many, "X-Test-{i}: a\r\n").unwrap();
        }
        assert!(headers(format!("{many}Content-Length: 1").as_bytes(), limits).is_err());
    }
}

#[cfg(test)]
#[tokio::test]
async fn rejects_oversized_header_without_waiting_for_terminator_or_eof() {
    use std::fmt::Write as _;
    let mut names = String::new();
    for i in 0..33 {
        write!(names, "X-Test-{i}: value\r\n").unwrap();
    }
    for body in [vec![b'X'; 4097], names.into_bytes()] {
        let (mut writer, input) = tokio::io::duplex(8192);
        writer.write_all(&body).await.unwrap();
        let mut reader = Reader {
            input: BufReader::new(input),
            limits: Config::default().limits,
            header: Vec::new(),
        };
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), reader.read()).await,
            Ok(Err(TransportError::Disconnected))
        ));
        drop(writer);
    }
    let limits = Config::default().limits;
    assert!(headers(b"Content-Length: 1\r\nX-Vacant: \t ", limits).is_err());
    assert!(headers(b"Content-Length: 1\r\nX-Tab: a\tb", limits).is_err());
}
