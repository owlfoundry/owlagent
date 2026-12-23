//! Trusted EIP stdio. Supply protocol stdout and stdin from the Host; keep stderr separate.

use std::collections::HashSet;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader};

use super::{
    Client, Config, Error,
    framed::{Framed, ReadWire, Wire, WriteWire},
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
) -> Result<Client, Error> {
    let reader = Reader {
        input: BufReader::new(stdout),
        limits: config.checked()?,
    };
    Client::new(Framed::start(reader, Writer(stdin), config)?, config)
}

struct Reader<R> {
    input: BufReader<R>,
    limits: Limits,
}

impl<R: AsyncRead + Unpin + Send + 'static> ReadWire for Reader<R> {
    async fn read(&mut self) -> Result<Wire, Error> {
        let mut header = Vec::new();
        let mut line_bytes = 0;
        let mut lines = 0;
        loop {
            let byte = self
                .input
                .read_u8()
                .await
                .map_err(|_| Error::Disconnected)?;
            header.push(byte);
            line_bytes += 1;
            if !byte.is_ascii() || header.len() > HEADER_LIMIT || line_bytes > LINE_LIMIT {
                return Err(Error::Disconnected);
            }
            if header.ends_with(b"\r\n\r\n") {
                break;
            }
            if header.ends_with(b"\r\n") {
                lines += 1;
                if lines > HEADER_COUNT {
                    return Err(Error::Disconnected);
                }
                line_bytes = 0;
            }
        }
        let (length, binary) = headers(&header[..header.len() - 4], self.limits)?;
        let mut body = vec![0; length];
        self.input
            .read_exact(&mut body)
            .await
            .map_err(|_| Error::Disconnected)?;
        if binary {
            Ok(Wire::Binary(body.into()))
        } else {
            Ok(Wire::Control(body.into()))
        }
    }
}

fn headers(header: &[u8], limits: Limits) -> Result<(usize, bool), Error> {
    let header = std::str::from_utf8(header).map_err(|_| Error::Disconnected)?;
    let mut names = HashSet::new();
    let mut length = None;
    let mut binary = false;
    for line in header.split("\r\n") {
        let (name, value) = line.split_once(':').ok_or(Error::Disconnected)?;
        if name.is_empty()
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || !value
                .bytes()
                .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
        {
            return Err(Error::Disconnected);
        }
        let name = name.to_ascii_lowercase();
        if names.len() == HEADER_COUNT || !names.insert(name.clone()) {
            return Err(Error::Disconnected);
        }
        let value = value.trim_matches([' ', '\t']);
        if value.is_empty() || value.contains('\t') {
            return Err(Error::Disconnected);
        }
        match name.as_str() {
            "content-length" => {
                if !value.bytes().all(|b| b.is_ascii_digit())
                    || value.len() > 1 && value.starts_with('0')
                {
                    return Err(Error::Disconnected);
                }
                length = Some(value.parse::<usize>().map_err(|_| Error::Disconnected)?);
            }
            "content-type" if value.eq_ignore_ascii_case(BINARY) => binary = true,
            "content-type"
                if value.eq_ignore_ascii_case(JSON)
                    || value.eq_ignore_ascii_case("application/json") => {}
            "content-type" | "authorization" | "content-encoding" | "transfer-encoding" => {
                return Err(Error::Disconnected);
            }
            _ if name.starts_with("eip-") => return Err(Error::Disconnected),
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
        .ok_or(Error::Disconnected)
}

struct Writer<W>(W);

impl<W: AsyncWrite + Unpin + Send + 'static> WriteWire for Writer<W> {
    async fn write(&mut self, packet: Wire) -> Result<(), Error> {
        let (body, content_type): (Bytes, &str) = match packet {
            Wire::Control(body) => (body, JSON),
            Wire::Binary(body) => (body, BINARY),
            _ => return Err(Error::Disconnected),
        };
        let header = format!(
            "Content-Length: {}\r\nContent-Type: {content_type}\r\n\r\n",
            body.len()
        );
        self.0
            .write_all(header.as_bytes())
            .await
            .map_err(|_| Error::Disconnected)?;
        self.0
            .write_all(&body)
            .await
            .map_err(|_| Error::Disconnected)?;
        self.0.flush().await.map_err(|_| Error::Disconnected)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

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
        };
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), reader.read()).await,
            Ok(Err(Error::Disconnected))
        ));
        drop(writer);
    }
    let limits = Config::default().limits;
    assert!(headers(b"Content-Length: 1\r\nX-Vacant: \t ", limits).is_err());
    assert!(headers(b"Content-Length: 1\r\nX-Tab: a\tb", limits).is_err());
}
