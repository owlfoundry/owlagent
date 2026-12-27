#[cfg(any(unix, feature = "acp"))]
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Read exactly one UTF-8 JSON frame without making an unbounded allocation. The
/// caller keeps this future alive across polls or retires the transport.
#[cfg(any(unix, feature = "acp"))]
pub(crate) async fn read_frame(
    reader: &mut (impl AsyncBufRead + Unpin),
    limit: usize,
) -> std::io::Result<serde_json::Value> {
    use std::io::{Error, ErrorKind};
    let mut line = Vec::new();
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            return Err(if line.is_empty() {
                ErrorKind::UnexpectedEof
            } else {
                ErrorKind::InvalidData
            }
            .into());
        }
        let end = chunk.iter().position(|byte| *byte == b'\n');
        let count = end.unwrap_or(chunk.len());
        if count > limit - line.len() {
            return Err(Error::new(ErrorKind::InvalidData, "oversized JSON frame"));
        }
        line.extend_from_slice(&chunk[..count]);
        reader.consume(count + usize::from(end.is_some()));
        if end.is_some() {
            return serde_json::from_slice(&line)
                .map_err(|e| Error::new(ErrorKind::InvalidData, e));
        }
    }
}

#[cfg(unix)]
pub(crate) async fn signal(kind: &str, target: &str) -> std::io::Result<bool> {
    use std::process::Stdio;
    tokio::process::Command::new("/bin/kill")
        .args([kind, "--", target])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|status| status.success())
}
