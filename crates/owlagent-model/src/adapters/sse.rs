use bytes::Bytes;
use owlagent_core::SafeFailure;
use reqwest::Response;

use crate::stream::protocol;

use super::{
    endpoint::{IoScope, TransportLimits},
    http::ReadFailure,
};

pub(super) struct SseFrame {
    pub(super) event: Option<String>,
    pub(super) data: String,
}

pub(super) struct SseReader {
    response: Response,
    io: IoScope,
    chunk: Bytes,
    offset: usize,
    parser: SseParser,
}

impl SseReader {
    pub(super) fn new(response: Response, io: IoScope, limits: TransportLimits) -> Self {
        Self {
            response,
            io,
            chunk: Bytes::new(),
            offset: 0,
            parser: SseParser::new(limits),
        }
    }

    pub(super) const fn at_frame_boundary(&self) -> bool {
        self.parser.event_bytes == 0
    }

    pub(super) async fn next_frame(&mut self) -> Result<Option<SseFrame>, ReadFailure> {
        loop {
            // Check deadlines even when the previous read buffered several complete frames.
            self.io.run(std::future::ready(())).await?;
            while let Some(&byte) = self.chunk.get(self.offset) {
                self.offset += 1;
                if let Some(frame) = self.parser.byte(byte)? {
                    return Ok(Some(frame));
                }
            }
            let Some(next) = self
                .io
                .run(self.response.chunk())
                .await?
                .map_err(|error| ReadFailure::transport(&error))?
            else {
                return Ok(self.parser.eof()?);
            };
            self.chunk = next;
            self.offset = 0;
        }
    }
}

struct SseParser {
    limits: TransportLimits,
    line: Vec<u8>,
    data: String,
    event: Option<String>,
    has_data: bool,
    first_line: bool,
    pending_cr: bool,
    event_bytes: usize,
    total_bytes: usize,
}

impl SseParser {
    const fn new(limits: TransportLimits) -> Self {
        Self {
            limits,
            line: Vec::new(),
            data: String::new(),
            event: None,
            has_data: false,
            first_line: true,
            pending_cr: false,
            event_bytes: 0,
            total_bytes: 0,
        }
    }

    fn byte(&mut self, byte: u8) -> Result<Option<SseFrame>, SafeFailure> {
        if self.total_bytes == self.limits.total_bytes {
            return Err(protocol("provider_response_limit"));
        }
        self.total_bytes += 1;
        if std::mem::take(&mut self.pending_cr) && byte == b'\n' {
            return Ok(None);
        }
        if self.event_bytes == self.limits.event_bytes {
            return Err(protocol("provider_event_limit"));
        }
        self.event_bytes += 1;
        if matches!(byte, b'\r' | b'\n') {
            self.pending_cr = byte == b'\r';
            let result = self.line();
            self.line.clear();
            result
        } else {
            if self.line.len() == self.limits.line_bytes {
                return Err(protocol("provider_line_limit"));
            }
            self.line.push(byte);
            Ok(None)
        }
    }

    fn line(&mut self) -> Result<Option<SseFrame>, SafeFailure> {
        let mut line = self.line.as_slice();
        if std::mem::take(&mut self.first_line) {
            line = line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(line);
        }
        let line = std::str::from_utf8(line).map_err(|_| protocol("provider_invalid_utf8"))?;
        if line.is_empty() {
            self.event_bytes = 0;
            let event = self.event.take();
            return Ok(std::mem::take(&mut self.has_data).then(|| SseFrame {
                event,
                data: std::mem::take(&mut self.data),
            }));
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "data" => {
                if self.has_data {
                    self.data.push('\n');
                }
                self.has_data = true;
                self.data.push_str(value);
            }
            "event" => self.event = Some(value.to_owned()),
            _ => (),
        }
        Ok(None)
    }

    fn eof(&mut self) -> Result<Option<SseFrame>, SafeFailure> {
        if !self.line.is_empty() {
            self.line()?;
        }
        if self.has_data {
            Err(protocol("provider_incomplete_sse_frame"))
        } else {
            Ok(None)
        }
    }
}
