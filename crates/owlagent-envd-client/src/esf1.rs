//! Incremental parsing of bounded ESF1 screen records independent of carrier chunking.

use std::fmt;

use bytes::{Buf as _, Bytes, BytesMut};

pub const HEADER_LEN: usize = 32;
pub const MAX_PAYLOAD: usize = 4_194_304;
pub const MAX_DIMENSION: u32 = 2048;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ScreenError {
    #[error("invalid ESF1 record header or sequence")]
    Invalid,
    #[error("partial ESF1 record at stream end")]
    Partial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Header {
    sequence: u64,
    captured_at_ms: i64,
    width: u32,
    height: u32,
    length: usize,
}

#[derive(Clone)]
pub struct ScreenFrame {
    pub sequence: u64,
    pub captured_at_ms: i64,
    pub width: u32,
    pub height: u32,
    pub jpeg: Bytes,
}

impl fmt::Debug for ScreenFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScreenFrame")
            .field("sequence", &self.sequence)
            .field("width", &self.width)
            .field("height", &self.height)
            .field("jpeg_bytes", &self.jpeg.len())
            .finish_non_exhaustive()
    }
}

pub struct Parser {
    max_dimension: u32,
    last_sequence: u64,
    header_bytes: [u8; HEADER_LEN],
    header_used: usize,
    pending: Option<(Header, BytesMut)>,
    failed: bool,
}

impl Parser {
    /// # Errors
    /// Rejects a requested dimension outside the v1 range.
    pub fn new(max_dimension: u32) -> Result<Self, ScreenError> {
        if !(1..=MAX_DIMENSION).contains(&max_dimension) {
            return Err(ScreenError::Invalid);
        }
        Ok(Self {
            max_dimension,
            last_sequence: 0,
            header_bytes: [0; HEADER_LEN],
            header_used: 0,
            pending: None,
            failed: false,
        })
    }

    /// Consume as much of a chunk as needed for one record. A remainder can be
    /// passed back to parse more records without buffering a queue of images.
    ///
    /// # Errors
    /// Rejects invalid length, geometry, magic or sequence and poisons this stream.
    pub fn push(&mut self, input: &mut &[u8]) -> Result<Option<ScreenFrame>, ScreenError> {
        if self.failed {
            return Err(ScreenError::Invalid);
        }
        if self.pending.is_none() {
            let take = input.len().min(HEADER_LEN - self.header_used);
            self.header_bytes[self.header_used..self.header_used + take]
                .copy_from_slice(&input[..take]);
            input.advance(take);
            self.header_used += take;
            if self.header_used != HEADER_LEN {
                return Ok(None);
            }
            let Ok(header) = self.validate_header() else {
                self.failed = true;
                return Err(ScreenError::Invalid);
            };
            self.pending = Some((header, BytesMut::with_capacity(header.length)));
            self.header_used = 0;
        }
        let Some((header, payload)) = self.pending.as_mut() else {
            return Err(ScreenError::Invalid);
        };
        let take = input.len().min(header.length - payload.len());
        payload.extend_from_slice(&input[..take]);
        input.advance(take);
        if payload.len() != header.length {
            return Ok(None);
        }
        let Some((header, jpeg)) = self.pending.take() else {
            return Err(ScreenError::Invalid);
        };
        self.last_sequence = header.sequence;
        Ok(Some(ScreenFrame {
            sequence: header.sequence,
            captured_at_ms: header.captured_at_ms,
            width: header.width,
            height: header.height,
            jpeg: jpeg.freeze(),
        }))
    }

    fn validate_header(&self) -> Result<Header, ScreenError> {
        let mut fields = self
            .header_bytes
            .strip_prefix(b"ESF1")
            .ok_or(ScreenError::Invalid)?;
        let header = Header {
            sequence: fields.get_u64(),
            captured_at_ms: fields.get_i64(),
            width: fields.get_u32(),
            height: fields.get_u32(),
            length: fields.get_u32() as usize,
        };
        if self.last_sequence.checked_add(1) != Some(header.sequence)
            || !(1..=self.max_dimension).contains(&header.width)
            || !(1..=self.max_dimension).contains(&header.height)
            || !(1..=MAX_PAYLOAD).contains(&header.length)
        {
            return Err(ScreenError::Invalid);
        }
        Ok(header)
    }

    /// # Errors
    /// Rejects header or JPEG bytes left over at the end of a live stream.
    pub fn finish(&self) -> Result<(), ScreenError> {
        if self.failed {
            return Err(ScreenError::Invalid);
        }
        if self.header_used != 0 || self.pending.is_some() {
            return Err(ScreenError::Partial);
        }
        Ok(())
    }
}
