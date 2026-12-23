//! Incremental parsing of bounded ESF1 screen records independent of carrier chunking.

use std::fmt;

use bytes::{Buf as _, BufMut as _, Bytes, BytesMut};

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
        self.push_buf(input)
    }

    /// Parse an owned carrier chunk, sharing its allocation for a complete JPEG.
    ///
    /// # Errors
    /// Rejects the same malformed records as [`Self::push`].
    pub fn push_bytes(&mut self, input: &mut Bytes) -> Result<Option<ScreenFrame>, ScreenError> {
        self.push_buf(input)
    }

    fn push_buf(
        &mut self,
        input: &mut impl bytes::Buf,
    ) -> Result<Option<ScreenFrame>, ScreenError> {
        if self.failed {
            return Err(ScreenError::Invalid);
        }
        let (header, mut payload) = if let Some((header, payload)) = self.pending.take() {
            (header, payload)
        } else {
            let header = if self.header_used == 0 && input.chunk().len() >= HEADER_LEN {
                let header = self.validate_header(&input.chunk()[..HEADER_LEN]);
                input.advance(HEADER_LEN);
                header
            } else {
                let take = input.remaining().min(HEADER_LEN - self.header_used);
                input.copy_to_slice(
                    &mut self.header_bytes[self.header_used..self.header_used + take],
                );
                self.header_used += take;
                if self.header_used != HEADER_LEN {
                    return Ok(None);
                }
                self.validate_header(&self.header_bytes)
            };
            let Ok(header) = header else {
                self.failed = true;
                return Err(ScreenError::Invalid);
            };
            self.header_used = 0;
            if input.remaining() >= header.length {
                return Ok(Some(self.frame(header, input.copy_to_bytes(header.length))));
            }
            (header, BytesMut::with_capacity(header.length))
        };
        let take = input.remaining().min(header.length - payload.len());
        payload.put(input.take(take));
        if payload.len() != header.length {
            self.pending = Some((header, payload));
            return Ok(None);
        }
        Ok(Some(self.frame(header, payload.freeze())))
    }

    fn frame(&mut self, header: Header, jpeg: Bytes) -> ScreenFrame {
        self.last_sequence = header.sequence;
        ScreenFrame {
            sequence: header.sequence,
            captured_at_ms: header.captured_at_ms,
            width: header.width,
            height: header.height,
            jpeg,
        }
    }

    fn validate_header(&self, bytes: &[u8]) -> Result<Header, ScreenError> {
        let mut fields = bytes.strip_prefix(b"ESF1").ok_or(ScreenError::Invalid)?;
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
