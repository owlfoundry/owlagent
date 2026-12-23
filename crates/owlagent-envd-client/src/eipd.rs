//! EIPD binary profile 1 codec and Host-side transfer sequencing.

use std::{collections::VecDeque, fmt};

use bytes::{Buf as _, BufMut as _, Bytes, BytesMut};

use crate::inventory::Direction;

pub const HEADER_LEN: usize = 24;
pub const WINDOW: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Kind {
    Attach = 1,
    Attached,
    Chunk,
    End,
    EndAck,
    Reset,
    Credit,
}

impl Kind {
    fn parse(byte: u8) -> Option<Self> {
        Some(match byte {
            1 => Self::Attach,
            2 => Self::Attached,
            3 => Self::Chunk,
            4 => Self::End,
            5 => Self::EndAck,
            6 => Self::Reset,
            7 => Self::Credit,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum ResetStatus {
    Protocol = 1,
    Denied,
    Expired,
    Source,
    Limit,
    Cancelled,
    Internal,
}

impl ResetStatus {
    fn parse(s: u16) -> Option<Self> {
        Some(match s {
            1 => Self::Protocol,
            2 => Self::Denied,
            3 => Self::Expired,
            4 => Self::Source,
            5 => Self::Limit,
            6 => Self::Cancelled,
            7 => Self::Internal,
            _ => return None,
        })
    }
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Selectors {
    session: String,
    handle: String,
}

impl Selectors {
    /// # Errors
    /// Rejects empty or unrepresentable UTF-8 selectors.
    pub fn new(
        session: impl Into<String>,
        handle: impl Into<String>,
    ) -> Result<Self, TransferError> {
        let (session, handle) = (session.into(), handle.into());
        selector_len(&session)?;
        selector_len(&handle)?;
        Ok(Self { session, handle })
    }
    #[must_use]
    pub fn session(&self) -> &str {
        &self.session
    }
    #[must_use]
    pub fn handle(&self) -> &str {
        &self.handle
    }
    #[must_use]
    pub fn overhead(&self) -> usize {
        HEADER_LEN + self.session.len() + self.handle.len()
    }
}

impl fmt::Debug for Selectors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Selectors([REDACTED])")
    }
}

fn selector_len(value: &str) -> Result<u16, TransferError> {
    u16::try_from(value.len())
        .ok()
        .filter(|length| *length != 0)
        .ok_or(TransferError::Malformed)
}

#[derive(Clone)]
pub struct Frame {
    pub selectors: Selectors,
    pub kind: Kind,
    pub reset: Option<ResetStatus>,
    pub offset: u64,
    pub payload: Bytes,
}

impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frame")
            .field("kind", &self.kind)
            .field("reset", &self.reset)
            .field("offset", &self.offset)
            .field("payload_len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum FrameError {
    #[error("unrouteable EIPD frame")]
    Unrouteable,
    #[error("malformed EIPD frame")]
    Malformed(Selectors),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TransferError {
    #[error("malformed or unexpected EIPD frame")]
    Malformed,
    #[error("EIPD chunk window has no credit")]
    NoCredit,
    #[error("EIPD frame exceeds its byte budget")]
    TooLarge,
}

fn valid_shape(kind: Kind, reset: Option<ResetStatus>, offset: u64, length: usize) -> bool {
    (kind == Kind::Reset) == reset.is_some()
        && (kind == Kind::Chunk) == (length != 0)
        && u32::try_from(length).is_ok_and(|size| offset.checked_add(u64::from(size)).is_some())
        && (!matches!(kind, Kind::Attach | Kind::Attached) || offset == 0)
}

impl Frame {
    /// # Errors
    /// Rejects invalid frame shape and frames exceeding the effective byte limit.
    pub fn encode(&self, limit: usize) -> Result<Bytes, TransferError> {
        let length = self
            .selectors
            .overhead()
            .checked_add(self.payload.len())
            .filter(|n| *n <= limit)
            .ok_or(TransferError::TooLarge)?;
        if !valid_shape(self.kind, self.reset, self.offset, self.payload.len()) {
            return Err(TransferError::Malformed);
        }
        let payload_length =
            u32::try_from(self.payload.len()).map_err(|_| TransferError::TooLarge)?;
        let mut output = BytesMut::with_capacity(length);
        output.extend_from_slice(b"EIPD");
        output.put_u8(1);
        output.put_u8(self.kind as u8);
        output.put_u16(self.reset.map_or(0, |s| s as u16));
        output.put_u16(selector_len(self.selectors.session())?);
        output.put_u16(selector_len(self.selectors.handle())?);
        output.put_u64(self.offset);
        output.put_u32(payload_length);
        output.extend_from_slice(self.selectors.session().as_bytes());
        output.extend_from_slice(self.selectors.handle().as_bytes());
        output.extend_from_slice(&self.payload);
        Ok(output.freeze())
    }

    /// # Errors
    /// Classifies errors by whether the selectors can safely identify a transfer.
    pub fn decode(body: &Bytes, limit: usize) -> Result<Self, FrameError> {
        let Some(mut header) = body.get(..HEADER_LEN) else {
            return Err(FrameError::Unrouteable);
        };
        if !header.starts_with(b"EIPD\x01") {
            return Err(FrameError::Unrouteable);
        }
        header.advance(5);
        let kind = Kind::parse(header.get_u8());
        let status = header.get_u16();
        let session_len = usize::from(header.get_u16());
        let handle_len = usize::from(header.get_u16());
        let offset = header.get_u64();
        let payload_len = header.get_u32() as usize;
        let session_end = HEADER_LEN
            .checked_add(session_len)
            .ok_or(FrameError::Unrouteable)?;
        let payload_start = session_end
            .checked_add(handle_len)
            .ok_or(FrameError::Unrouteable)?;
        let total = payload_start.checked_add(payload_len);
        // Take verified, borrowed selectors before allocating; the payload remains a slice of the carrier frame.
        let session = body
            .get(HEADER_LEN..session_end)
            .and_then(|s| std::str::from_utf8(s).ok())
            .filter(|s| !s.is_empty())
            .ok_or(FrameError::Unrouteable)?;
        let handle = body
            .get(session_end..payload_start)
            .and_then(|s| std::str::from_utf8(s).ok())
            .filter(|s| !s.is_empty())
            .ok_or(FrameError::Unrouteable)?;
        let selectors = || Selectors {
            session: session.to_owned(),
            handle: handle.to_owned(),
        };
        let kind = kind.ok_or_else(|| FrameError::Malformed(selectors()))?;
        let reset = ResetStatus::parse(status);
        if total != Some(body.len())
            || body.len() > limit
            || status != 0 && reset.is_none()
            || !valid_shape(kind, reset, offset, payload_len)
        {
            return Err(FrameError::Malformed(selectors()));
        }
        Ok(Self {
            selectors: selectors(),
            kind,
            reset,
            offset,
            payload: body.slice(payload_start..),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    New,
    Attaching,
    Attached,
    EndSent,
    Ended,
    Reset,
}

/// Sequencing for one Host transfer, owned by one carrier attachment. An instance is
/// never moved to a successor attachment, Session, handle, or direction.
pub struct TransferState {
    selectors: Selectors,
    direction: Direction,
    phase: Phase,
    total: u64,
    boundaries: VecDeque<u64>,
}

impl TransferState {
    #[must_use]
    pub fn new(selectors: Selectors, direction: Direction) -> Self {
        Self {
            selectors,
            direction,
            phase: Phase::New,
            total: 0,
            boundaries: VecDeque::with_capacity(WINDOW),
        }
    }

    #[must_use]
    pub fn outstanding(&self) -> usize {
        self.boundaries.len()
    }

    #[must_use]
    pub fn total(&self) -> u64 {
        self.total
    }

    pub(crate) fn attached(&self) -> bool {
        matches!(self.phase, Phase::Attached | Phase::EndSent | Phase::Ended)
    }
    pub(crate) fn ended(&self) -> bool {
        self.phase == Phase::Ended
    }

    fn frame(&self, kind: Kind, offset: u64, payload: Bytes) -> Frame {
        Frame {
            selectors: self.selectors.clone(),
            kind,
            reset: None,
            offset,
            payload,
        }
    }

    /// # Errors
    /// Rejects a second attachment.
    pub fn attach(&mut self) -> Result<Frame, TransferError> {
        if self.phase != Phase::New {
            return Err(TransferError::Malformed);
        }
        self.phase = Phase::Attaching;
        Ok(self.frame(Kind::Attach, 0, Bytes::new()))
    }

    fn advance(&mut self, length: usize) -> Result<(), TransferError> {
        if length == 0 {
            return Err(TransferError::Malformed);
        }
        if self.outstanding() == WINDOW {
            return Err(TransferError::NoCredit);
        }
        self.total = self
            .total
            .checked_add(length as u64)
            .ok_or(TransferError::Malformed)?;
        self.boundaries.push_back(self.total);
        Ok(())
    }

    /// # Errors
    /// Rejects the wrong direction or phase, offset overflow, and an exhausted window.
    pub fn send_chunk(&mut self, payload: Bytes) -> Result<Frame, TransferError> {
        if self.phase != Phase::Attached || self.direction != Direction::ClientToServer {
            return Err(TransferError::Malformed);
        }
        let offset = self.total;
        self.advance(payload.len())?;
        Ok(self.frame(Kind::Chunk, offset, payload))
    }

    /// # Errors
    /// Rejects the wrong direction or phase and an undrained credit window.
    pub fn send_end(&mut self) -> Result<Frame, TransferError> {
        if self.phase != Phase::Attached || self.direction != Direction::ClientToServer {
            return Err(TransferError::Malformed);
        }
        if self.outstanding() != 0 {
            return Err(TransferError::NoCredit);
        }
        self.phase = Phase::EndSent;
        Ok(self.frame(Kind::End, self.total, Bytes::new()))
    }

    /// # Errors
    /// Rejects incoming traffic that doesn't match the exact transfer's direction, state, or byte progression.
    pub fn receive(&mut self, frame: &Frame) -> Result<(), TransferError> {
        if frame.selectors != self.selectors
            || !valid_shape(frame.kind, frame.reset, frame.offset, frame.payload.len())
        {
            return Err(TransferError::Malformed);
        }
        match (self.phase, self.direction, frame.kind) {
            (Phase::Attaching, _, Kind::Attached) => self.phase = Phase::Attached,
            (Phase::Attached, Direction::ServerToClient, Kind::Chunk)
                if frame.offset == self.total =>
            {
                self.advance(frame.payload.len())?;
            }
            (Phase::Attached, Direction::ServerToClient, Kind::End)
                if frame.offset == self.total && self.boundaries.is_empty() =>
            {
                self.phase = Phase::Ended;
            }
            (Phase::Attached, Direction::ClientToServer, Kind::Credit) => {
                self.consume(frame.offset)?;
            }
            (Phase::EndSent, Direction::ClientToServer, Kind::EndAck)
                if frame.offset == self.total =>
            {
                self.phase = Phase::Ended;
            }
            (
                Phase::Attaching | Phase::Attached | Phase::EndSent | Phase::Ended,
                _,
                Kind::Reset,
            ) => self.phase = Phase::Reset,
            _ => return Err(TransferError::Malformed),
        }
        Ok(())
    }

    fn consume(&mut self, offset: u64) -> Result<(), TransferError> {
        let pos = self
            .boundaries
            .iter()
            .position(|end| *end == offset)
            .ok_or(TransferError::Malformed)?;
        self.boundaries.drain(..=pos);
        Ok(())
    }

    /// # Errors
    /// Rejects credit that cannot acknowledge an outstanding received chunk boundary.
    pub fn credit(&mut self, offset: u64) -> Result<Frame, TransferError> {
        if self.phase != Phase::Attached || self.direction != Direction::ServerToClient {
            return Err(TransferError::Malformed);
        }
        self.consume(offset)?;
        Ok(self.frame(Kind::Credit, offset, Bytes::new()))
    }

    #[must_use]
    pub fn reset(&mut self, status: ResetStatus) -> Frame {
        self.phase = Phase::Reset;
        self.boundaries.clear();
        Frame {
            reset: Some(status),
            ..self.frame(Kind::Reset, self.total, Bytes::new())
        }
    }
}
