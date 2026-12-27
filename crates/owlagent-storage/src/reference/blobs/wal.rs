use std::{
    fs::File,
    io::{BufReader, Read, Seek, Write},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::Operation;
use crate::StoreError;

pub(super) const NAME: &str = "pins.wal";
const FRAME_HEADER: usize = 8 + 32;
const COMPACT_RECORDS: usize = 64;
const COMPACT_BYTES: u64 = 256 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record<T> {
    pub(super) sequence: u64,
    pub(super) operation: T,
}

pub(super) struct Frame {
    header: [u8; FRAME_HEADER],
    body: Vec<u8>,
}

impl Frame {
    pub(super) fn encode(sequence: u64, operation: &Operation) -> Result<Self, StoreError> {
        let body = serde_json::to_vec(&Record {
            sequence,
            operation,
        })
        .map_err(|_| StoreError::Integrity)?;
        let len = u32::try_from(body.len()).map_err(|_| StoreError::InvalidLimit)?;
        let mut header = [0; FRAME_HEADER];
        header[..4].copy_from_slice(&len.to_be_bytes());
        // Validate the length independently so a damaged length is not mistaken for a torn tail.
        header[4..8].copy_from_slice(&(!len).to_be_bytes());
        header[8..].copy_from_slice(&Sha256::digest(&body));
        Ok(Self { header, body })
    }
}

pub(super) struct PinWal {
    file: File,
    records: usize,
    bytes: u64,
    #[cfg(test)]
    pub(super) fail_after_write: bool,
}

impl PinWal {
    pub(super) fn open(file: File) -> Result<Self, StoreError> {
        let bytes = file.metadata().map_err(|_| StoreError::Io)?.len();
        Ok(Self {
            file,
            bytes,
            records: 0,
            #[cfg(test)]
            fail_after_write: false,
        })
    }

    pub(super) fn replay(
        &mut self,
        mut through: u64,
        mut apply: impl FnMut(Operation) -> Result<(), StoreError>,
    ) -> Result<u64, StoreError> {
        let mut reader = BufReader::new(&mut self.file);
        let mut remaining = self.bytes;
        let mut previous: Option<u64> = None;
        while remaining >= FRAME_HEADER as u64 {
            let mut header = [0; FRAME_HEADER];
            reader.read_exact(&mut header).map_err(|_| StoreError::Io)?;
            remaining -= FRAME_HEADER as u64;
            let len = u32::from_be_bytes(header[..4].try_into().expect("frame length"));
            let inverse = u32::from_be_bytes(header[4..8].try_into().expect("length complement"));
            if len == 0 || inverse != !len {
                return Err(StoreError::Integrity);
            }
            if u64::from(len) > remaining {
                break; // An incomplete final append cannot have been acknowledged.
            }
            let len = len as usize;
            let mut body = Vec::new();
            body.try_reserve_exact(len).map_err(|_| StoreError::Io)?;
            reader
                .by_ref()
                .take(len as u64)
                .read_to_end(&mut body)
                .map_err(|_| StoreError::Io)?;
            if body.len() != len || Sha256::digest(&body)[..] != header[8..] {
                return Err(StoreError::Integrity);
            }
            let record: Record<Operation> =
                serde_json::from_slice(&body).map_err(|_| StoreError::Integrity)?;
            if record.sequence == 0
                || previous.is_some_and(|n| n.checked_add(1) != Some(record.sequence))
            {
                return Err(StoreError::Integrity);
            }
            previous = Some(record.sequence);
            if record.sequence > through {
                if through.checked_add(1) != Some(record.sequence) {
                    return Err(StoreError::Integrity);
                }
                apply(record.operation)?;
                through = record.sequence;
            }
            remaining -= len as u64;
        }
        Ok(through)
    }

    pub(super) fn append(&mut self, frame: &Frame) -> Result<(), StoreError> {
        // The directory lock gives us the only writer. Opening an empty log and
        // checkpoint truncation leave the cursor ready for sequential appends.
        // Once a write is attempted the owner cannot know how much reached disk.
        self.file
            .write_all(&frame.header)
            .and_then(|()| self.file.write_all(&frame.body))
            .map_err(|_| StoreError::OutcomeUnknown)?;
        #[cfg(test)]
        if std::mem::take(&mut self.fail_after_write) {
            return Err(StoreError::OutcomeUnknown);
        }
        self.file
            .sync_data()
            .map_err(|_| StoreError::OutcomeUnknown)?;
        self.records += 1;
        self.bytes += FRAME_HEADER as u64 + frame.body.len() as u64;
        Ok(())
    }

    pub(super) fn needs_checkpoint(&self) -> bool {
        self.records >= COMPACT_RECORDS || self.bytes >= COMPACT_BYTES
    }

    pub(super) fn is_empty(&self) -> bool {
        self.bytes == 0
    }

    pub(super) fn truncate(&mut self) -> Result<(), StoreError> {
        self.file
            .set_len(0)
            .and_then(|()| self.file.rewind())
            .and_then(|()| self.file.sync_data())
            .map_err(|_| StoreError::OutcomeUnknown)?;
        self.records = 0;
        self.bytes = 0;
        Ok(())
    }
}
