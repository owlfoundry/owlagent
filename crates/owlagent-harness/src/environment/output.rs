use std::collections::VecDeque;

use serde::Serialize;

use super::{EnvironmentError, Result};

/// Observation of a UTF-8 page. All offsets and gap counts are in original source bytes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct OutputPage {
    pub requested_offset: u64,
    pub start_offset: u64,
    pub next_offset: u64,
    pub retained_start: u64,
    pub observed_end: u64,
    pub omitted_before_bytes: u64,
    pub decode_gap_bytes: usize,
    pub observation_closed: bool,
    /// The producer finished and all source bytes remain available, irrespective of this page.
    pub content_complete: bool,
    pub eof: bool,
    pub text: String,
}

/// Independent, non-consuming output for one native stream.
#[derive(Debug)]
pub struct OutputBuffer {
    capacity: usize,
    bytes: VecDeque<u8>,
    end: u64,
    closed: bool,
    eof: bool,
}

impl OutputBuffer {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            bytes: VecDeque::new(),
            end: 0,
            closed: false,
            eof: false,
        }
    }

    /// # Panics
    /// Appending to a closed observation is a provider lifecycle error.
    pub fn append(&mut self, bytes: &[u8]) {
        assert!(!self.closed, "closed output stream");
        self.end += bytes.len() as u64;
        let kept = &bytes[bytes.len().saturating_sub(self.capacity)..];
        let drop = self.bytes.len().saturating_sub(self.capacity - kept.len());
        self.bytes.drain(..drop);
        self.bytes.extend(kept);
    }

    pub fn close(&mut self, eof: bool) {
        self.closed = true;
        self.eof |= eof;
    }

    /// # Errors
    /// Rejects future offsets and pages too small to advance.
    pub fn page(&self, requested_offset: u64, limit: usize) -> Result<OutputPage> {
        if requested_offset > self.end {
            return Err(EnvironmentError::InvalidOffset);
        }
        if limit == 0 {
            return Err(EnvironmentError::Limit);
        }
        let retained_start = self.end - self.bytes.len() as u64;
        let start = requested_offset.max(retained_start);
        let index = usize::try_from(start - retained_start).map_err(|_| EnvironmentError::Limit)?;
        let mut bytes: Vec<_> = self
            .bytes
            .iter()
            .skip(index)
            .take(limit.saturating_add(3))
            .copied()
            .collect();
        let prefix = if start == retained_start && retained_start != 0 {
            bytes.iter().take_while(|b| **b & 0xc0 == 0x80).count()
        } else {
            0
        };
        // Consume a retained prefix ending inside an already omitted character, even if over-page.
        let prefix = if prefix == bytes.len() && bytes.len() < self.bytes.len() - index {
            self.bytes
                .iter()
                .skip(index)
                .take_while(|b| **b & 0xc0 == 0x80)
                .count()
        } else {
            prefix
        };
        if prefix > 0 {
            bytes = self
                .bytes
                .iter()
                .skip(index + prefix)
                .take(limit.saturating_add(3))
                .copied()
                .collect();
        }
        let (text, consumed, decode_gap_bytes) = decode_page(
            &bytes,
            limit,
            self.closed,
            prefix == 0 && start == requested_offset,
        )?;
        let start_offset = start + prefix as u64;
        Ok(OutputPage {
            requested_offset,
            start_offset,
            next_offset: start_offset + consumed as u64,
            retained_start,
            observed_end: self.end,
            omitted_before_bytes: start_offset - requested_offset,
            decode_gap_bytes,
            observation_closed: self.closed,
            content_complete: self.eof && retained_start == 0,
            eof: self.eof,
            text,
        })
    }
}

/// Decode one bounded observation. `closed` is meaningful only at the end of available bytes.
pub(super) fn decode_page(
    bytes: &[u8],
    limit: usize,
    closed: bool,
    no_prefix_gap: bool,
) -> Result<(String, usize, usize)> {
    let mut text = String::new();
    let mut consumed = 0;
    let mut decode_gap_bytes = 0;
    while consumed < limit && consumed < bytes.len() {
        let rest = &bytes[consumed..];
        let (valid, invalid) = match std::str::from_utf8(rest) {
            Ok(valid) => (valid, None),
            Err(error) => (
                std::str::from_utf8(&rest[..error.valid_up_to()])
                    .map_err(|_| EnvironmentError::Io)?,
                Some(error.error_len()),
            ),
        };
        let budget = limit - consumed;
        let count = valid.floor_char_boundary(budget.min(valid.len()));
        text.push_str(&valid[..count]);
        consumed += count;
        if count < valid.len() {
            if consumed == 0 {
                return Err(EnvironmentError::Limit);
            }
            break;
        }
        let Some(invalid) = invalid else {
            break;
        };
        let Some(size) = invalid.or_else(|| closed.then(|| rest.len() - valid.len())) else {
            break;
        };
        if size > limit - consumed && invalid.is_some() {
            if consumed == 0 && no_prefix_gap {
                return Err(EnvironmentError::Limit);
            }
            break;
        }
        consumed += size;
        decode_gap_bytes += size;
    }
    Ok((text, consumed, decode_gap_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_gaps_and_utf8_page_boundaries_use_source_offsets() {
        let mut stdout = OutputBuffer::new(9);
        let mut stderr = OutputBuffer::new(4);
        stdout.append("xx€aa🦉z".as_bytes());
        stderr.append(b"error!");
        let first = stdout.page(0, 2).unwrap();
        assert_eq!(
            (
                first.start_offset,
                first.omitted_before_bytes,
                first.next_offset,
                first.text.as_str()
            ),
            (5, 5, 7, "aa")
        );
        assert_eq!(stdout.page(0, 2).unwrap(), first);
        assert_eq!(stdout.page(7, 3), Err(EnvironmentError::Limit));
        assert_eq!(stdout.page(7, 4).unwrap().next_offset, 11);
        assert_eq!(stderr.page(0, 4).unwrap().text, "ror!");
        assert_eq!(stdout.page(13, 5), Err(EnvironmentError::InvalidOffset));
    }

    #[test]
    fn producer_eof_remains_confirmed_after_repeated_cleanup() {
        let mut output = OutputBuffer::new(10);
        output.append(b"tail");
        output.close(true);
        let terminal = output.page(4, 10).unwrap();
        assert!(terminal.eof);
        output.close(false);
        assert_eq!(output.page(4, 10).unwrap(), terminal);
    }

    #[test]
    fn a_prefix_gap_does_not_make_an_oversize_character_fit() {
        let mut output = OutputBuffer::new(3);
        output.append("x€".as_bytes());
        assert_eq!(output.page(0, 1), Err(EnvironmentError::Limit));
        assert_eq!(output.page(0, 3).unwrap().text, "€");
    }

    #[test]
    fn a_partial_suffix_waits_until_terminal_and_invalid_bytes_make_progress() {
        let mut output = OutputBuffer::new(20);
        output.append(b"\xffa\xe2\x82");
        let page = output.page(0, 8).unwrap();
        assert_eq!(
            (page.next_offset, page.decode_gap_bytes, page.text.as_str()),
            (2, 1, "a")
        );
        assert_eq!(output.page(2, 8).unwrap().next_offset, 2);
        output.close(false);
        let page = output.page(2, 8).unwrap();
        assert_eq!(
            (
                page.next_offset,
                page.decode_gap_bytes,
                page.observation_closed,
                page.eof
            ),
            (4, 2, true, false)
        );
    }
}
