//! Incremental line-framed NDJSON reader over a Hyper `Incoming` HTTP/2 body.

use crate::{HarnessError, Result};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use std::collections::VecDeque;

/// Synchronous line splitter enforcing a per-line byte bound rather than a per-chunk bound.
pub struct NdjsonDecoder {
    pending: Vec<u8>,
    pending_cr: bool,
    ready: VecDeque<String>,
    max_line_bytes: usize,
}

impl NdjsonDecoder {
    /// Construct a decoder capping individual NDJSON lines (excluding newline) at `max_line_bytes`.
    pub fn new(max_line_bytes: usize) -> Self {
        Self {
            pending: Vec::with_capacity(4096),
            pending_cr: false,
            ready: VecDeque::new(),
            max_line_bytes,
        }
    }

    /// Feed raw bytes and extract complete non-blank lines while checking per-line bounds.
    pub fn feed_chunk(&mut self, mut chunk: &[u8]) -> Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        if self.pending_cr {
            self.pending_cr = false;
            if chunk[0] == b'\n' {
                let line_bytes = std::mem::take(&mut self.pending);
                push_non_empty(&mut self.ready, line_bytes)?;
                chunk = &chunk[1..];
            } else {
                if self.pending.len() >= self.max_line_bytes {
                    return Err(HarnessError::Protocol("ndjson_line_too_large".into()));
                }
                self.pending.push(b'\r');
            }
        }

        for piece in chunk.split_inclusive(|&b| b == b'\n') {
            let ends_with_nl = piece.ends_with(b"\n");
            let mut seg = if ends_with_nl {
                &piece[..piece.len() - 1]
            } else {
                piece
            };
            if ends_with_nl {
                if seg.ends_with(b"\r") {
                    seg = &seg[..seg.len() - 1];
                }
                if !self.pending.is_empty() {
                    if self.pending.len().saturating_add(seg.len()) > self.max_line_bytes {
                        return Err(HarnessError::Protocol("ndjson_line_too_large".into()));
                    }
                    self.pending.extend_from_slice(seg);
                    let line_bytes = std::mem::take(&mut self.pending);
                    push_non_empty(&mut self.ready, line_bytes)?;
                } else {
                    if seg.len() > self.max_line_bytes {
                        return Err(HarnessError::Protocol("ndjson_line_too_large".into()));
                    }
                    push_non_empty(&mut self.ready, seg.to_vec())?;
                }
            } else {
                if seg.ends_with(b"\r") {
                    seg = &seg[..seg.len() - 1];
                    self.pending_cr = true;
                }
                if self.pending.len().saturating_add(seg.len()) > self.max_line_bytes {
                    return Err(HarnessError::Protocol("ndjson_line_too_large".into()));
                }
                self.pending.extend_from_slice(seg);
            }
        }
        Ok(())
    }

    /// Pop the next ready line or flush the final unterminated line if `eof` is true.
    pub fn take_ready(&mut self, eof: bool) -> Result<Option<String>> {
        if let Some(line) = self.ready.pop_front() {
            return Ok(Some(line));
        }
        if eof {
            if self.pending_cr {
                self.pending_cr = false;
                if self.pending.len() >= self.max_line_bytes {
                    return Err(HarnessError::Protocol("ndjson_line_too_large".into()));
                }
                self.pending.push(b'\r');
            }
            if !self.pending.is_empty() {
                let tail = std::mem::take(&mut self.pending);
                push_non_empty(&mut self.ready, tail)?;
                return Ok(self.ready.pop_front());
            }
        }
        Ok(None)
    }
}

/// Buffered line-by-line NDJSON reader over an HTTP/2 `Incoming` body.
pub struct NdjsonReader {
    body: Incoming,
    decoder: NdjsonDecoder,
    eof: bool,
}

impl NdjsonReader {
    /// Construct a reader capping individual NDJSON lines (excluding newline) at `max_line_bytes`.
    pub fn new(body: Incoming, max_line_bytes: usize) -> Self {
        Self {
            body,
            decoder: NdjsonDecoder::new(max_line_bytes),
            eof: false,
        }
    }

    /// Read the next non-blank NDJSON line, or `None` on clean end-of-stream.
    pub async fn next_line(&mut self) -> Result<Option<String>> {
        loop {
            if let Some(line) = self.decoder.take_ready(self.eof)? {
                return Ok(Some(line));
            }
            if self.eof {
                return Ok(None);
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        self.decoder.feed_chunk(&data)?;
                    }
                }
                Some(Err(err)) => {
                    return Err(HarnessError::Protocol(format!("stream_read_error: {err}")));
                }
                None => self.eof = true,
            }
        }
    }
}

/// Decode a sequence of raw NDJSON chunks against `max_line_bytes` (used by unit tests and fuzzers).
pub fn parse_chunks_with_limit(chunks: &[&[u8]], max_line_bytes: usize) -> Result<Vec<String>> {
    let mut decoder = NdjsonDecoder::new(max_line_bytes);
    for chunk in chunks {
        decoder.feed_chunk(chunk)?;
    }
    let mut out = Vec::new();
    while let Some(line) = decoder.take_ready(true)? {
        out.push(line);
    }
    Ok(out)
}

fn push_non_empty(ready: &mut VecDeque<String>, bytes: Vec<u8>) -> Result<()> {
    let text = String::from_utf8(bytes)
        .map_err(|_| HarnessError::Protocol("ndjson_invalid_utf8".into()))?;
    if !text.trim().is_empty() {
        ready.push_back(text);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_multi_line_chunk_larger_than_single_line_limit() {
        let a = "a".repeat(50);
        let b = "b".repeat(50);
        let combined = format!("{a}\n{b}\n");
        let lines = parse_chunks_with_limit(&[combined.as_bytes()], 64).unwrap();
        assert_eq!(lines, vec![a, b]);
    }

    #[test]
    fn allows_split_line_across_chunks_and_rejects_oversized_single_line() {
        let first = format!("{}\n{}", "x".repeat(40), "y".repeat(40));
        let second = format!("{}\n", "y".repeat(20));
        let lines = parse_chunks_with_limit(&[first.as_bytes(), second.as_bytes()], 64).unwrap();
        assert_eq!(lines, vec!["x".repeat(40), "y".repeat(60)]);

        let too_long = format!("{}\n", "z".repeat(65));
        assert!(parse_chunks_with_limit(&[too_long.as_bytes()], 64).is_err());
    }

    #[test]
    fn accepts_exact_limit_line_with_intact_and_split_crlf() {
        let payload = "a".repeat(64);
        let intact = format!("{payload}\r\n");
        assert_eq!(
            parse_chunks_with_limit(&[intact.as_bytes()], 64).unwrap(),
            vec![payload.clone()]
        );

        // Split CRLF right at the 64-byte payload boundary: chunk 1 ends in '\r', chunk 2 starts with '\n'.
        let chunk1 = format!("{payload}\r");
        assert_eq!(
            parse_chunks_with_limit(&[chunk1.as_bytes(), b"\n"], 64).unwrap(),
            vec![payload.clone()]
        );
        assert_eq!(
            parse_chunks_with_limit(&[chunk1.as_bytes(), b"", b"\n"], 64).unwrap(),
            vec![payload.clone()]
        );
        assert_eq!(
            parse_chunks_with_limit(&[payload.as_bytes(), b"\r", b"\n"], 64).unwrap(),
            vec![payload.clone()]
        );

        // Exact-limit payload followed by '\r' that is NOT part of CRLF exceeds 64 bytes.
        assert!(parse_chunks_with_limit(&[chunk1.as_bytes()], 64).is_err());
        assert!(parse_chunks_with_limit(&[chunk1.as_bytes(), b"x\n"], 64).is_err());

        // 63-byte payload + literal trailing '\r' at EOF fits in 64 bytes.
        let short_with_cr = format!("{}\r", "b".repeat(63));
        assert_eq!(
            parse_chunks_with_limit(&[short_with_cr.as_bytes()], 64).unwrap(),
            vec![short_with_cr]
        );
    }
}
