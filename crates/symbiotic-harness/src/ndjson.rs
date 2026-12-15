//! Incremental line-framed NDJSON reader over a Hyper `Incoming` HTTP/2 body.

use crate::{HarnessError, Result};
use http_body_util::BodyExt;
use hyper::body::Incoming;

/// Buffered line-by-line NDJSON reader with an upper line byte bound.
pub struct NdjsonReader {
    body: Incoming,
    buf: Vec<u8>,
    eof: bool,
    max_line_bytes: usize,
}

impl NdjsonReader {
    /// Construct a reader capping individual NDJSON lines at `max_line_bytes`.
    pub fn new(body: Incoming, max_line_bytes: usize) -> Self {
        Self {
            body,
            buf: Vec::with_capacity(4096),
            eof: false,
            max_line_bytes,
        }
    }

    /// Read the next non-blank NDJSON line, or `None` on clean end-of-stream.
    pub async fn next_line(&mut self) -> Result<Option<String>> {
        loop {
            if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
                let mut line = self.buf.drain(..=pos).collect::<Vec<u8>>();
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                let text = String::from_utf8(line)
                    .map_err(|_| HarnessError::Protocol("ndjson_invalid_utf8".into()))?;
                if text.trim().is_empty() {
                    continue;
                }
                return Ok(Some(text));
            }
            if self.eof {
                if self.buf.is_empty() {
                    return Ok(None);
                }
                let tail = std::mem::take(&mut self.buf);
                let text = String::from_utf8(tail)
                    .map_err(|_| HarnessError::Protocol("ndjson_invalid_utf8".into()))?;
                if text.trim().is_empty() {
                    return Ok(None);
                }
                return Ok(Some(text));
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        if self.buf.len() + data.len() > self.max_line_bytes {
                            return Err(HarnessError::Protocol("ndjson_line_too_large".into()));
                        }
                        self.buf.extend_from_slice(&data);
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
