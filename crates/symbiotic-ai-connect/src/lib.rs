//! Control-side native CLI/API AI broker (`symbiotic-ai-connection-service`) and
//! worker-side sandboxed MCP harness (`symbiotic-agent-harness`) communicating over
//! duplex HTTP/2 (`h2c`) NDJSON streams (`/agent/streams/ai-connect`).

pub mod drivers;
pub mod harness;
pub mod mcp_bridge;
pub mod protocol;
pub mod service;
pub mod vault;

use thiserror::Error;

/// Unified crate error mapped to safe, non-secret reason codes.
#[derive(Debug, Error)]
pub enum AiError {
    /// Vault or secret custody refusal.
    #[error("vault_refusal:{0}")]
    Vault(&'static str),
    /// Configuration or request validation failure.
    #[error("config_invalid:{0}")]
    Config(String),
    /// Account pool unavailable or rate limited.
    #[error("account_unavailable:{0}")]
    AccountUnavailable(String),
    /// Driver execution or protocol error.
    #[error("driver_failed:{0}")]
    Driver(String),
    /// Worker harness or MCP jail error.
    #[error("harness_failed:{0}")]
    Harness(String),
    /// Transport or I/O failure.
    #[error("io_error:{0}")]
    Io(#[from] std::io::Error),
    /// JSON serialization/deserialization error.
    #[error("json_error:{0}")]
    Json(#[from] serde_json::Error),
}

/// Convenience result alias.
pub type Result<T> = std::result::Result<T, AiError>;

/// Incremental line-framed NDJSON reader over an HTTP `Incoming` body.
pub(crate) struct NdjsonReader {
    body: hyper::body::Incoming,
    buf: Vec<u8>,
    eof: bool,
    max_line_bytes: usize,
}

impl NdjsonReader {
    pub fn new(body: hyper::body::Incoming, max_line_bytes: usize) -> Self {
        Self {
            body,
            buf: Vec::with_capacity(4096),
            eof: false,
            max_line_bytes,
        }
    }

    pub async fn next_line(&mut self) -> Result<Option<String>> {
        use http_body_util::BodyExt;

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
                    .map_err(|_| AiError::Driver("ndjson_invalid_utf8".into()))?;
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
                    .map_err(|_| AiError::Driver("ndjson_invalid_utf8".into()))?;
                if text.trim().is_empty() {
                    return Ok(None);
                }
                return Ok(Some(text));
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        if self.buf.len() + data.len() > self.max_line_bytes {
                            return Err(AiError::Driver("ndjson_line_too_large".into()));
                        }
                        self.buf.extend_from_slice(&data);
                    }
                }
                Some(Err(err)) => return Err(AiError::Driver(format!("stream_read_error: {err}"))),
                None => self.eof = true,
            }
        }
    }
}
