//! Duplex HTTP/2 NDJSON wire contract between `symbiotic-harness` and
//! `symbiotic-gateway` CLI sessions over `/agent/streams/harness`.
//! Wire-compatible with `spaceport-core::http::harness`.

use crate::{HarnessError, Result};
use serde::{Deserialize, Serialize};

/// Stream path opened on `/agent/streams/harness`.
pub const ROUTE: &str = "/agent/streams/harness";
/// Response header carrying an opening refusal code.
pub const ERROR: &str = "spaceport-harness-error";
/// Registry-bound machine attribution header.
pub const MACHINE: &str = "x-symbiotic-machine";
/// Run attribution header supplied by the caller.
pub const RUN: &str = "x-symbiotic-run";

const MAX_FAMILY_LEN: usize = 64;
const MAX_MODEL_LEN: usize = 128;
const MAX_PROMPT_BYTES: usize = 4 * 1024 * 1024;
const MAX_SYSTEM_APPEND_BYTES: usize = 256 * 1024;
const MAX_TIMEOUT_SECS: u64 = 3600;
/// Shared maximum serialized NDJSON frame size in bytes (excluding trailing `\n`).
/// Covers worst-case 6x JSON escaping of 2 MiB file payloads plus JSON-RPC envelope overhead.
pub const MAX_NDJSON_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Execution mode requested by the worker harness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Single prompt + optional structured output schema, zero reverse tool calls.
    Stateless,
    /// Bidirectional workspace tool calls executed inside the worker sandbox.
    McpBridge,
}

/// Initial prompt invocation sent by `symbiotic-harness`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvokeRequest {
    /// Target family (`agy`, `claude`, `codex`, etc.).
    pub family: String,
    /// Optional explicit model identifier within the family.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Stateless structured output or duplex MCP bridge.
    pub mode: Mode,
    /// Well-scoped task prompt constructed by the worker harness.
    pub prompt: String,
    /// Optional system prompt appendix (for example, ACP `systemPrompt.append`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt_append: Option<String>,
    /// Optional JSON Schema enforcing structured final output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json_schema: Option<serde_json::Value>,
    /// Optional execution deadline in seconds (`1..=3600`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// Advertised worker MCP tool names (informational / preflight check).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_tools: Vec<String>,
}

impl InvokeRequest {
    /// Validate bounds and reject flag-injection / control-character inputs before dispatch.
    pub fn validate(&self) -> Result<()> {
        if !valid_family(&self.family) {
            return Err(HarnessError::InvalidInput(
                "family must be 1..=64 ASCII [a-z0-9-] chars".into(),
            ));
        }
        if let Some(model) = &self.model {
            validate_model_id(model)?;
        }
        if self.prompt.trim().is_empty()
            || self.prompt.len() > MAX_PROMPT_BYTES
            || self.prompt.bytes().any(|b| b == 0)
        {
            return Err(HarnessError::InvalidInput(
                "prompt must be non-empty, <= 4 MiB, and free of NUL bytes".into(),
            ));
        }
        if let Some(sys) = &self.system_prompt_append
            && (sys.len() > MAX_SYSTEM_APPEND_BYTES || sys.bytes().any(|b| b == 0))
        {
            return Err(HarnessError::InvalidInput(
                "system_prompt_append must be <= 256 KiB and free of NUL bytes".into(),
            ));
        }
        if let Some(secs) = self.timeout_secs
            && (secs == 0 || secs > MAX_TIMEOUT_SECS)
        {
            return Err(HarnessError::InvalidInput(
                "timeout_secs must be within 1..=3600".into(),
            ));
        }
        Ok(())
    }
}

/// Validate a model family identifier (`1..=64` ASCII lowercase/digits/hyphen).
pub fn valid_family(family: &str) -> bool {
    !family.is_empty()
        && family.len() <= MAX_FAMILY_LEN
        && family
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Validate an optional explicit model name against flag-injection and control characters.
pub fn validate_model_id(model: &str) -> Result<()> {
    if model.is_empty() || model.len() > MAX_MODEL_LEN {
        return Err(HarnessError::InvalidInput(
            "model must be 1..=128 characters".into(),
        ));
    }
    if model.starts_with('-') {
        return Err(HarnessError::InvalidInput(
            "model must not start with '-'".into(),
        ));
    }
    if model.chars().any(|c| c == '\0' || c.is_control()) {
        return Err(HarnessError::InvalidInput(
            "model must not contain NUL or control characters".into(),
        ));
    }
    Ok(())
}

/// Validate Spaceport machine or run identity header value (`1..=64` `[A-Za-z0-9._-]`).
pub fn valid_identity(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// NDJSON frame sent from worker (`symbiotic-harness`) to control (`symbiotic-gateway`).
///
/// Uses an explicit `Deserialize` implementation instead of `#[serde(tag = "type")]` derive so
/// `serde_json`'s `arbitrary_precision` feature (enabled by sibling workspace crates) never fails
/// on buffered `f64` fields while still enforcing `deny_unknown_fields` per variant.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    /// Start an invocation (must be the first frame).
    Invoke(InvokeRequest),
    /// Reply to a matching `ServerFrame::McpRequest`.
    McpResponse {
        /// Correlation ID copied from `McpRequest::id`.
        id: String,
        /// HTTP status code from the worker MCP handler (200 or 202).
        status: u16,
        /// JSON-RPC response payload (or `null` for 202 Accepted).
        body: serde_json::Value,
    },
    /// Request cancellation of the running invocation.
    Cancel,
}

impl<'de> Deserialize<'de> for ClientFrame {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut map = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        let Some(tag_val) = map.remove("type") else {
            return Err(serde::de::Error::missing_field("type"));
        };
        let Some(tag) = tag_val.as_str() else {
            return Err(serde::de::Error::custom("frame `type` must be a string"));
        };
        let rest = serde_json::Value::Object(map);
        match tag {
            "invoke" => serde_json::from_value::<InvokeRequest>(rest)
                .map(Self::Invoke)
                .map_err(serde::de::Error::custom),
            "mcp_response" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct McpResponsePayload {
                    id: String,
                    status: u16,
                    body: serde_json::Value,
                }
                serde_json::from_value::<McpResponsePayload>(rest)
                    .map(|p| Self::McpResponse {
                        id: p.id,
                        status: p.status,
                        body: p.body,
                    })
                    .map_err(serde::de::Error::custom)
            }
            "cancel" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Empty {}
                serde_json::from_value::<Empty>(rest)
                    .map(|_| Self::Cancel)
                    .map_err(serde::de::Error::custom)
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["invoke", "mcp_response", "cancel"],
            )),
        }
    }
}

/// Canonical token, cost, and timing accounting captured by the control-side CLI driver.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageReport {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cache_read_tokens: u64,
    #[serde(default)]
    pub cache_creation_tokens: u64,
    #[serde(default)]
    pub thinking_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_cost_usd: Option<f64>,
    #[serde(default)]
    pub cost_basis: String,
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default)]
    pub num_turns: u32,
}

/// NDJSON frame sent from control (`symbiotic-gateway`) to worker (`symbiotic-harness`).
///
/// Uses an explicit `Deserialize` implementation for `serde_json/arbitrary_precision` workspace
/// compatibility while enforcing `deny_unknown_fields` on every variant.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    Started {
        run_id: String,
        family: String,
        account_id: String,
        driver: String,
    },
    TextDelta {
        text: String,
    },
    ToolEvent {
        name: String,
        status: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    McpRequest {
        id: String,
        body: serde_json::Value,
    },
    Usage(UsageReport),
    Completed {
        status: String,
        response: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        structured_output: Option<serde_json::Value>,
        usage: UsageReport,
    },
    Error {
        code: String,
        message: String,
    },
}

impl<'de> Deserialize<'de> for ServerFrame {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut map = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        let Some(tag_val) = map.remove("type") else {
            return Err(serde::de::Error::missing_field("type"));
        };
        let Some(tag) = tag_val.as_str() else {
            return Err(serde::de::Error::custom("frame `type` must be a string"));
        };
        let rest = serde_json::Value::Object(map);
        match tag {
            "started" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct StartedPayload {
                    run_id: String,
                    family: String,
                    account_id: String,
                    driver: String,
                }
                serde_json::from_value::<StartedPayload>(rest)
                    .map(|p| Self::Started {
                        run_id: p.run_id,
                        family: p.family,
                        account_id: p.account_id,
                        driver: p.driver,
                    })
                    .map_err(serde::de::Error::custom)
            }
            "text_delta" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct TextDeltaPayload {
                    text: String,
                }
                serde_json::from_value::<TextDeltaPayload>(rest)
                    .map(|p| Self::TextDelta { text: p.text })
                    .map_err(serde::de::Error::custom)
            }
            "tool_event" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct ToolEventPayload {
                    name: String,
                    status: String,
                    #[serde(default)]
                    summary: Option<String>,
                }
                serde_json::from_value::<ToolEventPayload>(rest)
                    .map(|p| Self::ToolEvent {
                        name: p.name,
                        status: p.status,
                        summary: p.summary,
                    })
                    .map_err(serde::de::Error::custom)
            }
            "mcp_request" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct McpRequestPayload {
                    id: String,
                    body: serde_json::Value,
                }
                serde_json::from_value::<McpRequestPayload>(rest)
                    .map(|p| Self::McpRequest {
                        id: p.id,
                        body: p.body,
                    })
                    .map_err(serde::de::Error::custom)
            }
            "usage" => serde_json::from_value::<UsageReport>(rest)
                .map(Self::Usage)
                .map_err(serde::de::Error::custom),
            "completed" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct CompletedPayload {
                    status: String,
                    response: String,
                    #[serde(default)]
                    structured_output: Option<serde_json::Value>,
                    usage: UsageReport,
                }
                serde_json::from_value::<CompletedPayload>(rest)
                    .map(|p| Self::Completed {
                        status: p.status,
                        response: p.response,
                        structured_output: p.structured_output,
                        usage: p.usage,
                    })
                    .map_err(serde::de::Error::custom)
            }
            "error" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct ErrorPayload {
                    code: String,
                    message: String,
                }
                serde_json::from_value::<ErrorPayload>(rest)
                    .map(|p| Self::Error {
                        code: p.code,
                        message: p.message,
                    })
                    .map_err(serde::de::Error::custom)
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &[
                    "started",
                    "text_delta",
                    "tool_event",
                    "mcp_request",
                    "usage",
                    "completed",
                    "error",
                ],
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_invoke() -> InvokeRequest {
        InvokeRequest {
            family: "agy".into(),
            model: Some("gemini-4-carbon-low".into()),
            mode: Mode::McpBridge,
            prompt: "Inspect Cargo.toml".into(),
            system_prompt_append: Some("Use worker tools only.".into()),
            json_schema: None,
            timeout_secs: Some(60),
            mcp_tools: vec!["read_file".into()],
        }
    }

    #[test]
    fn client_and_server_frames_match_wire_json_contract() {
        let check = |encoded_expected: &str, decoded_expected: ClientFrame| {
            let decoded: ClientFrame = serde_json::from_str(encoded_expected).unwrap();
            assert_eq!(decoded, decoded_expected);
            assert_eq!(
                serde_json::to_value(&decoded_expected).unwrap(),
                serde_json::from_str::<serde_json::Value>(encoded_expected).unwrap()
            );
        };

        check(
            r#"{"type":"invoke","family":"agy","model":"gemini-4-carbon-low","mode":"mcp_bridge","prompt":"Inspect Cargo.toml","system_prompt_append":"Use worker tools only.","timeout_secs":60,"mcp_tools":["read_file"]}"#,
            ClientFrame::Invoke(base_invoke()),
        );
        check(
            r#"{"type":"mcp_response","id":"mcp-1","status":200,"body":{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}]}}}"#,
            ClientFrame::McpResponse {
                id: "mcp-1".into(),
                status: 200,
                body: serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "content": [{ "type": "text", "text": "ok" }] }
                }),
            },
        );
        check(r#"{"type":"cancel"}"#, ClientFrame::Cancel);

        let check_server = |encoded_expected: &str, decoded_expected: ServerFrame| {
            let decoded: ServerFrame = serde_json::from_str(encoded_expected).unwrap();
            assert_eq!(decoded, decoded_expected);
            assert_eq!(
                serde_json::to_value(&decoded_expected).unwrap(),
                serde_json::from_str::<serde_json::Value>(encoded_expected).unwrap()
            );
        };

        check_server(
            r#"{"type":"started","run_id":"r-1","family":"claude","account_id":"acct-1","driver":"claude-print"}"#,
            ServerFrame::Started {
                run_id: "r-1".into(),
                family: "claude".into(),
                account_id: "acct-1".into(),
                driver: "claude-print".into(),
            },
        );
        check_server(
            r#"{"type":"text_delta","text":"chunk"}"#,
            ServerFrame::TextDelta {
                text: "chunk".into(),
            },
        );
        check_server(
            r#"{"type":"tool_event","name":"read_file","status":"allowed","summary":"worker"}"#,
            ServerFrame::ToolEvent {
                name: "read_file".into(),
                status: "allowed".into(),
                summary: Some("worker".into()),
            },
        );
        check_server(
            r#"{"type":"mcp_request","id":"mcp-2","body":{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"cursor":"c1"}}}"#,
            ServerFrame::McpRequest {
                id: "mcp-2".into(),
                body: serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/list",
                    "params": { "cursor": "c1" }
                }),
            },
        );
        check_server(
            r#"{"type":"usage","input_tokens":10,"output_tokens":4,"cache_read_tokens":2,"cache_creation_tokens":1,"thinking_tokens":3,"total_tokens":20,"reported_cost_usd":0.12,"cost_basis":"cli_reported_usd","duration_ms":250,"num_turns":2}"#,
            ServerFrame::Usage(UsageReport {
                input_tokens: 10,
                output_tokens: 4,
                cache_read_tokens: 2,
                cache_creation_tokens: 1,
                thinking_tokens: 3,
                total_tokens: 20,
                reported_cost_usd: Some(0.12),
                cost_basis: "cli_reported_usd".into(),
                duration_ms: 250,
                num_turns: 2,
            }),
        );
        check_server(
            r#"{"type":"completed","status":"end_turn","response":"OK","structured_output":{"ok":true},"usage":{"input_tokens":100,"output_tokens":20,"cache_read_tokens":0,"cache_creation_tokens":0,"thinking_tokens":0,"total_tokens":120,"reported_cost_usd":0.05,"cost_basis":"token_only_oauth","duration_ms":0,"num_turns":0}}"#,
            ServerFrame::Completed {
                status: "end_turn".into(),
                response: "OK".into(),
                structured_output: Some(serde_json::json!({"ok": true})),
                usage: UsageReport {
                    input_tokens: 100,
                    output_tokens: 20,
                    total_tokens: 120,
                    reported_cost_usd: Some(0.05),
                    cost_basis: "token_only_oauth".into(),
                    ..Default::default()
                },
            },
        );
        check_server(
            r#"{"type":"error","code":"driver_failed","message":"boom"}"#,
            ServerFrame::Error {
                code: "driver_failed".into(),
                message: "boom".into(),
            },
        );
        assert!(serde_json::from_str::<ClientFrame>(r#"{"type":"cancel","extra":1}"#).is_err());
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"usage","input_tokens":1,"extra":2}"#)
                .is_err()
        );
    }

    #[test]
    fn invoke_request_validation_rejects_flag_injection_and_invalid_bounds() {
        base_invoke().validate().unwrap();

        let mut bad_model = base_invoke();
        bad_model.model = Some("--dangerously-skip-permissions".into());
        assert!(bad_model.validate().is_err());

        let mut nul_prompt = base_invoke();
        nul_prompt.prompt = "hello\0world".into();
        assert!(nul_prompt.validate().is_err());

        let mut empty_prompt = base_invoke();
        empty_prompt.prompt = "   ".into();
        assert!(empty_prompt.validate().is_err());

        let mut bad_family = base_invoke();
        bad_family.family = "Agy/Bad".into();
        assert!(bad_family.validate().is_err());

        let mut zero_timeout = base_invoke();
        zero_timeout.timeout_secs = Some(0);
        assert!(zero_timeout.validate().is_err());
    }
}
