//! Duplex HTTP/2 NDJSON wire contract between `symbiotic-harness` and
//! `symbiotic-gateway` CLI sessions over `/agent/streams/harness`.
//! Wire-compatible with the host harness HTTP/2 endpoint.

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
/// Shared maximum prompt byte size enforced by admission and `--prompt-file` reads.
pub const MAX_PROMPT_BYTES: usize = 4 * 1024 * 1024;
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
    /// Raw stdout/stderr passthrough returning the child CLI's own bytes and exit status.
    Native,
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
    /// Stateless structured output, duplex MCP bridge, or native raw-stream passthrough.
    pub mode: Mode,
    /// Well-scoped task prompt constructed by the worker harness.
    pub prompt: String,
    /// Optional system prompt appendix (for example, ACP `systemPrompt.append`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt_append: Option<String>,
    /// Optional JSON Schema forwarded to supporting drivers (`agy-print`, `claude-print`,
    /// and `codex-exec`). When `json_schema` is supplied (`Some`) and a child exits `0`
    /// without driver-supplied structured output or fallback-extractable non-null JSON,
    /// `agy-print` fails with `driver_failed` (`status: 502`) (when `json_schema` is
    /// `None`, schema-free `agy-print` plain-text calls succeed with `status: "success"`),
    /// whereas `claude-print` and `codex-exec` complete with `status: "success"` and
    /// `structured_output: None` (JSON `null` emitted by a driver, extracted from text, or
    /// decoded from wire `"structured_output": null` is treated as absent `None`). Gateway
    /// does not validate returned or fallback-extracted JSON against `json_schema`; strict
    /// callers must validate both presence and schema conformance.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_json_schema"
    )]
    pub json_schema: Option<serde_json::Value>,
    /// Optional execution deadline in seconds (`1..=3600`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// Names of the worker tools that the caller answers. In `native` mode the program gets worker tools only
    /// when this list is not empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_tools: Vec<String>,
}

fn deserialize_non_null_json_schema<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: serde_json::Value = serde::Deserialize::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom("json_schema must not be null"));
    }
    Ok(Some(value))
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
        if self
            .json_schema
            .as_ref()
            .is_some_and(serde_json::Value::is_null)
        {
            return Err(HarnessError::InvalidInput(
                "json_schema must not be null".into(),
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

/// Validate machine or run identity header value (`1..=64` `[A-Za-z0-9._-]`).
pub fn valid_identity(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(6)]
    fn prove_valid_family_bounds_and_alphabet() {
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let mut buf = [0u8; 4];
        for i in 0..4 {
            buf[i] = kani::any();
        }
        if let Ok(s) = std::str::from_utf8(&buf[..len]) {
            let ok = valid_family(s);
            let spec = !s.is_empty()
                && s.len() <= MAX_FAMILY_LEN
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
            assert_eq!(ok, spec);
        }
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn prove_valid_identity_bounds_and_alphabet() {
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let mut buf = [0u8; 4];
        for i in 0..4 {
            buf[i] = kani::any();
        }
        if let Ok(s) = std::str::from_utf8(&buf[..len]) {
            let ok = valid_identity(s);
            let spec = (1..=64).contains(&s.len())
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
            assert_eq!(ok, spec);
        }
    }
}

#[cfg(test)]
mod bound_tests {
    use super::*;

    #[test]
    fn family_and_identity_exact_max_bounds() {
        assert!(valid_family(&"a".repeat(MAX_FAMILY_LEN)));
        assert!(!valid_family(&"a".repeat(MAX_FAMILY_LEN + 1)));
        assert!(valid_identity(&"a".repeat(64)));
        assert!(!valid_identity(&"a".repeat(65)));
    }
}

/// NDJSON frame sent from worker (`symbiotic-harness`) to control (`symbiotic-gateway`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ClientFrame {
    /// Start an invocation (must be the first frame).
    Invoke(InvokeRequest),
    /// Reply to a matching `ServerFrame::McpRequest`.
    McpResponse {
        /// Correlation ID copied from `McpRequest::id`.
        id: String,
        /// HTTP status code from the worker MCP handler (`200`, `202`, or `429` when all
        /// `16` worker MCP permits (`MAX_CONCURRENT_MCP_TASKS`) are saturated; `McpRelay`
        /// forwards `429` and its JSON-RPC `-32000` `worker_too_many_pending_mcp_calls`
        /// body).
        status: u16,
        /// JSON-RPC response payload (or `null` for `202 Accepted`; JSON-RPC `-32000`
        /// `worker_too_many_pending_mcp_calls` error object on worker `429` overload).
        body: serde_json::Value,
    },
    /// Request cancellation of the running invocation.
    Cancel {},
}

fn deserialize_opt_f64<'de, D>(deserializer: D) -> std::result::Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let num = Option::<serde_json::Number>::deserialize(deserializer)?;
    num.map(|n| {
        n.as_f64()
            .ok_or_else(|| serde::de::Error::custom("invalid f64 value"))
    })
    .transpose()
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
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_f64"
    )]
    pub reported_cost_usd: Option<f64>,
    #[serde(default)]
    pub cost_basis: String,
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default)]
    pub num_turns: u32,
}

mod base64_bytes {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(bytes: &[u8], serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        STANDARD.decode(encoded).map_err(serde::de::Error::custom)
    }
}

/// NDJSON frame sent from control (`symbiotic-gateway`) to worker (`symbiotic-harness`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ServerFrame {
    Started {
        run_id: String,
        family: String,
        account_id: String,
        driver: String,
    },
    /// The call waits for a free account. It repeats until the call starts or fails.
    Waiting {
        waited_secs: u64,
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
        /// Parsed non-null structured JSON payload; JSON `null` and absent fields both decode as `None`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        structured_output: Option<serde_json::Value>,
        usage: UsageReport,
    },
    /// Raw stdout bytes chunk encoded as standard base64 in `Mode::Native`.
    Stdout {
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
    },
    /// Raw stderr bytes chunk encoded as standard base64 in `Mode::Native`.
    Stderr {
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
    },
    /// Final child process exit status in `Mode::Native` (`code` or terminating `signal`).
    Exit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<i32>,
    },
    Error {
        code: String,
        message: String,
    },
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
        check(r#"{"type":"cancel"}"#, ClientFrame::Cancel {});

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
        check(
            r#"{"type":"invoke","family":"agy","mode":"native","prompt":"hello"}"#,
            ClientFrame::Invoke(InvokeRequest {
                family: "agy".into(),
                model: None,
                mode: Mode::Native,
                prompt: "hello".into(),
                system_prompt_append: None,
                json_schema: None,
                timeout_secs: None,
                mcp_tools: vec![],
            }),
        );
        check_server(
            r#"{"type":"waiting","waited_secs":30}"#,
            ServerFrame::Waiting { waited_secs: 30 },
        );
        check_server(
            r#"{"type":"stdout","data":"AAEC/w=="}"#,
            ServerFrame::Stdout {
                data: vec![0x00, 0x01, 0x02, 0xff],
            },
        );
        check_server(
            r#"{"type":"stderr","data":"//4="}"#,
            ServerFrame::Stderr {
                data: vec![0xff, 0xfe],
            },
        );
        check_server(
            r#"{"type":"exit","code":0}"#,
            ServerFrame::Exit {
                code: Some(0),
                signal: None,
            },
        );
        check_server(
            r#"{"type":"exit","code":42}"#,
            ServerFrame::Exit {
                code: Some(42),
                signal: None,
            },
        );
        check_server(
            r#"{"type":"exit","signal":9}"#,
            ServerFrame::Exit {
                code: None,
                signal: Some(9),
            },
        );
        // `#[serde(tag = "type", deny_unknown_fields)]` rejects unknown fields on all payload variants.
        assert!(serde_json::from_str::<ClientFrame>(r#"{"type":"cancel","extra":1}"#).is_err());
        assert!(
            serde_json::from_str::<ClientFrame>(
                r#"{"type":"mcp_response","id":"1","status":200,"body":null,"extra":1}"#
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<ClientFrame>(
                r#"{"type":"invoke","family":"agy","mode":"stateless","prompt":"hi","extra":1}"#
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"usage","input_tokens":1,"extra":2}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"stdout","data":"AA==","extra":1}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"stderr","data":"AA==","extra":1}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"exit","code":0,"extra":1}"#).is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"stdout","data":"not!base64!"}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"stderr","data":"not!base64!"}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(
                r#"{"type":"error","code":"e","message":"m","extra":1}"#
            )
            .is_err()
        );

        let zero_cost: ServerFrame =
            serde_json::from_str(r#"{"type":"usage","reported_cost_usd":0}"#).unwrap();
        assert_eq!(
            zero_cost,
            ServerFrame::Usage(UsageReport {
                reported_cost_usd: Some(0.0),
                ..Default::default()
            })
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"usage","reported_cost_usd":"bad"}"#)
                .is_err()
        );
        assert!(
            serde_json::from_str::<ServerFrame>(r#"{"type":"usage","reported_cost_usd":1e500}"#)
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

        let mut null_schema = base_invoke();
        null_schema.json_schema = Some(serde_json::Value::Null);
        assert!(null_schema.validate().is_err());

        let wire_null = serde_json::json!({
            "type": "invoke",
            "family": "claude",
            "mode": "stateless",
            "prompt": "hello",
            "json_schema": null
        });
        assert!(serde_json::from_value::<ClientFrame>(wire_null).is_err());
    }
}
