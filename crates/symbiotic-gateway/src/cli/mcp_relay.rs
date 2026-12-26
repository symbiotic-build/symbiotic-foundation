//! Ephemeral per-run loopback HTTP MCP relay inside `symbiotic-gateway`.
//! Native CLIs connect to `http://127.0.0.1:<port>/mcp` with a per-run 256-bit Bearer token,
//! and each JSON-RPC request is tunneled over the active `/agent/streams/harness` stream to
//! `symbiotic-harness` inside the worker sandbox.

use crate::GatewayError;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{AUTHORIZATION, CONTENT_TYPE},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::{
    collections::HashMap,
    fmt,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use symbiotic_harness::protocol::{MAX_NDJSON_FRAME_BYTES, ServerFrame};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, oneshot},
    task::{JoinHandle, JoinSet},
};
use uuid::Uuid;

const MAX_MCP_BODY_BYTES: usize = MAX_NDJSON_FRAME_BYTES;
const MAX_PENDING_MCP_CALLS: usize = 16;
// Provisional per-run loopback TCP connection cap matching 16 admitted calls + spare keepalive headroom.
const MAX_RELAY_CONNECTIONS: usize = 32;
const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(120);

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<(u16, Value)>>>>;

/// Loopback URL and per-run bearer token passed to native CLI MCP configs.
/// Custom `Debug` redacts `bearer_token`.
#[derive(Clone)]
pub struct McpEndpoint {
    pub url: String,
    pub bearer_token: String,
}

impl fmt::Debug for McpEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpEndpoint")
            .field("url", &self.url)
            .field("bearer_token", &"[REDACTED]")
            .finish()
    }
}

/// Handle used by the invocation stream reader to complete tunneled MCP requests.
#[derive(Clone)]
pub struct McpRelayHandle {
    pending: PendingMap,
}

impl McpRelayHandle {
    /// Deliver a worker's `ClientFrame::McpResponse` back to the waiting CLI HTTP request.
    pub fn deliver_response(&self, id: &str, status: u16, body: Value) {
        let sender = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        if let Some(tx) = sender {
            let _ = tx.send((status, body));
        }
    }
}

/// Owns the per-run loopback TCP listener; dropping it shuts down the listener and cancels
/// all in-flight MCP requests.
pub struct McpRelay {
    endpoint: McpEndpoint,
    handle: McpRelayHandle,
    task: JoinHandle<()>,
}

impl Drop for McpRelay {
    fn drop(&mut self) {
        self.task.abort();
        let mut guard = self
            .handle
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.clear();
    }
}

impl McpRelay {
    /// Bind an ephemeral `127.0.0.1:0` HTTP/1.1 MCP endpoint forwarding requests into `tx_to_worker`.
    /// The program gets an error instead of a tool answer with more than `max_answer_bytes` of text.
    pub(crate) async fn start(
        tx_to_worker: crate::cli::FrameSender,
        max_answer_bytes: Option<usize>,
    ) -> Result<(Self, McpRelayHandle), GatewayError> {
        let mut token_bytes = [0u8; 32];
        token_bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        token_bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        let bearer_token = hex::encode(token_bytes);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|_| GatewayError::Transport)?;
        let addr: SocketAddr = listener.local_addr().map_err(|_| GatewayError::Transport)?;
        let url = format!("http://{addr}/mcp");

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let handle = McpRelayHandle {
            pending: pending.clone(),
        };
        let state = Arc::new(RelayState {
            bearer: format!("Bearer {bearer_token}"),
            next_id: AtomicU64::new(1),
            admission: Arc::new(Semaphore::new(MAX_PENDING_MCP_CALLS)),
            pending,
            tx_to_worker,
            max_answer_bytes,
        });
        let conn_sem = Arc::new(Semaphore::new(MAX_RELAY_CONNECTIONS));

        let task = tokio::spawn(async move {
            let mut conns = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    Some(_) = conns.join_next(), if !conns.is_empty() => {}
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else {
                            break;
                        };
                        let Ok(conn_permit) = conn_sem.clone().try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let state = state.clone();
                        conns.spawn(async move {
                            let _conn_permit = conn_permit;
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(
                                    TokioIo::new(stream),
                                    service_fn(move |req| {
                                        let state = state.clone();
                                        async move {
                                            Ok::<_, std::convert::Infallible>(state.handle(req).await)
                                        }
                                    }),
                                )
                                .await;
                        });
                    }
                }
            }
            conns.abort_all();
        });

        Ok((
            Self {
                endpoint: McpEndpoint { url, bearer_token },
                handle: handle.clone(),
                task,
            },
            handle,
        ))
    }

    pub fn endpoint(&self) -> &McpEndpoint {
        &self.endpoint
    }
}

/// Decode a bounded HTTP MCP request body into an optional JSON-RPC value (`None` for
/// whitespace-only empty bodies, which map to 202 Accepted).
pub fn decode_mcp_body(raw: &[u8]) -> std::result::Result<Option<Value>, &'static str> {
    if raw.len() > MAX_MCP_BODY_BYTES {
        return Err("mcp_body_invalid");
    }
    if raw.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(None);
    }
    serde_json::from_slice(raw)
        .map(Some)
        .map_err(|_| "mcp_json_invalid")
}

struct RelayState {
    bearer: String,
    next_id: AtomicU64,
    admission: Arc<Semaphore>,
    pending: PendingMap,
    tx_to_worker: crate::cli::FrameSender,
    max_answer_bytes: Option<usize>,
}

impl RelayState {
    async fn handle(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        if request.method() != Method::POST || request.uri().path() != "/mcp" {
            return json_response(
                StatusCode::NOT_FOUND,
                &serde_json::json!({"error": "mcp_path_not_found"}),
            );
        }
        let authorized = request
            .headers()
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|presented| {
                constant_time_eq(presented.as_bytes(), self.bearer.as_bytes())
            });
        if !authorized {
            return json_response(
                StatusCode::UNAUTHORIZED,
                &serde_json::json!({"error": "mcp_unauthorized"}),
            );
        }
        // Admit against MAX_PENDING_MCP_CALLS before buffering/decoding up to 16 MiB so excess
        // requests and notifications fail fast with 429 instead of consuming unbounded body RAM.
        let Ok(_admission_permit) = self.admission.try_acquire() else {
            return json_response(
                StatusCode::TOO_MANY_REQUESTS,
                &serde_json::json!({"error": "mcp_too_many_pending_calls"}),
            );
        };
        let Ok(collected) = Limited::new(request.into_body(), MAX_MCP_BODY_BYTES)
            .collect()
            .await
        else {
            return json_response(
                StatusCode::BAD_REQUEST,
                &serde_json::json!({"error": "mcp_body_invalid"}),
            );
        };
        let raw = collected.to_bytes();
        let payload = match decode_mcp_body(&raw) {
            Ok(Some(v)) => v,
            Ok(None) => return empty_accepted_response(),
            Err(code) => {
                return json_response(StatusCode::BAD_REQUEST, &serde_json::json!({"error": code}));
            }
        };
        let is_notification = payload
            .get("method")
            .and_then(|m| m.as_str())
            .is_some_and(|m| m.starts_with("notifications/"))
            && payload.get("id").is_none();
        if is_notification {
            return empty_accepted_response();
        }

        let relay_id = format!("mcp-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let rpc_id = payload.get("id").cloned().unwrap_or(Value::Null);
        let frame = ServerFrame::McpRequest {
            id: relay_id.clone(),
            body: payload,
        };
        let encoded = match symbiotic_harness::encode_ndjson_line(&frame) {
            Ok(bytes) => bytes,
            Err(_) => {
                return json_response(
                    StatusCode::OK,
                    &serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id,
                        "error": {
                            "code": -32000,
                            "message": "tool_request_too_large: MCP request frame exceeds 16 MiB transport limit"
                        }
                    }),
                );
            }
        };

        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= MAX_PENDING_MCP_CALLS {
                return json_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    &serde_json::json!({"error": "mcp_too_many_pending_calls"}),
                );
            }
            guard.insert(relay_id.clone(), tx);
        }

        if self.tx_to_worker.send_encoded(encoded).await.is_err() {
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&relay_id);
            return json_response(
                StatusCode::BAD_GATEWAY,
                &serde_json::json!({"error": "worker_stream_closed"}),
            );
        }

        match tokio::time::timeout(DEFAULT_CALL_TIMEOUT, rx).await {
            Ok(Ok((status, mut body))) => {
                if let Some(limit) = self.max_answer_bytes
                    && let ServerFrame::McpRequest { body: request, .. } = &frame
                {
                    let params = &request["params"];
                    let name = params["name"].as_str().unwrap_or_default();
                    refuse_long_answer(&mut body, limit, name, &params["arguments"]);
                }
                let status = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
                if status == StatusCode::ACCEPTED {
                    empty_accepted_response()
                } else {
                    json_response(status, &body)
                }
            }
            Ok(Err(_)) => json_response(
                StatusCode::BAD_GATEWAY,
                &serde_json::json!({"error": "worker_cancelled"}),
            ),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&relay_id);
                json_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    &serde_json::json!({"error": "worker_mcp_timeout"}),
                )
            }
        }
    }
}

/// Replace a tool answer with more than `limit` bytes of text by an error that tells the model what to do.
fn refuse_long_answer(body: &mut Value, limit: usize, name: &str, args: &Value) {
    let Some(parts) = body.pointer("/result/content").and_then(Value::as_array) else {
        return;
    };
    let bytes: usize = parts
        .iter()
        .filter_map(|part| part.get("text").or_else(|| part.pointer("/resource/text")))
        .filter_map(Value::as_str)
        .map(|text| text.len() + 1)
        .sum();
    if bytes <= limit {
        return;
    }
    let mut text =
        format!("This answer has {bytes} bytes. At most {limit} bytes fit into one answer.");
    if name == "read_file"
        && let Some(file) = parts.first().and_then(|part| part["text"].as_str())
        && let Some(path) = args["path"].as_str()
    {
        let start = args["start_line"].as_u64().unwrap_or(1);
        // read_file joins the selected lines with newlines. The relay counts one extra byte.
        let mut remaining = limit;
        let mut count = 0;
        // An answer with a range has no line ends of the file any more. A carriage return in it is text.
        let ranged = !args["start_line"].is_null() || !args["end_line"].is_null();
        let lines: Vec<&str> = if ranged {
            file.split('\n').collect()
        } else {
            file.lines().collect()
        };
        for line in lines {
            if line.len() + 1 > remaining {
                break;
            }
            remaining -= line.len() + 1;
            count += 1;
        }
        if count == 0 {
            text.push_str(" The first line alone is too long.");
        } else {
            let next =
                serde_json::json!({"path":path,"start_line":start,"end_line":start + (count-1)});
            text.push_str(&format!("\nnext: read_file {next}"));
        }
    } else {
        text.push_str(" Use a narrower path or pattern.");
    }
    body["result"] = serde_json::json!({
        "isError": true,
        "content": [{ "type": "text", "text": text }],
    });
}

fn empty_accepted_response() -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = StatusCode::ACCEPTED;
    response
}

fn json_response(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(Full::new(Bytes::from(bytes)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    response
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_endpoint_debug_redacts_token() {
        let ep = McpEndpoint {
            url: "http://127.0.0.1:9999/mcp".into(),
            bearer_token: "super-secret-token".into(),
        };
        let rendered = format!("{ep:?}");
        assert!(!rendered.contains("super-secret-token"));
        assert!(rendered.contains("REDACTED"));
    }

    #[test]
    fn a_long_answer_becomes_an_error_that_says_so() {
        let answer = |content: Value| serde_json::json!({"jsonrpc":"2.0","id":7,"result":{"content":content}});
        let text = |n: usize| serde_json::json!({"type":"text","text":"ž".repeat(n)});
        // Two bytes for each letter and one for the end of each part.
        for fits in [
            serde_json::json!([text(49)]),
            serde_json::json!([text(24), text(24)]),
            serde_json::json!([{"type":"image","data":"A".repeat(500)}]),
        ] {
            let mut body = answer(fits);
            let before = body.clone();
            refuse_long_answer(&mut body, 99, "search_files", &Value::Null);
            assert_eq!(body, before);
        }
        for too_long in [
            serde_json::json!([text(50)]),
            serde_json::json!([text(25), text(25)]),
            serde_json::json!([{"type":"resource","resource":{"text":"x".repeat(200)}}]),
        ] {
            let mut body = answer(too_long);
            refuse_long_answer(&mut body, 99, "search_files", &Value::Null);
            assert_eq!(body["id"], 7);
            assert_eq!(body["result"]["isError"], true);
            let message = body["result"]["content"][0]["text"].as_str().unwrap();
            assert!(message.contains("At most 99 bytes"), "{message}");
        }
        let mut list =
            serde_json::json!({"id":1,"result":{"tools":[{"description":"x".repeat(200)}]}});
        let before = list.clone();
        refuse_long_answer(&mut list, 99, "tools/list", &Value::Null);
        assert_eq!(list, before);
    }

    #[test]
    fn long_file_answer_names_a_fitting_range_or_reports_an_oversized_first_line() {
        use serde_json::json;
        let path = "a\"b.txt";
        let line = "é".repeat(2499);
        let content = format!("{line}\n{line}\nlast\n");
        for (args, start) in [
            (json!({"path":path}), 1),
            (json!({"path":path,"start_line":7}), 7),
        ] {
            let mut body = json!({"result":{"content":[{"type":"text","text":content}]}});
            refuse_long_answer(&mut body, 10_000, "read_file", &args);
            assert_eq!(body["result"]["isError"], true);
            let message = body["result"]["content"][0]["text"].as_str().unwrap();
            let call = message
                .lines()
                .find_map(|line| line.strip_prefix("next: read_file "))
                .unwrap();
            let call: Value = serde_json::from_str(call).unwrap();
            assert_eq!(
                call,
                json!({"path":path,"start_line":start,"end_line":start+1})
            );
            let mut part =
                json!({"result":{"content":[{"type":"text","text":format!("{line}\n{line}")}]}});
            let before = part.clone();
            refuse_long_answer(&mut part, 10_000, "read_file", &call);
            assert_eq!(part, before);
        }
        // The worker has removed the line ends of a range, so this carriage return belongs to the text.
        let line = format!("{}\r", "x".repeat(4999));
        let text = [line.as_str(); 3].join("\n");
        let mut body = json!({"result":{"content":[{"type":"text","text":text}]}});
        let args = json!({"path":path,"start_line":1});
        refuse_long_answer(&mut body, 10_000, "read_file", &args);
        let message = body["result"]["content"][0]["text"].as_str().unwrap();
        assert!(message.contains(r#""end_line":1"#), "{message}");
        let mut body = json!({"result":{"content":[{"type":"text","text":"x".repeat(10_000)}]}});
        refuse_long_answer(&mut body, 10_000, "read_file", &json!({"path":path}));
        let message = body["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            message.contains("first line") && !message.contains("next:"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn mcp_relay_enforces_bearer_and_routes_rpc() {
        let (tx, mut rx) = crate::cli::frame_channel(4);
        let (relay, handle) = McpRelay::start(tx, None).await.unwrap();
        let endpoint = relay.endpoint().clone();

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let unauthorized = client
            .post(&endpoint.url)
            .header("Authorization", "Bearer wrong")
            .json(&serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .send()
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let respond_task = tokio::spawn(async move {
            let Some(crate::cli::OutboundFrame::Encoded(bytes)) = rx.recv().await else {
                panic!("expected pre-encoded mcp request frame");
            };
            assert!(bytes.ends_with(b"\n"));
            assert!(bytes.len() <= MAX_NDJSON_FRAME_BYTES + 1);
            let ServerFrame::McpRequest { id, body } =
                serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap()
            else {
                panic!("expected mcp request");
            };
            assert_eq!(body["method"], "tools/list");
            handle.deliver_response(
                &id,
                200,
                serde_json::json!({"jsonrpc":"2.0","id":1,"result":{"tools":[]}}),
            );
        });

        let ok = client
            .post(&endpoint.url)
            .header("Authorization", format!("Bearer {}", endpoint.bearer_token))
            .json(&serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
        let json: Value = ok.json().await.unwrap();
        assert_eq!(json["result"]["tools"], serde_json::json!([]));
        respond_task.await.unwrap();
    }

    #[tokio::test]
    async fn mcp_relay_rejects_near_limit_frame_overflow_without_closing_stream() {
        let (tx, mut rx) = crate::cli::frame_channel(4);
        let (relay, handle) = McpRelay::start(tx, None).await.unwrap();
        let endpoint = relay.endpoint().clone();

        // Construct a valid JSON-RPC body slightly below MAX_MCP_BODY_BYTES (16 MiB) whose
        // ServerFrame::McpRequest envelope pushes the encoded NDJSON line past MAX_NDJSON_FRAME_BYTES.
        let prefix = r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"edit_file","arguments":{"path":"big.txt","replacement":""#;
        let suffix = r#"","target":"x"}}}"#;
        let pad_len = MAX_MCP_BODY_BYTES - 16 - prefix.len() - suffix.len();
        let raw_body = format!("{prefix}{}{suffix}", "a".repeat(pad_len));
        assert!(raw_body.len() < MAX_MCP_BODY_BYTES);

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let too_large = client
            .post(&endpoint.url)
            .timeout(Duration::from_secs(2))
            .header("Authorization", format!("Bearer {}", endpoint.bearer_token))
            .header("Content-Type", "application/json")
            .body(raw_body)
            .send()
            .await
            .unwrap();
        assert_eq!(too_large.status(), StatusCode::OK);
        let err_json: Value = too_large.json().await.unwrap();
        assert_eq!(err_json["id"], 7);
        assert_eq!(err_json["error"]["code"], -32000);
        assert!(
            err_json["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("tool_request_too_large")),
            "expected tool_request_too_large error, got: {err_json}"
        );
        assert!(
            rx.try_recv().is_err(),
            "oversized MCP request must not be enqueued onto worker frame channel"
        );

        let respond_task = tokio::spawn(async move {
            let Some(crate::cli::OutboundFrame::Encoded(bytes)) = rx.recv().await else {
                panic!("expected pre-encoded follow-up mcp request on open stream");
            };
            assert!(bytes.ends_with(b"\n"));
            assert!(bytes.len() <= MAX_NDJSON_FRAME_BYTES + 1);
            let ServerFrame::McpRequest { id, body } =
                serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap()
            else {
                panic!("expected mcp request");
            };
            assert_eq!(body["method"], "tools/list");
            handle.deliver_response(
                &id,
                200,
                serde_json::json!({"jsonrpc":"2.0","id":8,"result":{"tools":[]}}),
            );
        });

        let ok = client
            .post(&endpoint.url)
            .header("Authorization", format!("Bearer {}", endpoint.bearer_token))
            .json(&serde_json::json!({"jsonrpc":"2.0","id":8,"method":"tools/list"}))
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
        let ok_json: Value = ok.json().await.unwrap();
        assert_eq!(ok_json["id"], 8);
        assert_eq!(ok_json["result"]["tools"], serde_json::json!([]));
        respond_task.await.unwrap();
    }

    #[tokio::test]
    async fn mcp_relay_rejects_17th_request_before_reading_body_and_applies_to_notifications() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (tx, mut rx) = crate::cli::frame_channel(32);
        let (relay, handle) = McpRelay::start(tx, None).await.unwrap();
        let endpoint = relay.endpoint().clone();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        let mut in_flight = Vec::with_capacity(MAX_PENDING_MCP_CALLS);
        let mut relay_ids = Vec::with_capacity(MAX_PENDING_MCP_CALLS);
        for i in 0..MAX_PENDING_MCP_CALLS {
            let client = client.clone();
            let url = endpoint.url.clone();
            let tok = endpoint.bearer_token.clone();
            in_flight.push(tokio::spawn(async move {
                client
                    .post(&url)
                    .header("Authorization", format!("Bearer {tok}"))
                    .json(&serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": i + 100,
                        "method": "tools/call",
                        "params": {"name": "list_dir", "arguments": {}}
                    }))
                    .send()
                    .await
                    .unwrap()
            }));
        }
        for _ in 0..MAX_PENDING_MCP_CALLS {
            let Some(crate::cli::OutboundFrame::Encoded(bytes)) = rx.recv().await else {
                panic!("expected pending frame");
            };
            let ServerFrame::McpRequest { id, .. } =
                serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap()
            else {
                panic!("expected McpRequest");
            };
            relay_ids.push(id);
        }

        // 17th authorized request with Content-Length: 20_000_000 and ZERO body bytes must get 429 immediately.
        let addr_str = endpoint
            .url
            .strip_prefix("http://")
            .unwrap()
            .strip_suffix("/mcp")
            .unwrap();
        let mut raw_stream = tokio::net::TcpStream::connect(addr_str).await.unwrap();
        let req_head = format!(
            "POST /mcp HTTP/1.1\r\nHost: {addr_str}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: 20000000\r\nConnection: close\r\n\r\n",
            endpoint.bearer_token
        );
        raw_stream.write_all(req_head.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        let read_res =
            tokio::time::timeout(Duration::from_secs(1), raw_stream.read_to_end(&mut buf)).await;
        let n = read_res
            .expect("17th request must be rejected with 429 before reading body bytes")
            .unwrap();
        let reply = String::from_utf8_lossy(&buf[..n]);
        assert!(
            reply.starts_with("HTTP/1.1 429 ") && reply.contains("mcp_too_many_pending_calls"),
            "expected immediate 429 mcp_too_many_pending_calls, got: {reply}"
        );

        // 17th authorized notification must share the same pre-body admission bound.
        let notif = client
            .post(&endpoint.url)
            .header("Authorization", format!("Bearer {}", endpoint.bearer_token))
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(notif.status(), StatusCode::TOO_MANY_REQUESTS);
        let notif_json: Value = notif.json().await.unwrap();
        assert_eq!(notif_json["error"], "mcp_too_many_pending_calls");

        for (i, id) in relay_ids.into_iter().enumerate() {
            handle.deliver_response(
                &id,
                200,
                serde_json::json!({"jsonrpc":"2.0","id": i + 100,"result":{}}),
            );
        }
        for h in in_flight {
            assert_eq!(h.await.unwrap().status(), StatusCode::OK);
        }

        // Once pending calls finish, a notification returns 202 and releases its permit immediately.
        let notif_ok = client
            .post(&endpoint.url)
            .header("Authorization", format!("Bearer {}", endpoint.bearer_token))
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(notif_ok.status(), StatusCode::ACCEPTED);

        let respond_task = tokio::spawn(async move {
            let Some(crate::cli::OutboundFrame::Encoded(bytes)) = rx.recv().await else {
                panic!("expected follow-up request frame after notification release");
            };
            let ServerFrame::McpRequest { id, .. } =
                serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap()
            else {
                panic!("expected McpRequest");
            };
            handle.deliver_response(
                &id,
                200,
                serde_json::json!({"jsonrpc":"2.0","id": 200,"result":{"tools":[]}}),
            );
        });
        let follow_up = client
            .post(&endpoint.url)
            .header("Authorization", format!("Bearer {}", endpoint.bearer_token))
            .json(&serde_json::json!({"jsonrpc":"2.0","id":200,"method":"tools/list"}))
            .send()
            .await
            .unwrap();
        assert_eq!(follow_up.status(), StatusCode::OK);
        respond_task.await.unwrap();
    }
}
