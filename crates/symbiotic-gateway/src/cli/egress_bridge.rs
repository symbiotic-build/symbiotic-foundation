//! Loopback HTTP CONNECT bridge translating `HTTPS_PROXY` into a Spaceport per-exit Unix socket.

use base64::Engine as _;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::{JoinHandle, JoinSet},
};
use uuid::Uuid;
use zeroize::Zeroizing;

const MAX_HEADER_BYTES: usize = 16 * 1024;
// Match hyper-util's CONNECT response buffer so oversized replies stay final.
const MAX_OBSERVED_HEADER_BYTES: usize = 8 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_TUNNELS: usize = 64;
const EGRESS_ROUTE_HEADER: &str = "spaceport-egress-route";

/// Parse an `egress_proxy` string as either an HTTP(S) proxy URL (`Ok(None)`)
/// or a `unix:///abs/path` Spaceport egress socket (`Ok(Some(path))`).
pub fn parse_unix_proxy_url(raw: &str) -> Result<Option<PathBuf>, String> {
    if let Some(path) = raw.strip_prefix("unix://") {
        if !path.starts_with('/')
            || path.len() < 2
            || path.bytes().any(|b| b == 0 || b <= 0x20 || b == 0x7f)
        {
            return Err("unix egress_proxy must be a clean absolute path".into());
        }
        return Ok(Some(PathBuf::from(path)));
    }
    if raw.starts_with("http://") || raw.starts_with("https://") {
        if raw.bytes().any(|b| b == 0 || b <= 0x20 || b == 0x7f) {
            return Err(
                "egress_proxy URL contains invalid control or whitespace characters".into(),
            );
        }
        return Ok(None);
    }
    Err("egress_proxy must start with http://, https://, or unix:///".into())
}

fn valid_route_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 64
        && label.starts_with(|c: char| c.is_ascii_alphanumeric())
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Format a Spaceport `spaceport-egress-route` header (`<= 64` bytes) for a valid CLI family.
///
/// Families up to 60 bytes preserve `cli-<family>` verbatim; 61–64 byte families map
/// deterministically to a 64-byte `cli-<prefix43>-<fnv1a_16hex>` route token so Spaceport's
/// 64-byte limit never rejects valid 64-character families.
pub(crate) fn format_cli_route_label(family: &str) -> Result<String, String> {
    if !symbiotic_harness::protocol::valid_family(family) {
        return Err("invalid CLI family for spaceport-egress-route".into());
    }
    if family.len() <= 60 {
        return Ok(format!("cli-{family}"));
    }
    Ok(format!(
        "cli-{}-{:016x}",
        &family[..43],
        fnv1a_64(family.as_bytes())
    ))
}

/// Authenticated per-invocation loopback HTTP `CONNECT` proxy forwarding to a Unix socket.
pub(crate) struct EgressBridge {
    proxy_url: Zeroizing<String>,
    accept_task: JoinHandle<()>,
    connect_failure: Option<Arc<Mutex<Option<ConnectFailure>>>>,
}

/// A complete rejection seen on this request's dedicated CONNECT bridge.
pub(crate) struct ConnectFailure {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<reqwest::header::HeaderValue>,
}

impl Drop for EgressBridge {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl EgressBridge {
    pub(crate) fn start(socket_path: PathBuf, route_label: String) -> Result<Self, String> {
        Self::start_with_observation(socket_path, route_label, false)
    }

    pub(crate) fn start_tracked(socket_path: PathBuf, route_label: String) -> Result<Self, String> {
        Self::start_with_observation(socket_path, route_label, true)
    }

    fn start_with_observation(
        socket_path: PathBuf,
        route_label: String,
        tracked: bool,
    ) -> Result<Self, String> {
        if !valid_route_label(&route_label) {
            return Err("invalid spaceport-egress-route label".into());
        }
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|e| format!("egress bridge requires a Tokio runtime: {e}"))?;

        let token = Zeroizing::new(Uuid::new_v4().simple().to_string());
        let raw_creds = Zeroizing::new(format!("sp:{}", token.as_str()));
        let encoded = base64::engine::general_purpose::STANDARD.encode(raw_creds.as_bytes());
        let expected_auth = Arc::new(Zeroizing::new(format!("Basic {encoded}")));

        let listener = std::net::TcpListener::bind("127.0.0.1:0")
            .map_err(|e| format!("bind egress bridge: {e}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("configure egress bridge: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("egress bridge local_addr: {e}"))?
            .port();
        let proxy_url = Zeroizing::new(format!("http://sp:{}@127.0.0.1:{port}", token.as_str()));
        let listener =
            TcpListener::from_std(listener).map_err(|e| format!("start egress bridge: {e}"))?;

        let connect_failure = tracked.then(|| Arc::new(Mutex::new(None)));
        let accept_task = runtime.spawn(run_accept_loop(
            listener,
            Arc::new(socket_path),
            expected_auth,
            Arc::from(route_label),
            connect_failure.clone(),
        ));

        Ok(Self {
            proxy_url,
            accept_task,
            connect_failure,
        })
    }

    pub(crate) fn proxy_url(&self) -> &str {
        self.proxy_url.as_str()
    }

    pub(crate) fn take_connect_failure(&self) -> Option<ConnectFailure> {
        self.connect_failure.as_ref()?.lock().ok()?.take()
    }
}

async fn run_accept_loop(
    listener: TcpListener,
    socket_path: Arc<PathBuf>,
    expected_auth: Arc<Zeroizing<String>>,
    route_label: Arc<str>,
    connect_failure: Option<Arc<Mutex<Option<ConnectFailure>>>>,
) {
    let permits = Arc::new(Semaphore::new(MAX_TUNNELS));
    let mut tunnels = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    break;
                };
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                tunnels.spawn(handle_connect(
                    stream,
                    Arc::clone(&socket_path),
                    Arc::clone(&expected_auth),
                    Arc::clone(&route_label),
                    connect_failure.clone(),
                    permit,
                ));
            }
            Some(_) = tunnels.join_next(), if !tunnels.is_empty() => {}
        }
    }
}

/// Validate, authenticate, strip proxy/route headers, and format the forwarded HTTP `CONNECT` head.
///
/// Returns `(forwarded_head, header_end_offset)` or an `(http_status, response_headers)` error.
#[allow(clippy::type_complexity)]
pub fn parse_connect_head(
    buf: &[u8],
    expected_auth: &str,
    route_label: &str,
) -> Result<(String, usize), (&'static str, &'static [(&'static str, &'static str)])> {
    const BAD_REQUEST: (&str, &[(&str, &str)]) = ("400 Bad Request", &[]);
    let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(BAD_REQUEST);
    };
    let header_end = pos + 4;
    if header_end > MAX_HEADER_BYTES {
        return Err(BAD_REQUEST);
    }
    let forwarded_headers = parse_connect_head_at(buf, header_end, expected_auth, route_label)?;
    Ok((forwarded_headers, header_end))
}

#[allow(clippy::type_complexity)]
fn parse_connect_head_at(
    buf: &[u8],
    header_end: usize,
    expected_auth: &str,
    route_label: &str,
) -> Result<String, (&'static str, &'static [(&'static str, &'static str)])> {
    const BAD_REQUEST: (&str, &[(&str, &str)]) = ("400 Bad Request", &[]);
    const METHOD_NOT_ALLOWED: (&str, &[(&str, &str)]) = ("405 Method Not Allowed", &[]);
    const PROXY_AUTH_REQUIRED: (&str, &[(&str, &str)]) = (
        "407 Proxy Authentication Required",
        &[("Proxy-Authenticate", "Basic realm=\"symbiotic\"")],
    );

    if header_end < 4
        || header_end > buf.len()
        || header_end > MAX_HEADER_BYTES
        || !valid_route_label(route_label)
    {
        return Err(BAD_REQUEST);
    }
    let pos = header_end - 4;
    let Ok(header_text) = std::str::from_utf8(&buf[..pos]) else {
        return Err(BAD_REQUEST);
    };
    let mut lines = header_text.split("\r\n");
    let Some(request_line) = lines.next() else {
        return Err(BAD_REQUEST);
    };
    let parts: Vec<&str> = request_line.split_ascii_whitespace().collect();
    if parts.len() != 3 || !matches!(parts[2], "HTTP/1.1" | "HTTP/1.0") {
        return Err(BAD_REQUEST);
    }
    if !parts[0].eq_ignore_ascii_case("CONNECT") {
        return Err(METHOD_NOT_ALLOWED);
    }

    let mut auth_count = 0usize;
    let mut auth_ok = false;
    let mut forwarded_headers = String::with_capacity(header_end);
    forwarded_headers.push_str(request_line);
    forwarded_headers.push_str("\r\n");

    for line in lines {
        let Some((name, val)) = line.split_once(':') else {
            return Err(BAD_REQUEST);
        };
        let trimmed_name = name.trim();
        let trimmed_val = val.trim();
        if trimmed_name.eq_ignore_ascii_case("proxy-authorization") {
            auth_count += 1;
            auth_ok = auth_count == 1
                && super::mcp_relay::constant_time_eq(
                    trimmed_val.as_bytes(),
                    expected_auth.as_bytes(),
                );
            continue;
        }
        if trimmed_name.eq_ignore_ascii_case("proxy-connection")
            || trimmed_name.eq_ignore_ascii_case(EGRESS_ROUTE_HEADER)
        {
            continue;
        }
        forwarded_headers.push_str(trimmed_name);
        forwarded_headers.push_str(": ");
        forwarded_headers.push_str(trimmed_val);
        forwarded_headers.push_str("\r\n");
    }

    if !auth_ok {
        return Err(PROXY_AUTH_REQUIRED);
    }

    forwarded_headers.push_str(EGRESS_ROUTE_HEADER);
    forwarded_headers.push_str(": ");
    forwarded_headers.push_str(route_label);
    forwarded_headers.push_str("\r\n\r\n");

    Ok(forwarded_headers)
}

async fn handle_connect(
    mut tcp: TcpStream,
    socket_path: Arc<PathBuf>,
    expected_auth: Arc<Zeroizing<String>>,
    route_label: Arc<str>,
    connect_failure: Option<Arc<Mutex<Option<ConnectFailure>>>>,
    _permit: OwnedSemaphorePermit,
) {
    let mut buf = Vec::with_capacity(1024);
    let mut scratch = [0u8; 2048];
    let ok_read = tokio::time::timeout(HEADER_READ_TIMEOUT, async {
        loop {
            let prev_len = buf.len();
            if prev_len >= MAX_HEADER_BYTES {
                return Err(());
            }
            let Ok(n) = tcp.read(&mut scratch).await else {
                return Err(());
            };
            if n == 0 {
                return Err(());
            }
            if prev_len.saturating_add(n) > MAX_HEADER_BYTES {
                return Err(());
            }
            buf.extend_from_slice(&scratch[..n]);
            let scan_from = prev_len.saturating_sub(3);
            if let Some(rel) = buf[scan_from..].windows(4).position(|w| w == b"\r\n\r\n") {
                return Ok::<usize, ()>(scan_from + rel + 4);
            }
        }
    })
    .await;
    let Ok(Ok(header_end)) = ok_read else {
        let _ = write_http_error(&mut tcp, "400 Bad Request", &[]).await;
        return;
    };

    let forwarded_headers = match parse_connect_head_at(
        &buf,
        header_end,
        expected_auth.as_str(),
        route_label.as_ref(),
    ) {
        Ok(parsed) => parsed,
        Err((status, extra)) => {
            let _ = write_http_error(&mut tcp, status, extra).await;
            return;
        }
    };

    let mut unix = match UnixStream::connect(&*socket_path as &Path).await {
        Ok(unix) => unix,
        Err(error) => {
            tracing::warn!(%error, "unix egress proxy socket unavailable");
            let _ = write_http_error(&mut tcp, "502 Bad Gateway", &[]).await;
            return;
        }
    };
    if unix.write_all(forwarded_headers.as_bytes()).await.is_err() {
        let _ = write_http_error(&mut tcp, "502 Bad Gateway", &[]).await;
        return;
    }
    let trailing = &buf[header_end..];
    if !trailing.is_empty() && unix.write_all(trailing).await.is_err() {
        return;
    }
    if let Some(observed) = connect_failure {
        let mut response_head = Vec::new();
        while response_head.len() < MAX_HEADER_BYTES {
            let Ok(n) = unix.read(&mut scratch).await else {
                break;
            };
            if n == 0 {
                break;
            }
            response_head.extend_from_slice(&scratch[..n]);
            if let Some(end) = response_head.windows(4).position(|w| w == b"\r\n\r\n") {
                let end = end + 4;
                if end <= MAX_OBSERVED_HEADER_BYTES
                    && let Some(failure) = parse_connect_failure(&response_head[..end])
                    && let Ok(mut slot) = observed.lock()
                {
                    *slot = Some(failure);
                }
                break;
            }
        }
        if tcp.write_all(&response_head).await.is_err() {
            return;
        }
    }
    let _ = tokio::io::copy_bidirectional(&mut tcp, &mut unix).await;
}

fn parse_connect_failure(head: &[u8]) -> Option<ConnectFailure> {
    let mut headers = [httparse::EMPTY_HEADER; 100];
    let mut response = httparse::Response::new(&mut headers);
    if !matches!(response.parse(head).ok()?, httparse::Status::Complete(_)) {
        return None;
    }
    let status = response.code?;
    if !matches!(status, 429 | 503) {
        return None;
    }
    let mut retry_after = response
        .headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case("retry-after"));
    let value = retry_after.next();
    let unique = retry_after.next().is_none();
    Some(ConnectFailure {
        status,
        retry_after: value
            .filter(|_| unique)
            .and_then(|header| reqwest::header::HeaderValue::from_bytes(header.value).ok()),
    })
}

async fn write_http_error(
    tcp: &mut TcpStream,
    status: &str,
    extra_headers: &[(&str, &str)],
) -> std::io::Result<()> {
    let mut msg = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n");
    for (k, v) in extra_headers {
        msg.push_str(&format!("{k}: {v}\r\n"));
    }
    msg.push_str("\r\n");
    tcp.write_all(msg.as_bytes()).await?;
    tcp.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[test]
    fn observed_connect_rejections_require_complete_valid_headers() {
        for status in [429, 503] {
            let head = format!(
                "HTTP/1.1 {status} Rejected\r\nRetry-After: 2\r\nContent-Length: 0\r\n\r\n"
            );
            let failure = parse_connect_failure(head.as_bytes()).unwrap();
            assert_eq!(failure.status, status);
            assert_eq!(failure.retry_after.unwrap().to_str().unwrap(), "2");
        }
        for status in [403, 407, 502] {
            let head = format!("HTTP/1.1 {status} Rejected\r\n\r\n");
            assert!(parse_connect_failure(head.as_bytes()).is_none());
        }
        for head in [
            b"HTTP/1.1 429 Rejected\r\nRetry-After: 2\r\n".as_slice(),
            b"HTTP/1.1 429 Rejected\r\nBad Header\r\n\r\n",
            b"HTTP/1.1 nope Rejected\r\n\r\n",
        ] {
            assert!(parse_connect_failure(head).is_none());
        }
        let duplicate = b"HTTP/1.1 429 Rejected\r\nRetry-After: 2\r\nRetry-After: 3\r\n\r\n";
        assert!(
            parse_connect_failure(duplicate)
                .unwrap()
                .retry_after
                .is_none()
        );
    }

    #[test]
    fn parse_unix_proxy_url_validates_schemes_and_paths() {
        assert_eq!(
            parse_unix_proxy_url("unix:///run/spaceport/egress/exit-a.sock").unwrap(),
            Some(PathBuf::from("/run/spaceport/egress/exit-a.sock"))
        );
        assert_eq!(parse_unix_proxy_url("http://127.0.0.1:8080").unwrap(), None);
        assert_eq!(
            parse_unix_proxy_url("https://proxy.local:8443").unwrap(),
            None
        );
        assert!(parse_unix_proxy_url("unix://relative.sock").is_err());
        assert!(parse_unix_proxy_url("unix:///").is_err());
        assert!(parse_unix_proxy_url("socks5://127.0.0.1:1080").is_err());
    }

    #[tokio::test]
    async fn format_cli_route_label_supports_full_64_char_family_names_and_starts_bridge() {
        let f60 = "a".repeat(60);
        let l60 = format_cli_route_label(&f60).unwrap();
        assert_eq!(l60, format!("cli-{f60}"));
        assert_eq!(l60.len(), 64);

        let f61 = format!("{}-1", "a".repeat(59));
        let l61 = format_cli_route_label(&f61).unwrap();
        assert!(valid_route_label(&l61));

        let f64_a = format!("{}a", "x".repeat(63));
        let f64_b = format!("{}b", "x".repeat(63));
        let l64_a = format_cli_route_label(&f64_a).unwrap();
        let l64_b = format_cli_route_label(&f64_b).unwrap();
        assert_eq!(l64_a.len(), 64);
        assert!(valid_route_label(&l64_a));
        assert_ne!(l64_a, l64_b);

        let dir = tempfile::tempdir().unwrap();
        let bridge = EgressBridge::start(dir.path().join("exit.sock"), l64_a).unwrap();
        drop(bridge);
    }

    #[tokio::test]
    async fn egress_bridge_authenticates_strips_proxy_auth_and_tunnels_connect_to_unix_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("exit-a.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server_task = tokio::spawn(async move {
            let (mut unix, _) = listener.accept().await.unwrap();
            let mut hdr_buf = Vec::new();
            let mut byte = [0u8; 1];
            while !hdr_buf.ends_with(b"\r\n\r\n") {
                assert_eq!(unix.read(&mut byte).await.unwrap(), 1);
                hdr_buf.push(byte[0]);
            }
            let req = String::from_utf8(hdr_buf).unwrap();
            let mut lines = req.trim_end_matches("\r\n\r\n").split("\r\n");
            let request_line = lines.next().unwrap();
            assert_eq!(request_line, "CONNECT api.example.com:443 HTTP/1.1");
            let mut parsed_headers = Vec::new();
            for line in lines {
                let (name, val) = line.split_once(':').unwrap();
                parsed_headers.push((name.trim().to_ascii_lowercase(), val.trim().to_owned()));
            }
            let header_names: Vec<&str> = parsed_headers.iter().map(|(n, _)| n.as_str()).collect();
            let expected = vec![
                ("host".to_owned(), "api.example.com:443".to_owned()),
                ("spaceport-egress-route".to_owned(), "cli-agy".to_owned()),
            ];
            assert!(
                parsed_headers == expected,
                "unexpected forwarded header names: {header_names:?}"
            );

            unix.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();

            let mut echo = [0u8; 4];
            unix.read_exact(&mut echo).await.unwrap();
            assert_eq!(&echo, b"ping");
            unix.write_all(b"pong").await.unwrap();
        });

        let bridge = EgressBridge::start(sock_path, "cli-agy".into()).unwrap();
        let stripped = bridge.proxy_url().strip_prefix("http://").unwrap();
        let (creds, addr) = stripped.split_once('@').unwrap();
        let auth = base64::engine::general_purpose::STANDARD.encode(creds.as_bytes());

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                format!(
                    "CONNECT api.example.com:443 HTTP/1.1\r\nHost: api.example.com:443\r\nProxy-Authorization: Basic {auth}\r\nProxy-Connection: Keep-Alive\r\nspaceport-egress-route: spoofed\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();

        let mut resp_buf = Vec::new();
        let mut b = [0u8; 1];
        while !resp_buf.ends_with(b"\r\n\r\n") {
            assert_eq!(client.read(&mut b).await.unwrap(), 1);
            resp_buf.push(b[0]);
        }
        let resp_str = String::from_utf8(resp_buf).unwrap();
        assert!(resp_str.starts_with("HTTP/1.1 200"), "{resp_str}");

        client.write_all(b"ping").await.unwrap();
        let mut pong = [0u8; 4];
        client.read_exact(&mut pong).await.unwrap();
        assert_eq!(&pong, b"pong");

        drop(bridge);
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn egress_bridge_rejects_missing_or_wrong_auth_without_dialing_unix_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("exit-a.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
        listener.set_nonblocking(true).unwrap();

        let bridge = EgressBridge::start(sock_path, "cli-claude".into()).unwrap();
        let addr = bridge.proxy_url().split_once('@').unwrap().1;

        for req in [
            "CONNECT api.anthropic.com:443 HTTP/1.1\r\nHost: api.anthropic.com:443\r\n\r\n"
                .to_string(),
            format!(
                "CONNECT api.anthropic.com:443 HTTP/1.1\r\nHost: api.anthropic.com:443\r\nProxy-Authorization: Basic {}\r\n\r\n",
                base64::engine::general_purpose::STANDARD.encode(b"sp:wrong-token")
            ),
        ] {
            let mut client = TcpStream::connect(addr).await.unwrap();
            client.write_all(req.as_bytes()).await.unwrap();
            let mut out = String::new();
            client.read_to_string(&mut out).await.unwrap();
            assert!(out.starts_with("HTTP/1.1 407"), "{out}");
            assert!(
                matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
                "bridge must not dial Unix socket on rejected proxy auth"
            );
        }
    }
}
