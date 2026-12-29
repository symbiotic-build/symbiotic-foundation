//! Loopback HTTP CONNECT bridge translating `HTTPS_PROXY` into a per-exit Unix egress socket.

use base64::Engine as _;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::{JoinHandle, JoinSet},
    time::Instant,
};
use uuid::Uuid;
use zeroize::Zeroizing;

const MAX_HEADER_BYTES: usize = 16 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_TUNNELS: usize = 64;
const EGRESS_ROUTE_HEADER: &str = "spaceport-egress-route";

/// Parse an `egress_proxy` string as either an HTTP(S) proxy URL (`Ok(None)`)
/// or a `unix:///abs/path` Unix egress socket (`Ok(Some(path))`).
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

/// Format a `spaceport-egress-route` header (`<= 64` bytes) for a valid CLI family.
///
/// Families up to 60 bytes preserve `cli-<family>` verbatim; 61–64 byte families map
/// deterministically to a 64-byte `cli-<prefix43>-<fnv1a_16hex>` route token so the egress proxy's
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
}

/// Retry metadata for one rejected CONNECT.
#[derive(Clone, Debug)]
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
    pub(crate) fn start(
        socket_path: PathBuf,
        route_label: String,
        exit_places: Arc<Semaphore>,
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

        let accept_task = runtime.spawn(run_accept_loop(
            listener,
            Arc::new(socket_path),
            expected_auth,
            Arc::from(route_label),
            exit_places,
        ));

        Ok(Self {
            proxy_url,
            accept_task,
        })
    }

    pub(crate) fn proxy_url(&self) -> &str {
        self.proxy_url.as_str()
    }
}

async fn run_accept_loop(
    listener: TcpListener,
    socket_path: Arc<PathBuf>,
    expected_auth: Arc<Zeroizing<String>>,
    route_label: Arc<str>,
    exit_places: Arc<Semaphore>,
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
                    exit_places.clone(),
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

async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> std::io::Result<(Vec<u8>, usize)> {
    let mut buf = Vec::with_capacity(1024);
    let mut scratch = [0u8; 2048];
    loop {
        let prev = buf.len();
        let limit = (MAX_HEADER_BYTES - prev).min(scratch.len());
        let n = stream.read(&mut scratch[..limit]).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&scratch[..n]);
        let start = prev.saturating_sub(3);
        if let Some(pos) = buf[start..].windows(4).position(|w| w == b"\r\n\r\n") {
            return Ok((buf, start + pos + 4));
        }
    }
}

async fn handle_connect(
    mut tcp: TcpStream,
    socket_path: Arc<PathBuf>,
    expected_auth: Arc<Zeroizing<String>>,
    route_label: Arc<str>,
    exit_places: Arc<Semaphore>,
    _permit: OwnedSemaphorePermit,
) {
    let Ok(Ok((mut buf, header_end))) =
        tokio::time::timeout(HEADER_READ_TIMEOUT, read_head(&mut tcp)).await
    else {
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

    let mut trailing = buf.split_off(header_end);
    drop(buf);
    let mut wait = ExitWait {
        started: Instant::now(),
        last_try: None,
        tries: 0,
    };
    let result = {
        let opening = open_exit(&socket_path, &forwarded_headers, exit_places, &mut wait);
        tokio::pin!(opening);
        let mut scratch = [0u8; 2048];
        loop {
            let limit = (MAX_HEADER_BYTES - trailing.len()).min(scratch.len());
            tokio::select! {
                biased;
                read = tcp.read(&mut scratch[..limit]), if limit > 0 => {
                    match read {
                        Ok(0) | Err(_) => return,
                        Ok(n) => trailing.extend_from_slice(&scratch[..n]),
                    }
                }
                result = &mut opening => break result,
            }
        }
    };
    drop(wait);
    match result {
        Ok(ExitReply::Tunnel {
            mut unix,
            response,
            _place,
        }) => {
            if tcp.write_all(&response).await.is_err() || unix.write_all(&trailing).await.is_err() {
                return;
            }
            let _ = tokio::io::copy_bidirectional(&mut tcp, &mut unix).await;
        }
        Ok(ExitReply::Refused(response)) => {
            let _ = tcp.write_all(&response).await;
        }
        Ok(ExitReply::Busy) => {
            let _ = write_http_error(&mut tcp, "503 Service Unavailable", &[]).await;
        }
        Err(_) => {
            let _ = write_http_error(&mut tcp, "502 Bad Gateway", &[]).await;
        }
    }
}

enum ExitReply {
    Tunnel {
        unix: UnixStream,
        response: Vec<u8>,
        _place: OwnedSemaphorePermit,
    },
    Refused(Vec<u8>),
    Busy,
}

/// Logs a long wait for the exit. The time that the exit needs to open the last connection does not count.
struct ExitWait {
    started: Instant,
    last_try: Option<Instant>,
    tries: u32,
}

impl Drop for ExitWait {
    fn drop(&mut self) {
        let waited = self.last_try.unwrap_or_else(Instant::now) - self.started;
        if waited > Duration::from_secs(1) {
            tracing::warn!(
                code = "exit_place_waited",
                waited_ms = waited.as_millis() as u64,
                tries = self.tries,
                "a connection waited for a free place at the exit"
            );
        }
    }
}

async fn open_exit(
    path: &Path,
    head: &str,
    places: Arc<Semaphore>,
    wait: &mut ExitWait,
) -> std::io::Result<ExitReply> {
    let deadline = wait.started + Duration::from_secs(90);
    let Ok(Ok(place)) = tokio::time::timeout_at(deadline, places.acquire_owned()).await else {
        return Ok(ExitReply::Busy);
    };
    let mut last = None;
    let opening = async {
        loop {
            wait.tries += 1;
            wait.last_try = Some(Instant::now());
            let mut unix = UnixStream::connect(path).await?;
            unix.write_all(head.as_bytes()).await?;
            let (mut response, end) = read_head(&mut unix).await?;
            let Some((failure, length)) = parse_connect_failure(&response[..end]) else {
                return Ok(ExitReply::Tunnel {
                    unix,
                    response,
                    _place: place,
                });
            };
            if let Some(length) = length {
                let missing = length.saturating_sub(response.len() - end);
                let received = (&mut unix)
                    .take(missing as u64)
                    .read_to_end(&mut response)
                    .await?;
                if received != missing {
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
            }
            drop(unix);
            last = Some(response);
            tokio::time::sleep(retry_delay(&failure, wait.tries)).await;
        }
    };
    tokio::select! {
        biased;
        _ = tokio::time::sleep_until(deadline) => match last {
            Some(response) => Ok(ExitReply::Refused(response)),
            None => Err(std::io::ErrorKind::TimedOut.into()),
        },
        result = opening => result,
    }
}

fn retry_delay(failure: &ConnectFailure, tries: u32) -> Duration {
    let seconds = failure
        .retry_after
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|value| value.parse::<u64>().ok());
    match seconds {
        Some(seconds) => Duration::from_secs(seconds.min(5)),
        None => Duration::from_millis(symbiotic_core::retry::backoff_ms(tries, 250).min(2000)),
    }
}

fn parse_connect_failure(head: &[u8]) -> Option<(ConnectFailure, Option<usize>)> {
    let mut headers = [httparse::EMPTY_HEADER; 100];
    let mut response = httparse::Response::new(&mut headers);
    if !matches!(response.parse(head).ok()?, httparse::Status::Complete(_)) {
        return None;
    }
    let failure =
        connect_failure_from_response(&response).filter(|f| matches!(f.status, 429 | 503))?;
    let length = response
        .headers
        .iter()
        .find(|header| header.name.eq_ignore_ascii_case("content-length"))
        .and_then(|header| std::str::from_utf8(header.value).ok())
        .and_then(|value| value.parse().ok());
    Some((failure, length))
}

pub(crate) fn connect_failure_from_response(
    response: &httparse::Response<'_, '_>,
) -> Option<ConnectFailure> {
    let status = response.code?;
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
    use tokio::time::timeout;

    const OK: &[u8] = b"HTTP/1.1 200 Connected\r\n\r\n";
    const BUSY: &[u8] = b"HTTP/1.1 429 Busy\r\nContent-Length: 0\r\n\r\n";

    fn exit() -> (tempfile::TempDir, UnixListener, Arc<Semaphore>) {
        let dir = tempfile::tempdir().unwrap();
        let listener = UnixListener::bind(dir.path().join("exit.sock")).unwrap();
        (dir, listener, Arc::new(Semaphore::new(1)))
    }

    async fn connect(
        listener: &UnixListener,
        places: &Arc<Semaphore>,
    ) -> (EgressBridge, TcpStream) {
        let bridge = EgressBridge::start(
            listener.local_addr().unwrap().as_pathname().unwrap().into(),
            "cli-test".into(),
            places.clone(),
        )
        .unwrap();
        let (creds, addr) = bridge
            .proxy_url()
            .strip_prefix("http://")
            .unwrap()
            .split_once('@')
            .unwrap();
        let auth = base64::engine::general_purpose::STANDARD.encode(creds.as_bytes());
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(format!("CONNECT test.invalid:443 HTTP/1.1\r\nProxy-Authorization: Basic {auth}\r\n\r\nping").as_bytes()).await.unwrap();
        (bridge, client)
    }

    async fn accept(listener: &UnixListener) -> UnixStream {
        let (mut stream, _) = timeout(Duration::from_secs(6), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let expected =
            b"CONNECT test.invalid:443 HTTP/1.1\r\nspaceport-egress-route: cli-test\r\n\r\n";
        expect(&mut stream, expected).await;
        stream
    }

    async fn expect(client: &mut (impl AsyncRead + Unpin), bytes: &[u8]) {
        let mut received = vec![0; bytes.len()];
        timeout(Duration::from_secs(2), client.read_exact(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, bytes);
    }

    async fn no_dial(listener: &UnixListener, ms: u64) {
        assert!(
            timeout(Duration::from_millis(ms), listener.accept())
                .await
                .is_err()
        );
    }

    async fn expect_closed(stream: &mut UnixStream) {
        assert_eq!(
            timeout(Duration::from_secs(1), stream.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[tokio::test]
    async fn two_bridges_share_one_place_until_the_tunnel_ends() {
        let (_dir, listener, places) = exit();
        let (_first, mut client) = connect(&listener, &places).await;
        let mut tunnel = accept(&listener).await;
        tunnel.write_all(OK).await.unwrap();
        expect(&mut client, OK).await;
        let (_second, _waiting) = connect(&listener, &places).await;
        no_dial(&listener, 100).await;
        drop(client);
        drop(tunnel);
        accept(&listener).await;
    }

    #[tokio::test]
    async fn retries_two_refusals_and_preserves_both_streams() {
        let (_dir, listener, places) = exit();
        let (_bridge, mut client) = connect(&listener, &places).await;
        for delay in [250, 500] {
            let mut stream = accept(&listener).await;
            stream.write_all(BUSY).await.unwrap();
            drop(stream);
            no_dial(&listener, delay - 10).await;
        }
        let mut stream = accept(&listener).await;
        stream
            .write_all(b"HTTP/1.1 200 Connected\r\n\r\nhello")
            .await
            .unwrap();
        expect(&mut client, b"HTTP/1.1 200 Connected\r\n\r\nhello").await;
        expect(&mut stream, b"ping").await;
        client.write_all(b"next").await.unwrap();
        expect(&mut stream, b"next").await;
        stream.write_all(b"pong").await.unwrap();
        expect(&mut client, b"pong").await;
    }

    #[tokio::test]
    async fn always_busy_returns_last_refusal_at_deadline() {
        let (_dir, listener, places) = exit();
        let (_bridge, mut client) = connect(&listener, &places).await;
        let mut first = accept(&listener).await;
        first.write_all(BUSY).await.unwrap();
        drop(first);
        let mut second = accept(&listener).await;
        let last = b"HTTP/1.1 429 Busy\r\nRetry-After: 5\r\nContent-Length: 4\r\n\r\nlast";
        second.write_all(&last[..last.len() - 4]).await.unwrap();
        second.write_all(b"last").await.unwrap();
        expect_closed(&mut second).await;
        assert!(
            timeout(Duration::from_millis(50), client.read_u8())
                .await
                .is_err()
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(90)).await;
        tokio::time::resume();
        expect(&mut client, last).await;
        no_dial(&listener, 50).await;
    }

    #[tokio::test]
    async fn no_place_before_deadline_returns_503_without_dialing() {
        let (_dir, listener, places) = exit();
        let _permit = places.acquire().await.unwrap();
        let (_bridge, mut client) = connect(&listener, &places).await;
        no_dial(&listener, 100).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(90)).await;
        tokio::time::resume();
        expect(
            &mut client,
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
    }

    #[tokio::test]
    async fn forbidden_passes_through_once() {
        let (_dir, listener, places) = exit();
        let (_bridge, mut client) = connect(&listener, &places).await;
        let mut stream = accept(&listener).await;
        let refusal = b"HTTP/1.1 403 Forbidden\r\nRetry-After: 1\r\nContent-Length: 2\r\n\r\nno";
        stream.write_all(refusal).await.unwrap();
        expect(&mut client, refusal).await;
        drop(stream);
        no_dial(&listener, 50).await;
    }

    #[tokio::test]
    async fn disconnect_during_retry_releases_the_place() {
        let (_dir, listener, places) = exit();
        let (_bridge, client) = connect(&listener, &places).await;
        let mut stream = accept(&listener).await;
        stream
            .write_all(b"HTTP/1.1 503 Busy\r\nRetry-After: 5\r\n\r\n")
            .await
            .unwrap();
        expect_closed(&mut stream).await;
        assert!(places.try_acquire().is_err());
        drop(client);
        let _permit = timeout(Duration::from_secs(1), places.acquire())
            .await
            .unwrap()
            .unwrap();
        no_dial(&listener, 50).await;
    }

    #[tokio::test]
    async fn response_head_limit_excludes_tunnel_bytes() {
        let mut bytes = b"HTTP/1.1 200 OK\r\nX-Test: ".to_vec();
        bytes.resize(MAX_HEADER_BYTES - 4, b'x');
        bytes.extend_from_slice(b"\r\n\r\nhello");
        let mut input = bytes.as_slice();
        let (head, end) = read_head(&mut input).await.unwrap();
        assert_eq!(end, MAX_HEADER_BYTES);
        assert_eq!(head, bytes[..end]);
        assert_eq!(input, b"hello");
        bytes.insert(end - 4, b'x');
        assert!(read_head(&mut bytes.as_slice()).await.is_err());
    }

    #[test]
    fn retry_delays_double_and_cap_numeric_hints() {
        for (hint, tries, ms) in [
            ("", 1, 250),
            ("", 2, 500),
            ("", 3, 1000),
            ("", 4, 2000),
            ("", 5, 2000),
            ("Retry-After: 0\r\n", 1, 0),
            ("Retry-After: 3\r\n", 1, 3000),
            ("Retry-After: 60\r\n", 1, 5000),
            ("Retry-After: invalid\r\n", 2, 500),
        ] {
            let head = format!("HTTP/1.1 503 Busy\r\n{hint}\r\n");
            let (failure, _) = parse_connect_failure(head.as_bytes()).unwrap();
            assert_eq!(retry_delay(&failure, tries), Duration::from_millis(ms));
        }
    }

    #[test]
    fn observed_connect_rejections_require_complete_valid_headers() {
        for status in [429, 503] {
            let head = format!(
                "HTTP/1.1 {status} Rejected\r\nRetry-After: 2\r\nContent-Length: 0\r\n\r\n"
            );
            let (failure, _) = parse_connect_failure(head.as_bytes()).unwrap();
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
                .0
                .retry_after
                .is_none()
        );
    }

    #[test]
    fn parse_unix_proxy_url_validates_schemes_and_paths() {
        assert_eq!(
            parse_unix_proxy_url("unix:///run/egress/egress/exit-a.sock").unwrap(),
            Some(PathBuf::from("/run/egress/egress/exit-a.sock"))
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
        let bridge = EgressBridge::start(
            dir.path().join("exit.sock"),
            l64_a,
            Arc::new(Semaphore::new(1)),
        )
        .unwrap();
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

        let bridge =
            EgressBridge::start(sock_path, "cli-agy".into(), Arc::new(Semaphore::new(1))).unwrap();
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

        let bridge =
            EgressBridge::start(sock_path, "cli-claude".into(), Arc::new(Semaphore::new(1)))
                .unwrap();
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
