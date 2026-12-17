//! Loopback HTTP CONNECT bridge translating `HTTPS_PROXY` into a Spaceport per-exit Unix socket.

use base64::Engine as _;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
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
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_TUNNELS: usize = 64;
const EGRESS_ROUTE_HEADER: &str = "spaceport-egress-route";

/// Parse an `egress_proxy` string as either an HTTP(S) proxy URL (`Ok(None)`)
/// or a `unix:///abs/path` Spaceport egress socket (`Ok(Some(path))`).
pub(crate) fn parse_unix_proxy_url(raw: &str) -> Result<Option<PathBuf>, String> {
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

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Authenticated per-invocation loopback HTTP `CONNECT` proxy forwarding to a Unix socket.
pub(crate) struct EgressBridge {
    proxy_url: Zeroizing<String>,
    accept_task: JoinHandle<()>,
}

impl Drop for EgressBridge {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl EgressBridge {
    pub(crate) async fn start(
        socket_path: PathBuf,
        route_label: Option<String>,
    ) -> Result<Self, String> {
        if let Some(ref label) = route_label
            && !valid_route_label(label)
        {
            return Err("invalid spaceport-egress-route label".into());
        }

        let token = Zeroizing::new(Uuid::new_v4().simple().to_string());
        let raw_creds = Zeroizing::new(format!("sp:{}", token.as_str()));
        let encoded = base64::engine::general_purpose::STANDARD.encode(raw_creds.as_bytes());
        let expected_auth = Arc::new(Zeroizing::new(format!("Basic {encoded}")));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| format!("bind egress bridge: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("egress bridge local_addr: {e}"))?
            .port();
        let proxy_url = Zeroizing::new(format!("http://sp:{}@127.0.0.1:{port}", token.as_str()));

        let accept_task = tokio::spawn(run_accept_loop(
            listener,
            Arc::new(socket_path),
            expected_auth,
            route_label.map(Arc::from),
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
    route_label: Option<Arc<str>>,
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
                    route_label.clone(),
                    permit,
                ));
            }
            Some(_) = tunnels.join_next(), if !tunnels.is_empty() => {}
        }
    }
}

async fn handle_connect(
    mut tcp: TcpStream,
    socket_path: Arc<PathBuf>,
    expected_auth: Arc<Zeroizing<String>>,
    route_label: Option<Arc<str>>,
    _permit: OwnedSemaphorePermit,
) {
    let mut buf = Vec::with_capacity(1024);
    let mut scratch = [0u8; 2048];
    let header_end = match tokio::time::timeout(HEADER_READ_TIMEOUT, async {
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                return Ok::<usize, ()>(pos + 4);
            }
            if buf.len() >= MAX_HEADER_BYTES {
                return Err(());
            }
            let Ok(n) = tcp.read(&mut scratch).await else {
                return Err(());
            };
            if n == 0 {
                return Err(());
            }
            if buf.len().saturating_add(n) > MAX_HEADER_BYTES {
                return Err(());
            }
            buf.extend_from_slice(&scratch[..n]);
        }
    })
    .await
    {
        Ok(Ok(end)) => end,
        _ => {
            let _ = write_http_error(&mut tcp, "400 Bad Request", &[]).await;
            return;
        }
    };

    let Ok(header_text) = std::str::from_utf8(&buf[..header_end - 4]) else {
        let _ = write_http_error(&mut tcp, "400 Bad Request", &[]).await;
        return;
    };
    let mut lines = header_text.split("\r\n");
    let Some(request_line) = lines.next() else {
        let _ = write_http_error(&mut tcp, "400 Bad Request", &[]).await;
        return;
    };
    let parts: Vec<&str> = request_line.split_ascii_whitespace().collect();
    if parts.len() != 3 || !matches!(parts[2], "HTTP/1.1" | "HTTP/1.0") {
        let _ = write_http_error(&mut tcp, "400 Bad Request", &[]).await;
        return;
    }
    if !parts[0].eq_ignore_ascii_case("CONNECT") {
        let _ = write_http_error(&mut tcp, "405 Method Not Allowed", &[]).await;
        return;
    }

    let mut auth_count = 0usize;
    let mut auth_ok = false;
    let mut forwarded_headers = String::with_capacity(header_end);
    forwarded_headers.push_str(request_line);
    forwarded_headers.push_str("\r\n");

    for line in lines {
        let Some((name, val)) = line.split_once(':') else {
            let _ = write_http_error(&mut tcp, "400 Bad Request", &[]).await;
            return;
        };
        let trimmed_name = name.trim();
        let trimmed_val = val.trim();
        if trimmed_name.eq_ignore_ascii_case("proxy-authorization") {
            auth_count += 1;
            auth_ok = auth_count == 1 && ct_eq(trimmed_val.as_bytes(), expected_auth.as_bytes());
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
        let _ = write_http_error(
            &mut tcp,
            "407 Proxy Authentication Required",
            &[("Proxy-Authenticate", "Basic realm=\"symbiotic\"")],
        )
        .await;
        return;
    }

    if let Some(label) = route_label {
        forwarded_headers.push_str(EGRESS_ROUTE_HEADER);
        forwarded_headers.push_str(": ");
        forwarded_headers.push_str(&label);
        forwarded_headers.push_str("\r\n");
    }
    forwarded_headers.push_str("\r\n");

    let Ok(mut unix) = UnixStream::connect(&*socket_path as &Path).await else {
        let _ = write_http_error(&mut tcp, "502 Bad Gateway", &[]).await;
        return;
    };
    if unix.write_all(forwarded_headers.as_bytes()).await.is_err() {
        let _ = write_http_error(&mut tcp, "502 Bad Gateway", &[]).await;
        return;
    }
    let trailing = &buf[header_end..];
    if !trailing.is_empty() && unix.write_all(trailing).await.is_err() {
        return;
    }
    let _ = tokio::io::copy_bidirectional(&mut tcp, &mut unix).await;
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::UnixListener;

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
            assert!(
                req.starts_with("CONNECT api.example.com:443 HTTP/1.1\r\n"),
                "{req}"
            );
            assert!(req.contains("spaceport-egress-route: cli-agy\r\n"), "{req}");
            assert!(
                !req.to_ascii_lowercase().contains("proxy-authorization"),
                "{req}"
            );
            assert!(
                !req.to_ascii_lowercase().contains("proxy-connection"),
                "{req}"
            );

            unix.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();

            let mut echo = [0u8; 4];
            unix.read_exact(&mut echo).await.unwrap();
            assert_eq!(&echo, b"ping");
            unix.write_all(b"pong").await.unwrap();
        });

        let bridge = EgressBridge::start(sock_path, Some("cli-agy".into()))
            .await
            .unwrap();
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
        let listener = UnixListener::bind(&sock_path).unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_bg = Arc::clone(&accepts);
        let _bg = tokio::spawn(async move {
            while listener.accept().await.is_ok() {
                accepts_bg.fetch_add(1, Ordering::Relaxed);
            }
        });

        let bridge = EgressBridge::start(sock_path, Some("cli-claude".into()))
            .await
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
        }

        assert_eq!(accepts.load(Ordering::Relaxed), 0);
    }
}
