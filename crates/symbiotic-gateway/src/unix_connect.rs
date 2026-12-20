//! Route-owned HTTP/1.1 tunnels over a Unix CONNECT socket.
use crate::cli::egress_bridge::{ConnectFailure, connect_failure_from_response};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Uri, body::Incoming, header::HeaderMap};
use hyper_util::{
    client::legacy::Client,
    rt::{TokioExecutor, TokioTimer},
};
use rustls::{ClientConfig, pki_types::ServerName};
use rustls_platform_verifier::BuilderVerifierExt;
use std::{
    error::Error as StdError,
    future::Future,
    io,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::UnixStream,
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use tower_service::Service;

const MAX_HEADER_BYTES: usize = 16 * 1024;

type PooledClient = Client<UnixConnectConnector, Full<Bytes>>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum UnixConnectError {
    #[error("proxy CONNECT I/O failed")]
    ProxyIo,
    #[error("proxy rejected CONNECT")]
    ProxyRejected(Option<ConnectFailure>),
    #[error("TLS failed after CONNECT")]
    TlsAfterConnect,
    #[error("upstream transport failed")]
    Network,
    #[error("upstream timed out")]
    Timeout,
    #[error("invalid upstream request")]
    InvalidRequest,
    #[error("direct request failed: {0}")]
    Direct(#[from] reqwest::Error),
}
impl UnixConnectError {
    pub(crate) fn proxy_failure(&self) -> Option<Option<&ConnectFailure>> {
        match self {
            Self::ProxyIo => Some(None),
            Self::ProxyRejected(failure) => Some(failure.as_ref()),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub(crate) enum RouteClient {
    Direct(reqwest::Client),
    Proxied(UnixConnectClient),
}

#[derive(Clone)]
pub(crate) struct UnixConnectClient {
    client: PooledClient,
    idle_timeout: Duration,
}

#[derive(Clone)]
struct UnixConnectConnector {
    socket_path: PathBuf,
    tls_config: Arc<ClientConfig>,
    idle_timeout: Duration,
}

impl UnixConnectClient {
    pub(crate) fn new(
        socket_path: PathBuf,
        idle_timeout: Duration,
        max_in_flight: usize,
    ) -> Result<Self, rustls::Error> {
        let mut tls_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth();
        tls_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self::with_tls_config(
            socket_path,
            idle_timeout,
            max_in_flight,
            Arc::new(tls_config),
        ))
    }

    fn with_tls_config(
        socket_path: PathBuf,
        idle_timeout: Duration,
        max_in_flight: usize,
        tls_config: Arc<ClientConfig>,
    ) -> Self {
        let connector = UnixConnectConnector {
            socket_path,
            tls_config,
            idle_timeout,
        };
        let mut builder = Client::builder(TokioExecutor::new());
        builder
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_timer(TokioTimer::new())
            .pool_max_idle_per_host(max_in_flight.max(4));
        Self {
            client: builder.build(connector),
            idle_timeout,
        }
    }

    async fn request(&self, request: RouteRequest) -> Result<RouteResponse, UnixConnectError> {
        let uri: Uri = request
            .url
            .as_str()
            .parse()
            .map_err(|_| UnixConnectError::InvalidRequest)?;
        // Validate before the pool can reuse an existing connection.
        validate_uri(&uri)?;
        let mut builder = Request::builder().method(request.method).uri(uri);
        *builder
            .headers_mut()
            .ok_or(UnixConnectError::InvalidRequest)? = request.headers;
        let request = builder
            .body(Full::new(request.body))
            .map_err(|_| UnixConnectError::InvalidRequest)?;
        let response = tokio::time::timeout(self.idle_timeout, self.client.request(request))
            .await
            .map_err(|_| UnixConnectError::Timeout)?
            .map_err(|error| {
                let mut source: Option<&(dyn StdError + 'static)> = Some(&error);
                while let Some(current) = source {
                    if let Some(typed) = current.downcast_ref::<UnixConnectError>() {
                        return match typed {
                            UnixConnectError::ProxyIo => UnixConnectError::ProxyIo,
                            UnixConnectError::ProxyRejected(failure) => {
                                UnixConnectError::ProxyRejected(failure.clone())
                            }
                            UnixConnectError::TlsAfterConnect => UnixConnectError::TlsAfterConnect,
                            _ => UnixConnectError::Network,
                        };
                    }
                    source = current.source();
                }
                UnixConnectError::Network
            })?;
        Ok(RouteResponse::Proxied {
            response,
            idle_timeout: self.idle_timeout,
        })
    }
}

fn validate_uri(uri: &Uri) -> Result<(String, String), UnixConnectError> {
    if uri.scheme() != Some(&hyper::http::uri::Scheme::HTTPS) {
        return Err(UnixConnectError::InvalidRequest);
    }
    let host = uri.host().ok_or(UnixConnectError::InvalidRequest)?;
    if host.is_empty() || host.bytes().any(|b| b == b'@' || b <= b' ' || b == 0x7f) {
        return Err(UnixConnectError::InvalidRequest);
    }
    let tls_host = host.trim_start_matches('[').trim_end_matches(']');
    ServerName::try_from(tls_host.to_owned()).map_err(|_| UnixConnectError::InvalidRequest)?;
    let authority = uri
        .authority()
        .ok_or(UnixConnectError::InvalidRequest)?
        .as_str();
    if authority
        .bytes()
        .any(|b| b == b'@' || b <= b' ' || b == 0x7f)
    {
        return Err(UnixConnectError::InvalidRequest);
    }
    let authority = if uri.port_u16().is_some() {
        authority.to_owned()
    } else {
        format!("{host}:443")
    };
    Ok((tls_host.to_owned(), authority))
}

impl Service<Uri> for UnixConnectConnector {
    type Response = HyperConnection;
    type Error = UnixConnectError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let connector = self.clone();
        Box::pin(async move {
            connector
                .connect(uri)
                .await
                .map(|stream| HyperConnection(hyper_util::rt::TokioIo::new(stream)))
        })
    }
}

impl UnixConnectConnector {
    async fn connect(self, uri: Uri) -> Result<TlsConnection, UnixConnectError> {
        let (host, authority) = validate_uri(&uri)?;
        let server_name =
            ServerName::try_from(host).map_err(|_| UnixConnectError::InvalidRequest)?;
        let (stream, trailing) = tokio::time::timeout(self.idle_timeout, async {
            let mut stream = UnixStream::connect(&self.socket_path).await.map_err(|_| UnixConnectError::ProxyIo)?;
            let head = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nspaceport-egress-route: passthrough\r\n\r\n");
            stream.write_all(head.as_bytes()).await.map_err(|_| UnixConnectError::ProxyIo)?;
            let mut head = Vec::new();
            let mut scratch = [0u8; 2048];
            loop {
                let remaining = MAX_HEADER_BYTES.saturating_sub(head.len());
                if remaining == 0 {
                    return Err(UnixConnectError::ProxyRejected(None));
                }
                let read_len = remaining.min(scratch.len());
                let n = stream.read(&mut scratch[..read_len]).await.map_err(|_| UnixConnectError::ProxyIo)?;
                if n == 0 { return Err(UnixConnectError::ProxyRejected(None)); }
                head.extend_from_slice(&scratch[..n]);
                if let Some(end) = head.windows(4).position(|w| w == b"\r\n\r\n").map(|pos| pos + 4) {
                    if end > MAX_HEADER_BYTES { return Err(UnixConnectError::ProxyRejected(None)); }
                    let mut headers = [httparse::EMPTY_HEADER; 100];
                    let mut response = httparse::Response::new(&mut headers);
                    let valid = matches!(response.parse(&head[..end]), Ok(httparse::Status::Complete(_)));
                    if !valid { return Err(UnixConnectError::ProxyRejected(None)); }
                    if !(200..300).contains(&response.code.unwrap_or(0)) {
                        return Err(UnixConnectError::ProxyRejected(connect_failure_from_response(&response)));
                    }
                    return Ok((stream, head[end..].to_vec()));
                }
                if head.len() >= MAX_HEADER_BYTES { return Err(UnixConnectError::ProxyRejected(None)); }
            }
        }).await.map_err(|_| UnixConnectError::ProxyIo)??;
        let prefixed = PrefixedIo {
            inner: stream,
            prefix: trailing,
            offset: 0,
        };
        let tls = tokio::time::timeout(
            self.idle_timeout,
            TlsConnector::from(self.tls_config).connect(server_name, prefixed),
        )
        .await
        .map_err(|_| UnixConnectError::TlsAfterConnect)?
        .map_err(|_| UnixConnectError::TlsAfterConnect)?;
        Ok(TlsConnection(tls))
    }
}

struct PrefixedIo {
    inner: UnixStream,
    prefix: Vec<u8>,
    offset: usize,
}
impl AsyncRead for PrefixedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.offset < self.prefix.len() {
            let n = (self.prefix.len() - self.offset).min(buf.remaining());
            buf.put_slice(&self.prefix[self.offset..self.offset + n]);
            self.offset += n;
            Poll::Ready(Ok(()))
        } else {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }
}
impl AsyncWrite for PrefixedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, data)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
struct TlsConnection(TlsStream<PrefixedIo>);
impl AsyncRead for TlsConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}
impl AsyncWrite for TlsConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, data)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
struct HyperConnection(hyper_util::rt::TokioIo<TlsConnection>);
impl hyper::rt::Read for HyperConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}
impl hyper::rt::Write for HyperConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
impl hyper_util::client::legacy::connect::Connection for HyperConnection {
    fn connected(&self) -> hyper_util::client::legacy::connect::Connected {
        hyper_util::client::legacy::connect::Connected::new()
    }
}

pub(crate) struct RouteRequest {
    method: Method,
    url: reqwest::Url,
    headers: HeaderMap,
    body: Bytes,
}
pub(crate) struct RouteRequestBuilder<'a> {
    client: &'a RouteClient,
    method: Method,
    url: Result<reqwest::Url, UnixConnectError>,
    headers: HeaderMap,
    body: Bytes,
}
impl RouteClient {
    pub(crate) fn request(&self, method: Method, url: impl AsRef<str>) -> RouteRequestBuilder<'_> {
        RouteRequestBuilder {
            client: self,
            method,
            url: reqwest::Url::parse(url.as_ref()).map_err(|_| UnixConnectError::InvalidRequest),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        }
    }
    pub(crate) fn get(&self, url: impl AsRef<str>) -> RouteRequestBuilder<'_> {
        self.request(Method::GET, url)
    }
    pub(crate) async fn execute(
        &self,
        request: RouteRequest,
    ) -> Result<RouteResponse, UnixConnectError> {
        match self {
            Self::Direct(client) => {
                let method = request.method;
                let builder = client
                    .request(method.clone(), request.url)
                    .headers(request.headers);
                let builder = if method == Method::GET && request.body.is_empty() {
                    builder
                } else {
                    builder.body(request.body)
                };
                let req = builder.build()?;
                Ok(RouteResponse::Direct(client.execute(req).await?))
            }
            Self::Proxied(client) => client.request(request).await,
        }
    }
}
impl RouteRequestBuilder<'_> {
    pub(crate) fn headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }
    pub(crate) fn header(mut self, name: &'static str, value: &'static str) -> Self {
        self.headers
            .insert(name, hyper::header::HeaderValue::from_static(value));
        self
    }
    pub(crate) fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }
    pub(crate) fn build(self) -> Result<RouteRequest, UnixConnectError> {
        Ok(RouteRequest {
            method: self.method,
            url: self.url?,
            headers: self.headers,
            body: self.body,
        })
    }
    pub(crate) async fn send(self) -> Result<RouteResponse, UnixConnectError> {
        let client = self.client;
        client.execute(self.build()?).await
    }
}

#[derive(Debug)]
pub(crate) enum RouteResponse {
    Direct(reqwest::Response),
    Proxied {
        response: hyper::Response<Incoming>,
        idle_timeout: Duration,
    },
}
impl RouteResponse {
    pub(crate) fn status(&self) -> hyper::StatusCode {
        match self {
            Self::Direct(r) => r.status(),
            Self::Proxied { response, .. } => response.status(),
        }
    }
    pub(crate) fn headers(&self) -> &HeaderMap {
        match self {
            Self::Direct(r) => r.headers(),
            Self::Proxied { response, .. } => response.headers(),
        }
    }
    pub(crate) fn content_length(&self) -> Option<u64> {
        self.headers()
            .get(hyper::header::CONTENT_LENGTH)?
            .to_str()
            .ok()?
            .parse()
            .ok()
    }
    pub(crate) async fn chunk(&mut self) -> Result<Option<Bytes>, UnixConnectError> {
        match self {
            Self::Direct(r) => Ok(r.chunk().await?),
            Self::Proxied {
                response,
                idle_timeout,
            } => loop {
                let frame = tokio::time::timeout(*idle_timeout, response.body_mut().frame())
                    .await
                    .map_err(|_| UnixConnectError::Timeout)?;
                match frame {
                    Some(Ok(frame)) => {
                        if let Ok(data) = frame.into_data() {
                            return Ok(Some(data));
                        }
                    }
                    Some(Err(_)) => return Err(UnixConnectError::Network),
                    None => return Ok(None),
                }
            },
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
    use tokio::net::UnixListener;

    pub(crate) const CA_CERT: &[u8] = include_bytes!("../tests/fixtures/ca.der");
    pub(crate) const PROVIDER_CERT: &[u8] =
        include_bytes!("../tests/fixtures/provider.invalid.der");
    pub(crate) const PROVIDER_KEY: &[u8] =
        include_bytes!("../tests/fixtures/provider.invalid.key.der");
    const OTHER_CERT: &[u8] = include_bytes!("../tests/fixtures/other.invalid.der");
    const OTHER_KEY: &[u8] = include_bytes!("../tests/fixtures/other.invalid.key.der");

    pub(crate) fn client(path: PathBuf) -> UnixConnectClient {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(CertificateDer::from(CA_CERT)).unwrap();
        let mut config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        UnixConnectClient::with_tls_config(path, Duration::from_secs(3), 4, Arc::new(config))
    }

    pub(crate) fn server_config(
        cert: &'static [u8],
        key: &'static [u8],
    ) -> Arc<rustls::ServerConfig> {
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key));
        Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![CertificateDer::from(cert)], key)
            .unwrap(),
        )
    }

    async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> Vec<u8> {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            stream.read_exact(&mut byte).await.unwrap();
            head.push(byte[0]);
            assert!(head.len() < MAX_HEADER_BYTES);
        }
        head
    }

    #[tokio::test]
    async fn pooled_tunnel_reuses_one_connect_and_tls_session() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("egress.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let connect = read_head(&mut stream).await;
            assert!(connect.starts_with(b"CONNECT provider.invalid:443 HTTP/1.1\r\n"));
            stream
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let mut tls =
                tokio_rustls::TlsAcceptor::from(server_config(PROVIDER_CERT, PROVIDER_KEY))
                    .accept(stream)
                    .await
                    .unwrap();
            for _ in 0..2 {
                let request = read_head(&mut tls).await;
                assert!(request.starts_with(b"GET /answer HTTP/1.1\r\n"));
                tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await
                    .unwrap();
            }
        });
        let client = RouteClient::Proxied(client(path));
        for _ in 0..2 {
            let mut response = client
                .get("https://provider.invalid/answer")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), hyper::StatusCode::OK);
            assert_eq!(response.chunk().await.unwrap().unwrap(), "ok");
            assert!(response.chunk().await.unwrap().is_none());
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_rejections_keep_each_attempt_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("egress.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let server = tokio::spawn(async move {
            let mut tasks = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let barrier = barrier.clone();
                tasks.push(tokio::spawn(async move {
                    let head = read_head(&mut stream).await;
                    let response = if head.starts_with(b"CONNECT provider.invalid:443") {
                        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 4\r\n\r\n".as_slice()
                    } else {
                        assert!(head.starts_with(b"CONNECT other.invalid:443"));
                        b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 2\r\n\r\n".as_slice()
                    };
                    barrier.wait().await;
                    stream.write_all(response).await.unwrap();
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
        });
        let client = RouteClient::Proxied(client(path));
        let (provider, other) = tokio::join!(
            client.get("https://provider.invalid/answer").send(),
            client.get("https://other.invalid/answer").send()
        );
        let metadata = |result: Result<_, _>| match result.unwrap_err() {
            UnixConnectError::ProxyRejected(Some(f)) => (
                f.status,
                f.retry_after.unwrap().to_str().unwrap().to_owned(),
            ),
            error => panic!("unexpected error: {error:?}"),
        };
        assert_eq!(metadata(provider), (429, "4".into()));
        assert_eq!(metadata(other), (503, "2".into()));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn final_rejections_preserve_status_and_malformed_replies_have_no_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("egress.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let replies: &[&[u8]] = &[
            b"HTTP/1.1 403 Forbidden\r\nRetry-After: 9\r\n\r\n",
            b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n",
            b"HTTP/1.1 502 Bad Gateway\r\n\r\n",
            b"HTTP/1.1 403 Forbidden\r\nBad Header\r\n\r\n",
            b"HTTP/1.1 403 Forbidden\r\nRetry-After: 9\r\n",
        ];
        let server = tokio::spawn(async move {
            for &reply in replies {
                let (mut stream, _) = listener.accept().await.unwrap();
                read_head(&mut stream).await;
                stream.write_all(reply).await.unwrap();
            }
        });
        let client = RouteClient::Proxied(client(path));
        for expected in [
            Some((403, Some("9"))),
            Some((407, None)),
            Some((502, None)),
            None,
            None,
        ] {
            let error = client
                .get("https://provider.invalid/answer")
                .send()
                .await
                .unwrap_err();
            match (error, expected) {
                (UnixConnectError::ProxyRejected(Some(f)), Some((status, retry_after))) => {
                    assert_eq!(f.status, status);
                    assert_eq!(
                        f.retry_after.as_ref().map(|v| v.to_str().unwrap()),
                        retry_after
                    );
                }
                (UnixConnectError::ProxyRejected(None), None) => {}
                (error, expected) => panic!("unexpected {error:?} for {expected:?}"),
            }
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn original_hostname_is_checked_after_connect() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("egress.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_head(&mut stream).await;
            assert!(head.starts_with(b"CONNECT provider.invalid:443"));
            stream
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let _ = tokio_rustls::TlsAcceptor::from(server_config(OTHER_CERT, OTHER_KEY))
                .accept(stream)
                .await;
        });
        let client = RouteClient::Proxied(client(path));
        assert!(matches!(
            client.get("https://provider.invalid/answer").send().await,
            Err(UnixConnectError::TlsAfterConnect)
        ));
        server.await.unwrap();
    }
}
