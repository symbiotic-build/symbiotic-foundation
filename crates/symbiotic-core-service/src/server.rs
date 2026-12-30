//! Owning-user Unix socket transport and hourly SQLite backups.
use crate::*;
use std::{
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};

fn backup(state: &Path) -> Result<()> {
    let folder = state.join("backups");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&folder)
        .or_else(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(e)
            }
        })?;
    let filename = format!("core-{}.sqlite", Utc::now().format("%Y%m%dT%H%M%SZ"));
    let path = folder.join(filename);
    let conn = Connection::open(state.join("core.sqlite"))?;
    conn.busy_timeout(Duration::from_secs(60))?;
    conn.execute(
        "VACUUM INTO ?1",
        [path.to_str().ok_or_else(|| invalid("backup path"))?],
    )?;
    let mut files = vec![];
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(stamp) = name
            .strip_prefix("core-")
            .and_then(|n| n.strip_suffix(".sqlite"))
            && stamp.len() == 16
            && chrono::NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ").is_ok()
            && entry.file_type()?.is_file()
        {
            files.push(entry.path());
        }
    }
    files.sort();
    for path in files.iter().take(files.len().saturating_sub(48)) {
        fs::remove_file(path)?;
    }
    Ok(())
}
async fn backup_logged(state: PathBuf) {
    match tokio::task::spawn_blocking(move || backup(&state)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("core backup failed: {e}"),
        Err(e) => eprintln!("core backup task failed: {e}"),
    }
}
fn open_reader(state: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        state.join("core.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_secs(60))?;
    conn.pragma_update(None, "query_only", true)?;
    Ok(conn)
}

async fn connection(
    stream: UnixStream,
    store: Arc<Mutex<Store>>,
    reader: Arc<Mutex<Connection>>,
    role: PeerRole,
) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    while let Some(line) = lines.next_line().await? {
        let response = match parse_and_authorize(&line, role) {
            Err(err) => encode_response(Err(err)),
            Ok(req) => {
                let store = store.clone();
                let reader = reader.clone();
                tokio::task::spawn_blocking(move || {
                    if req.is_read_only_query() {
                        let mut guard = reader
                            .lock()
                            .map_err(|_| Error::new("store_error", "reader mutex is poisoned"))?;
                        Ok::<_, Error>(encode_response(execute_parsed(&mut guard, req, true)))
                    } else {
                        let mut guard = store
                            .lock()
                            .map_err(|_| Error::new("store_error", "writer mutex is poisoned"))?;
                        Ok::<_, Error>(encode_response(execute_parsed(&mut guard.conn, req, false)))
                    }
                })
                .await
                .map_err(|e| Error::new("store_error", e.to_string()))??
            }
        };
        write.write_all(response.as_bytes()).await?;
        write.write_all(b"\n").await?;
    }
    Ok(())
}
/// Resolve the authorized [`PeerRole`] for a peer UID on `core.sock`, or `None` if refused.
pub fn peer_role(
    owner_uid: u32,
    gateway_uids: &[u32],
    reader_uids: &[u32],
    peer_uid: u32,
) -> Option<PeerRole> {
    if peer_uid == owner_uid {
        return Some(PeerRole::Owner);
    }
    match (
        gateway_uids.contains(&peer_uid),
        reader_uids.contains(&peer_uid),
    ) {
        (true, true) => Some(PeerRole::GatewayReader),
        (true, false) => Some(PeerRole::Gateway),
        (false, true) => Some(PeerRole::Reader),
        (false, false) => None,
    }
}

/// Check whether a peer UID is authorized to call `core.sock`.
pub fn peer_uid_allowed(owner_uid: u32, allowed_uids: &[u32], peer_uid: u32) -> bool {
    peer_role(owner_uid, allowed_uids, &[], peer_uid).is_some()
}

/// Serve until the process stops, authenticating each peer before reading requests.
pub async fn serve(state: &Path) -> Result<()> {
    serve_with_roles(state, None, &[], &[]).await
}

/// Serve until the process stops on an optional custom socket path with explicit gateway peer UID allowlist.
pub async fn serve_with_options(
    state: &Path,
    socket_path: Option<&Path>,
    allowed_uids: &[u32],
) -> Result<()> {
    serve_with_roles(state, socket_path, allowed_uids, &[]).await
}

/// Serve until the process stops with explicit gateway (`--allow-uid`) and read-only (`--allow-read-uid`) peer allowlists.
pub async fn serve_with_roles(
    state: &Path,
    socket_path: Option<&Path>,
    gateway_uids: &[u32],
    reader_uids: &[u32],
) -> Result<()> {
    // SAFETY: geteuid has no preconditions and does not access memory.
    let owner_uid = unsafe { libc::geteuid() };
    serve_with_owner_uid(state, socket_path, gateway_uids, reader_uids, owner_uid).await
}

async fn serve_with_owner_uid(
    state: &Path,
    socket_path: Option<&Path>,
    gateway_uids: &[u32],
    reader_uids: &[u32],
    owner_uid: u32,
) -> Result<()> {
    // Owner-only files from creation on: the socket is reachable as soon as it is bound,
    // and the store and its backups hold every record.
    // SAFETY: umask has no preconditions and does not access memory.
    unsafe { libc::umask(0o077) };
    let cross_user = gateway_uids
        .iter()
        .chain(reader_uids.iter())
        .any(|&uid| uid != owner_uid);
    let path = socket_path
        .map(Path::to_path_buf)
        .unwrap_or_else(|| state.join("core.sock"));
    if cross_user {
        let abs_state = std::path::absolute(state)?;
        let abs_sock = std::path::absolute(&path)?;
        if socket_path.is_none() || abs_sock.starts_with(&abs_state) {
            return Err(Error::new(
                "invalid_argument",
                "cross-user --allow-uid/--allow-read-uid requires --socket outside the private state directory",
            ));
        }
    }
    let store = Store::open(state)?;
    let reader = open_reader(state)?;
    if let Ok(metadata) = fs::symlink_metadata(&path) {
        if !metadata.file_type().is_socket() {
            return Err(Error::new("socket_in_use", "core.sock is not a socket"));
        }
        match UnixStream::connect(&path).await {
            Ok(_) => {
                return Err(Error::new(
                    "socket_in_use",
                    "a core process already answers on core.sock",
                ));
            }
            Err(e) if e.raw_os_error() == Some(libc::ECONNREFUSED) => fs::remove_file(&path)?,
            Err(e) => return Err(e.into()),
        }
    }
    let listener = UnixListener::bind(&path)?;
    if !gateway_uids.is_empty() || !reader_uids.is_empty() {
        fs::set_permissions(&path, fs::Permissions::from_mode(0o660))?;
    }
    backup_logged(state.to_owned()).await;
    let backup_state = state.to_owned();
    let backup_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3600));
        interval.tick().await;
        loop {
            interval.tick().await;
            backup_logged(backup_state.clone()).await;
        }
    });
    let store = Arc::new(Mutex::new(store));
    let reader = Arc::new(Mutex::new(reader));
    let result: Result<()> = async {
        loop {
            let (stream, _) = listener.accept().await?;
            let credentials = match stream.peer_cred() {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("core peer authentication failed: {e}");
                    continue;
                }
            };
            let Some(role) = peer_role(owner_uid, gateway_uids, reader_uids, credentials.uid())
            else {
                eprintln!(
                    "core refused a peer with unauthorized uid {}",
                    credentials.uid()
                );
                continue;
            };
            let store = store.clone();
            let reader = reader.clone();
            tokio::spawn(async move {
                if let Err(e) = connection(stream, store, reader, role).await {
                    eprintln!("core connection failed: {e}");
                }
            });
        }
    }
    .await;
    backup_task.abort();
    result
}
/// Send one call to a running core service at `<state>/core.sock` and return its complete wire response.
pub async fn request(state: &Path, call: &str, args: Value) -> Result<Value> {
    request_at(&state.join("core.sock"), call, args).await
}
/// Send one call to a running core service at an explicit socket path and return its complete wire response.
pub async fn request_at(socket_path: &Path, call: &str, args: Value) -> Result<Value> {
    let mut stream = UnixStream::connect(socket_path).await.map_err(|e| {
        Error::new(
            "socket_unreachable",
            format!("core socket is not reachable: {e}"),
        )
    })?;
    stream
        .write_all(format!("{}\n", json!({"call":call,"args":args})).as_bytes())
        .await?;
    let mut line = String::new();
    if BufReader::new(stream).read_line(&mut line).await? == 0 {
        return Err(Error::new(
            "socket_unreachable",
            "core socket closed without a response",
        ));
    }
    Ok(serde_json::from_str(&line)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    fn spawn_server(
        allowed: Vec<u32>,
        readers: Vec<u32>,
        owner: u32,
    ) -> (
        tempfile::TempDir,
        tempfile::TempDir,
        PathBuf,
        tokio::task::JoinHandle<()>,
    ) {
        let (state, run) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let sock = run.path().join("core.sock");
        let (sp, sk) = (state.path().to_path_buf(), sock.clone());
        let task = tokio::spawn(async move {
            let _ = serve_with_owner_uid(&sp, Some(&sk), &allowed, &readers, owner).await;
        });
        (state, run, sock, task)
    }

    async fn connect_ready(path: &Path) -> UnixStream {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match UnixStream::connect(path).await {
                    Ok(stream) => return stream,
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                        ) =>
                    {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => panic!("unexpected connect error for {path:?}: {e}"),
                }
            }
        })
        .await
        .expect("core socket readiness timed out")
    }

    #[tokio::test]
    async fn socket_peer_admission_enforces_allowlist_and_least_privilege() {
        // SAFETY: geteuid has no preconditions and accesses no caller memory.
        let caller = unsafe { libc::geteuid() };
        let (owner, unlisted) = (caller.wrapping_add(1), caller.wrapping_add(2));

        // 1. Allowlisted gateway peer: accounting succeeds; privileged and reader-only calls return forbidden.
        let (_state, _run, sock, srv) = spawn_server(vec![caller], vec![], owner);
        let _ = connect_ready(&sock).await;
        let budget = tokio::time::timeout(
            Duration::from_secs(10),
            request_at(&sock, "budget.get", json!({"account": "acct"})),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(budget, json!({"ok": {"budgets": []}}));
        let dec = json!({"decision_id":"d","revision":1,"answer":{"kind":"option","optionId":"allow_over_limit"},"answered_by":{"id":"op","kind":"human","displayName":"Op"}});
        for (call, args) in [
            ("decision.answer", dec.clone()),
            (
                "reconcile",
                json!({"day":"2026-12-29","warden_state":"/tmp"}),
            ),
            ("events.since", json!({})),
            ("request.list", json!({})),
            ("request.buckets", json!({"since_ms": 0})),
        ] {
            let r = tokio::time::timeout(Duration::from_secs(10), request_at(&sock, call, args))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r["error"]["reason"], "forbidden", "{call}");
        }
        srv.abort();

        // 2. Allowlisted read-only telemetry peer: request.list/request.buckets succeed; writes and privileged calls return forbidden.
        let (_s_ro, _r_ro, sock_ro, srv_ro) = spawn_server(vec![], vec![caller], owner);
        let _ = connect_ready(&sock_ro).await;
        for (call, args, expected) in [
            (
                "request.list",
                json!({}),
                json!({"ok": {"requests": [], "total": 0, "truncated": false}}),
            ),
            (
                "request.buckets",
                json!({"since_ms": 0}),
                json!({"ok": {"buckets": []}}),
            ),
        ] {
            let r = tokio::time::timeout(Duration::from_secs(10), request_at(&sock_ro, call, args))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r, expected, "{call}");
        }
        for (call, args) in [
            ("budget.get", json!({"account": "acct"})),
            ("request.record", json!({})),
            ("decision.answer", dec),
            ("events.since", json!({})),
        ] {
            let r = tokio::time::timeout(Duration::from_secs(10), request_at(&sock_ro, call, args))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r["error"]["reason"], "forbidden", "{call}");
        }
        srv_ro.abort();

        // 3. Unlisted peer with filesystem access connects, then is closed/reset before any reply.
        let (_s2, _r2, sock2, srv2) = spawn_server(vec![unlisted], vec![], owner);
        let mut stream = connect_ready(&sock2).await;
        let _ = stream
            .write_all(b"{\"call\":\"budget.get\",\"args\":{\"account\":\"acct\"}}\n")
            .await;
        let mut buf = [0u8; 64];
        let read = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut buf))
            .await
            .expect("unlisted peer close timed out");
        match read {
            Ok(0) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                ) => {}
            other => panic!("expected EOF/reset for unlisted peer, got {other:?}"),
        }
        srv2.abort();
    }
}
