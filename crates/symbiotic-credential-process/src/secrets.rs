//! Local secret resolution. Secret values never implement Debug or Serialize.
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    fs::{self, OpenOptions},
    io::{Read, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use symbiotic_ai_runtime::model::SecretValue;
use symbiotic_egress::EgressError;

/// App-owned failure; its text and source are discarded at the credential boundary.
pub type ResolverError = Box<dyn std::error::Error + Send + Sync>;

/// Resolve a named key into the same zeroizing bytes used by file sources.
/// Initialize [`initialize_resolver_panic_hook`] before loading a resolver source.
///
/// The app must return promptly with a value or error and support concurrent calls.
/// Admission-key resolution runs synchronously during startup (including reopening).
/// Provider resolution runs in an awaited blocking task during dispatch. Direct
/// dispatch resolves before request-budget admission and provider execution, so
/// provider `timeout_seconds` and `max_in_flight` do not cover that resolution.
/// Queued jobs acquire their account slot before resolving, but the provider
/// timeout still does not bound the callback. The app owns any lookup deadline
/// and concurrency control it needs; Foundation imposes no resolver deadline.
///
/// Slow resolution delays startup or dispatch. Dropping or cancelling an awaiting
/// future cannot stop a running callback. During shutdown, Tokio runtime drop waits
/// for outstanding blocking callbacks to return; a runtime shutdown timeout only
/// stops waiting, not the callbacks. After a crash, recovery preserves an accepted
/// unfinished direct dispatch as uncertain and does not rerun its provider lookup
/// or resend it. Opening the credential process still resolves its admission key.
pub type SecretResolver = dyn Fn(&str) -> Result<SecretValue<Vec<u8>>, ResolverError> + Send + Sync;

/// Configured backend; references carry locations or callbacks, never secret values.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum SecretSource {
    /// Keyless provider. Must never be used for an admission MAC key.
    None,
    /// Exact owner-only file, opened without following its final symlink.
    OwnerOnlyFile { path: PathBuf },
    /// Owner-only Unix socket streaming one credential after connection.
    VaultSocket {
        /// Absolute path to an owner-only socket in an owner-only directory.
        socket_path: PathBuf,
        /// Vault entry name; never included in diagnostics.
        credential_name: String,
    },
    /// App callback, available only in thread mode and never serialized.
    #[serde(skip)]
    Resolver {
        /// App-defined key name, independent of the tenant-scoped admission reference.
        name: String,
        /// Called lazily inside the protected credential boundary.
        resolve: Arc<SecretResolver>,
    },
}

impl fmt::Debug for SecretSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::OwnerOnlyFile { .. } => f.write_str("OwnerOnlyFile { .. }"),
            Self::VaultSocket { .. } => f.write_str("VaultSocket { .. }"),
            Self::Resolver { .. } => f.write_str("Resolver { .. }"),
        }
    }
}

static PANIC_HOOK_INITIALIZED: AtomicBool = AtomicBool::new(false);
static ACTIVE_RESOLUTIONS: AtomicUsize = AtomicUsize::new(0);

/// Install credential redaction with the app's ordinary panic reporter beneath it.
///
/// Call before the first resolver lookup. Initialize or replace app reporting through
/// this function, including after a startup admission-key lookup; calling
/// `std::panic::set_hook` directly afterward replaces credential protection.
/// While any resolution is active, all threads report only a static diagnostic,
/// covering joined lookup workers. Ordinary reporting resumes after the last
/// resolution exits. As with `std::panic::set_hook`, do not call while panicking.
pub fn initialize_resolver_panic_hook(
    reporter: impl Fn(&std::panic::PanicHookInfo<'_>) + Send + Sync + 'static,
) {
    std::panic::set_hook(Box::new(move |info| {
        if ACTIVE_RESOLUTIONS.load(Ordering::SeqCst) != 0 {
            // A closed stderr must not turn the reporter into another panic.
            // The caller still receives CredentialUnavailable.
            let _ = writeln!(std::io::stderr().lock(), "credential resolver panicked");
        } else {
            reporter(info);
        }
    }));
    PANIC_HOOK_INITIALIZED.store(true, Ordering::Release);
}

struct ResolverScope;

impl ResolverScope {
    fn enter() -> Result<Self, EgressError> {
        if !PANIC_HOOK_INITIALIZED.load(Ordering::Acquire) {
            return Err(EgressError::CredentialUnavailable);
        }
        ACTIVE_RESOLUTIONS.fetch_add(1, Ordering::SeqCst);
        Ok(Self)
    }
}

impl Drop for ResolverScope {
    fn drop(&mut self) {
        // Nested and concurrent lookups remain protected until every scope exits.
        ACTIVE_RESOLUTIONS.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Owned credential; the shared model HTTP boundary rejects output echoes.
pub(crate) struct Secret {
    value: SecretValue<String>,
}

impl Secret {
    pub(crate) fn keyless() -> Self {
        Self {
            value: SecretValue::new(String::new()),
        }
    }
    pub(crate) fn value(&self) -> &str {
        &self.value
    }

    pub(crate) fn from_bytes(bytes: SecretValue<Vec<u8>>) -> Result<Self, EgressError> {
        let value = SecretValue::new(
            std::str::from_utf8(&bytes)
                .map_err(|_| EgressError::CredentialUnavailable)?
                .to_owned(),
        );
        if value.is_empty() {
            return Err(EgressError::CredentialUnavailable);
        }
        Ok(Self { value })
    }
}

impl SecretSource {
    /// Load bounded bytes only in a protected process; all failures are redacted.
    pub fn load(&self, max_bytes: usize) -> Result<SecretValue<Vec<u8>>, EgressError> {
        #[cfg(unix)]
        let protected = crate::process_security::require_protection().is_ok();
        #[cfg(not(unix))]
        let protected = false;
        if !protected || max_bytes == 0 {
            return Err(EgressError::CredentialUnavailable);
        }
        let bytes = match self {
            Self::None => return Err(EgressError::CredentialUnavailable),
            Self::OwnerOnlyFile { path } => read_private_file(path, max_bytes)?,
            Self::VaultSocket {
                socket_path,
                credential_name,
            } => read_vault_socket(socket_path, credential_name, max_bytes)?,
            Self::Resolver { name, resolve } => {
                let _scope = ResolverScope::enter()?;
                catch_unwind(AssertUnwindSafe(|| {
                    resolve(name).map_err(|_| EgressError::CredentialUnavailable)
                }))
                .unwrap_or(Err(EgressError::CredentialUnavailable))?
            }
        };
        if bytes.is_empty() || bytes.len() > max_bytes {
            return Err(EgressError::CredentialUnavailable);
        }
        Ok(bytes)
    }
}

pub(crate) fn valid_credential_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b'/' && b != b'\\')
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialRequest<'a> {
    version: u8,
    credential_id: &'a str,
}

/// Read a bounded credential from a private vault socket without exposing context on failure.
pub(crate) fn read_vault_socket(
    socket_path: &Path,
    credential_name: &str,
    max_bytes: usize,
) -> Result<SecretValue<Vec<u8>>, EgressError> {
    #[cfg(unix)]
    {
        use std::os::unix::{
            fs::{FileTypeExt, MetadataExt},
            net::UnixStream,
        };

        if !valid_credential_name(credential_name) || !socket_path.is_absolute() || max_bytes == 0 {
            return Err(EgressError::CredentialUnavailable);
        }
        // SAFETY: geteuid has no preconditions and does not access memory.
        let euid = unsafe { libc::geteuid() };
        let parent = socket_path
            .parent()
            .ok_or(EgressError::CredentialUnavailable)?;
        let parent_meta =
            fs::symlink_metadata(parent).map_err(|_| EgressError::CredentialUnavailable)?;
        if parent_meta.file_type().is_symlink()
            || !parent_meta.is_dir()
            || !(parent_meta.uid() == euid || parent_meta.uid() == 0)
            || parent_meta.mode() & 0o777 != 0o700
        {
            return Err(EgressError::CredentialUnavailable);
        }
        let socket_meta =
            fs::symlink_metadata(socket_path).map_err(|_| EgressError::CredentialUnavailable)?;
        if socket_meta.file_type().is_symlink()
            || !socket_meta.file_type().is_socket()
            || !(socket_meta.uid() == euid || socket_meta.uid() == 0)
            || socket_meta.mode() & 0o777 != 0o600
        {
            return Err(EgressError::CredentialUnavailable);
        }
        let mut stream =
            UnixStream::connect(socket_path).map_err(|_| EgressError::CredentialUnavailable)?;
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .map_err(|_| EgressError::CredentialUnavailable)?;
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .map_err(|_| EgressError::CredentialUnavailable)?;
        let peer_uid = vault_peer_uid(&stream)?;
        if peer_uid != euid && peer_uid != 0 {
            return Err(EgressError::CredentialUnavailable);
        }
        let request = serde_json::to_vec(&CredentialRequest {
            version: 1,
            credential_id: credential_name,
        })
        .map_err(|_| EgressError::CredentialUnavailable)?;
        if request.is_empty() || request.len() > 1024 {
            return Err(EgressError::CredentialUnavailable);
        }
        stream
            .write_all(&(request.len() as u32).to_be_bytes())
            .and_then(|()| stream.write_all(&request))
            .and_then(|()| stream.flush())
            .and_then(|()| stream.shutdown(std::net::Shutdown::Write))
            .map_err(|_| EgressError::CredentialUnavailable)?;
        let mut length = [0; 4];
        stream
            .read_exact(&mut length)
            .map_err(|_| EgressError::CredentialUnavailable)?;
        let length = u32::from_be_bytes(length) as usize;
        if length == 0 || length > max_bytes {
            return Err(EgressError::CredentialUnavailable);
        }
        let mut bytes = SecretValue::new(vec![0; length]);
        stream
            .read_exact(&mut bytes)
            .map_err(|_| EgressError::CredentialUnavailable)?;
        let mut extra = [0];
        if stream
            .read(&mut extra)
            .map_err(|_| EgressError::CredentialUnavailable)?
            != 0
        {
            return Err(EgressError::CredentialUnavailable);
        }
        Ok(bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = (socket_path, credential_name, max_bytes);
        Err(EgressError::CredentialUnavailable)
    }
}

#[cfg(all(
    unix,
    any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )
))]
fn vault_peer_uid(stream: &std::os::unix::net::UnixStream) -> Result<libc::uid_t, EgressError> {
    use std::os::fd::AsRawFd;
    let mut uid: libc::uid_t = 0;
    let mut gid: libc::gid_t = 0;
    // SAFETY: both output pointers are valid for writes and stream owns a live file descriptor.
    if unsafe { libc::getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) } != 0 {
        return Err(EgressError::CredentialUnavailable);
    }
    Ok(uid)
}

#[cfg(target_os = "linux")]
fn vault_peer_uid(stream: &std::os::unix::net::UnixStream) -> Result<libc::uid_t, EgressError> {
    use std::os::fd::AsRawFd;
    let mut cred = std::mem::MaybeUninit::<libc::ucred>::uninit();
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: output buffer and length pointer are valid; stream owns a live file descriptor.
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            cred.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if result != 0 || len as usize != std::mem::size_of::<libc::ucred>() {
        return Err(EgressError::CredentialUnavailable);
    }
    // SAFETY: getsockopt succeeded and reported the full initialized ucred size.
    Ok(unsafe { cred.assume_init() }.uid)
}

#[cfg(all(
    unix,
    not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))
))]
fn vault_peer_uid(_stream: &std::os::unix::net::UnixStream) -> Result<libc::uid_t, EgressError> {
    Err(EgressError::CredentialUnavailable)
}

pub(crate) fn read_private_file(
    path: &std::path::Path,
    max_bytes: usize,
) -> Result<SecretValue<Vec<u8>>, EgressError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| EgressError::CredentialUnavailable)?;
        let metadata = file
            .metadata()
            .map_err(|_| EgressError::CredentialUnavailable)?;
        // SAFETY: geteuid has no preconditions and does not access memory.
        if !metadata.is_file()
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.mode() & 0o077 != 0
            || metadata.len() > max_bytes as u64
        {
            return Err(EgressError::CredentialUnavailable);
        }
        let mut bytes = SecretValue::new(Vec::new());
        (&mut file)
            .take(max_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| EgressError::CredentialUnavailable)?;
        if bytes.len() > max_bytes {
            return Err(EgressError::CredentialUnavailable);
        }
        Ok(bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, max_bytes);
        Err(EgressError::CredentialUnavailable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_types_do_not_implement_debug() {
        // Inference becomes ambiguous if a configuration gains Debug, refusing
        // diagnostic formatting even before endpoint validation can run.
        trait AmbiguousIfDebug<A> {
            fn check() {}
        }
        impl<T> AmbiguousIfDebug<()> for T {}
        impl<T: fmt::Debug> AmbiguousIfDebug<u8> for T {}
        let _ = <crate::ProcessConfig as AmbiguousIfDebug<_>>::check;
        let _ = <crate::RouteConfig as AmbiguousIfDebug<_>>::check;
        let _ = <crate::RouteProvider as AmbiguousIfDebug<_>>::check;
    }

    #[cfg(unix)]
    #[test]
    fn vault_socket_delivers_bounded_bytes_and_refuses_invalid_sources() {
        use std::os::unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        };
        let root = tempfile::tempdir().unwrap();
        let socket_dir = root.path().join("sockdir");
        fs::create_dir(&socket_dir).unwrap();
        fs::set_permissions(&socket_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let path = socket_dir.join("credential.sock");
        let listener = UnixListener::bind(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let server_stop = Arc::clone(&stop);
        let server = std::thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                if server_stop.load(Ordering::SeqCst) {
                    break;
                }
                let mut length = [0; 4];
                stream.read_exact(&mut length).unwrap();
                let length = u32::from_be_bytes(length) as usize;
                assert!((1..=1024).contains(&length));
                let mut request = vec![0; length];
                stream.read_exact(&mut request).unwrap();
                let request: serde_json::Value = serde_json::from_slice(&request).unwrap();
                assert_eq!(request["version"], 1);
                if request["credential_id"] == "entry" {
                    stream.write_all(&15u32.to_be_bytes()).unwrap();
                    stream.write_all(b"synthetic-value").unwrap();
                } else if request["credential_id"] != "unknown-entry" {
                    panic!("unexpected credential_id forwarded");
                }
            }
        });
        assert_eq!(
            &*read_vault_socket(&path, "entry", 64).unwrap(),
            b"synthetic-value"
        );
        assert_eq!(
            read_vault_socket(&path, "unknown-entry", 64).err(),
            Some(EgressError::CredentialUnavailable)
        );
        for name in ["", "a b", "a/b", "a\\b", "a\0b", "a\nb", "t\u{00e9}nant"] {
            assert_eq!(
                read_vault_socket(&path, name, 64).err(),
                Some(EgressError::CredentialUnavailable)
            );
        }
        assert!(read_vault_socket(&path, &"a".repeat(257), 64).is_err());
        assert!(read_vault_socket(Path::new("relative.sock"), "entry", 64).is_err());
        assert!(read_vault_socket(&path, "entry", 0).is_err());
        let link = socket_dir.join("link.sock");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(read_vault_socket(&link, "entry", 64).is_err());
        let parent_link = root.path().join("parent.link");
        std::os::unix::fs::symlink(&socket_dir, &parent_link).unwrap();
        assert!(read_vault_socket(&parent_link.join("credential.sock"), "entry", 64).is_err());
        for mode in [0o666, 0o700] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            assert!(read_vault_socket(&path, "entry", 64).is_err());
        }
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        for mode in [0o755, 0o500] {
            fs::set_permissions(&socket_dir, fs::Permissions::from_mode(mode)).unwrap();
            assert!(read_vault_socket(&path, "entry", 64).is_err());
        }
        fs::set_permissions(&socket_dir, fs::Permissions::from_mode(0o700)).unwrap();
        stop.store(true, Ordering::SeqCst);
        UnixStream::connect(&path).unwrap();
        server.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn vault_socket_refuses_empty_and_oversized_replies() {
        use std::os::unix::{fs::PermissionsExt, net::UnixListener};
        for (reply, maximum) in [
            (b"".as_slice(), 4),
            (b"\0\0\0\0".as_slice(), 4),
            (b"\0\0\0\x05short".as_slice(), 4),
            (b"\0\0\0\x03ab".as_slice(), 4),
            (b"\0\0\0\x02abc".as_slice(), 4),
            (b"wrong-version".as_slice(), 4),
        ] {
            let dir = tempfile::tempdir().unwrap();
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
            let path = dir.path().join("credential.sock");
            let listener = UnixListener::bind(&path).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut length = [0; 4];
                stream.read_exact(&mut length).unwrap();
                let length = u32::from_be_bytes(length) as usize;
                assert!((1..=1024).contains(&length));
                let mut request = vec![0; length];
                stream.read_exact(&mut request).unwrap();
                let mut rest = Vec::new();
                stream.read_to_end(&mut rest).unwrap();
                assert!(rest.is_empty());
                stream.write_all(reply).unwrap();
            });
            assert_eq!(
                read_vault_socket(&path, "entry", maximum).err(),
                Some(EgressError::CredentialUnavailable)
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn vault_socket_configuration_roundtrips_without_diagnostic_leaks() {
        let source = SecretSource::VaultSocket {
            socket_path: PathBuf::from("/synthetic/private.sock"),
            credential_name: "synthetic-entry".into(),
        };
        let json = serde_json::to_value(&source).unwrap();
        assert!(matches!(
            serde_json::from_value::<SecretSource>(json.clone()).unwrap(),
            SecretSource::VaultSocket { .. }
        ));
        let debug = format!("{source:?}");
        assert_eq!(debug, "VaultSocket { .. }");
        assert!(!debug.contains("synthetic"));
        let mut extra = json;
        extra["extra"] = serde_json::json!(1);
        assert!(serde_json::from_value::<SecretSource>(extra).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn file_backend_refuses_public_files_symlinks_and_oversize() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        std::fs::write(&path, "synthetic-secret").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_private_file(&path, 100).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            &*read_private_file(&path, 100).unwrap(),
            b"synthetic-secret"
        );
        assert!(read_private_file(&path, 2).is_err());
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(read_private_file(&link, 100).is_err());
    }
}
