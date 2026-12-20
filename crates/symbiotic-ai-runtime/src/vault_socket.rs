//! Private Unix socket credential client shared by credential process and gateway.
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{Read, Write},
    path::Path,
    time::Duration,
};
use symbiotic_model::SecretValue;

/// Closed failure without credential names, values, or paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VaultSocketError {
    /// The socket or credential is unavailable or invalid.
    Unavailable,
}
impl std::fmt::Display for VaultSocketError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("vault credential unavailable")
    }
}
impl std::error::Error for VaultSocketError {}

/// Accept a typed identifier except standalone filesystem dot components.
pub fn valid_credential_name(value: &str) -> bool {
    value != "." && value != ".." && symbiotic_authz::Identifier::new(value).is_ok()
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialRequest<'a> {
    version: u8,
    credential_id: &'a str,
}

/// Read a bounded credential from a private vault socket without exposing context on failure.
pub fn read_vault_socket(
    socket_path: &Path,
    credential_name: &str,
    max_bytes: usize,
) -> Result<SecretValue<Vec<u8>>, VaultSocketError> {
    #[cfg(unix)]
    {
        use std::os::unix::{
            fs::{FileTypeExt, MetadataExt},
            net::UnixStream,
        };

        if !valid_credential_name(credential_name) || !socket_path.is_absolute() || max_bytes == 0 {
            return Err(VaultSocketError::Unavailable);
        }
        // SAFETY: geteuid has no preconditions and does not access memory.
        let euid = unsafe { libc::geteuid() };
        let parent = socket_path.parent().ok_or(VaultSocketError::Unavailable)?;
        let parent_meta =
            fs::symlink_metadata(parent).map_err(|_| VaultSocketError::Unavailable)?;
        if parent_meta.file_type().is_symlink()
            || !parent_meta.is_dir()
            || !(parent_meta.uid() == euid || parent_meta.uid() == 0)
            || parent_meta.mode() & 0o777 != 0o700
        {
            return Err(VaultSocketError::Unavailable);
        }
        let socket_meta =
            fs::symlink_metadata(socket_path).map_err(|_| VaultSocketError::Unavailable)?;
        if socket_meta.file_type().is_symlink()
            || !socket_meta.file_type().is_socket()
            || !(socket_meta.uid() == euid || socket_meta.uid() == 0)
            || socket_meta.mode() & 0o777 != 0o600
        {
            return Err(VaultSocketError::Unavailable);
        }
        let mut stream =
            UnixStream::connect(socket_path).map_err(|_| VaultSocketError::Unavailable)?;
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .map_err(|_| VaultSocketError::Unavailable)?;
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .map_err(|_| VaultSocketError::Unavailable)?;
        let peer_uid = vault_peer_uid(&stream)?;
        if peer_uid != euid && peer_uid != 0 {
            return Err(VaultSocketError::Unavailable);
        }
        let request = serde_json::to_vec(&CredentialRequest {
            version: 1,
            credential_id: credential_name,
        })
        .map_err(|_| VaultSocketError::Unavailable)?;
        if request.is_empty() || request.len() > 1024 {
            return Err(VaultSocketError::Unavailable);
        }
        stream
            .write_all(&(request.len() as u32).to_be_bytes())
            .and_then(|()| stream.write_all(&request))
            .and_then(|()| stream.flush())
            .and_then(|()| stream.shutdown(std::net::Shutdown::Write))
            .map_err(|_| VaultSocketError::Unavailable)?;
        let mut length = [0; 4];
        stream
            .read_exact(&mut length)
            .map_err(|_| VaultSocketError::Unavailable)?;
        let length = u32::from_be_bytes(length) as usize;
        if length == 0 || length > max_bytes {
            return Err(VaultSocketError::Unavailable);
        }
        let mut bytes = SecretValue::new(vec![0; length]);
        stream
            .read_exact(&mut bytes)
            .map_err(|_| VaultSocketError::Unavailable)?;
        let mut extra = [0];
        if stream
            .read(&mut extra)
            .map_err(|_| VaultSocketError::Unavailable)?
            != 0
        {
            return Err(VaultSocketError::Unavailable);
        }
        Ok(bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = (socket_path, credential_name, max_bytes);
        Err(VaultSocketError::Unavailable)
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
fn vault_peer_uid(
    stream: &std::os::unix::net::UnixStream,
) -> Result<libc::uid_t, VaultSocketError> {
    use std::os::fd::AsRawFd;
    let mut uid: libc::uid_t = 0;
    let mut gid: libc::gid_t = 0;
    // SAFETY: both output pointers are valid for writes and stream owns a live file descriptor.
    if unsafe { libc::getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) } != 0 {
        return Err(VaultSocketError::Unavailable);
    }
    Ok(uid)
}

#[cfg(target_os = "linux")]
fn vault_peer_uid(
    stream: &std::os::unix::net::UnixStream,
) -> Result<libc::uid_t, VaultSocketError> {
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
        return Err(VaultSocketError::Unavailable);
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
fn vault_peer_uid(
    _stream: &std::os::unix::net::UnixStream,
) -> Result<libc::uid_t, VaultSocketError> {
    Err(VaultSocketError::Unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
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
            Some(VaultSocketError::Unavailable)
        );
        for name in [
            ".",
            "..",
            "",
            "a b",
            "a/b",
            "a\\b",
            "a\0b",
            "a\nb",
            "t\u{00e9}nant",
        ] {
            assert_eq!(
                read_vault_socket(&path, name, 64).err(),
                Some(VaultSocketError::Unavailable)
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
                Some(VaultSocketError::Unavailable)
            );
            server.join().unwrap();
        }
    }
}
