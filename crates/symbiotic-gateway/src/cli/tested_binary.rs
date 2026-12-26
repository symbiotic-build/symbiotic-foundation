//! `agy` runs only as a version that passed the marker test (`scripts/agy-marker-test.py`).
//!
//! The test shows that the program has no file or command tool of its own on this host. An update
//! could bring one back, so an account names the SHA-256 of the program that was tested.
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};

pub(crate) const UNTESTED: &str = "agy_version_untested";

/// What identifies the file's content without reading it again.
type FileState = (u64, u64, u64, i64, i64, i64);

#[derive(Default)]
pub(crate) struct TestedBinaries(Mutex<HashMap<PathBuf, (FileState, String)>>);

impl TestedBinaries {
    /// Refuse `binary` unless its content has the tested SHA-256. Reads the file only when it changed.
    pub(crate) fn check(&self, binary: &Path, tested_sha256: Option<&str>) -> Result<(), String> {
        let refuse = |why: &str| format!("{UNTESTED}: {} {why}", binary.display());
        let mut file = File::open(binary).map_err(|e| refuse(&format!("cannot be read: {e}")))?;
        let meta = file
            .metadata()
            .map_err(|e| refuse(&format!("cannot be read: {e}")))?;
        let state = (
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime(),
            meta.ctime(),
            meta.ctime_nsec(),
        );
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.get(binary).is_none_or(|(known, _)| *known != state) {
            let mut hasher = Sha256::new();
            let mut chunk = vec![0; 1024 * 1024];
            loop {
                match file.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => hasher.update(&chunk[..n]),
                    Err(e) => return Err(refuse(&format!("cannot be read: {e}"))),
                }
            }
            seen.insert(binary.into(), (state, hex::encode(hasher.finalize())));
        }
        match seen.get(binary) {
            Some((_, sha256)) if Some(sha256.as_str()) == tested_sha256 => Ok(()),
            _ => Err(refuse("has not passed the marker test")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_tested_content_is_accepted_and_a_replaced_file_is_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("agy");
        std::fs::write(&binary, "version 1").unwrap();
        let tested = hex::encode(Sha256::digest("version 1"));
        let gate = TestedBinaries::default();
        gate.check(&binary, Some(&tested)).unwrap();
        gate.check(&binary, Some(&tested)).unwrap();
        assert!(gate.check(&binary, None).is_err());
        let update = dir.path().join("update");
        std::fs::write(&update, "version 2").unwrap();
        std::fs::rename(&update, &binary).unwrap();
        let error = gate.check(&binary, Some(&tested)).unwrap_err();
        assert!(error.starts_with(UNTESTED), "{error}");
        gate.check(&binary, Some(&hex::encode(Sha256::digest("version 2"))))
            .unwrap();
        std::fs::remove_file(&binary).unwrap();
        assert!(
            gate.check(&binary, Some(&tested))
                .unwrap_err()
                .starts_with(UNTESTED)
        );
    }
}
