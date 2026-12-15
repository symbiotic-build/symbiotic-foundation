//! Native AES-256-GCM encrypted credential store (`AEV1`) binary-compatible with
//! `symbiotic-security::vault`. Keys are supplied out of band (`SYMBIOTIC_VAULT_KEY` or
//! `0600` credential file / systemd `LoadCredential`) and never stored beside ciphertext.

use crate::{AiError, Result};
use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::fill,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
use zeroize::{Zeroize, Zeroizing};

const MAGIC: &[u8; 4] = b"AEV1";
const VERSION: u32 = 1;
const NONCE_LEN: usize = 12;

/// Environment variable supplying a 64-character hex AEAD key out of band.
pub const VAULT_KEY_ENV: &str = "SYMBIOTIC_VAULT_KEY";

/// Separate trust domains bound into the vault AEAD associated data.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    Development,
    Staging,
    Production,
}

/// Out-of-band 256-bit vault encryption key, zeroized on drop.
pub struct VaultKey {
    bytes: Zeroizing<[u8; 32]>,
}

impl VaultKey {
    /// Construct from a raw 32-byte key.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self {
            bytes: Zeroizing::new(bytes),
        }
    }

    /// Decode a 64-character hex string (whitespace trimmed).
    pub fn from_hex(hex_str: &str) -> Result<Self> {
        let trimmed = hex_str.trim();
        let decoded =
            Zeroizing::new(hex::decode(trimmed).map_err(|_| AiError::Vault("untrusted"))?);
        if decoded.len() != 32 {
            return Err(AiError::Vault("untrusted"));
        }
        let mut out = Zeroizing::new([0u8; 32]);
        out.copy_from_slice(&decoded);
        Ok(Self { bytes: out })
    }

    /// Read a key from an out-of-band credential file (mode `0600` or stricter on Unix).
    /// Accepts either raw 32 bytes or 64-character hex text.
    pub fn from_credential_file(path: &Path) -> Result<Self> {
        let meta = fs::symlink_metadata(path).map_err(|_| AiError::Vault("unavailable"))?;
        if meta.file_type().is_symlink()
            || !meta.is_file()
            || meta.permissions().mode() & 0o177 != 0
        {
            return Err(AiError::Vault("untrusted"));
        }
        let mut raw = Zeroizing::new(Vec::new());
        File::open(path)
            .and_then(|mut f| f.read_to_end(&mut raw))
            .map_err(|_| AiError::Vault("unavailable"))?;
        if raw.len() == 32 {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&raw);
            return Ok(Self::from_bytes(arr));
        }
        let text = std::str::from_utf8(&raw).map_err(|_| AiError::Vault("untrusted"))?;
        Self::from_hex(text)
    }

    /// Load from `SYMBIOTIC_VAULT_KEY`, failing closed if unset or malformed.
    pub fn from_env() -> Result<Self> {
        let val = Zeroizing::new(
            std::env::var(VAULT_KEY_ENV).map_err(|_| AiError::Vault("unavailable"))?,
        );
        Self::from_hex(&val)
    }

    /// Generate a fresh random 256-bit key.
    pub fn generate() -> Result<Self> {
        let mut arr = [0u8; 32];
        fill(&mut arr).map_err(|_| AiError::Vault("unavailable"))?;
        Ok(Self::from_bytes(arr))
    }

    /// Encode key as lowercase hex inside a zeroizing buffer.
    pub fn to_hex(&self) -> Zeroizing<String> {
        Zeroizing::new(hex::encode(*self.bytes))
    }

    fn aead_key(&self) -> Result<LessSafeKey> {
        let unbound =
            UnboundKey::new(&AES_256_GCM, &*self.bytes).map_err(|_| AiError::Vault("untrusted"))?;
        Ok(LessSafeKey::new(unbound))
    }
}

/// Refuse configurations that store `key_file` inside or beneath `vault_dir`.
pub fn ensure_key_outside_vault(key_file: &Path, vault_dir: &Path) -> Result<()> {
    let vault_canon = fs::canonicalize(vault_dir).unwrap_or_else(|_| vault_dir.to_path_buf());
    let key_parent = key_file
        .parent()
        .and_then(|p| fs::canonicalize(p).ok())
        .or_else(|| key_file.parent().map(Path::to_path_buf));
    let key_canon = key_parent.map(|p| match key_file.file_name() {
        Some(n) => p.join(n),
        None => p,
    });
    if let Some(kc) = key_canon
        && (kc == vault_canon || kc.starts_with(&vault_canon))
    {
        return Err(AiError::Vault("key_stored_inside_vault_dir"));
    }
    Ok(())
}

/// Non-sensitive metadata describing a stored credential entry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VaultEntryMeta {
    pub version: u64,
    pub scope: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredEntry {
    version: u64,
    scope: String,
    value_b64: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VaultPayload {
    environment: Environment,
    entries: BTreeMap<String, StoredEntry>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VaultEnvelope {
    magic: [u8; 4],
    version: u32,
    environment: Environment,
    nonce: [u8; NONCE_LEN],
    ciphertext_b64: String,
}

/// Native encrypted vault binding secrets to a single `Environment` and directory.
pub struct Vault {
    path: PathBuf,
    environment: Environment,
    key: VaultKey,
    entries: BTreeMap<String, StoredEntry>,
}

impl Drop for Vault {
    fn drop(&mut self) {
        for entry in self.entries.values_mut() {
            entry.value_b64.zeroize();
        }
    }
}

impl Vault {
    /// Open an existing vault or create a new empty vault in `dir` (`vault.enc`).
    /// Enforces `0700` directory and `0600` file permissions and refuses symlinks.
    pub fn open(dir: &Path, environment: Environment, key: VaultKey) -> Result<Self> {
        if let Ok(meta) = fs::symlink_metadata(dir) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(AiError::Vault("untrusted"));
            }
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(AiError::Vault("untrusted"));
            }
        } else {
            fs::create_dir_all(dir).map_err(|_| AiError::Vault("unavailable"))?;
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
                .map_err(|_| AiError::Vault("unavailable"))?;
        }

        let path = dir.join("vault.enc");
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(AiError::Vault("untrusted"));
            }
            if meta.permissions().mode() & 0o177 != 0 {
                return Err(AiError::Vault("untrusted"));
            }
            let raw = fs::read(&path).map_err(|_| AiError::Vault("unavailable"))?;
            let envelope: VaultEnvelope =
                serde_json::from_slice(&raw).map_err(|_| AiError::Vault("untrusted"))?;
            if &envelope.magic != MAGIC
                || envelope.version != VERSION
                || envelope.environment != environment
            {
                return Err(AiError::Vault("untrusted"));
            }
            let aad = compute_aad(&path, environment)?;
            let mut ciphertext =
                hex::decode(&envelope.ciphertext_b64).map_err(|_| AiError::Vault("untrusted"))?;
            let aead = key.aead_key()?;
            let nonce = Nonce::assume_unique_for_key(envelope.nonce);
            let plaintext = Zeroizing::new(
                aead.open_in_place(nonce, Aad::from(&aad), &mut ciphertext)
                    .map_err(|_| AiError::Vault("untrusted"))?
                    .to_vec(),
            );
            let payload: VaultPayload =
                serde_json::from_slice(&plaintext).map_err(|_| AiError::Vault("untrusted"))?;
            if payload.environment != environment {
                return Err(AiError::Vault("untrusted"));
            }
            Ok(Self {
                path,
                environment,
                key,
                entries: payload.entries,
            })
        } else {
            let mut vault = Self {
                path,
                environment,
                key,
                entries: BTreeMap::new(),
            };
            vault.flush()?;
            Ok(vault)
        }
    }

    /// Store or rotate a secret value under `name` and persist atomically.
    pub fn put(&mut self, name: &str, scope: &str, secret: &[u8]) -> Result<u64> {
        if !valid_name(name) || secret.is_empty() {
            return Err(AiError::Vault("denied"));
        }
        let next_ver = self.entries.get(name).map_or(1, |e| e.version + 1);
        let encoded = hex::encode(secret);
        let prev = self.entries.insert(
            name.to_owned(),
            StoredEntry {
                version: next_ver,
                scope: scope.to_owned(),
                value_b64: encoded,
            },
        );
        if let Some(mut old) = prev {
            old.value_b64.zeroize();
        }
        self.flush()?;
        Ok(next_ver)
    }

    /// Read a secret value for `name`.
    pub fn get(&self, name: &str) -> Result<Zeroizing<Vec<u8>>> {
        let entry = self.entries.get(name).ok_or(AiError::Vault("denied"))?;
        let raw = hex::decode(&entry.value_b64).map_err(|_| AiError::Vault("untrusted"))?;
        Ok(Zeroizing::new(raw))
    }

    /// Remove a secret entry and persist atomically.
    pub fn remove(&mut self, name: &str) -> Result<bool> {
        let Some(mut old) = self.entries.remove(name) else {
            return Ok(false);
        };
        old.value_b64.zeroize();
        self.flush()?;
        Ok(true)
    }

    /// Return non-sensitive key names, versions, and scopes only.
    pub fn list_entries(&self) -> BTreeMap<String, VaultEntryMeta> {
        self.entries
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    VaultEntryMeta {
                        version: v.version,
                        scope: v.scope.clone(),
                    },
                )
            })
            .collect()
    }

    fn flush(&mut self) -> Result<()> {
        let payload = VaultPayload {
            environment: self.environment,
            entries: clone_entries(&self.entries),
        };
        let mut buf = Zeroizing::new(
            serde_json::to_vec(&payload).map_err(|_| AiError::Vault("unavailable"))?,
        );
        let mut nonce_bytes = [0u8; NONCE_LEN];
        fill(&mut nonce_bytes).map_err(|_| AiError::Vault("unavailable"))?;
        let aad = compute_aad(&self.path, self.environment)?;
        let aead = self.key.aead_key()?;
        aead.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce_bytes),
            Aad::from(&aad),
            &mut *buf,
        )
        .map_err(|_| AiError::Vault("unavailable"))?;

        let envelope = VaultEnvelope {
            magic: *MAGIC,
            version: VERSION,
            environment: self.environment,
            nonce: nonce_bytes,
            ciphertext_b64: hex::encode(&*buf),
        };
        let serialized =
            serde_json::to_vec_pretty(&envelope).map_err(|_| AiError::Vault("unavailable"))?;

        let parent = self.path.parent().ok_or(AiError::Vault("unavailable"))?;
        let tmp_name = format!(".vault.tmp.{}", std::process::id());
        let tmp_path = parent.join(tmp_name);
        let _ = fs::remove_file(&tmp_path);
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)
                .map_err(|_| AiError::Vault("unavailable"))?;
            file.write_all(&serialized)
                .map_err(|_| AiError::Vault("unavailable"))?;
            file.sync_all().map_err(|_| AiError::Vault("unavailable"))?;
        }
        fs::rename(&tmp_path, &self.path).map_err(|_| AiError::Vault("unavailable"))?;
        let dir_handle = File::open(parent).map_err(|_| AiError::Vault("unavailable"))?;
        dir_handle
            .sync_all()
            .map_err(|_| AiError::Vault("unavailable"))?;
        Ok(())
    }
}

fn clone_entries(src: &BTreeMap<String, StoredEntry>) -> BTreeMap<String, StoredEntry> {
    src.iter()
        .map(|(k, v)| {
            (
                k.clone(),
                StoredEntry {
                    version: v.version,
                    scope: v.scope.clone(),
                    value_b64: v.value_b64.clone(),
                },
            )
        })
        .collect()
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/'))
}

fn compute_aad(path: &Path, environment: Environment) -> Result<[u8; 32]> {
    let env_tag = match environment {
        Environment::Development => b"development" as &[u8],
        Environment::Staging => b"staging" as &[u8],
        Environment::Production => b"production" as &[u8],
    };
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(AiError::Vault("unavailable"))?;
    let mut h = Sha256::new();
    h.update(b"symbiotic-security:vault:v1\0");
    h.update(env_tag);
    h.update(b"\0");
    h.update(file_name.as_bytes());
    Ok(h.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_round_trip_aad_and_permission_checks() {
        let temp = tempfile::tempdir().unwrap();
        let vault_dir = temp.path().join("vault");
        let key = VaultKey::generate().unwrap();
        let key_hex = key.to_hex();

        let key_path = temp.path().join("vault.key");
        fs::write(&key_path, key_hex.as_bytes()).unwrap();
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(VaultKey::from_credential_file(&key_path).is_err());

        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
        let loaded_key = VaultKey::from_credential_file(&key_path).unwrap();

        let mut vault = Vault::open(&vault_dir, Environment::Production, loaded_key).unwrap();
        let v1 = vault.put("agy/acct-1", "agy", b"oauth-secret").unwrap();
        assert_eq!(v1, 1);
        let v2 = vault.put("agy/acct-1", "agy", b"oauth-secret-2").unwrap();
        assert_eq!(v2, 2);
        assert_eq!(
            vault.list_entries()["agy/acct-1"],
            VaultEntryMeta {
                version: 2,
                scope: "agy".into()
            }
        );
        assert!(vault.remove("agy/acct-1").unwrap());
        vault.put("agy/acct-1", "agy", b"oauth-secret-3").unwrap();
        drop(vault);

        // Wrong environment AAD must refuse decryption.
        assert!(
            Vault::open(
                &vault_dir,
                Environment::Staging,
                VaultKey::from_hex(&key_hex).unwrap(),
            )
            .is_err()
        );

        let reopened = Vault::open(
            &vault_dir,
            Environment::Production,
            VaultKey::from_hex(&key_hex).unwrap(),
        )
        .unwrap();
        assert_eq!(&*reopened.get("agy/acct-1").unwrap(), b"oauth-secret-3");
        drop(reopened);

        // Key stored inside vault_dir must be refused.
        assert!(ensure_key_outside_vault(&vault_dir.join("vault.key"), &vault_dir).is_err());
        assert!(ensure_key_outside_vault(&key_path, &vault_dir).is_ok());

        // Symlinked vault_dir must be refused.
        let link_dir = temp.path().join("vault-link");
        std::os::unix::fs::symlink(&vault_dir, &link_dir).unwrap();
        assert!(
            Vault::open(
                &link_dir,
                Environment::Production,
                VaultKey::from_hex(&key_hex).unwrap(),
            )
            .is_err()
        );
    }
}
