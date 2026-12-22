//! Same-user HTTP passthrough with runtime account admission and renewable logins.
//! Process protection, the state lock, the socket bind and the owner-only file reader are
//! temporary copies of the credential process's helpers, because neither binary may depend on
//! the other; issue #207 tracks their removal with the credential process's typed path.
#![cfg(unix)]

mod error;
mod outbox;
mod records;
pub use error::GatewayError;
mod process_security;
pub use process_security::protect_process;
pub mod admin;
pub mod cli;
pub mod login;
pub mod passthrough;
pub use passthrough::{PassthroughConfig, PassthroughMethod, PassthroughRoute};
pub mod secrets;
mod server;
pub mod stream;
mod unix_connect;
mod unix_egress;

use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use symbiotic_ai_runtime::{Runtime, RuntimeConfig};

/// Root/operator-only admin UNIX socket configuration for account login & identity pinning.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminConfig {
    /// Absolute UNIX domain socket path (`0660`, parent group inherited).
    pub socket_path: PathBuf,
    /// Secondary peer GIDs allowed via `SO_PEERCRED` / `LOCAL_PEERCRED` (in addition to gateway EUID).
    #[serde(default)]
    pub allowed_gids: Vec<u32>,
    /// Optional per-account expected provider identity pin (`raw_id` or `sha256:...` digest).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub expected_accounts: BTreeMap<String, String>,
}

/// Deployment locations and request limits; no protocol version or credential values.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    /// EnvFilter directives; `SYMBIOTIC_LOG` overrides this setting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<String>,
    /// Owner-only runtime directory with the existing account admission database.
    pub state_dir: PathBuf,
    /// Optional absolute Unix socket path of the core service; omit or set `null` to run
    /// without core record shipping or budget refreshes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_socket_path: Option<PathBuf>,
    /// Finite upper bound on each secret.
    pub max_secret_bytes: usize,
    /// Maximum HTTP request header bytes.
    pub max_header_bytes: u32,
    /// Time allowed for caller socket I/O and each core record delivery.
    pub io_timeout_seconds: u64,
    /// Required same-user HTTP server and routes (may be `routes: []` when `cli` is set).
    pub passthrough: PassthroughConfig,
    /// Optional native CLI session server and reverse MCP bridge (`/agent/streams/harness`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cli: Option<cli::CliConfig>,
    /// Optional operator/control-plane admin socket for account login & identity metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin: Option<AdminConfig>,
}
impl GatewayConfig {
    /// Validate route policies without opening state or credentials.
    pub fn validate_routes(&self) -> Result<(), GatewayError> {
        let passthrough_policies = passthrough::validate(self)?;
        if let Some(ref cli) = self.cli {
            cli::validate(self, cli, &passthrough_policies)?;
        }
        Ok(())
    }
}

struct Inner {
    config: GatewayConfig,
    passthrough: passthrough::Passthrough,
    cli: Option<Arc<cli::CliState>>,
    admin: Option<Arc<admin::AdminState>>,
    _process_lock: ProcessLock,
}

/// Cloneable gateway handle; the server owns active requests and shutdown.
#[derive(Clone)]
pub struct Gateway {
    inner: Arc<Inner>,
}
impl Gateway {
    /// Open protected state and configured credentials.
    /// Embedded callers must also call [`protect_process`] before reading configuration.
    pub fn open(config: GatewayConfig) -> Result<Self, GatewayError> {
        Self::open_with_clock(config, Arc::new(chrono::Utc::now))
    }

    /// Open with a trusted host clock for runtime admission and request deadlines.
    pub fn open_with_clock(
        config: GatewayConfig,
        clock: symbiotic_queue::jobs::JobClock,
    ) -> Result<Self, GatewayError> {
        protect_process().map_err(|_| GatewayError::StateUnavailable)?;
        // Keep the credential process's minimum for the field this one replaces.
        if config.max_header_bytes < 4096 + 4 * 6 + 4 {
            return Err(GatewayError::InvalidHeaderLimit);
        }
        if config.max_secret_bytes < 32 || config.io_timeout_seconds == 0 {
            return Err(GatewayError::InvalidRequest);
        }
        config.validate_routes()?;
        symbiotic_ai_runtime::model::private_fs::ensure_private_dir(&config.state_dir)
            .map_err(|_| GatewayError::StateUnavailable)?;
        let process_lock = lock_process(&config.state_dir)?;
        let runtime = Runtime::open(RuntimeConfig {
            clock: clock.clone(),
            registry: None,
            state_dir: Some(config.state_dir.clone()),
            ..RuntimeConfig::default()
        })
        .map_err(|error| match error {
            symbiotic_ai_runtime::model::ModelError::Queue(
                symbiotic_core::DiagnosticCode::UnsupportedQueueSchema,
            ) => GatewayError::UnsupportedQueueSchema,
            _ => GatewayError::StateUnavailable,
        })?;
        let passthrough = passthrough::Passthrough::open(&config, &runtime, clock)?;
        let admin = config.admin.as_ref().map(|a| {
            Arc::new(admin::AdminState::new(
                a,
                passthrough.admin_accounts(),
                config.io_timeout_seconds,
            ))
        });
        let cli = config
            .cli
            .as_ref()
            .map(|c| cli::CliState::open(&config, c, &runtime, passthrough.records_handle()))
            .transpose()?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                passthrough,
                cli,
                admin,
                _process_lock: process_lock,
            }),
        })
    }

    /// Install an embedded-only retry decision hook. JSON cannot configure the hook.
    /// Call it on a freshly opened gateway, before cloning or serving it.
    pub fn with_retry_hook(mut self, hook: passthrough::RetryHook) -> Result<Self, GatewayError> {
        let inner = Arc::get_mut(&mut self.inner).ok_or(GatewayError::StateUnavailable)?;
        inner.passthrough.retry_hook = Some(hook);
        Ok(self)
    }

    /// Deployment settings without credential values.
    pub fn config(&self) -> &GatewayConfig {
        &self.inner.config
    }

    pub(crate) fn cli_state(&self) -> Option<Arc<cli::CliState>> {
        self.inner.cli.clone()
    }

    pub(crate) fn admin_state(&self) -> Option<Arc<admin::AdminState>> {
        self.inner.admin.clone()
    }

    #[cfg(test)]
    pub(crate) fn set_test_wire_base(&mut self, base: String) {
        Arc::get_mut(&mut self.inner)
            .expect("unique gateway before clone")
            .passthrough
            .set_test_wire_base(base);
    }
}

/// Serve both the passthrough and CLI UNIX listeners concurrently with coordinated shutdown,
/// ensuring both publish stopping state / flush active records before exiting.
pub async fn serve_both(
    process: Gateway,
    pass_listener: tokio::net::UnixListener,
    cli_listener: tokio::net::UnixListener,
) -> Result<(), GatewayError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).map_err(|_| GatewayError::StateUnavailable)?;
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| GatewayError::StateUnavailable)?;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let sig_stop = stop_tx.clone();
    tokio::spawn(async move {
        let _ = tokio::select! {
            r = term.recv() => r,
            r = interrupt.recv() => r,
        };
        let _ = sig_stop.send(true);
    });

    let wait_stop = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        loop {
            if *rx.borrow() {
                return Ok::<(), GatewayError>(());
            }
            if rx.changed().await.is_err() {
                return Err(GatewayError::StateUnavailable);
            }
        }
    };

    let pass_stop = stop_tx.clone();
    let pass_process = process.clone();
    let pass_rx = stop_rx.clone();
    let pass_fut = async move {
        let res = passthrough::serve_until(
            pass_process,
            pass_listener,
            wait_stop(pass_rx),
            passthrough::current_uid(),
        )
        .await;
        let _ = pass_stop.send(true);
        res
    };
    let cli_stop = stop_tx;
    let cli_fut = async move {
        let res = cli::serve_until(process, cli_listener, wait_stop(stop_rx), false).await;
        let _ = cli_stop.send(true);
        res
    };

    let (pass_res, cli_res) = tokio::join!(pass_fut, cli_fut);
    pass_res?;
    cli_res?;
    Ok(())
}

/// Serve configured passthrough, CLI, and admin listeners concurrently with coordinated shutdown.
pub async fn serve_all(
    process: Gateway,
    pass_listener: Option<tokio::net::UnixListener>,
    cli_listener: Option<tokio::net::UnixListener>,
    admin_listener: Option<tokio::net::UnixListener>,
) -> Result<(), GatewayError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).map_err(|_| GatewayError::StateUnavailable)?;
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| GatewayError::StateUnavailable)?;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let sig_stop = stop_tx.clone();
    tokio::spawn(async move {
        let _ = tokio::select! {
            r = term.recv() => r,
            r = interrupt.recv() => r,
        };
        let _ = sig_stop.send(true);
    });
    let wait_stop = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        loop {
            if *rx.borrow() {
                return Ok::<(), GatewayError>(());
            }
            if rx.changed().await.is_err() {
                return Err(GatewayError::StateUnavailable);
            }
        }
    };
    let mut set = tokio::task::JoinSet::new();
    if let Some(p) = pass_listener {
        let tx = stop_tx.clone();
        let proc = process.clone();
        let rx = stop_rx.clone();
        set.spawn(async move {
            let res =
                passthrough::serve_until(proc, p, wait_stop(rx), passthrough::current_uid()).await;
            let _ = tx.send(true);
            res
        });
    }
    if let Some(c) = cli_listener {
        let tx = stop_tx.clone();
        let proc = process.clone();
        let rx = stop_rx.clone();
        set.spawn(async move {
            let res = cli::serve_until(proc, c, wait_stop(rx), false).await;
            let _ = tx.send(true);
            res
        });
    }
    if let Some(a) = admin_listener {
        let tx = stop_tx;
        let rx = stop_rx;
        set.spawn(async move {
            let res = admin::serve_until(process, a, wait_stop(rx)).await;
            let _ = tx.send(true);
            res
        });
    }
    if set.is_empty() {
        return Err(GatewayError::InvalidRequest);
    }
    while let Some(joined) = set.join_next().await {
        joined.map_err(|_| GatewayError::StateUnavailable)??;
    }
    Ok(())
}

struct ProcessLock(std::fs::File);

impl Drop for ProcessLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // Closing alone leaves the flock held while a concurrently spawned
            // child retains an inherited descriptor, even with O_CLOEXEC.
            // SAFETY: this guard owns the live descriptor; flock retains no pointer.
            let _ = unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
        }
    }
}

fn lock_process(dir: &std::path::Path) -> Result<ProcessLock, GatewayError> {
    // Keep this name so a credential process and gateway cannot share one state directory.
    lock_file(&dir.join("credential-process.lock"), false)
}

fn lock_file(path: &std::path::Path, wait: bool) -> Result<ProcessLock, GatewayError> {
    symbiotic_ai_runtime::model::private_fs::ensure_private_file(path)
        .map_err(|_| GatewayError::StateUnavailable)?;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|_| GatewayError::StateUnavailable)?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor belongs to this live File; flock retains no pointer.
        let operation = libc::LOCK_EX | if wait { 0 } else { libc::LOCK_NB };
        if unsafe { libc::flock(file.as_raw_fd(), operation) } != 0 {
            return Err(GatewayError::StateUnavailable);
        }
    }
    #[cfg(not(unix))]
    return Err(GatewayError::StateUnavailable);
    Ok(ProcessLock(file))
}
