# Symbiotic Foundation — OSS Hardening & Readiness Report

- **Branch:** `oss-hardening` (linked worktree rebased onto `origin/master` `bd080de`, PR `#289`; main checkout and open PR branches untouched)
- **Date:** 2026-12-28
- **Scope:** F0 (safe stdlib locks, `WorkspaceJail` TOCTOU fix, `#![forbid(unsafe_code)]`), F1 (`resolver = "3"`, MSRV `1.89`, `publish = false` matrix, `#![deny(missing_docs)]`, Kani `5/5`, `proptest`, `cargo-mutants`, `cargo package`), F2 (atomic `enqueue_replacing` required + claim-generation fencing), F3 (full workspace verification & MSRV fix)
- **Spend:** `$0` local only

## 1. 15-Crate Dependency DAG & Publish Matrix

| Tier | Crate | Publish Status | `forbid(unsafe_code)` | Remaining `unsafe {` | Role |
|---|---|---|---|---:|---|
| 0 | `symbiotic-authz` | **Publishable** (`cargo package` verified: `46.3 KiB`) | Yes | `0` | Validated identity, capabilities, approvals (`0` internal deps) |
| 0 | `symbiotic-core` | **Publishable** (`cargo package` verified: `93.2 KiB`) | Yes | `0` | Shared vocabulary, diagnostics, retry math (`0` internal deps) |
| 1 | `symbiotic-queue` | **Publishable** (`--no-verify --list` verified) | Yes | `0` | Provider-neutral durable queue contracts + `MemoryQueue` (`core`) |
| 1 | `symbiotic-queue-sqlite` | **Publishable** (`--no-verify --list` verified) | Yes | `0` | Local SQLite backend for `symbiotic-queue` (`core`, `queue`) |
| 2 | `symbiotic-trace` | `publish = false` | Yes | `0` | Normalized invocation traces & sinks (`core`, `queue`) |
| 2 | `symbiotic-portability` | `publish = false` (`rust-version = "1.93"`) | Yes | `0` | External typed record interchange (`0` internal deps) |
| 2 | `symbiotic-agent` | `publish = false` | Yes | `0` | Bounded-step agent runtime |
| 2 | `symbiotic-core-service` | `publish = false` | No | `2` | Core service daemon (`umask`, `geteuid`) |
| 2 | `symbiotic-egress` | `publish = false` | No | `1` | Versioned admitted egress protocol (`geteuid`) |
| 2 | `symbiotic-model` | `publish = false` | No | `2` | Provider-neutral model contracts (`--no-default-features` verified) |
| 2 | `symbiotic-ai-runtime` | `publish = false` | No | `4` | Stateful AI provider runtime (`geteuid`, `getpeereid`/`getsockopt`) |
| 2 | `symbiotic-credential-process` | `publish = false` | No | `8` | Local credential dispatch (`getrlimit`, `setrlimit`, `prctl`, `geteuid`) |
| 2 | `symbiotic-gateway` | `publish = false` | No | `15` | Same-user HTTP passthrough gateway (`getrlimit`/`prctl`/`geteuid`/`kill`/test `mkfifo`) |
| 2 | `symbiotic-harness` | `publish = false` | No | `22` | Sandboxed workspace MCP harness (`dirfd` `*at` FFI, `waitid`, `kill`, test `mkfifo`) |
| 2 | `symbiotic-supervise` | `publish = false` | No | `18` | Unix child lifecycle supervision (`write`, `kill`, `pipe`/`pipe2`, test `fork`/`waitpid`) |

*Note: `symbiotic-memory-core` pins `symbiotic-authz` by git rev; publishing Tier-0 (`symbiotic-authz`, `symbiotic-core`) first unblocks crates.io releases for `symbiotic-memory` and Tier-1 (`symbiotic-queue`, `symbiotic-queue-sqlite`).*

## 2. Hardening Changes (`F0`–`F3`)

- **F0 (`75713f2`) — Eliminate unsafe `flock` & fix `WorkspaceJail` TOCTOU:**
  - Replaced all 5 `unsafe { libc::flock(...) }` sites in `symbiotic-gateway` (`lib.rs`, `login.rs`) and `symbiotic-credential-process` (`lib.rs`) with safe `std::fs::File::lock()` / `try_lock()` / `unlock()`.
  - Added `WorkspaceJail::write_file_confined` using `O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC` directory descriptors (`openat`, `mkdirat`, `fstatat AT_SYMLINK_NOFOLLOW`, `openat O_CREAT|O_EXCL|O_NOFOLLOW`, `renameat`, `unlinkat`), preserving the existing `not_a_file` error contract on non-regular targets.
  - Added `#![forbid(unsafe_code)]` to 6 pure crates (`core`, `queue`, `queue-sqlite`, `trace`, `portability`, `agent`), bringing the total to **7/15 crates**.
  - Audited all remaining OS FFI `unsafe` blocks: every site carries an explicit `// SAFETY:` comment.
- **F1 (`be34507`) — OSS metadata, MSRV, Kani, `proptest`, and `cargo-mutants`:**
  - Upgraded root `Cargo.toml` to `resolver = "3"`, `rust-version = "1.89"`, and `[workspace.lints.rust]` `unexpected_cfgs = { level = "warn", check-cfg = ['cfg(kani)'] }`; inherited `[lints] workspace = true` across all 15 crates.
  - Set `publish = false` on all 11 non-Tier-0/1 crates and added `version = "0.2.0"` alongside `path` on Tier-1 internal deps (`symbiotic-queue`, `symbiotic-queue-sqlite`).
  - Added `#![deny(missing_docs)]` to `symbiotic-core` (scoped `#![allow(missing_docs)]` on `decision.rs`/`event.rs` so `schemars` JSON schemas remain unchanged); documented the `VerifiedCaller::new` structural vs cryptographic trust boundary.
  - Added `proptest` (`512` cases) on `symbiotic-authz::valid_identifier` and unit tests killing 7 real missed mutants in `symbiotic-authz` plus `Capability::NewEgressHost` in `symbiotic-ai-runtime`.
- **F2 (`0b2ab98`) — Queue atomicity & claim-generation fencing:**
  - Removed the non-atomic default body of `QueueBackend::enqueue_replacing` (now required on all backends; updated test wrappers `ReferenceIds`, `EvictsOnce`, `InterceptJobs`).
  - Added **required** fenced methods on `QueueBackend` (breaking trait change with no default bodies): `heartbeat_fenced`, `complete_fenced`, and `fail_with_fenced` taking `expected_attempt: u32`. Custom external `QueueBackend` implementations must implement all three methods and check `claim_attempt` atomically with the mutation.
  - Implemented atomically inside `MemoryQueue` (mutex guard) and `SqliteQueue` (`IMMEDIATE` transaction), returning `QueueError::LeaseMismatch(DiagnosticCode::LeaseExpired)` on stale attempts.
  - Added `fenced_methods_reject_stale_attempt_for_same_worker` to `symbiotic-queue/src/conformance.rs`.
- **F3 (`4d7b90d`) — MSRV compatibility fix & full workspace verification:**
  - Replaced `AtomicU32::try_update` (1.95.0) / deprecated `fetch_update` in `symbiotic-gateway/src/passthrough_forward.rs` with a `compare_exchange_weak` loop (zero MSRV warnings and zero deprecation warnings).

## 3. Formal Verification (`Kani 0.69.0`), `proptest`, & `cargo-mutants v27.1.0`

### `Kani 0.69.0` Bit-Precise Model Checking (`5/5` Verified)

| Crate / Harness | Result | Solver Time | What Is Proved |
|---|---|---:|---|
| `symbiotic-authz::kani_proofs::prove_half_open_expiry_window_exact` | **SUCCESS** | `2.397 s` | Calls `Approval::verify` directly over all `u64` `(issued, expires, now)` triples with `0 < issued < expires`. |
| `symbiotic-authz::kani_proofs::prove_grant_revision_next_no_wrap` | **SUCCESS** | `0.122 s` | `GrantRevision::next` increments by 1 and rejects only `u64::MAX`. |
| `symbiotic-core::retry::kani_proofs::prove_backoff_ms_bounded_and_panic_free` | **SUCCESS** | `0.377 s` | Total panic freedom and exact `[max(base, 1), max(30_000, max(base, 1))]` bound. |
| `symbiotic-core::retry::kani_proofs::prove_delay_ms_clamped_and_rejects_max_jitter` | **SUCCESS** | `0.269 s` | Exact `1..=120_000 ms` clamp and `u64::MAX` jitter refusal. |
| `symbiotic-egress::socket::kani_proofs::prove_check_frame_len_exact_bounds` | **SUCCESS** | `0.054 s` | Across all `2^64` `(len, max_bytes)` pairs, accepts iff `0 < len <= max_bytes`. |

### `cargo-mutants v27.1.0` Proof (temp outputs cleaned)

| File | Caught / Viable | Missed | Timeouts | Notes |
|---|---:|---:|---:|---|
| `crates/symbiotic-core/src/retry.rs` | **`12 / 12` (100%)** | `0` *(production)* | `0` | 8 reported missed were strictly inside `#[cfg(kani)] mod kani_proofs`. |
| `crates/symbiotic-authz/src/lib.rs` (`--exclude-re kani_proofs`) | **`38 / 39` (97.4%)** | `1` *(equivalent)* | `0` | Up from `31/39`; sole survivor (`version() -> 1`) is mathematically equivalent since `CAPABILITY_VOCABULARY_VERSION == 1`. |
| `crates/symbiotic-ai-runtime/src/authz.rs` | **`9 / 12`** | `1` *(now tested)* | `2` | Added `Capability::NewEgressHost` unit test in F1 (post-run). |
| `crates/symbiotic-queue/src/memory.rs` (`--features conformance`) | **`68 / 85` (80.0%)** | `17` | `1` | Up from `34/85` without `--features conformance`; **100%** of fenced/attempt-check mutants caught. |

## 4. Full Workspace Gate Results (post-`rusqlite 0.44` & CVE cleanup)

- `cargo fmt --all -- --check`: **PASS**
- `cargo audit -f Cargo.lock`: **`0` vulnerabilities, `0` unsound, `0` yanked** (1 allowed warning: `chrono 0.4.45` unmaintained)
- Public leak scans (`check_public_infra_leaks.py --tree .` & `scan_secret_leaks.py --tree .`): **`0` / `0` findings**
- `cargo clippy --workspace --all-targets --locked -- -D warnings`: **0 warnings** (verified on `nightly-2026-10-25` with inherited `rust-version = "1.89"`; note `symbiotic-portability` declares `rust-version = "1.93"`, and a standalone `1.89` compiler run has not yet been executed)
- `cargo clippy -p symbiotic-model --no-default-features --locked -- -D warnings`: **0 warnings**
- `cargo test --workspace --locked`: **83 suites, `1,300` passed, `0` failed, `1` ignored** (all crates including `symbiotic-credential-process` passed cleanly in one run)
- `cargo kani` (`authz`, `core`, `egress`): **`5/5` verified**
- `cargo package --allow-dirty`: `symbiotic-authz` (`46.3 KiB`, verified) & `symbiotic-core` (`93.2 KiB`, verified); `symbiotic-queue` & `symbiotic-queue-sqlite` (`--no-verify --list` clean)

## 5. Dependency Security (`cargo audit`) & Rust Toolchain Alignment

- **CVE / lockfile remediation (aligned with Memory v2 & Spaceport):**
  - Upgraded `rusqlite = "0.44"` (`default-features = false, features = ["cache", "bundled", "chrono", "serde_json"]`, pulls `libsqlite3-sys 0.41.0`; updated `column_names()` iterator in `symbiotic-core-service`, checked `i64` conversions in `symbiotic-queue-sqlite`/`symbiotic-ai-runtime`/`symbiotic-credential-process`, and handled `#[must_use]` `authorizer`/`progress_handler` results).
  - Updated `anyhow 1.0.105`, `pin-project-lite 0.2.19`, `quinn-proto 0.11.19`, `quinn-udp 0.5.16`, `rustix 1.1.6`, `rustls 0.23.49`, `rustls-webpki 0.103.17`, `serde_json 1.0.157`, `tokio 1.54.2`, `url 2.5.9`, and `webpki-root-certs 1.0.12`.
  - **`cargo audit -f Cargo.lock`:** dropped from **`19` vulnerabilities, `3` unsound, `1` yanked (`pin-project-lite 0.2.17`)** to **`0` vulnerabilities, `0` unsound, `0` yanked** (only `chrono 0.4.45` unmaintained warning remains).
- **Rust toolchain sequencing:** `rust-toolchain.toml` and `.github/workflows/ci.yml` stay pinned at **`nightly-2026-10-25`** until Spaceport's offline CI image (currently shipping only `1.99.0` and `nightly-2026-10-25`) builds and admits stable **`1.101.0`**. Foundation has zero `#![feature(...)]` attributes, so once `1.101.0` is admitted it can unify onto stable **`1.101.0`** and drop `.cargo/config.toml`'s `[unstable] trim-paths` / `-Zthreads=8`.

## 6. Honest Notes & Open Items Before Public Release

- **`symbiotic-runtime` `rusqlite` alignment:** `symbiotic-runtime/Cargo.toml:71` still pins `rusqlite = "0.37"` (`bundled-sqlcipher`) — align to `0.44` before linking `symbiotic-queue-sqlite` into `symbiotic-runtime` (`links = "sqlite3"`).
- **Transient macOS XNU `bind_path` test flake under heavy load:** `symbiotic-credential-process`'s `supervision_concurrent_binders_preserve_the_winning_stale_socket_replacement` failed once in parallel load (round 9, `0` winners) and passed all 512 rounds (`0.34 s`) when re-run individually. `server::bind_path` intentionally fails closed on any non-`ECONNREFUSED` `connect()` error.
- **Review & release status:** In review under PR `#290` (`oss-hardening`); no crates.io publishing performed.
- **In-workspace symlinks on write/edit:** `WorkspaceJail::write_file_confined` refuses symlink components (`O_NOFOLLOW`) to fail closed against symlink-swap escapes, while reads still resolve links staying inside `root`. Revisit only if internal-symlink writes are explicitly required.
- **Deferred:** `symbiotic-core` `decision.rs`/`event.rs` field-level doc comments (deferred to avoid altering `schemars` JSON schemas until a versioned schema bump); `cargo-mutants` on `symbiotic-credential-process` `validate_route` and killing the 17 remaining `memory.rs` mutants.
