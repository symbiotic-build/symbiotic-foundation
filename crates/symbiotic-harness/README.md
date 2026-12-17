# Symbiotic Harness

`symbiotic-harness` is the thin, credential-free worker harness run inside isolated sandboxes.

- **Isolation prerequisite (`--allow-shell`):** OS-level shell containment
  depends on the outer Spaceport VM/container sandbox. Run `--allow-shell` only
  inside an isolated Spaceport sandbox; leave `--allow-shell` disabled
  everywhere else. When `--allow-shell` is omitted, `run_command` stays
  disabled regardless of workspace permissions.
- **File confinement (`WorkspaceJail`):** Canonicalizes `--workspace`,
  forbids `..`, NUL bytes, outside absolute paths, and symlink/dangling-symlink
  escapes while preserving exact filenames (including whitespace), caps file
  reads and writes at 2 MiB, validates `read_file` `start_line`/`end_line`
  strictly as positive integers (`>= 1`, `start_line <= end_line`; ranged
  `read_file` joins returned lines with `LF` `\n` and does not preserve `CRLF`
  `\r\n`, so exact `edit_file` replacements on CRLF files require a full-file
  `read_file` without line bounds), validates optional `path` in `list_dir` /
  `search_files` strictly as a string (defaulting to `.` only when omitted),
  serializes `write_file` / `edit_file` mutations under a shared worker file
  lock, rejects non-regular files in `edit_file` (`not_a_file`), replaces
  existing files in `write_file` / `edit_file` via same-directory temp file +
  `sync_all` + permission preservation + atomic rename, refuses overlapping or
  multiple ambiguous `edit_file` matches (`target_ambiguous`), bounds `list_dir`
  listings (returned as a JSON array of valid UTF-8 entry names, with trailing
  `/` on directories, encoding filenames with newlines unambiguously, and
  rejecting directories containing non-UTF-8 filenames with `non_utf8_filename`)
  incrementally against `MAX_SEARCH_ENCODED_BYTES` (`16 MiB - 4096`, returning
  JSON-RPC `-32000` `tool_response_too_large` before retaining oversized
  listings), supports exact single-line and overlapping multiline literal
  substring matching in `search_files` (returning a JSON object
  `{"matches":[{"path","line","text"},...]}`, encoding filenames with newlines
  or colons unambiguously, preserving unterminated trailing `\r` on EOF lines,
  and reporting the 1-based starting line of each matching line, with optional
  `"incomplete"` or `"scope_note"` metadata), and skips non-UTF-8 filenames/dirs
  (`incomplete.skipped_non_utf8_paths`) as well as `.git/` and `target/`
  directories during recursive `search_files` discovery (regular files with
  those names are still searched, and explicit `path` selections search the
  chosen subtree directly) while reporting omitted directories, search
  truncation (`MAX_SEARCH_MATCHES = 200`, `MAX_SEARCH_FILES = 2000`,
  `MAX_SEARCH_DIR_ENTRIES = 2000` stopping deterministically before
  sorting/scanning an oversized directory), or skipped files in those metadata
  fields.
- **Scoped shell execution (`run_command`, opt-in via `--allow-shell`):**
  Validates explicit `timeout_secs` strictly as integers in `1..=120`
  (defaulting to `30s` only when omitted), scrubs provider/vault environment
  variables, bounds stdout/stderr retention to 64 KiB each without buffering
  unbounded child output, runs in an isolated process group, and kills the
  entire group on timeout or cancellation.
- **Gateway relay vs worker pre-spawn admission & deadline contract:** Gateway's `McpRelay`
  separates body collection from its reply timeout: first it reads and decodes
  up to **16 MiB** (`MAX_MCP_BODY_BYTES` / `MAX_NDJSON_FRAME_BYTES`) for the
  request body and outgoing frame without a per-upload or enqueue deadline (the
  outer `--timeout-secs` deadline, when set, bounds **driver execution** between
  admission and terminal accounting — closing the relay at driver expiry while any
  already-admitted worker command can continue up to its own `run_command`
  deadline or until `symbiotic-harness` cleanup/`SIGINT`/`SIGTERM` cancellation
  kills its process group; omitting `--timeout-secs` awaits the driver without an
  outer invocation timeout); only **after** the encoded JSON-RPC request is accepted
  onto the worker outbound channel does `McpRelay` start its independent
  **120 s** reply timer (`HTTP 504 worker_mcp_timeout`). On the worker side, `HarnessClient` acquires a bounded tool-task permit (up to
  **16** concurrent active tasks per invocation, `MAX_CONCURRENT_MCP_TASKS`) via
  `try_acquire_owned()` **before** spawning a task or retaining the request
  body: when all 16 permits are busy, it drops the body immediately (keeping
  only a bounded scalar `rpc_id`) and returns compact `ClientFrame::McpResponse
  { status: 429 }` JSON-RPC `-32000` `worker_too_many_pending_mcp_calls` via
  non-blocking `try_send`, keeping the stream reader free for terminal frames
  (`Completed`/`Error`) rather than buffering waiting requests in spawned tasks.
  On local `SIGINT` or `SIGTERM`, the CLI routes the signal through invocation
  cancellation and awaits worker task cleanup (killing active shell child
  process groups) before exiting non-zero.
  For admitted `run_command` tasks, the `1..=120 s` timer (recommended
  `<= 110 s` or lower when running concurrent shell calls for headroom) starts
  upon entering `run_command` and bounds **both** waiting for the worker shell
  lock and child execution, refusing stale commands after their `run_command`
  budget expires. If `McpRelay`'s independent 120 s reply timer expires ahead
  of an admitted worker task's budget (due to active shell-lock queueing or IPC
  skew) while the stream remains open, `worker_mcp_timeout` takes caller-facing
  precedence on the MCP channel; `McpRelay` drops its reply waiter (discarding
  any later reply and releasing its relay admission permit), while on the worker
  side any already-admitted task — whether executing or waiting on the worker
  shell lock inside `run_command` — continues until its own `run_command`
  deadline completes while the stream stays open (so workspace side effects
  remain uncertain until inspected or the stream closes/cancels, which kills
  running process groups and aborts worker handlers).
- **Dependency boundary & frame limits (`protocol`, `ndjson`, CLI admission):** Uses Hyper's HTTP/2 client only for local Unix socket framing with zero outbound provider clients, TLS stacks, credentials, or SQLite state. CLI admission bounds `--prompt-file` reads at 4 MiB (`MAX_PROMPT_BYTES`) and raw `--json-schema` reads at 16 MiB (`MAX_NDJSON_FRAME_BYTES`), parses JSON, and rejects explicit JSON `null` schemas locally with `invalid_input` before dialing the socket (`InvokeRequest` serialization omits `json_schema` when `None`, while direct protocol clients sending `"json_schema": null` on an open stream fail wire deserialization on Gateway with `protocol_error`). Both encoded client invocations and individual NDJSON lines (excluding newline) are capped at 16 MiB (`MAX_NDJSON_FRAME_BYTES`) so worst-case 6x JSON escaping of 2 MiB file writes fits with room for envelope overhead. `edit_file` sends both `target` and `replacement` inside one 16 MiB frame (suitable for targeted hunks; near-2 MiB full-file rewrites with heavy escaping can exceed 16 MiB and should use `write_file` or smaller hunks). `search_files` and `list_dir` track encoded output incrementally against the 16 MiB frame budget (`MAX_NDJSON_FRAME_BYTES - 4096`) and stop early with JSON-RPC `-32000` `tool_response_too_large` rather than retaining oversized replies.

## CLI

### Direct against `symbiotic-gateway`'s CLI socket

Prerequisites: a running gateway with `cli.socket_path`, configured family/account login on control, and workspace directory. (`--timeout-secs` is optional and bounds driver execution between admission and terminal accounting.)

1. Generate and retain a unique `RUN_ID`:

```sh
set -eu
RUN_ID=$(python3 -c 'import uuid; print(f"run-{uuid.uuid4()}")')
printf 'RUN_ID=%s\n' "$RUN_ID"
```

2. Conditional (only when Core daily reconciliation is enabled on `CORE_STATE_DIR`, run as the `symbiotic` service user **before** dispatch so Core does not flag receipts under `requests.unknown_job`, `passed: false`; skip this step when running standalone without Core reconciliation):

```sh
set -eu
: "${RUN_ID:?set RUN_ID from step 1}"
CORE_STATE_DIR='/path/to/matching-core-state'   # e.g. /var/lib/symbiotic-core
symbiotic-core --state "$CORE_STATE_DIR" job.create \
  "{\"id\":\"$RUN_ID\",\"kind\":\"harness_run\",\"product\":\"cli\",\"model_route\":\"cli:agy\"}"
```

3. Invoke `symbiotic-harness run` with `"$RUN_ID"` (wrapped in a conditional under `set -eu` so a nonzero exit preserves `"$RUN_ID"` in the current shell for Gateway **Procedure A**):

```sh
set -eu
: "${RUN_ID:?set RUN_ID from step 1}"
if ! symbiotic-harness run \
  --socket /var/lib/symbiotic-gateway/run/harness.sock \
  --workspace /path/to/workspace \
  --family agy \
  --mode mcp-bridge \
  --run-id "$RUN_ID" \
  --timeout-secs 300 \
  --prompt "Read hello.txt and summarize"; then
  HARNESS_STATUS=$?
  printf 'harness failed (exit %d); inspect workspace and run Procedure A with RUN_ID=%s before retrying\n' "$HARNESS_STATUS" "$RUN_ID" >&2
fi
```

### Over Spaceport's worker socket inside an isolated sandbox

Prerequisites: run only inside an isolated Spaceport worker sandbox; `spaceport-control` replaces worker-supplied `x-symbiotic-run` with its verified control run identity for Core/outbox (and registers the control run), and running Gateway **Procedure A** over Spaceport requires the external Spaceport deployment to retain and expose that control-forwarded `x-symbiotic-run` value. (`--timeout-secs` is optional and bounds driver execution between admission and terminal accounting.)

```sh
set -eu
symbiotic-harness run \
  --socket /run/spaceport/harness/harness.sock \
  --workspace /workspace \
  --family agy \
  --mode mcp-bridge \
  --allow-shell \
  --timeout-secs 300 \
  --json \
  --prompt "Run tests and fix failures"
```

- **Receipt attribution (`--run-id` vs fallback):** Direct callers should always generate and capture a unique `--run-id` before dispatch so dropped/timed-out runs can be reconciled in `outbox.sqlite` / Core (**Procedure A** by `job_id`). Omitting `--run-id` falls back to `x-symbiotic-machine` (default `local-worker`), which filters candidate records only rather than uniquely identifying one attempt; operators with a diagnostic `request_id=cli-<uuid>` should run **Procedure B**. Over Spaceport, **Procedure A** requires the external Spaceport deployment to retain and expose the control-forwarded `x-symbiotic-run` value; if neither a reconcilable run identity nor `request_id=cli-<uuid>` is available, keep the outcome **uncertain** and inspect workspace and provider state before repeating paid work.
- **Exit codes & failures:** Exits `0` only when the remote driver status is `success` or `end_turn` (after printing response or `--json` output); exits non-zero on non-success status (`error`, `cancelled`), stream errors (`family_not_configured`, `account_unavailable`, `unsupported_mode`, `unsupported_json_schema`, `invalid_input`, `quota_exhausted`, `gateway_stopping`, `driver_failed`, `invocation_timed_out`), or local validation/IO failures.
