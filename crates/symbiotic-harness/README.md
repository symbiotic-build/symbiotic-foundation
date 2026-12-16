# Symbiotic Harness

`symbiotic-harness` is the thin, credential-free worker harness run inside isolated sandboxes.

- **Workspace confinement (`WorkspaceJail`):** Canonicalizes `--workspace`, forbids `..`, NUL bytes, outside absolute paths, and symlink/dangling-symlink escapes while preserving exact filenames (including whitespace), caps file reads and writes at 2 MiB, refuses overlapping or multiple ambiguous `edit_file` matches (`target_ambiguous`), skips `.git/` and `target/` directories during recursive `search_files` discovery (regular files with those names are still searched, and explicit `path` selections search the chosen subtree directly) and reports omitted directories, search truncation (`MAX_SEARCH_MATCHES = 200`, `MAX_SEARCH_FILES = 2000`, `MAX_SEARCH_DIR_ENTRIES = 2000` stopping deterministically before sorting/scanning an oversized directory), or skipped files explicitly, and keeps `run_command` disabled unless `--allow-shell` is passed. When enabled, `run_command` validates explicit `timeout_secs` strictly as integers in `1..=120` (defaulting only when omitted), scrubs provider/vault environment variables, bounds stdout/stderr retention to 64 KiB each without buffering unbounded child output, runs in an isolated process group, and kills the entire group on timeout or cancellation. (Because OS-level shell isolation depends on the outer Spaceport VM/container sandbox, leave `--allow-shell` off outside isolated sandboxes.)
- **Reverse tool bridge (`WorkerMcpServer` + `HarnessClient`):** Connects over a local Unix socket HTTP/2 (`h2c`) transport via Hyper (`POST /agent/streams/harness`, through Spaceport's `/run/spaceport/harness/harness.sock` or directly to `symbiotic-gateway`'s CLI socket) and answers JSON-RPC 2.0 tool calls (`read_file`, `write_file`, `edit_file`, `list_dir`, `search_files`, optional `run_command`) over the active stream while gateway's `McpRelay` owns the loopback HTTP listener.
- **Dependency boundary & frame limits (`protocol`, `ndjson`, CLI admission):** Uses Hyper's HTTP/2 client only for local Unix socket framing with zero outbound provider clients, TLS stacks, credentials, or SQLite state. CLI admission bounds `--prompt-file` reads at 4 MiB (`MAX_PROMPT_BYTES`) and raw `--json-schema` reads at 16 MiB (`MAX_NDJSON_FRAME_BYTES`) before parsing or transport. Both encoded client invocations and individual NDJSON lines (excluding newline) are capped at 16 MiB (`MAX_NDJSON_FRAME_BYTES`) so worst-case 6x JSON escaping of 2 MiB file writes fits with room for envelope overhead. `edit_file` sends both `target` and `replacement` inside one 16 MiB frame (suitable for targeted hunks; near-2 MiB full-file rewrites with heavy escaping can exceed 16 MiB and should use `write_file` or smaller hunks). `search_files` tracks encoded output incrementally against the 16 MiB frame budget (`MAX_NDJSON_FRAME_BYTES - 4096`) and stops early with JSON-RPC `-32000` `tool_response_too_large` rather than retaining hundreds of megabytes across multiple files.

## CLI

```sh
# Direct against symbiotic-gateway's CLI socket (prerequisites: running gateway with
# cli.socket_path, configured family/account login on control, and workspace dir).
# Capture a unique --run-id before dispatch so dropped runs stay reconcilable:
set -eu
RUN_ID=$(python3 -c 'import uuid; print(f"run-{uuid.uuid4()}")')
printf 'RUN_ID=%s\n' "$RUN_ID"
symbiotic-harness run \
  --socket /var/lib/symbiotic-gateway/run/harness.sock \
  --workspace /path/to/workspace \
  --family agy \
  --mode mcp-bridge \
  --run-id "$RUN_ID" \
  --prompt "Read hello.txt and summarize"

# Over Spaceport's worker socket inside an isolated sandbox (spaceport-control
# replaces x-symbiotic-run with its verified control run identity for Core/outbox):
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

- **Receipt attribution (`--run-id` vs fallback):** Direct callers should always generate and capture a unique `--run-id` before dispatch so dropped/timed-out runs can be reconciled in `outbox.sqlite` / Core (`job_id`). Omitting `--run-id` falls back to `x-symbiotic-machine` (default `local-worker`), which filters candidate records only rather than uniquely identifying one attempt. Over Spaceport, reconcile by the run identity forwarded by `spaceport-control`.
- **Exit codes & failures:** Exits `0` only when the remote driver status is `success` or `end_turn` (after printing response or `--json` output); exits non-zero on non-success status (`error`, `cancelled`), stream errors (`family_not_configured`, `account_unavailable`, `unsupported_mode`, `unsupported_json_schema`, `invalid_input`, `quota_exhausted`, `gateway_stopping`, `driver_failed`, `invocation_timed_out`), or local validation/IO failures.
