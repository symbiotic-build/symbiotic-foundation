# Symbiotic Harness

`symbiotic-harness` is the thin, credential-free worker CLI and library executed inside isolated VM/container sandboxes (`POST /agent/streams/harness` over Unix socket HTTP/2 `h2c`). It carries zero outbound provider HTTP clients, TLS stacks, credentials, or SQLite state.

## Security & Workspace Boundary

- **`--allow-shell` isolation:** OS-level containment depends on the outer VM/container sandbox. Enable `--allow-shell` only inside isolated sandboxes; when omitted, all three shell tools are disabled.
- **`WorkspaceJail` (`--workspace`):** Canonicalizes the workspace root, blocks `..` traversal, NUL bytes, outside absolute paths, and symlink/dangling-symlink escapes.
- **Worker MCP tools:**
  - `read_file` (2 MiB cap, optional 1-based `start_line`/`end_line`).
  - `write_file` / `edit_file` (2 MiB cap, serialized under a worker file lock, atomic temp-file + `sync_all` + rename, rejects non-regular targets and ambiguous `edit_file` matches).
  - `list_dir` / `search_files` (incremental frame budgeting, JSON-encoded entries/matches, skips non-UTF-8 / `.git` / `target` in recursive search while reporting counts in metadata).
  - `run_command` starts one shell command in the workspace. It removes provider and vault keys from the environment. Set `wait_secs` from 0 to 50 to limit the wait for the first reply. The default is 30 s. The command keeps running after the wait.
  - `read_command` takes a `command_id` and returns the last page by default. Set `page` to read a specific page starting at 1. Set `wait_secs` to wait for completion. The default is 0.
  - `stop_command` takes a `command_id`, ends its process group and returns the last page. Ending the session also stops the running command.

  Names of the worker's own tools are snake case, verb first (`run_command`). Arguments, reply labels and states are snake case too, and a time names its unit last (`wait_secs`).

  The worker keeps the last 16 commands in unnamed temporary files. Each page contains up to 8 000 bytes of combined standard output and standard error in write order. The reply names the pages it did not show (`not_shown: 1-3`). It counts invalid UTF-8 bytes and shows each as a question mark, so output that is not UTF-8 cannot be restored from the pages. Follow the `next:` calls to wait or read more pages. More than 64 MiB of output stops the command with state `output_limit_reached`; the first 64 MiB stay readable.
- **Waiting for a place:** While all accounts are busy, the gateway sends `{"type":"waiting","waited_secs":30}` every 30 s before `started`. The client ignores these frames. A client older than this frame refuses it as unknown, so update the callers before you set `max_queue_wait_seconds`.
- **Frame & flag limits:** NDJSON frames are capped at `16 MiB` (`MAX_NDJSON_FRAME_BYTES`, covering 2 MiB JSON-escaped writes). CLI admission caps `--prompt-file` at `4 MiB` and `--json-schema` at `16 MiB` (rejecting JSON `null` schemas locally with `invalid_input` before dialing). Up to `16` concurrent worker MCP tool tasks run per stream (`MAX_CONCURRENT_MCP_TASKS`); excess requests fail fast with `429 worker_too_many_pending_mcp_calls`.

## Usage

Direct against `symbiotic-gateway`:

```sh
symbiotic-harness run \
  --socket /var/lib/symbiotic-gateway/run/harness.sock \
  --workspace /path/to/workspace \
  --family agy \
  --mode mcp-bridge \
  --run-id "run-$(uuidgen)" \
  --timeout-secs 300 \
  --prompt "Read hello.txt and summarize"
```

Inside a managed sandbox (where the control plane overrides `x-symbiotic-run`):

```sh
symbiotic-harness run \
  --socket /run/egress/harness/harness.sock \
  --workspace /workspace \
  --family agy \
  --mode mcp-bridge \
  --allow-shell \
  --timeout-secs 300 \
  --json \
  --prompt "Run tests and fix failures"
```

Exits `0` only on remote `success` / `end_turn` status, and non-zero on driver failures, timeouts (`invocation_timed_out`), quota/capacity refusals, or local validation errors.

## Native Mode (`--mode native`)

With `--mode native`, `symbiotic-harness` forwards the remote CLI's `stdout` and `stderr` bytes unchanged as they arrive, adds nothing to `stdout`, and exits with the remote process's exit code (or `128 + signal` when a signal ended it). With `--workspace <dir>` the remote program gets the worker tools for that folder, and with `--allow-shell` also the shell tools. Without `--workspace` it has no tools. `--json` is rejected. A gateway or local error before the program runs is written to `stderr` and exits with code `125` (`NATIVE_GATEWAY_ERROR_EXIT_CODE`).
