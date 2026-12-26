# Symbiotic Harness

`symbiotic-harness` is the thin, credential-free worker CLI and library executed inside isolated VM/container sandboxes (`POST /agent/streams/harness` over Unix socket HTTP/2 `h2c`). It carries zero outbound provider HTTP clients, TLS stacks, credentials, or SQLite state.

## Security & Workspace Boundary

- **`--allow-shell` isolation:** OS-level containment depends on the outer VM/container sandbox. Enable `--allow-shell` only inside isolated sandboxes; when omitted, all three shell tools are disabled.
- **`WorkspaceJail` (`--workspace`):** Canonicalizes the workspace root, blocks `..` traversal, NUL bytes, outside absolute paths, and symlink/dangling-symlink escapes.
- **Worker MCP tools:**
  - `read_file` (2 MiB cap, optional 1-based `start_line`/`end_line`).
  - `write_file` / `edit_file` (2 MiB cap, serialized under a worker file lock, atomic temp-file + `sync_all` + rename, rejects non-regular targets and ambiguous `edit_file` matches).
  - `list_dir` / `search_files` (incremental frame budgeting, JSON-encoded entries/matches, skips non-UTF-8 / `.git` / `target` in recursive search while reporting counts in metadata).
  - `read_page` works without shell access. When a list, search or text-only server answer exceeds 8 000 bytes, the worker returns page 1. Follow each `next:` call with its `answer_id` and `page`. Join the text after each `--- answer ---` line without adding spaces or newlines. The worker keeps the last 16 long answers in unnamed temporary files. Older IDs return `answer_unknown`.
  - `run_command` starts one shell command in the workspace. It removes provider and vault keys from the environment. Set `wait_secs` from 0 to 50 to limit the wait for the first reply. The default is 30 s. The command keeps running after the wait.
  - `read_command` takes a `command_id` and returns the last page by default. Set `page` to read a specific page starting at 1. Set `wait_secs` to wait for completion. The default is 0.
  - `stop_command` takes a `command_id`, ends its process group and returns the last page. Ending the session also stops the running command.

  The worker keeps the last 16 commands in unnamed temporary files. Each page contains up to 8 000 bytes of combined standard output and standard error in write order. The reply counts invalid UTF-8 bytes and shows each as a question mark. Follow the `next:` calls to wait or read more pages. Output over 64 MiB stops the command with state `output_limit_reached`.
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

## Pull request reviews

```sh
symbiotic-harness run --mode native --socket /path/to/harness.sock \
  --workspace /path/to/repo --read-only --read-dir /inputs \
  --mcp-config /inputs/agy-mcp.json --family agy --model "$MODEL" \
  --timeout-secs 300 --system-prompt-append "Review the changes" --prompt "$PROMPT"
```

`--read-only` hides `write_file` and `edit_file` and rejects calls to either with `read_only`.
Combining it with `--allow-shell` returns `invalid_input`.

Repeat `--read-dir DIR` to let `read_file`, `list_dir` and `search_files` use absolute paths inside each folder.
Each folder has its own `WorkspaceJail`. Relative paths start at the workspace.
Listings and matches use absolute paths for read folders and workspace-relative paths for the repository.

The `--mcp-config` file defines up to eight trusted local servers under `mcpServers`.

```json
{"mcpServers":{"fathom":{"type":"stdio","command":"/path/to/fathom","args":["mcp"]}}}
```

Each server requires `command` and accepts optional string arrays in `args` and string maps in `env`.
The optional `type` must be `stdio`. Unknown fields and duplicate tool names return `invalid_input`.
The worker starts each server in the workspace with only `PATH`, `HOME`, `TMPDIR` and its configured environment.
Use trusted commands inside the sandbox. The read-only setting controls worker tools.

Each server has 60 s to initialize and list its tools before the gateway call.
The worker discards server diagnostics on standard error and stops the process group when the session ends.
A line over 16 MiB ends that server. Its tools return `tool_server_ended: <name>` while other tools remain available.
For text-only results over 8 000 bytes, the worker joins the parts with newlines before paging. Mixed results pass through unchanged.

## Native Mode (`--mode native`)

With `--mode native`, `symbiotic-harness` forwards the remote CLI's `stdout` and `stderr` bytes unchanged as they arrive, adds nothing to `stdout`, and exits with the remote process's exit code (or `128 + signal` when a signal ended it). With `--workspace <dir>` the remote program gets the worker tools for that folder, and with `--allow-shell` also the shell tools. Without `--workspace` it has no tools. `--json` is rejected. A gateway or local error before the program runs is written to `stderr` and exits with code `125` (`NATIVE_GATEWAY_ERROR_EXIT_CODE`).
