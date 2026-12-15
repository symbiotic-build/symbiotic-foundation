# Symbiotic Harness

`symbiotic-harness` is the thin, credential-free worker harness run inside isolated sandboxes.

- **Workspace confinement (`WorkspaceJail`):** Canonicalizes `--workspace`, forbids `..`, NUL bytes, outside absolute paths, and symlink/dangling-symlink escapes, caps file reads and writes at 2 MiB and searches at 200 matches / 2000 files, and scrubs provider/vault environment variables from child commands.
- **Reverse tool bridge (`WorkerMcpServer` + `HarnessClient`):** Connects over HTTP/2 (`h2c`) to `POST /agent/streams/harness` (either through Spaceport's `harness.sock` or directly to `symbiotic-gateway`'s CLI listener) and serves `read_file`, `write_file`, `edit_file`, `list_dir`, `search_files`, and `run_command` inside the sandbox.
- **Shared wire contract (`protocol`, `ndjson`):** Defines `InvokeRequest`, `ClientFrame`, `ServerFrame`, and `UsageReport`, keeping worker binaries minimal with zero provider credentials, HTTP client, or SQLite state.

## CLI

```sh
symbiotic-harness run \
  --socket /run/spaceport/harness/harness.sock \
  --workspace /workspace \
  --family agy \
  --mode mcp-bridge \
  --prompt "Read hello.txt and summarize"
```
