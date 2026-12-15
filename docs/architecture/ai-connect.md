# Symbiotic AI Connect (`symbiotic-ai-connect`)

`symbiotic-ai-connect` implements the Foundation-owned broker (`symbiotic-ai-connection-service`) and the worker-side sandboxed harness (`symbiotic-agent-harness`) over the wire-compatible Spaceport `/agent/streams/ai-connect` HTTP/2 (`h2c`) NDJSON protocol.

Instead of wire-level HTTP/OAuth passthrough proxying inside third-party CLI harnesses, unmodified native CLIs and official HTTP APIs execute under strict credential and filesystem confinement on the control side, while file edits and shell commands run inside isolated worker sandboxes over an authenticated MCP bridge.

## 3-Layer Topology

```text
[[worker-machine] [symbiotic-agent-harness]]
        │  Unix h2c POST /agent/streams/ai-connect (NDJSON)
        ▼
[spaceport-agent] ──(PQ mTLS, Role::Sandbox, x-symbiotic-machine)──▶ [spaceport-control]
                                                                            │  Unix h2c
                                                                            ▼
                                                           [symbiotic-ai-connection-service]
                                                            ├─ AEV1 Vault + AccountPool
                                                            ├─ Per-run loopback McpRelay
                                                            └─ Unmodified native CLI / API
                                                                            │  HTTPS_PROXY
                                                                            ▼
                                                                       [web-proxy]
```

## Wire Protocol (`protocol.rs`)

- **Route & headers:** `POST /agent/streams/ai-connect` with validated `x-symbiotic-machine` and optional `x-symbiotic-run` attribution headers (`[A-Za-z0-9._-]`, `1..=64`).
- **`ClientFrame`:** `invoke` (validated `family`, `model`, `prompt`, `system_prompt_append`, `timeout_secs`, `mode`), `mcp_response`, `cancel`.
- **`ServerFrame`:** `started`, `text_delta`, `tool_event`, `mcp_request`, `usage`, `completed`, `error`.

## Native Drivers & Confinement (`drivers/`)

| Family | Mode | Native Driver | Confinement Mechanism |
|---|---|---|---|
| `agy` | `mcp_bridge` | `agy acp --stdio --disable-telemetry --include-default-customizations=false --app-data-dir antigravity-cli` | Per-account isolated `HOME`, empty `0500` `cwd`, ephemeral loopback `worker` MCP server, no `--dangerously-skip-permissions`, `session/request_permission` allowing only `call_mcp_tool` (`ServerName == "worker"`) and depth-1 `.json` schema reads under `<home>/.gemini/antigravity-cli/mcp/worker/`. |
| `agy` | `stateless` | `agy --disable-slash-commands --output-format stream-json -p` | Empty `0500` `cwd`, isolated `HOME`/`env`, structured JSON extraction. |
| `claude` | `mcp_bridge` & `stateless` | `claude --print --output-format stream-json --verbose --tools "" --strict-mcp-config --no-session-persistence --disable-slash-commands -- <prompt>` | Zero built-in tools (`--tools ""`), strict loopback MCP config (`0600`), positional `--` prompt guard. |
| `codex` | `mcp_bridge` & `stateless` | `codex exec --disable shell_tool --disable unified_exec --json --ephemeral --skip-git-repo-check -s read-only -C <empty_cwd> -- <prompt>` | Read-only sandbox, disabled shell tools, bearer token via `SYMBIOTIC_MCP_TOKEN`, `--` prompt guard. |
| API / Local | `stateless` | Direct `openai_compat` HTTPS client | Vault bearer auth, `[web-proxy]` support, 120s timeout, 4 MiB response cap. |

## Security & Custody Boundaries

- **Vault (`vault.rs`):** `AEV1` AES-256-GCM encrypted secret store bound to `Environment` AAD, enforcing `0700`/`0600` POSIX modes, atomic `create_new` + `sync_all` + `rename` writes, symlink refusal, key-outside-vault checks (`ensure_key_outside_vault`), and `Zeroizing` memory.
- **Workspace Jail (`harness.rs`):** Canonicalizes workspace root, rejects NUL bytes, `..`, outside paths, symlinks/dangling symlinks, caps reads/writes at 2 MiB and searches at 200 matches / 2000 files, and scrubs provider/vault secrets from `run_command`.
- **Ledger (`service.rs`):** Appends non-secret token/timing/status records to `0600` regular-file JSONL (`ledger_path`).
