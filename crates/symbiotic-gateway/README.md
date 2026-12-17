# Symbiotic Gateway

`symbiotic-gateway` forwards trusted same-user HTTP requests from a Unix socket to
configured HTTPS destinations. It injects owner-only static credentials or renewable
login credentials. The caller's body and supported streaming responses keep their
existing passthrough behavior. Account admission, cooldowns and pacing use `symbiotic-ai-runtime`.

When configured, the health file reports route login state, cooldowns, retries,
waiting requests, rate limits and balance. Shutdown publishes `stopping`
before closing the listener. Login import converts a supported native login into
an owner-only renewable store.

## Configuration

The JSON configuration refuses unknown fields and has no `version` field:

- `log`: optional logging directives; `SYMBIOTIC_LOG` overrides them.
- `state_dir`: owner-only runtime directory containing the account database and `outbox.sqlite`.
- `core_socket_path`: required absolute Unix socket path for the core service.
- `max_secret_bytes`: maximum credential bytes; at least 32.
- `max_header_bytes`: maximum HTTP/1.1 request header bytes on the `passthrough` listener; at least 4 124, preserving the previous top-level minimum. (The `cli` HTTP/2 `h2c` listener uses pinned `hyper 1.10.1`'s default `max_header_list_size` of **16 KiB** (`16 384` bytes).)
- `io_timeout_seconds`: positive caller socket I/O and core record-delivery timeout.
- `passthrough`: required server configuration with `socket_path`, optional `health_path`
  (requires at least one configured passthrough route; rejected at startup when
  `passthrough.routes` is empty), positive `max_connections`, `routes`,
  optional `retry_policies` and optional `forwarder`.
- `cli`: optional native CLI/MCP listener configuration (`socket_path`,
  `group_readable`, positive `max_connections`, `runtime_root`, optional
  `egress_proxy`, and `accounts`; rejected if `cli.accounts` contains duplicate
  account `id` values across the listener even across different `tenant`s — see
  [`validate`](src/cli/mod.rs#L154-L209) and
  [Native CLI and MCP Bridge Sessions (`cli`)](#native-cli-and-mcp-bridge-sessions-cli)).

The `passthrough` object retains its existing JSON shape (`passthrough.routes`
may be empty only when `passthrough.health_path` is unset, e.g. when `cli` is the
active listener). Routes retain their
method/path bindings, destinations, secret sources, stream dialects, header
allowlists, byte limits, account policies, retry settings, balance polling and new-session settings. Secret backends are
`owner_only_file` and `login_file`. See the
[passthrough contract](../../docs/architecture/model-egress.md#passthrough-routes-and-login-accounts)
for the route fields and validation rules.

The gateway protects the process before reading configuration or secrets. It
retains `credential-process.lock` so a gateway and typed credential process cannot
open the same state directory concurrently. Provision owner-only socket parent
directories (`0700`) for `passthrough.socket_path` and direct single-user
`cli.socket_path` (`group_readable: false`); for cross-user listeners
(`passthrough.forwarder.socket_path` and Spaceport-forwarded `cli.socket_path`
with `group_readable: true`), provision a `0750` (or Linux setgid `02750` when
directory and process groups differ) group-accessible directory as documented in
[Forwarder socket](#forwarder-socket) and
[Native CLI and MCP Bridge Sessions (`cli`)](#native-cli-and-mcp-bridge-sessions-cli).
The gateway does not open a typed socket or model registry.

## Forwarder socket

An optional `passthrough.forwarder` block requires all three fields and rejects unknown fields:

```json
"forwarder": {"socket_path":"/run/gateway-forwarder/http.sock", "peer_uid":1234, "tenant":"forwarded"}
```

The socket path must be absolute and distinct from other configured paths.
Its directory must differ from the owner socket directory.
The tenant must be nonblank and have at least one route.

Provision a directory owned by the gateway user, with mode 0750 or 02750 exactly.
For example, `install -d -o gateway -g forwarder -m 2750 /run/gateway-forwarder` creates a setgid directory for the forwarder's group.
The socket has mode 0660 and must inherit the directory's group, or startup fails.
On Linux, setgid is needed when that group differs from the gateway's group.
The gateway never changes ownership.

Each forwarder connection sends `run <identity>\n` before HTTP.
The identity contains 1–64 characters from `A-Za-z0-9._-`; CR is forbidden.
Invalid, overlong or silent first lines close without any answer or request record.
The forwarder selects only its tenant's routes; the owner selects all remaining routes.
Method/path pairs may repeat across these sets; route names remain globally unique.
Caller `x-symbiotic-request-id` values are ignored without validation on the forwarder socket and never reach the provider.
The generated request ID is `<identity>-<32 hexadecimal UUID characters>`, preserving the identity as `job_id` on every attempt.
Records gain no tenant field: readers derive tenant from the recorded route.
See the [design record](../../docs/design/215-forwarder-socket.md).

## Error classification, retries and concurrency

For HTTP error bodies and stream error events, the gateway selects a code in this order:

1. Use the provider's string `error.code`.
2. If no code exists, use the first matching `error_messages` entry's `code`.
3. If neither exists, use its string `error.type`.

Message rules come before `error.type` because Kimi Code sends its quota and
risk-control 429s with the generic type `rate_limit_error`.

Stream terminal events use the error under `response.error`; flat stream error codes
remain supported. Message rules match `error.message` by case-insensitive substring.
The selected code first uses the route's `error_classes` override, then the adapter's
built-in classification. Without an extension match, the adapter keeps its usual
fallback code and HTTP status classification. Provider differences belong in route
configuration. For Kimi and MiMo quota and risk-control failures, add these route fields:

```json
"error_classes": {"exceeded_current_quota_error": "final", "provider_quota_exhausted": "final", "provider_risk_control": "final"},
"error_messages": [
  {"contains": "usage limit", "code": "provider_quota_exhausted"},
  {"contains": "credit balance is insufficient", "code": "provider_quota_exhausted"},
  {"contains": "extra usage balance has run out", "code": "provider_quota_exhausted"},
  {"contains": "extra usage limit set for your account", "code": "provider_quota_exhausted"},
  {"contains": "token plan has been exhausted", "code": "provider_quota_exhausted"},
  {"contains": "concurrent request limit", "code": "provider_risk_control"}
]
```

The Kimi entries cover the seven account-limit messages the passthrough
recognized before this configuration existed; a Kimi route without them retries
those 429s as throttles, up to the throttle attempt limit.

`error_messages` is optional and defaults to an empty list. It accepts at most 32
entries. Each `contains` must be non-empty and at most 256 UTF-8 bytes. Each `code`
must contain 1–128 printable ASCII bytes. An explicit provider `error.code` takes
precedence over message rules, even when its message matches.

Default retries allow 10 total attempts for `throttle`, three for `server`, and
unlimited attempts for `network`; `final` fails immediately. Attempts include the
first send. A route's `retry_policy` overrides each class, including unlimited
throttle retries through an explicit rule with absent or null `max_attempts`.
Retry-After still takes precedence over account backoff. The attempt count is per
caller request, the first send included. When attempts run out, the caller gets the
same response as any `fail` decision:

- an HTTP failure returns the provider's status with the fixed local body
  `{"error":{"code":"upstream_status"}}`, for example 429 after ten throttles;
- a failure inside a stream returns HTTP 200 with the provider's own failure events,
  scrubbed of credentials and in their original order.

A cooldown is recorded only for a `retry_same` decision, so the final throttle sets
none. It still halves the account's adaptive concurrency limit.

Each account scope shares one memory-only adaptive concurrency limit across its
routes. It starts at `max_in_flight`, which remains its ceiling. Waiters get
permits in arrival order. A request acquires its adaptive permit after any
new-session hold or probe wait and before runtime account admission, and holds it,
with its runtime slot, through pacing waits and retries until the response ends. A
new-session request gives back its permit and its slot together only when it must
wait for a hold or the probe, so a new-session refusal never blocks sessions
already admitted, and no request waits for a permit while holding the slot another
waiter needs. Permit waiting uses the existing `slot` wait log
and health entry. A classified `throttle` halves the limit, rounding down with a
floor of one, even when retry policy says fail. Existing holders keep their permits;
the permits they return pay off the part of the decrease that could not take effect at once.
After 10 successful responses with no intervening throttle, the limit increases by
one up to its ceiling. The success counter resets on a throttle and after each
increase. Each change logs the route, account and new effective limit at info level.
The health file keeps its existing fields.

## Command line

```sh
symbiotic-gateway <config>
symbiotic-gateway --child <config>
symbiotic-gateway login import --family <chatgpt_codex|xai_grok|kimi_code> --native <path> --store <path> [--replace]
symbiotic-gateway quota [--binary <path>]
```

`<config>` names a regular file owned by the gateway's user, with no group or other
permissions (`0600` or stricter), at most 1 MiB, and not a symbolic link as its last
path component. Any other file fails with `credential unavailable` before startup.

`--child` watches its parent through `symbiotic-supervise`. The server runs until
SIGTERM or SIGINT. Import refuses an existing store unless `--replace` is given.

`quota [--binary <path>]` invokes `agy usage --json` (from `PATH` unless overridden
with `--binary <path>`) and prints the parsed JSON usage report on stdout; invalid or
extra CLI arguments fail with `invalid egress request` (exit `1`), and a missing or
failing binary or invalid JSON report exits non-zero.

## Request records and the quota gate

Every upstream attempt produces one record when that attempt ends, including
failures and continuations. On the owner socket, attempt 1 uses the caller's `x-symbiotic-request-id`;
attempt n ≥ 2 uses `<request_id>.<n>`. Requests without a caller id receive a generated
`local-<uuid>` id (for example, `local-550e8400-e29b-41d4-a716-446655440000` for attempt 1
and `local-550e8400-e29b-41d4-a716-446655440000.2` for retry 2; Gateway emits
this `request_id` on the `model_request` span of its `info`-level `"request completed"`
log event when `info` logging is enabled). Every attempt's `job_id` removes the base id's final hyphen and suffix
(giving `local-550e8400-e29b-41d4-a716` in that example, or `""` when a caller id has a single leading hyphen such as `-retry`),
or keeps the whole caller id when it has no hyphen. Callers needing a deterministic pre-dispatch lookup key should send and retain `x-symbiotic-request-id` rather than omitting it. Because a caller-supplied `.<n>` ID (such as `ticket.2` or `-retry.2`) collides syntactically with retry numbering (`ticket` retry 2 or `-retry` retry 2; tracked in [#234](https://github.com/symbiotic-build/symbiotic-foundation/issues/234)), corroborate recovered rows with caller or provider records when `.<n>` suffixes are present. A matched request that ends
before dispatch produces one local record. A quota refusal before a later attempt
uses that attempt's numbered id. Unmatched requests produce none. A job's cost in
the core is the sum of its attempts' records, so a retried or continued answer is
counted once per upstream call. For manual HTTP passthrough receipt lookup and
deduplication by `job_id` (using the recorded passthrough `job_id` as `RUN_ID`)
or exact attempt `request_id` (caller `x-symbiotic-request-id`, generated `local-<uuid>`,
forwarder `<identity>-<32-hex-uuid>`, or retry `.<n>`), see **Procedure A** and
**Procedure B** under [Receipt Lookup and Reconciliation](#receipt-lookup-and-reconciliation).

Records contain the attempt's account and route, served model (falling back to
the requested model), upstream HTTP status and end time in UTC. An attempt cut off
after its status arrived keeps that status; an attempt that failed before any
status records 502. Local records use the local response status.
An account is `shared:<key>` when its route has `account_sharing_key`; otherwise
it is `<tenant>/<account>`. Inside each part, `%` becomes `%25` and `/` becomes
`%2F`, so `org/team` + `prod` (`org%2Fteam/prod`) and `org` + `team/prod`
(`org/team%2Fprod`) stay distinct. Records, gates, `budget.get` arguments and the core's
`budgets[].account` all use this string. Independent tenants keep separate gates;
routes with the same sharing key share a gate.

Readable usage from each attempt retains the provider's complete `usage` object
beside normalized input, cached input, output and reasoning token counts, even
when the response fails or disconnects. Missing counts stay absent. Usage is null
only when the attempt reports no readable usage. Recognized headers, including
`retry-after`, `x-ratelimit-*` and Codex quota headers, remain in `meter.provider`.
Numeric readings use the provider's unit. DeepSeek's latest successful balance
poll adds its currency, remaining balance and poll time. Optional
`balance.allowance` is a decimal string in that currency and supplies the reading's limit.

The gateway queues records to one SQLite writer as each attempt ends. Recording
never blocks or fails the call. `state_dir/outbox.sqlite` uses WAL,
`synchronous=FULL` and `user_version` 1. Migration 1 creates `outbox`, which orders
records by `seq` and makes `request_id` unique, and `gate`, which stores each
account's latest local and core observations, including `over_limit_allowed`.
The native outbox cost is one insert per attempt, an indexed head read and one
delete per acknowledged delivery. Gate observations add one account upsert per
observation update. The writer keeps disk work off the request handler.
Failed writes log `outbox_write_failed` or `gate_write_failed`.

One drain task sends records in order over `core_socket_path` using the core's
`request.record` JSON-line protocol. It reuses its connection while draining. Each delivery uses `io_timeout_seconds`.
Success removes the row and updates the quota gate from the returned budgets.
`request_id_conflict` logs an error and removes the row. Other failures retain
rows and retry with delays doubling from 1 s to 30 s. New records wake the drain.
Startup drains records retained across restarts.

A Codex percent reading carries a limit of 100 only when its window is 10 080
minutes. Other header readings carry no limit. Before every upstream attempt,
the gate compares each account's latest local reading with the core's latest
budget, using reading time. Used quota at or above its limit, or a core budget
marked `exhausted`, closes the gate unless the core's latest budget permits
`over_limit_allowed`. Only Codex readings gate requests (operator decision 5,
2026-11-01); a DeepSeek budget at its allowance warns through the core and does
not refuse. A passed reset time opens the gate, and an `over_limit_allowed`
answer lapses with the reset of the window it answered, so a later window at
100 % refuses again even while the core is unreachable. Closed gates return local
HTTP 402 with `quota_exhausted`; every quota refusal also records
`refused: "quota_exhausted"` and null usage. Every gate transition logs the
account, reading name and reason.

The gateway asks the core for `budget.get` at startup and at most once every 10 s
while closed gates receive requests. Each lookup times out after 2 s. A failed
lookup preserves the gate. An offline core does not prevent startup or forwarding
through open gates. Records accumulate in the outbox until delivery resumes.
Opening restores gate observations before admission.

When a request reaches a closed Codex gate, a route with a ChatGPT Codex login
also reads `GET <route-origin>/backend-api/wham/usage`. The destination must use
HTTPS, host `chatgpt.com` and port 443. The read uses the route's HTTP client and
login headers, including `chatgpt-account-id`. It sends no body or model name.
It calls only the usage path, never a path that lists or consumes reset credits.
This read reports quota state and runs no model, so it cannot spend credits.

The cost is at most one usage read per closed account per 300 s, including failed
reads. There are no usage reads while the gate is open or without an arriving
request. Requests for the account wait for an in-flight read before the gate
judges them. The read times out after 2 s and uses the route's `max_response_bytes`
bound. Failure preserves observations and logs one static diagnostic code without
provider text.

The answer's `rate_limit.primary_window` and `secondary_window` become local
`codex.primary` and `codex.secondary` observations through the response-header
observation path. Each window's `limit_window_seconds` must equal the newest
stored reading's `window_minutes` multiplied by 60. A different window leaves
that reading unchanged. The correspondence between usage-read windows and
response-header windows has not been verified against the provider.
Matching windows retain the stored limit and record
`used_percent`, `reset_at` and the local read time in the existing `gate` table.
No additional persistent structure is created. The existing gate rule judges the
waiting request after observation: a reading below the limit opens it with
`below_limit`; an exhausted reading retains the refusal and updates its reset
time. This lets the gateway learn when the provider resets a window before its
stored reset time. Stored observations survive reopening the records store.
The core owns budgets and credit decisions. The health file adds no record or quota fields and omits the retired `cost` field.

## Native CLI and MCP Bridge Sessions (`cli`)

An optional `cli` section on `GatewayConfig` serves `/agent/streams/harness`
frames from `symbiotic-harness` over a dedicated Unix domain socket
(`cli.socket_path`) alongside (or instead of, when `passthrough.routes` is empty)
HTTP passthrough:

- **Drivers (`cli.accounts[].driver`):** `agy-acp` (`agy acp`), `agy-print`
  (`agy -p`), `claude-print` (`claude -p --output-format stream-json`), and
  `codex-exec` (`codex exec --json`). Only `agy-acp`, `claude-print`, and
  `codex-exec` support `mcp_bridge`; only `agy-print`, `claude-print`, and
  `codex-exec` support `json_schema`. When a caller supplies `json_schema` and a
  child exits `0` without driver-supplied structured output or
  fallback-extractable non-null JSON (JSON `null` is treated as absent `None`
  across driver event parsing, fallback text extraction, and wire
  `Completed.structured_output` decoding), `agy-print` fails with
  `driver_failed` (`status: 502`) (when `json_schema` is omitted, schema-free
  `agy-print` plain-text calls succeed with `status: "success"`), whereas
  `claude-print` and `codex-exec` complete with `status: "success"` and
  `structured_output: None`; none of the three schema-validates
  fallback-extracted JSON, so strict callers must validate both presence and
  schema conformance. `api_key_file` is rejected for Antigravity drivers (which
  require signed-in `home_dir` state).
- **Driver and frame limits:** `cli.max_connections` is configurable (defaults to
  `64`). `symbiotic-harness` CLI admission bounds `--prompt-file` reads at
  **4 MiB** (`MAX_PROMPT_BYTES`) and raw `--json-schema` file reads at **16 MiB**
  (`MAX_NDJSON_FRAME_BYTES`), parses JSON, and rejects explicit JSON `null`
  schemas locally with `invalid_input` before dialing the socket (`InvokeRequest`
  serialization guarantees `json_schema` is omitted when `None`, while direct
  protocol clients sending `"json_schema": null` on an open stream fail wire
  deserialization at Gateway with `protocol_error`). Inside the worker, `read_file` validates explicit
  `start_line`/`end_line` bounds strictly as positive integers (`>= 1`,
  `start_line <= end_line`; ranged `read_file` joins returned lines with `LF`
  `\n` without preserving `CRLF`, so exact `edit_file` targets on CRLF files
  require full-file `read_file`), validates optional `path` in `list_dir` and
  `search_files` strictly as a string (defaulting to `.` only when omitted),
  enforces checked UTF-8 filenames (`list_dir` rejects non-UTF-8 entries with
  `non_utf8_filename`, and `search_files` skips non-UTF-8 paths explicitly in
  `incomplete.skipped_non_utf8_paths`), encodes `list_dir` entries as a JSON array
  of strings (trailing `/` on directories, avoiding newline-filename ambiguity),
  encodes `search_files` results as a JSON object
  (`{"matches":[{"path","line","text"},...]}` with optional `"incomplete"` or
  `"scope_note"` metadata, avoiding newline/colon path collisions and preserving
  unterminated trailing `\r`) while supporting single-line and overlapping
  multiline literal substring patterns (reporting each match's 1-based starting
  line), serializes `write_file` and `edit_file` mutations under a shared worker
  file lock, rejects non-regular files in `edit_file` (`not_a_file`), replaces
  files in `write_file` and `edit_file` atomically via same-directory temp file +
  `sync_all` + permission preservation + rename, and both `search_files` and
  `list_dir` track encoded
  output incrementally against `MAX_NDJSON_FRAME_BYTES - 4096` (`ResponseTooLarge`
  -> JSON-RPC `-32000` `tool_response_too_large`).
- **Relay body cap vs reply deadline, and concurrency bounds:** NDJSON frames on
  `/agent/streams/harness` and loopback HTTP `McpRelay` JSON-RPC bodies are both
  capped at **16 MiB** (`MAX_NDJSON_FRAME_BYTES` / `MAX_MCP_BODY_BYTES`) to
  accommodate worst-case JSON escaping of 2 MiB worker file writes. `edit_file`
  transmits both `target` and `replacement` in one 16 MiB request frame (targeted
  hunks fit cleanly; near-2 MiB full-file rewrites with heavy escaping can exceed
  16 MiB and should use `write_file` or smaller hunks). `McpRelay` separates body
  buffering from its downstream reply deadline as follows:
  1. **Admission and 16 MiB upload collection (first):** `McpRelay` enforces
     provisional per-run admission bounds before reading or decoding request
     payloads — up to **32** concurrent loopback TCP connections
     (`MAX_RELAY_CONNECTIONS`) and up to **16** concurrent admitted authorized
     requests/notifications (`MAX_PENDING_MCP_CALLS`), acquired right after
     method/path/Bearer checks. Excess requests and notifications fail fast with
     HTTP `429 mcp_too_many_pending_calls`. Accepted notifications and
     whitespace-only empty bodies share that 16-permit admission cap and release
     their permit immediately on HTTP `202 Accepted`. Accepted JSON-RPC calls
     collect the HTTP request body up to **16 MiB** (`MAX_MCP_BODY_BYTES`),
     decode JSON, encode `McpRequest` once against `MAX_NDJSON_FRAME_BYTES`
     (**16 MiB**), and enqueue onto the worker outbound channel (return HTTP
     `200` JSON-RPC `-32000` `tool_request_too_large` before enqueueing if the
     frame wrapper pushes a near-limit call over 16 MiB, keeping the Harness
     stream open so the session can retry smaller edits). These concurrency caps
     (`MAX_RELAY_CONNECTIONS = 32`, `MAX_PENDING_MCP_CALLS = 16`, and worker
     `MAX_CONCURRENT_MCP_TASKS = 16`) are provisional unmeasured settings rather
     than proven capacity or operator-chosen constants: allowing up to **16**
     in-flight `16 MiB` calls caps the **aggregate incoming encoded HTTP body
     allowance** at **`16 * 16 MiB = 256 MiB` per active invocation** (excluding
     per-handler decoded `serde_json::Value` and outgoing NDJSON frame
     buffers), while **32** loopback connections provide tentative headroom for
     HTTP/1.1 connection churn above the 16-request cap. Both total peak memory
     under concurrent load and the suitability of the provisional 32-connection
     headroom remain unverified. Body collection and worker-channel enqueue have **no separate per-upload or
     enqueue timer**: when the caller passes `--timeout-secs`, the outer
     invocation deadline (`invocation_timed_out`) bounds **driver execution**
     between admission and terminal accounting — closing the relay at driver
     expiry while any already-admitted worker command can continue up to its
     own `run_command` deadline or until `symbiotic-harness` cleanup/`SIGINT`/`SIGTERM`
     kills its process group (with terminal receipt persistence
     `outbox.insert_durable` and cooldown writes occurring after the timer ends);
     runs omitting `--timeout-secs` await the driver without an outer invocation
     timeout.
  2. **120 s reply timer (starts only after worker channel enqueue):** Only
     **after** the worker outbound channel accepts the encoded request
     (`tx_to_worker.send_encoded(...).await` succeeds) does `McpRelay` start its
     independent **120 s** reply timeout (`DEFAULT_CALL_TIMEOUT` -> `HTTP 504
     worker_mcp_timeout`).

  Before account admission, `agy-print` refuses a combined `prompt` +
  `system_prompt_append` exceeding **64 KiB** (`MAX_ARGV_ELEMENT_BYTES`), and
  `claude-print` encodes inline `--json-schema` once at **64 KiB**
  (`invalid_input`).
- **Relay vs worker tool deadline & pre-spawn admission contract:** `McpRelay`'s **120 s** transport
  timeout starts once an encoded MCP request is accepted onto the worker
  channel (`HTTP 504 worker_mcp_timeout`). On the worker side, `HarnessClient`
  acquires a bounded tool-task permit (up to **16** concurrent active tasks per
  invocation, `MAX_CONCURRENT_MCP_TASKS`) via `try_acquire_owned()` **before**
  spawning a task or retaining the request body: if all 16 permits are busy, it
  drops the body immediately (preserving only a bounded scalar `rpc_id`), emits
  `ClientFrame::McpResponse { status: 429 }` with JSON-RPC `-32000`
  `worker_too_many_pending_mcp_calls` via non-blocking `try_send`, and continues
  reading the stream without queueing extra waiting requests or stalling
  terminal frames (`Completed` / `Error`). For already-admitted `run_command`
  calls, the `1..=120 s` timer (recommended `<= 110 s` or lower under
  concurrent tool load for headroom) starts upon entering `run_command` and
  bounds **both** waiting on the worker shell lock and child execution, refusing
  stale launches once that budget expires. When the stream stays open and
  `McpRelay`'s independent 120 s timer expires ahead of an admitted worker
  task's budget (due to waiting behind active shell-lock work or IPC skew),
  `worker_mcp_timeout` takes caller-facing precedence on the MCP channel;
  `McpRelay` drops its reply waiter (discarding any later reply and releasing
  its relay admission permit), while on the worker side any already-admitted
  task — whether already running or waiting on the worker shell lock inside
  `run_command` — continues until its own `run_command` deadline completes while
  the stream stays open, leaving workspace effects uncertain until inspected or
  the stream closes/cancels (which kills running worker process groups
  immediately).
- **Credential custody & trust boundary:** accounts authenticate under per-account
  `home_dir` or owner-only `api_key_file` (`SecretSource::OwnerOnlyFile`) on the
  control side behind optional `egress_proxy` (`HTTP_PROXY`/`HTTPS_PROXY`);
  credentials never enter isolated workers.
  - Each `cli.socket_path` listener is a single-trust-domain pool: any authorized
    caller on that socket may be scheduled onto any enabled account in
    `cli.accounts` matching `family`, `mode`, `json_schema`, and availability across
    configured tenants. Run separate gateway instances/sockets per trust domain if
    callers must not share accounts across tenants.
  - Direct ingress (`group_readable: false`, `0700` dir / `0600` socket) trusts
    same-UID callers; `x-symbiotic-machine` / `x-symbiotic-run` are treated as
    caller labels validated to `[A-Za-z0-9._-]` (non-ASCII or invalid values are
    rejected with HTTP `400` `machine_identity_invalid` / `run_identity_invalid`;
    absent `x-symbiotic-machine` defaults to `"local-worker"`).
  - Spaceport-forwarded ingress (`group_readable: true`, socket mode `0660`)
    requires the socket's group to match the parent directory's GID (verified at
    bind time in [`src/server.rs`](src/server.rs#L60-L73), returning
    `StateUnavailable` on mismatch) and relies on OS group membership plus
    Spaceport's control proxy stripping caller headers and injecting verified
    `x-symbiotic-machine` and `x-symbiotic-run`. Use mode **`02750` (setgid)**
    on Linux whenever the directory's group differs from the gateway process's
    primary/effective group (`0750` works only when the socket inherits the
    directory's group without setgid, e.g. when they share a primary group).
  - A silent connection that opens `cli.socket_path` without opening an HTTP/2
    invocation stream closes after `io_timeout_seconds` with no invocation
    frame and releases its `max_connections` permit; once a `POST
    /agent/streams/harness` stream opens, a stalled initial `Invoke` upload
    times out at `io_timeout_seconds`, emits `ServerFrame::Error { code:
    "io_timeout", ... }`, spawns zero CLI children, and closes the stalled
    connection to release its permit.
- **Single admission, shared-account policy, and quota gate:** account concurrency
  slots and durable cooldowns are owned by `symbiotic-ai-runtime::AccountAdmission`.
  Co-hosting a native CLI account with a passthrough route sharing the same
  unshared `(tenant, account)` is supported **only when both use matching
  unpaced policies** (`requests_per_minute: null`, `rate_burst_seconds: 0`, and
  equal `max_in_flight`). Paced passthrough routes sharing an upstream credential
  must use a distinct account name or `account_sharing_key`, which gives that
  passthrough route **independent** concurrency slots, cooldowns, and Core
  budget/accounting identity from the native CLI account — use that only when
  independent controls and accounting are intended (mismatched unshared policies
  fail startup validation).
  - **Codex weekly quota meter source:** native `codex exec --json` emits token
    `usage` without Codex weekly quota-window headers (`meter`), so Core
    weekly quota gating (`Records::closed`, recording `status: 402`,
    `refused: "quota_exhausted"`) for `<tenant>/<id>` relies on a shared-account
    meter producer — typically a co-hosted unpaced `passthrough` route (or
    another Foundation producer) emitting `codex.*` readings for that exact
    `<tenant>/<id>`. To inspect what Core currently stores for `<tenant>/<id>`,
    set `CORE_STATE_DIR` to the Core instance serving the affected gateway's
    configured `core_socket_path` (`/var/lib/symbiotic-core` in the
    single-instance example below) and run
    `CORE_STATE_DIR='/path/to/matching-core-state'; symbiotic-core --state "$CORE_STATE_DIR" budget.get '{"account":"<tenant>/<id>"}'`:
    look for entries whose `"name"` starts with `"codex."` (`state`, `spent`,
    `limit`, `over_limit_allowed`, and `reading.resets_at`). Note that Core
    `budget.get` returning `"budgets": []` (or no `codex.*` entry) describes
    **Core's stored budgets only**: while a fresh native-only deployment
    (`passthrough.routes: []`) with no external meter producer runs without
    weekly exhaustion gating, a deployment with a shared passthrough route can
    record a local `codex.*` observation from response headers and close the
    gateway gate **before** the completed receipt reaches Core (and an empty
    Core refresh response leaves that local gateway observation in place).
  - When metered, Codex native accounts refresh open budgets from Core on dispatch
    (`Records::closed_native`, capturing exhaustion recorded by a separate meter
    producer while preserving cached open state if Core is offline), whereas open
    `passthrough` HTTP routes retain startup-only Core lookups (`Records::closed`);
    closed gates on both transports throttle failed refreshes to at most once every 10 s,
    and SQLite gate-save deduplication advances only after SQLite confirms the
    write so identical Core readings retry failed persistence on recovery.
    At native dispatch, `cli` also rechecks current quota and cooldown (ordered through
    `AccountAdmission::send_gate`) before launching the CLI child.
  Completed, cancelled, failed, and timed-out runs record field-preserving provider
  usage (`provider`) plus normalized Core counters (`normalized`, with Anthropic
  and Antigravity additive totals) under restart-unique UUID `request_id`s in
  `outbox.sqlite` (recording `usage: null` via `Usage::from_cli` when neither
  normalized counters nor raw provider fields were captured, so Core daily
  `reconcile` surfaces completed usage-less attempts in `requests.without_usage`).
- **Reverse MCP relay:** in `mcp-bridge` mode, `cli::mcp_relay` exposes an
  ephemeral loopback HTTP MCP endpoint (`DEFAULT_CALL_TIMEOUT = 120s`, returning
  HTTP `504` `worker_mcp_timeout` to the native CLI on timeout) multiplexed over
  the active `/agent/streams/harness` session so native CLIs execute workspace
  tools inside `symbiotic-harness`.

### Complete Direct Setup Example

Run `symbiotic-core`, `symbiotic-gateway`, and direct `symbiotic-harness` callers under the **same service user** (for example `symbiotic`, because `symbiotic-core` enforces same-UID peer credentials on `<core-state-dir>/core.sock`). All command blocks below use POSIX fail-fast mode (`set -eu`, compatible with Debian `dash`); keep steps 5–6 and 10–14 in the same `symbiotic` shell session so `CORE_PID`, `GATEWAY_PID`, and `RUN_ID` remain set:

1. **Provision service directories (as `root` / host administrator):** create the administrator-owned configuration directory and `symbiotic`-owned Core and Gateway runtime directories (expected result: command exits `0`; `/etc/symbiotic` exists with owner `root`, group `symbiotic`, and mode `0750`, and `/var/lib/symbiotic-core` plus `/var/lib/symbiotic-gateway/{state,run,runtime,homes/agy-1}` exist with owner `symbiotic`, group `symbiotic`, and mode `0700`).

```sh
set -eu
install -d -m 0750 -o root -g symbiotic /etc/symbiotic
install -d -m 0700 -o symbiotic -g symbiotic \
  /var/lib/symbiotic-core \
  /var/lib/symbiotic-gateway/state \
  /var/lib/symbiotic-gateway/run \
  /var/lib/symbiotic-gateway/runtime \
  /var/lib/symbiotic-gateway/homes/agy-1
```

2. **Write staging gateway configuration (as `root` / host administrator):** save the complete JSON configuration below to staging file `gateway.json` (expected result: staging file `gateway.json` contains valid JSON).

```json
{
  "state_dir": "/var/lib/symbiotic-gateway/state",
  "core_socket_path": "/var/lib/symbiotic-core/core.sock",
  "max_secret_bytes": 65536,
  "max_header_bytes": 65536,
  "io_timeout_seconds": 5,
  "passthrough": {
    "socket_path": "/var/lib/symbiotic-gateway/run/passthrough.sock",
    "max_connections": 16,
    "routes": []
  },
  "cli": {
    "socket_path": "/var/lib/symbiotic-gateway/run/harness.sock",
    "group_readable": false,
    "max_connections": 64,
    "runtime_root": "/var/lib/symbiotic-gateway/runtime",
    "accounts": [
      {
        "tenant": "default",
        "id": "agy-1",
        "family": "agy",
        "driver": "agy-acp",
        "home_dir": "/var/lib/symbiotic-gateway/homes/agy-1",
        "default_model": "gemini-4-carbon-low"
      }
    ]
  }
}
```

3. **Install live gateway configuration without truncating any existing file first (as `root` / host administrator):** install staging `gateway.json` directly into `/etc/symbiotic/gateway.json` (expected result: command exits `0` and `/etc/symbiotic/gateway.json` exists with owner `symbiotic`, group `symbiotic`, and mode `0600`).

```sh
set -eu
install -m 0600 -o symbiotic -g symbiotic gateway.json /etc/symbiotic/gateway.json
```

4. **Verify prerequisites and run-identity source before startup/dispatch (as `symbiotic`):** confirm `python3` and `symbiotic-core` are on `PATH` for bounded Core readiness waiting, `harness.sock` probing, UUID generation, parameterized `outbox.sqlite` queries, and Core receipt reconciliation, and identify the run key to retain before dispatch (`RUN_ID` captured in Step 12 for direct calls, or the Spaceport job/run identity recorded by `spaceport-control` for Spaceport-forwarded calls) (expected result: command exits `0`).

```sh
set -eu
for bin in python3 symbiotic-core; do
  command -v "$bin" >/dev/null 2>&1 || {
    echo "error: $bin is required for bounded probes, IDs, and receipt reconciliation" >&2
    exit 1
  }
done
```

5. **Start `symbiotic-core` (as `symbiotic`):** launch Core in the background under service user `symbiotic` and record `CORE_PID` (expected result: background `symbiotic-core` process starts with PID `$CORE_PID`).

```sh
set -eu
symbiotic-core --state /var/lib/symbiotic-core serve &
CORE_PID=$!
```

6. **Confirm `symbiotic-core` readiness within one 5 s deadline (as `symbiotic`):** apply one 5 s deadline across the entire loop and each individual `symbiotic-core` call (because Core binds `core.sock` before its startup backup finishes and the Core client has no internal read timeout) while checking `$CORE_PID` liveness (expected result: `symbiotic-core` answers `events.since` with exit `0` within 5 s total without `$CORE_PID` exiting).

```sh
set -eu
CORE_PID="$CORE_PID" python3 - <<'PY'
import os, subprocess, sys, time

pid = int(os.environ["CORE_PID"])
deadline = time.monotonic() + 5.0
while True:
    try:
        os.kill(pid, 0)
    except OSError:
        print("error: symbiotic-core exited before answering CLI readiness check", file=sys.stderr)
        sys.exit(1)
    rem = deadline - time.monotonic()
    if rem <= 0:
        print("error: timed out after 5s waiting for symbiotic-core readiness on /var/lib/symbiotic-core/core.sock", file=sys.stderr)
        sys.exit(1)
    try:
        res = subprocess.run(
            ["symbiotic-core", "--state", "/var/lib/symbiotic-core", "events.since", '{"after":0,"limit":1}'],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=rem,
        )
        if res.returncode == 0:
            sys.exit(0)
    except subprocess.TimeoutExpired:
        print("error: timed out after 5s waiting for symbiotic-core readiness on /var/lib/symbiotic-core/core.sock", file=sys.stderr)
        sys.exit(1)
    time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
PY
```

7. **Create sample workspace directory (as `symbiotic`):** create `/tmp/demo-workspace` (expected result: command exits `0` and `/tmp/demo-workspace` exists with mode `0755`).

```sh
set -eu
install -d -m 0755 /tmp/demo-workspace
```

8. **Seed sample workspace file (as `symbiotic`):** write `/tmp/demo-workspace/hello.txt` (expected result: `/tmp/demo-workspace/hello.txt` contains `hello from spaceport`).

```sh
set -eu
printf 'hello from spaceport\n' > /tmp/demo-workspace/hello.txt
```

9. **Sign into the native CLI account (as `symbiotic`):** authenticate under the configured `home_dir` (expected result: `agy auth login` exits `0`).

```sh
set -eu
HOME=/var/lib/symbiotic-gateway/homes/agy-1 agy auth login
```

10. **Start `symbiotic-gateway` (as `symbiotic`):** launch the gateway daemon in the background and record `GATEWAY_PID` (expected result: background `symbiotic-gateway` process starts with PID `$GATEWAY_PID`).

```sh
set -eu
symbiotic-gateway /etc/symbiotic/gateway.json &
GATEWAY_PID=$!
```

11. **Confirm `harness.sock` readiness (as `symbiotic`):** poll `kill -0 "$GATEWAY_PID"` and `AF_UNIX` `connect()` until the listener accepts connections (expected result: daemon stays alive and `/var/lib/symbiotic-gateway/run/harness.sock` accepts connections).

```sh
set -eu
READY=0
for _ in $(seq 1 50); do
  if ! kill -0 "$GATEWAY_PID" 2>/dev/null; then
    echo "error: symbiotic-gateway exited before binding /var/lib/symbiotic-gateway/run/harness.sock" >&2
    exit 1
  fi
  if python3 -c 'import socket,sys; s=socket.socket(socket.AF_UNIX); s.connect(sys.argv[1]); s.close()' \
    /var/lib/symbiotic-gateway/run/harness.sock 2>/dev/null; then
    READY=1
    break
  fi
  sleep 0.1
done
[ "$READY" -eq 1 ] || {
  echo "error: timed out waiting for /var/lib/symbiotic-gateway/run/harness.sock" >&2
  exit 1
}
```

12. **Generate and print a unique `RUN_ID` (as `symbiotic`):** create and print a fresh UUIDv4 `RUN_ID` before dispatch so concurrent invocations started in the same second stay distinct and the run key remains known if transport drops (expected result: prints `RUN_ID=demo-<uuid>`).

```sh
set -eu
RUN_ID=$(python3 -c 'import uuid; print(f"demo-{uuid.uuid4()}")')
printf 'RUN_ID=%s\n' "$RUN_ID"
```

13. **Register `"$RUN_ID"` as a Core job before dispatch when Core daily reconciliation runs (as `symbiotic`):** register the generated `RUN_ID` with [`job.create`](../symbiotic-core-service/README.md#jobcreate) under a product other than `"warden"` so Core's daily `reconcile` check recognizes `RequestRecord.job_id` as a known job (expected result: prints `{duplicate, seq, job}` with `job.state == "ready"` and exit `0`).
    - Optional lifecycle detail: `job.create` registers the job in `ready` solely for receipt attribution; callers that track job states explicitly can advance it via [`job.transition`](../symbiotic-core-service/README.md#jobtransition) (`running` before dispatch and `done`/`failed`/`cancelled` on confirmed completion).

```sh
set -eu
symbiotic-core --state /var/lib/symbiotic-core job.create \
  "{\"id\":\"$RUN_ID\",\"kind\":\"harness_run\",\"product\":\"cli\",\"model_route\":\"cli:agy\"}"
```

14. **Invoke `symbiotic-harness` with `"$RUN_ID"` (as `symbiotic`):** execute the bridged CLI run against `/var/lib/symbiotic-gateway/run/harness.sock` (`--timeout-secs` is optional and bounds driver execution between admission and terminal accounting, closing the relay when expired while admitted worker commands remain bounded by their own `run_command` deadline or `symbiotic-harness` cleanup; omitting `--timeout-secs` awaits the driver without an outer invocation timeout; expected result: exits `0` and prints the assistant response or `--json` `HarnessResult`). Wrapped in a conditional under `set -eu` so a nonzero exit (such as `invocation_timed_out`) preserves `"$RUN_ID"` in the current shell for **Procedure A**:

```sh
set -eu
if ! symbiotic-harness run \
  --socket /var/lib/symbiotic-gateway/run/harness.sock \
  --workspace /tmp/demo-workspace \
  --family agy \
  --mode mcp-bridge \
  --run-id "$RUN_ID" \
  --timeout-secs 300 \
  --prompt "Read hello.txt and summarize"; then
  HARNESS_STATUS=$?
  printf 'harness failed (exit %d); inspect workspace and run Procedure A with RUN_ID=%s before retrying\n' "$HARNESS_STATUS" "$RUN_ID" >&2
fi
```

Passing `--run-id "$RUN_ID"` sets `x-symbiotic-run`, which `symbiotic-gateway` propagates onto `RequestRecord.job_id` while assigning each attempt a restart-unique `cli-<uuid>` `request_id` (if `--run-id` is omitted, gateway falls back to validated `x-symbiotic-machine`, default `local-worker`, which filters candidate records only rather than uniquely identifying one attempt; non-ASCII or invalid `x-symbiotic-machine` headers return HTTP `400 machine_identity_invalid` before spawning any CLI). Silent connections with no opened stream close after `io_timeout_seconds` without sending a frame, while stalled initial `Invoke` frame uploads on an opened stream emit `ServerFrame::Error { code: "io_timeout", ... }`; both spawn zero CLIs and release their `max_connections` permit. Gateway awaits `outbox.insert_durable(...)` to commit the `RequestRecord` into `/var/lib/symbiotic-gateway/state/outbox.sqlite` **before** emitting `ServerFrame::Completed` (for driver outcomes `"success"`, `"end_turn"`, or `"cancelled"`) **and** before emitting native quota refusals, terminal driver failures, timeouts, or shutdown cancellations; SQLite failures such as `SQLITE_FULL` log [`outbox_write_failed`](src/outbox.rs#L216), return `receipt_persist_failed` containing the generated `request_id`, and retain a sticky persistence-failure flag across task reaping so clean shutdown drain returns `StateUnavailable` instead of silently succeeding. Similarly, on failed or cancelled native invocations with cooldown enabled, Gateway holds the account slot across the `state_dir/queue.sqlite` cooldown write: if cooldown persistence fails, Gateway publishes the failure scoped per account through shared `AccountAdmission` / `ModelRateState` under the account send lock before releasing the slot, returns `cooldown_persist_failed`, leaves independent accounts operational, and latches clean shutdown drain to return `StateUnavailable` (when a configured passthrough route shares that account, `health_path` also reports `"admission_error": "cooldown_persist_failed"` for that route while keeping both listeners running — running-loop health snapshot write errors log sanitized warnings so the previous snapshot ages out until storage recovers, while startup and clean-stop `"stopping"` publication remain enforced — and shared HTTP passthrough routes on the affected account return HTTP `503` `{"error":{"code":"cooldown_persist_failed"}}` with zero upstream requests and an outbox `RequestRecord` marking `refused: "cooldown_persist_failed"`, `usage: null`; `passthrough.health_path` requires non-empty `passthrough.routes`). Independently of wire frame emission and receipt durability, `symbiotic-harness run` exits `0` **only** for `ServerFrame::Completed` with `status` `"success"` or `"end_turn"` (and exits non-zero for `status == "cancelled"` or `ServerFrame::Error`). Clean gateway shutdown (`SIGTERM`/`SIGINT`) drains active invocations and waits for the outbox writer (`outbox.flush().await`). Background delivery to `symbiotic-core-service` proceeds asynchronously in `Records::run()` ([Request records and the quota gate](#request-records-and-the-quota-gate)).

#### Receipt Lookup and Reconciliation

Authoritative inputs before querying any store:
- **Operation / run key (`RUN_ID` = recorded `job_id`, used with Procedure A):** set `RUN_ID` to the recorded `RequestRecord.job_id` across whichever transport originated the attempt:
  - *Direct native CLI:* the `RUN_ID` passed via `--run-id` / `x-symbiotic-run` (from Step 12), or the validated `x-symbiotic-machine` / default `local-worker` fallback (candidate filtering only) when `--run-id` was omitted and no exact `request_id` was captured.
  - *Spaceport-forwarded native CLI:* the control-plane run identity forwarded by `spaceport-control` replacing worker-supplied `x-symbiotic-run` (retrieved from your external `spaceport` deployment audit/run record). **Procedure A** for Spaceport-forwarded calls depends on that external Spaceport deployment recording and exposing the control-forwarded `x-symbiotic-run` value in operator-accessible run/audit records; if your deployment does not expose that run ID, Procedure A cannot be used after an uncertain result lacking a `request_id` (only **Procedure B** applies when a diagnostic emits `request_id=cli-<uuid>`).
  - *HTTP passthrough owner socket:* the caller's `x-symbiotic-request-id` trimmed after its final `-` (or full value when hyphenless; note a single leading hyphen such as caller ID `-retry` records an empty `job_id` `""`), or the gateway-generated `local-<uuid>` trimmed after its final `-`. Obtain a generated `local-<uuid>` from the `request_id` field of Gateway's `model_request` tracing span on the **`info`-level `"request completed"`** log event (requires `info` logging in `log` / `SYMBIOTIC_LOG` with span fields preserved); callers that need a guaranteed pre-dispatch key without depending on Gateway `info` logs must supply and retain their own `x-symbiotic-request-id` before dispatch. Worked generated example: attempt 1 `request_id = "local-550e8400-e29b-41d4-a716-446655440000"`, retry 2 `request_id = "local-550e8400-e29b-41d4-a716-446655440000.2"`, shared operation `job_id` (`RUN_ID`) = `"local-550e8400-e29b-41d4-a716"`.
  - *HTTP passthrough forwarder socket:* the `<identity>` prefix stripped before `-<32-hex-uuid>`.
  - *Owner-socket `.<n>` / caller-ID collision warning ([#234](https://github.com/symbiotic-build/symbiotic-foundation/issues/234)):* Because owner-socket `job_id` strips only after the final `-` (keeping hyphenless IDs unchanged), standalone caller ID `ticket.2` records `job_id = "ticket.2"` (NOT `"ticket"`, so **Procedure A** with `RUN_ID=ticket` omits standalone `ticket.2`), whereas retry 2 of caller ID `ticket` records `request_id = "ticket.2"` with `job_id = "ticket"`. Conversely, distinct caller IDs sharing a hyphen prefix (such as `ticket-east` and `ticket-west`, or `-retry` and `-retry.2` which both record `job_id = ""`) share the same `job_id`. Therefore, **Procedure A** on owner-socket requests returns **candidate rows** sharing that `job_id`, which operators must attribute using exact base `request_id`, retry `.<n>` IDs, and corroborating caller/provider records; in **Procedure B**, if an earlier retry claimed `<base>.<n>` in Core (e.g., retry 2 of `ticket` claiming `ticket.2` before a literal caller ID `ticket.2`), Core rejects the colliding caller-ID receipt with `request_id_conflict` and Gateway deletes the conflicting outbox row so exact lookup returns only the earlier retry. Whenever a recovered `request_id` ends in `.<n>` or corroborating caller/provider records (account, model, timestamp, status, usage/cost) cannot distinguish overlapping attempts, keep attribution **uncertain**.
- **Exact attempt key (`REQUEST_ID` = recorded `request_id`, used with Procedure B):** whenever you have an exact attempt `request_id`, use **Procedure B** (with `REQUEST_ID`, never passing it as `RUN_ID` to Procedure A). For direct native protocol clients that omit `x-symbiotic-run` and capture `ServerFrame::Started.run_id` (`cli-<uuid>`), that captured `Started.run_id` is the receipt's exact `request_id` for **Procedure B** (note the bundled `symbiotic-harness` CLI returns terminal errors without surfacing `Started.run_id`). Other exact `REQUEST_ID` inputs are a native CLI diagnostic emitting `request_id=cli-<uuid>`, an HTTP passthrough owner-socket `x-symbiotic-request-id` / generated `local-<uuid>` (or retry `.<n>`), or a forwarder-socket `<identity>-<32-hex-uuid>` (or retry `.<n>`). Use **Procedure A** with `RUN_ID` (`job_id`) only when you want all candidate attempts of a run or have no exact `request_id`.
- **Usage vs Claude reported cost:** For `claude-print`, Gateway forwards Claude's top-level `total_cost_usd` on the live `ServerFrame::Completed` reply (`UsageReport.reported_cost_usd`), while durable `RequestRecord.usage` in `outbox.sqlite`/Core persists only the nested provider `usage` object and normalized token counters (`input_tokens`, `cached_input_tokens`, `cache_write_tokens`, `output_tokens`, `reasoning_tokens`) — not `total_cost_usd`. After a lost reply, recover token usage from `outbox.sqlite`/Core and recover dollar spend from provider billing when it can attribute spend to the attempt (otherwise the dollar amount remains unknown; Core sums token and request counts rather than USD pricing).
- **Target gateway & Core instance paths:** set `GATEWAY_STATE_DIR` to the affected gateway instance's configured `state_dir` (outbox path `"$GATEWAY_STATE_DIR/outbox.sqlite"`, `/var/lib/symbiotic-gateway/state` in the single-instance example above) for **pending-only Step 1 queries** (no `CORE_STATE_DIR` is needed for pending-only inspection; Procedure A Step 1 also requires `OUTBOX_SNAPSHOT`). Set `CORE_STATE_DIR` to the Core state directory serving that gateway's configured `core_socket_path` (`/var/lib/symbiotic-core` in the example above) when proceeding to **Step 2 Core pagination**. Never rely on hardcoded defaults when multiple gateway/Core instances coexist; each step fails fast if its required variable is unset or its backing path does not exist.

##### Procedure A — Operation / `job_id` lookup (all attempts of a run)

Set `RUN_ID` to the recorded `job_id` for the target transport (direct native CLI `--run-id`/`x-symbiotic-run` or machine fallback, Spaceport control run ID, HTTP owner socket trimmed/full `x-symbiotic-request-id` or trimmed `local-<uuid>`, or HTTP forwarder `<identity>`). For owner-socket requests with a single leading hyphen (such as `-retry`), `export RUN_ID=""` is valid (the Step 1/Step 2 guards use `${RUN_ID?}` to reject unset `RUN_ID` while permitting empty string); because every such request shares `job_id == ""`, filter the printed rows by their base `request_id` (e.g. `-retry`) and numbered retries (`-retry.2`, `-retry.3`, ...).

1. **Print and retain one full pending snapshot from `"$GATEWAY_STATE_DIR/outbox.sqlite"` first (as `symbiotic`; requires only `RUN_ID`, `GATEWAY_STATE_DIR`, and `OUTBOX_SNAPSHOT`):** bind `"$RUN_ID"` cleanly (`WHERE json_extract(record, '$.job_id') = ?`), print each pending receipt to `stdout` as `<request_id> {"source": "pending:seq=<seq>", "record": <full RequestRecord JSON>}` followed by `snapshot_saved: <path> (<N> pending row(s))`, and write `"$OUTBOX_SNAPSHOT"` as a single JSON object keyed by `request_id` (`{"<request_id>": {"source": "pending:seq=<seq>", "record": <full RequestRecord JSON>}}`) before contacting Core. If Step 14 exited non-zero under `set -eu` or Core is down/slow, full pending receipt details remain printed and saved on disk.

<!-- recovery-script:procedure-a-step-1 -->
```sh
# Requires RUN_ID, GATEWAY_STATE_DIR, and OUTBOX_SNAPSHOT (CORE_STATE_DIR not required here).
# Set RUN_ID to the recorded job_id (empty RUN_ID="" is valid for leading-hyphen caller IDs):
# export RUN_ID='<recorded-job_id>'
# export GATEWAY_STATE_DIR='/path/to/affected-gateway/state'   # e.g. /var/lib/symbiotic-gateway/state
# export OUTBOX_SNAPSHOT="$(mktemp)"
set -eu
: "${RUN_ID?set RUN_ID to the recorded job_id (empty RUN_ID='' is valid for leading-hyphen owner-socket IDs)}"
: "${GATEWAY_STATE_DIR:?set GATEWAY_STATE_DIR to the affected gateway state_dir}"
: "${OUTBOX_SNAPSHOT:?set OUTBOX_SNAPSHOT to a writable snapshot file path}"
python3 - "$RUN_ID" "$GATEWAY_STATE_DIR" "$OUTBOX_SNAPSHOT" <<'PY'
import json, os, sqlite3, sys

run_id, gw_state_dir, snapshot_path = sys.argv[1], sys.argv[2], sys.argv[3]
outbox_path = os.path.join(gw_state_dir, "outbox.sqlite")
if not os.path.isfile(outbox_path):
    print(f"error: outbox database not found at {outbox_path}", file=sys.stderr)
    sys.exit(2)

conn = sqlite3.connect(outbox_path)
rows = conn.execute(
    "SELECT seq, request_id, record "
    "FROM outbox WHERE json_extract(record, '$.job_id') = ? ORDER BY seq",
    (run_id,),
).fetchall()
snapshot = {}
for seq, req_id, raw in rows:
    entry = {"source": f"pending:seq={seq}", "record": json.loads(raw)}
    snapshot[req_id] = entry
    print(req_id, json.dumps(entry))

with open(snapshot_path, "w", encoding="utf-8") as fh:
    json.dump(snapshot, fh)
print(f"snapshot_saved: {snapshot_path} ({len(snapshot)} pending row(s))")
PY
```
<!-- /recovery-script:procedure-a-step-1 -->

2. **Load `"$OUTBOX_SNAPSHOT"` from Step 1, paginate Core `events.since` with bounded subprocess timeout, and deduplicate by `request_id` (as `symbiotic`; requires `RUN_ID`, `OUTBOX_SNAPSHOT`, and `CORE_STATE_DIR`):** read Step 1's saved JSON snapshot object from `"$OUTBOX_SNAPSHOT"`, then paginate [`events.since`](../symbiotic-core-service/README.md#eventssince) against `"$CORE_STATE_DIR"` from `"after": 0` through `"events": []` with a bounded per-call timeout (`15s` in the script below so Core startup backups or outages fail explicitly instead of hanging indefinitely), matching `kind == "model.request"` and `payload.job_id == "$RUN_ID"` and advancing `"after"` to `"last_seq"` (by design in PR `#232`, infrequent manual incident recovery scans `events.since` from sequence `0` rather than adding new indexed Core query APIs; indexed `job_id`/`request_id` queries remain a future Core enhancement). If `symbiotic-core` times out, exits non-zero, or returns invalid JSON, the script prints an explicit `INCOMPLETE:` error to `stderr` noting that Step 1's pending outbox snapshot remains valid while Core's delivered records remain unchecked, and exits `2` without discarding Step 1's output; on clean completion through `"events": []`, it deduplicates Core records over Step 1's pending snapshot by `request_id` and prints the complete sorted set.

<!-- recovery-script:procedure-a-step-2 -->
```sh
# Uses the same RUN_ID and OUTBOX_SNAPSHOT from step 1, plus the matching CORE_STATE_DIR:
# export CORE_STATE_DIR='/path/to/matching-core-state'   # e.g. /var/lib/symbiotic-core
set -eu
: "${RUN_ID?set RUN_ID to the recorded job_id (empty RUN_ID='' is valid for leading-hyphen owner-socket IDs)}"
: "${OUTBOX_SNAPSHOT:?set OUTBOX_SNAPSHOT to the Step 1 pending snapshot path}"
: "${CORE_STATE_DIR:?set CORE_STATE_DIR to the Core state dir serving the configured core_socket_path}"
python3 - "$RUN_ID" "$OUTBOX_SNAPSHOT" "$CORE_STATE_DIR" <<'PY'
import json, os, subprocess, sys

run_id, snapshot_path, core_state_dir = sys.argv[1], sys.argv[2], sys.argv[3]
with open(snapshot_path, "r", encoding="utf-8") as fh:
    seen = json.load(fh)
pending_count = len(seen)

if not os.path.isdir(core_state_dir):
    print(
        f"INCOMPLETE: Core state directory not found at {core_state_dir}; "
        f"Core delivered records remain unchecked while {pending_count} pending outbox receipt(s) in {snapshot_path} remain valid",
        file=sys.stderr,
    )
    sys.exit(2)

after = 0
while True:
    try:
        res = subprocess.run(
            [
                "symbiotic-core",
                "--state",
                core_state_dir,
                "events.since",
                json.dumps({"after": after, "limit": 1000}),
            ],
            capture_output=True,
            text=True,
            timeout=15,
            check=True,
        )
        page = json.loads(res.stdout)
    except subprocess.TimeoutExpired:
        print(
            f"INCOMPLETE: timed out querying Core ({core_state_dir}) at after={after}; "
            f"Core delivered records remain unchecked while {pending_count} pending outbox receipt(s) in {snapshot_path} remain valid",
            file=sys.stderr,
        )
        sys.exit(2)
    except (OSError, subprocess.CalledProcessError, json.JSONDecodeError) as exc:
        detail = exc.stderr.strip() if isinstance(exc, subprocess.CalledProcessError) and exc.stderr else str(exc)
        print(
            f"INCOMPLETE: Core query failed ({core_state_dir}) at after={after}: {detail}; "
            f"Core delivered records remain unchecked while {pending_count} pending outbox receipt(s) in {snapshot_path} remain valid",
            file=sys.stderr,
        )
        sys.exit(2)

    events = page.get("events", [])
    if not events:
        break
    for ev in events:
        if ev.get("kind") == "model.request":
            payload = ev.get("payload", {})
            if payload.get("job_id") == run_id:
                seen[payload["request_id"]] = {"source": "core", "record": payload}
    after = page["last_seq"]

for req_id, entry in sorted(seen.items()):
    print(req_id, json.dumps(entry))
PY
```
<!-- /recovery-script:procedure-a-step-2 -->

##### Procedure B — Exact-attempt lookup by `request_id` (any known exact attempt `request_id`)

Use **Procedure B** whenever you already have an exact attempt `request_id` from **any** gateway transport: a native CLI diagnostic (`receipt_persist_failed` or `cooldown_persist_failed` supplying `request_id=cli-<uuid>`), a direct native protocol client's captured `ServerFrame::Started.run_id` (`cli-<uuid>`) when `x-symbiotic-run` was omitted, an HTTP passthrough owner-socket request (`x-symbiotic-request-id`, generated `local-<uuid>` e.g. `local-550e8400-e29b-41d4-a716-446655440000`, or retry `.<n>` such as `local-550e8400-e29b-41d4-a716-446655440000.2`), or a forwarder-socket attempt (`<identity>-<32-hex-uuid>` or retry `.<n>`). Bundled `symbiotic-harness` CLI runs without `--run-id` do not surface `Started.run_id` on terminal errors, so ordinary native `invocation_timed_out` (with committed accounting), `driver_failed`, or stream disconnects without a diagnostic `request_id` must use **Procedure A** with `RUN_ID` (or the control-forwarded run identity over Spaceport — requiring the external Spaceport deployment to retain and expose that control-forwarded `x-symbiotic-run` value; if neither a reconcilable run identity nor `request_id=cli-<uuid>` is available, keep the outcome **uncertain** and inspect workspace and provider state before repeating paid work).

1. **Query pending `"$GATEWAY_STATE_DIR/outbox.sqlite"` by `request_id` first (as `symbiotic`; requires only `REQUEST_ID` and `GATEWAY_STATE_DIR`):** verify `"$GATEWAY_STATE_DIR/outbox.sqlite"` exists and bind `REQUEST_ID` directly in `WHERE request_id = ?`; if a row is returned, stop here and do not proceed to step 2 (expected result: prints `pending: <seq> <request_id> <json>` if un-delivered, or nothing if absent).

<!-- recovery-script:procedure-b-step-1 -->
```sh
# REQUEST_ID='<exact-attempt-request_id>'  # e.g. cli-<uuid>, local-<uuid>(.n), caller x-symbiotic-request-id(.n), or <identity>-<32hex>(.n)
# GATEWAY_STATE_DIR='/path/to/affected-gateway/state'
set -eu
: "${REQUEST_ID:?set REQUEST_ID to the exact attempt request_id}"
: "${GATEWAY_STATE_DIR:?set GATEWAY_STATE_DIR to the affected gateway state_dir}"
python3 - "$REQUEST_ID" "$GATEWAY_STATE_DIR" <<'PY'
import os, sqlite3, sys

req_id, gw_state_dir = sys.argv[1], sys.argv[2]
outbox_path = os.path.join(gw_state_dir, "outbox.sqlite")
if not os.path.isfile(outbox_path):
    print(f"error: outbox database not found at {outbox_path}", file=sys.stderr)
    sys.exit(2)

conn = sqlite3.connect(outbox_path)
row = conn.execute(
    "SELECT seq, request_id, record FROM outbox WHERE request_id = ?",
    (req_id,),
).fetchone()
if row is not None:
    print("pending:", row[0], row[1], row[2])
PY
```
<!-- /recovery-script:procedure-b-step-1 -->

2. **If step 1 returned nothing, paginate Core `events.since` from `"after": 0` (as `symbiotic`; requires `REQUEST_ID` and `CORE_STATE_DIR`):** query `"$CORE_STATE_DIR"` with a bounded per-call timeout (`15s`), advancing `"after"` to `"last_seq"` until `kind == "model.request"` with `payload.request_id == "$REQUEST_ID"` is matched or `"events": []` is reached (expected result: prints `delivered: <json>` and exits `0` if found, prints `not_found:` and exits `1` only after a complete scan reaches `"events": []`, or prints `INCOMPLETE:` to `stderr` and exits `2` if Core times out or fails).

<!-- recovery-script:procedure-b-step-2 -->
```sh
# Run only if step 1 printed no pending row (same REQUEST_ID, plus matching CORE_STATE_DIR):
set -eu
: "${REQUEST_ID:?set REQUEST_ID to the exact attempt request_id}"
: "${CORE_STATE_DIR:?set CORE_STATE_DIR to the Core state dir serving the configured core_socket_path}"
python3 - "$REQUEST_ID" "$CORE_STATE_DIR" <<'PY'
import json, os, subprocess, sys

req_id, core_state_dir = sys.argv[1], sys.argv[2]
if not os.path.isdir(core_state_dir):
    print(f"INCOMPLETE: Core state directory not found at {core_state_dir}", file=sys.stderr)
    sys.exit(2)

after = 0
while True:
    try:
        res = subprocess.run(
            [
                "symbiotic-core",
                "--state",
                core_state_dir,
                "events.since",
                json.dumps({"after": after, "limit": 1000}),
            ],
            capture_output=True,
            text=True,
            timeout=15,
            check=True,
        )
        page = json.loads(res.stdout)
    except subprocess.TimeoutExpired:
        print(f"INCOMPLETE: timed out querying Core ({core_state_dir}) at after={after}", file=sys.stderr)
        sys.exit(2)
    except (OSError, subprocess.CalledProcessError, json.JSONDecodeError) as exc:
        detail = exc.stderr.strip() if isinstance(exc, subprocess.CalledProcessError) and exc.stderr else str(exc)
        print(f"INCOMPLETE: Core query failed ({core_state_dir}) at after={after}: {detail}", file=sys.stderr)
        sys.exit(2)

    events = page.get("events", [])
    for ev in events:
        if ev.get("kind") == "model.request" and ev.get("payload", {}).get("request_id") == req_id:
            print("delivered:", json.dumps(ev["payload"]))
            sys.exit(0)
    if not events:
        print("not_found:", req_id)
        sys.exit(1)
    after = page["last_seq"]
PY
```
<!-- /recovery-script:procedure-b-step-2 -->

- **No matches in either store:** only after **both** the pending `outbox.sqlite` query (**Procedure A** step 1 / **Procedure B** step 1) and a **complete** Core `events.since` scan reaching `"events": []` (**Procedure A** step 2 / **Procedure B** step 2 exiting `0`/`1`, not `2` `INCOMPLETE`) find no matching record, treat the attempt as **uncertain** and inspect workspace and provider state before repeating paid work (unless a diagnostic on `receipt_persist_failed` establishes a pre-launch failure before spawning a CLI child; see [Recovery actions](#naming-conventions-failure-modes-and-acceptance-evidence)). If Step 2 exits `2` (`INCOMPLETE`), Core's delivered records remain unchecked; retain any pending outbox receipts printed in Step 1 and re-run Step 2 once Core recovers.
- **Recovering attempts missing usage (`requests.without_usage`):** timed-out invocations (`invocation_timed_out`, `status: 504`) **retain** any decoded provider usage captured before the deadline (verified by [`cli::tests::gateway_cli_emits_invocation_timed_out_and_preserves_usage`](src/cli/mod.rs#L3121-L3216)); those receipts keep that captured usage in `usage` and do **not** appear under `requests.without_usage`. Gateway commits a non-refusal `RequestRecord` with `usage: null` — causing Core's daily [`reconcile`](../symbiotic-core-service/README.md#reconcile) to fail (`passed: false`) under `requests.without_usage` — **only** when a timed-out, interrupted, or completed driver turn captured **no** decoded provider usage (note also that empty CLI usage maps to `usage: null` rather than zeros). Because Core exposes no command to retroactively patch or settle unknown usage on a recorded `request_id`, retain `request_id`, `job_id`, `account`, provider billing/activity logs, and any workspace diff for operator review.

For Spaceport hops on Linux, provision `cli.socket_path` in a **`02750`**
(setgid) group-shared directory whenever the directory's group differs from the
gateway process's primary/effective group (plain `0750` works only when the
socket already inherits the parent directory's GID, e.g. matching primary
groups; see [`src/server.rs`](src/server.rs#L60-L73), which rejects GID
mismatches at bind time with `StateUnavailable`). Enable `group_readable:
true`, point `spaceport-control`'s `harness_upstream` at that socket, and point
workers at `/run/spaceport/harness/harness.sock` (`spaceport-agent`
`harness_socket`).

### Naming Conventions, Failure Modes, and Acceptance Evidence

- **Conventions (casing, word order, and affixes):**
  - Configuration keys, wire frame JSON fields, wire `type` tags, and public
    error/reason codes use `snake_case`; CLI `driver` values and flags use
    `kebab-case` (`agy-acp`, `agy-print`, `claude-print`, `codex-exec`,
    `--allow-shell`, `--mode mcp-bridge`).
  - Public diagnostic codes follow four fixed forms:
    - `<subject>_<state>` for admission, lifecycle, ingress-validation, and I/O
      failures (subject noun leads: `family_not_configured`,
      `account_unavailable`, `quota_exhausted`, `gateway_stopping`,
      `driver_failed`, `invocation_timed_out`, `io_timeout`,
      `receipt_persist_failed`, `cooldown_persist_failed`, `worker_mcp_timeout`,
      `route_not_found`, `harness_method_unsupported`,
      `machine_identity_invalid`, `run_identity_invalid`).
    - `unsupported_<feature>` when a configured account set cannot satisfy an
      optional capability (`unsupported_mode`, `unsupported_json_schema`).
    - `invalid_<noun>` when structured caller request payloads fail validation
      (`invalid_input`), and JSON-RPC `-32000` `tool_<direction>_too_large` for
      frame-budgeted MCP request/reply truncation.
    - `<boundary>_too_many_pending_<unit>` for bounded concurrency overload
      rejections: `mcp_too_many_pending_calls` (Gateway `McpRelay` admission
      gate, HTTP `429`, [`src/cli/mcp_relay.rs`](src/cli/mcp_relay.rs)) and
      `worker_too_many_pending_mcp_calls` (worker `HarnessClient` pre-spawn
      admission gate, `ClientFrame::McpResponse { status: 429 }` JSON-RPC
      `-32000`,
      [`../symbiotic-harness/src/lib.rs`](../symbiotic-harness/src/lib.rs)).
- **Recovery actions:**
  - `receipt_persist_failed`:
    - **Pre-dispatch refusal (`dispatch refused (...)`):** Gateway refused the
      invocation before starting provider CLI or tool work (for example on
      `quota_exhausted`), and writing the refusal record (`request_id` is
      included in the error message) to `outbox.sqlite` failed; no provider
      activity occurred for that `request_id` — fix `outbox.sqlite` storage
      before retrying.
    - **Combined receipt and cooldown write failure (`durable outbox persistence failed` together with `durable cooldown persistence also failed for account ...` or `and durable cooldown persistence failed for account ...`):**
      both `outbox.sqlite` receipt persistence and `state_dir/queue.sqlite`
      cooldown persistence failed (for example on a full filesystem), on either
      the completed-outcome path (`provider completed request_id=... but durable outbox persistence failed; durable cooldown persistence also failed for account ...`)
      or the driver-error path (`...; durable outbox persistence failed for request_id=... and durable cooldown persistence failed for account ...`).
      In **every** combined-failure case (even when the accompanying driver
      diagnostic confirms a local pre-launch failure before child spawn, such as
      `agy-print` failing to write its temporary schema file), the cooldown write
      failure latches admission halted for that account until gateway restart:
      **unconditionally** repair both `outbox.sqlite` and `queue.sqlite`
      storage, keep the affected account out of service through its intended
      cooldown deadline (`cooldown_until` in `health_path` output when published
      by a shared passthrough route, or `failure_time + cooldown_secs`; keep it
      out of service if the deadline cannot be established, because restarting
      clears the in-memory `CooldownGuard` deadline), and **restart the
      gateway** once ready to re-enable it. Separately, for provider
      reconciliation only, inspect the accompanying
      diagnostic: if it does not confirm a local pre-launch failure before child
      spawn, reconcile (`outbox.sqlite` / Core `events.since` by `REQUEST_ID` or
      `RUN_ID`, plus workspace and provider logs/billing).
    - **Non-refusal outbox commit failure (all other `receipt_persist_failed`
      messages):** committing the `RequestRecord` (with `request_id` in the
      error message) to `outbox.sqlite` failed. Inspect the accompanying
      diagnostic in the message first: if it establishes a local pre-launch
      preparation failure before child spawn (such as `agy-print` failing to
      write its temporary schema file), no provider CLI ran; otherwise treat
      the outcome as uncertain and reconcile (`outbox.sqlite` / Core
      `events.since` by `REQUEST_ID` or `RUN_ID`, plus workspace and provider
      logs/billing) before retrying.
  - `cooldown_persist_failed`:
    - **Pre-dispatch refusal (`dispatch refused:`):** Gateway refused the
      request before starting provider CLI or tool work because durable
      cooldown persistence failed on an earlier invocation for that account
      (when a configured passthrough route shares that account, shared HTTP
      passthrough routes also return HTTP `503`
      `{"error":{"code":"cooldown_persist_failed"}}` without contacting upstream,
      and `health_path` marks only that affected route with
      `"admission_error": "cooldown_persist_failed"`, while independent accounts
      keep running); keep the affected account out of service through its
      intended cooldown deadline (`cooldown_until` in `health_path` output or
      `failure_time + cooldown_secs`; keep out of service if unknown, as
      restarting clears in-memory cooldown state if `queue.sqlite` holds no
      active deadline), repair `state_dir/queue.sqlite` storage, and restart
      gateway before re-enabling that account.
    - **Failed-invocation cooldown write failure (all other
      `cooldown_persist_failed` messages):** the `RequestRecord` committed to
      `outbox.sqlite` with `request_id` reported in the error message, and
      persisting the account cooldown to `state_dir/queue.sqlite` failed (after
      either a dispatched provider failure or a local pre-launch failure such as
      `agy-print` failing to write its temporary schema file); subsequent
      admission for that affected account across native CLI and shared HTTP
      passthrough routes is halted (with `"admission_error":
      "cooldown_persist_failed"` and `cooldown_until` published on
      `health_path` when a configured passthrough route shares that account,
      while independent accounts and active listeners remain up). Unconditionally
      repair `state_dir/queue.sqlite` storage, keep the affected account out of
      service (e.g. disabled or unrouted) through the `cooldown_until` deadline
      in `health_path` output or calculated from `failure_time + cooldown_secs`
      (keep it out of service if you cannot establish that deadline, because
      **restarting gateway** clears in-memory admission state and can otherwise
      reopen the account early if `queue.sqlite` holds no active deadline), and
      inspect the accompanying driver diagnostic to decide whether
      workspace/provider reconciliation for `request_id` is also needed before
      re-enabling.
  - `account_unavailable`: temporary busy or cooldown refusal; retry with backoff.
  - `family_not_configured`, `unsupported_mode`, `unsupported_json_schema`,
    `invalid_input`: permanent for the current config/request; fix gateway config
    or caller arguments before retrying.
  - `quota_exhausted`: wait for the provider window reset, route via an
    authorized alternate account, or grant an exhaustion allowance in Core using
    `symbiotic-core` (run as the `symbiotic` Core service user, setting
    `CORE_STATE_DIR` to the Core state directory serving the gateway's
    `core_socket_path` — `/var/lib/symbiotic-core` in the single-instance example
    above; CLI subcommands take arguments-only JSON, without an outer
    `{"call":...,"args":...}` wrapper):
    1. Take the complete configured account identifier `<tenant>/<id>` (for
       example `default/codex-1` or `research/codex-1`, from your pending
       `outbox.sqlite` query `json_extract(record, '$.account')` or Core
       `model.request` event; do **not** assume `default/` for non-default
       tenants) and inspect the returned `budgets` array via
       [`budget.get`](../symbiotic-core-service/README.md#budgetget) for every
       `codex.*` entry whose `"state": "exhausted"` and
       `"over_limit_allowed": false`, checking its `"reading.resets_at"`
       against current UTC time **before** selecting or answering any decision.
       (`AccountGate::closed` in [`records.rs`](src/records.rs#L264-L280)
       already reopens any window whose `reading.resets_at <= now` as
       `window_reset` — only consider windows whose `"reading.resets_at"` is
       absent or still in the future, then copy its `open_decision_ids`
       `-exhausted-` ID `budget-<account>-<name>-exhausted-<n>` — do **not**
       select a `-warning-` decision):

       ```sh
       CORE_STATE_DIR='/path/to/matching-core-state'   # e.g. /var/lib/symbiotic-core
       date -u +"%Y-%m-%dT%H:%M:%SZ"
       symbiotic-core --state "$CORE_STATE_DIR" budget.get '{"account":"<tenant>/<id>"}'
       ```

    2. Answer that copied `-exhausted-` decision ID **only** for a window whose
       `"reading.resets_at"` is absent or still in the future (`> now` UTC),
       with `revision: 1` and `"optionId": "allow_over_limit"` via
       [`decision.answer`](../symbiotic-core-service/README.md#decisionanswer)
       ([`budgets.rs`](../../crates/symbiotic-core-service/src/budgets.rs#L304))
       (do **not** authorize `allow_over_limit` on a stale exhausted window
       whose `reading.resets_at` has already passed; wait for a fresh reading /
       gateway refresh instead):

       ```sh
       symbiotic-core --state "$CORE_STATE_DIR" decision.answer '{"decision_id":"budget-<account>-<name>-exhausted-<n>","revision":1,"answer":{"kind":"option","optionId":"allow_over_limit"},"answered_by":{"id":"operator","kind":"human","displayName":"Operator"}}'
       ```

    3. Re-run `budget.get` for that same complete `"<tenant>/<id>"` account
       and inspect **every** element in `budgets` whose `"name"` starts with
       `"codex."` (`AccountGate::closed` in
       [`records.rs`](src/records.rs#L264-L313) keeps the account closed
       whenever **any** `codex.*` window stays exhausted without an active
       allowance whose `"reading.resets_at"` is absent or still in the future).
       An allowance answers only that single window: confirm
       `"over_limit_allowed": true` on the window you answered, and verify
       whether any sibling `codex.*` entry still shows `"state": "exhausted"`,
       `"over_limit_allowed": false`, **and** a `"reading.resets_at"` that is
       absent or still in the future (`> now` UTC). If another unelapsed
       `codex.*` window remains exhausted with a `-exhausted-` ID in its
       `open_decision_ids`, either answer that window's decision too (repeat
       step 2), wait for its window reset, or route via an alternate account
       (if no `-exhausted-` decision remains open — e.g. already answered
       `keep_refusing` — wait for window reset or route via another account;
       cannot be cleared by editing gateway route config). Note the distinction
       between Gateway's reset check and Core's stored flag: Gateway's
       `AccountGate::closed` ([`records.rs`](src/records.rs#L264-L280)) treats a
       window whose `reading.resets_at <= now` as reopened (`window_reset`) and
       no longer honors an `allow_over_limit` answer once that window resets,
       whereas Core's stored `"over_limit_allowed"` field
       ([`budgets.rs`](../../crates/symbiotic-core-service/src/budgets.rs#L8-L69))
       is cleared only when a fresh `<90%` (`open`) reading arrives and stays
       preserved across `exhausted`/`warning` readings — so `budget.get` can
       still display `"over_limit_allowed": true` after `resets_at` passes
       until a fresh `<90%` reading is delivered to Core.
    4. Expect cached refusals until a refreshed reading lands: while a gate is
       closed, `symbiotic-gateway` enforces a minimum **10 s interval** between
       eligible request-driven `budget.get` lookups (each lookup has up to a 2 s
       timeout, and a failed refresh logs `budget_refresh_failed` and begins
       another 10 s interval). The gateway applies the new allowance only after a
       successful `budget.get` lookup or a `Records` delivery response carries
       the updated budget.
  - `gateway_stopping`: emitted **only** for pre-dispatch refusals while the
    listener is shutting down (no CLI child or tool work started); wait for the
    replacement listener before resubmitting.
  - `driver_failed` (including post-dispatch shutdown cancellation
    `cancelled_during_gateway_shutdown`), `invocation_timed_out`, premature stream
    EOF, and `McpRelay` 120s tool timeout (`HTTP 504` `worker_mcp_timeout`
    returned to native CLI): **uncertain work** — provider usage or workspace
    tool effects may already have occurred without same-attempt replay recovery;
    inspect workspace state and run **outbox-first lookup**
    ([Receipt Lookup and Reconciliation](#receipt-lookup-and-reconciliation) —
    use **Procedure B** with `REQUEST_ID` whenever an exact `request_id` is
    available from a diagnostic `request_id=cli-<uuid>` or a direct protocol
    client's captured `ServerFrame::Started.run_id` when `x-symbiotic-run` was
    omitted; otherwise use **Procedure A** with `RUN_ID` or the control-forwarded
    run identity over Spaceport — note that **Procedure A** over Spaceport
    requires the external Spaceport deployment to retain and expose the
    control-forwarded `x-symbiotic-run` value, and if an operator has neither a
    reconcilable run identity nor `request_id=cli-<uuid>`, keep the outcome
    **uncertain** and inspect workspace and provider state before repeating paid
    work) before starting a new invocation. Note that while
    Core is unavailable, only pending `outbox.sqlite` rows (**Procedure A**
    step 1 / **Procedure B** step 1) can be inspected, and already-delivered
    records in Core remain unchecked until Core recovers.
    (`POST /agent/streams/harness` opens the response stream with HTTP `200`
    `application/x-ndjson`; the optional `timeout_secs` deadline starts **after
    admission** and bounds driver execution, emitting a terminal
    `{"type":"error","code":"invocation_timed_out",...}` NDJSON frame on the
    stream while writing `status: 504` on the `RequestRecord`.)
- **Verification matrix (executable `cargo test` selectors, linked to full deciding assertions):**
  - Wire codec (incl. deferred trailing-`\r` split-CRLF accounting at the `16 MiB` limit and `ClientFrame::McpResponse` HTTP `200` in `protocol::tests`, HTTP `429` in `full_duplex_harness_rejects_17th_concurrent_mcp_request_without_blocking_stream`, and worker HTTP `202` in `WorkerMcpServer::handle_rpc` ([`lib.rs`](../symbiotic-harness/src/lib.rs#L247-L252)) by code inspection), validation (incl. `null` schema refusal and `InvokeRequest::json_schema` per-driver missing-output and non-validation contract), pre-socket non-UTF-8 path & oversized-file admission (plus `#[cfg(target_os = "linux")]` real non-UTF-8 `--socket` + `--workspace` `read_file` round-trip verified on Linux CI), & `SIGINT` shell-group cleanup checks (`cargo test --locked -p symbiotic-harness`, also paired with `-p symbiotic-model`):
    [`ndjson::tests::accepts_exact_limit_line_with_intact_and_split_crlf`](../symbiotic-harness/src/ndjson.rs#L194-L228),
    [`protocol::tests::client_and_server_frames_match_wire_json_contract`](../symbiotic-harness/src/protocol.rs#L293-L446),
    [`protocol::tests::invoke_request_validation_rejects_flag_injection_and_invalid_bounds`](../symbiotic-harness/src/protocol.rs#L448-L484),
    [`harness_binary_rejects_oversized_files_and_null_schema_before_socket_connect`](../symbiotic-harness/tests/cli_admission.rs#L4-L100),
    [`harness_binary_sigint_kills_running_shell_process_group_before_exit`](../symbiotic-harness/tests/cli_admission.rs#L102-L290),
    [`harness_binary_accepts_non_utf8_paths_without_panicking_and_rejects_non_utf8_text_flags`](../symbiotic-harness/tests/cli_admission.rs#L292-L540).
  - Worker confinement, directory-form `write_file` refusal without overwriting regular files, checked UTF-8 workspace discovery (`non_utf8_filename` / `skipped_non_utf8_paths`), metadata fast-skip on oversized regular files plus bounded streaming `MAX_FILE_READ_BYTES + 1` reads for concurrently growing files (`read_file` / `edit_file` / `search_files`), strict `read_file` line & directory `path` bounds, `list_dir` JSON array filename encoding, bounded `serde_json` `search_files` encoding (eliminating newline/colon delimiter collisions & unterminated `\r` stripping) & overlapping multiline search, serialized atomic file replacement (`not_a_file` refusal on non-regular targets including named pipes), overlapping-edit rejection, 16 MiB bounded encoder & incremental `search_files` / `list_dir` frame/dir bounds, exact-200/201 search caps, strict shell timeout & queue-wait bounds, seeded scrubbing, FIFO group kill on timeout, & post-shell detached background child teardown (including children inheriting captured stdout/stderr pipes) (`cargo test --locked -p symbiotic-harness` and `--test encoder_bounds`; plus Linux-only `#[cfg(target_os = "linux")]` non-UTF-8 test on Linux CI):
    [`tests::workspace_jail_blocks_traversal_symlink_escape_and_invalid_paths`](../symbiotic-harness/src/lib.rs#L1642-L1665),
    [`tests::worker_mcp_server_exercises_all_tools`](../symbiotic-harness/src/lib.rs#L1667-L1775),
    [`tests::list_dir_encodes_newline_filenames_unambiguously`](../symbiotic-harness/src/lib.rs#L2615-L2698),
    [`tests::search_files_matches_multiline_literal_patterns_and_reports_start_line`](../symbiotic-harness/src/lib.rs#L2700-L2834),
    [`tests::search_files_encodes_newline_and_colon_paths_unambiguously`](../symbiotic-harness/src/lib.rs#L2836-L2983),
    [`tests::list_dir_and_search_files_report_non_utf8_filenames_explicitly`](../symbiotic-harness/src/lib.rs#L2985-L3072),
    [`tests::write_file_rejects_existing_named_pipe_without_replacing_it`](../symbiotic-harness/src/lib.rs#L3074-L3122),
    [`tests::bounded_workspace_reader_stops_at_2mib_plus_one_and_tools_reject_or_skip_oversized_files`](../symbiotic-harness/src/lib.rs#L3124-L3230),
    [`tests::run_command_kills_detached_background_child_after_shell_exit`](../symbiotic-harness/src/lib.rs#L3232-L3332),
    [`tests::write_file_rejects_directory_form_path_without_overwriting_existing_file`](../symbiotic-harness/src/lib.rs#L3334-L3368),
    [`tests::read_file_validates_line_bounds_through_tool_handler`](../symbiotic-harness/src/lib.rs#L2238-L2283),
    [`tests::directory_tools_reject_non_string_path_and_default_only_when_omitted`](../symbiotic-harness/src/lib.rs#L2285-L2367),
    [`tests::write_and_edit_file_replace_atomically_and_preserve_permissions`](../symbiotic-harness/src/lib.rs#L2369-L2495),
    [`tests::parallel_edits_on_same_file_preserve_both_mutations`](../symbiotic-harness/src/lib.rs#L2547-L2613),
    [`tests::edit_file_rejects_overlapping_target_ambiguity`](../symbiotic-harness/src/lib.rs#L2101-L2149),
    [`encode_ndjson_line_accepted_limit_stays_within_frame_plus_newline_bound`](../symbiotic-harness/tests/encoder_bounds.rs#L8-L59),
    [`encode_ndjson_line_overflow_stops_before_allocating_past_bound`](../symbiotic-harness/tests/encoder_bounds.rs#L61-L87),
    [`search_files_oversized_reply_stays_within_allocation_bound`](../symbiotic-harness/tests/encoder_bounds.rs#L89-L129),
    [`list_dir_oversized_directory_stops_within_allocation_bound`](../symbiotic-harness/tests/encoder_bounds.rs#L131-L171),
    [`tests::search_files_reports_incomplete_when_match_bound_reached`](../symbiotic-harness/src/lib.rs#L1777-L1849),
    [`tests::search_files_searches_regular_file_named_target_and_skips_excluded_dirs`](../symbiotic-harness/src/lib.rs#L1851-L1889),
    [`tests::search_files_aborts_early_when_reply_exceeds_frame_budget`](../symbiotic-harness/src/lib.rs#L2066-L2099),
    [`tests::search_files_bounds_large_directory_enumeration`](../symbiotic-harness/src/lib.rs#L2202-L2236),
    [`tests::parse_run_command_args_rejects_invalid_and_out_of_range_timeouts`](../symbiotic-harness/src/lib.rs#L2151-L2200),
    [`tests::run_command_caps_both_stdout_and_stderr_through_tool_handler`](../symbiotic-harness/src/lib.rs#L1891-L1916),
    [`tests::invoke_rejects_near_limit_request_after_attaching_default_mcp_tools_before_connect`](../symbiotic-harness/src/lib.rs#L1918-L1951),
    [`tests::run_command_scrubs_inherited_secrets_and_kills_process_group_on_timeout`](../symbiotic-harness/src/lib.rs#L1953-L1976)
    (spawns [`tests::scrub_and_pgroup_child_entrypoint`](../symbiotic-harness/src/lib.rs#L1978-L2064)),
    [`tests::run_command_timeout_bounds_shell_lock_wait_without_spawning`](../symbiotic-harness/src/lib.rs#L2497-L2545).
  - Gateway config, `health_path` route requirement, `x-symbiotic-machine` / `x-symbiotic-run` header validation (plus schema-free `agy-print` plain-text `status: "success"` completion), silent-socket & stalled initial upload `io_timeout` (deterministically keeping active sibling HTTP/2 streams alive across flow-controlled 160 KiB reply drain until HTTP/2 stream completion, while HTTP/2 `GOAWAY` / `graceful_shutdown()` is verified by code inspection in [`cli/mod.rs`](src/cli/mod.rs#L913-L970)), post-dispatch malformed frame cancellation (`protocol_error`, `status: 400`), pre-launch disconnect guard avoiding Codex child launches during delayed Core `budget.get`, shared-account policy, Claude `--json-schema` launch-boundary delivery, `>64 KiB` `invalid_input` refusal, Claude missing/raw-`null`/fenced-`null` completion returning `structured_output: None`, `agy-print` schema-present fenced `{"ok":true}` fallback extraction (`status: "success"`, `structured_output: Some({"ok": true})`), & `agy-print` schema-present raw-`null`/fenced-`null` returning `driver_failed` (stand-in socket fixture verified, live CLIs unverified; stored `502` receipt status on `driver_failed` in [`cli/mod.rs`](src/cli/mod.rs#L1588-L1599) & [`cli/mod.rs`](src/cli/mod.rs#L1707-L1743), `codex-exec` missing-output completion in [`codex.rs`](src/cli/drivers/codex.rs#L244-L258) -> `status: "success"`, `structured_output: None`, schema non-validation of fallback JSON in [`try_extract_structured_output`](src/cli/drivers/mod.rs#L214-L233), and single pre-encoding & reuse in [`CliPool::acquire`](src/cli/mod.rs#L354-L576) + [`drivers::claude::build_command`](src/cli/drivers/claude.rs#L18-L80) verified by code inspection), and quota executable (`cargo test --locked -p symbiotic-gateway cli::` and `--test cli_quota`):
    [`cli::tests::driver_kind_deserializes_canonical_documented_names`](src/cli/mod.rs#L1841-L1859),
    [`cli::tests::cli_config_rejects_duplicates_socket_collisions_and_agy_key_file`](src/cli/mod.rs#L1861-L1907),
    [`cli::tests::cli_config_rejects_passthrough_health_path_without_routes`](src/cli/mod.rs#L1909-L1932),
    [`cli::tests::cli_config_validates_shared_account_policies_with_passthrough`](src/cli/mod.rs#L2267-L2327),
    [`cli::tests::cli_pool_classifies_unsupported_requests_and_accounts`](src/cli/mod.rs#L1934-L1981),
    [`cli::tests::gateway_cli_rejects_non_ascii_machine_header_and_defaults_when_absent`](src/cli/mod.rs#L5079-L5276),
    [`cli::tests::gateway_cli_stalled_initial_upload_times_out_and_releases_connection_permit`](src/cli/mod.rs#L5278-L5628),
    [`cli::tests::gateway_cli_rejects_malformed_post_dispatch_frame_cancels_driver_and_persists_receipt`](src/cli/mod.rs#L5791-L5957),
    [`cli::tests::gateway_cli_skips_codex_launch_when_caller_disconnects_during_core_lookup`](src/cli/mod.rs#L5959-L6135),
    [`cli::tests::gateway_cli_claude_delivers_json_schema_arg_and_refuses_oversized_schema`](src/cli/mod.rs#L4108-L4331)
    (socket launch-boundary delivery & `>64 KiB` refusal test),
    [`gateway_quota_command_runs_default_path_binary_override_and_rejects_extra_args`](tests/cli_quota.rs#L5-L101).
  - Full-duplex MCP bridge, 2 MiB escape-heavy wire write, single-encode oversized request/reply HTTP 200 JSON-RPC fallback, sticky SQLite receipt-failure & per-account shared cooldown-persistence hardening (slot held across write, `AccountAdmission`/`ModelRateState` per-account failure scoping checked before quota/credential gates to halt affected native CLI & shared HTTP passthrough with HTTP `503` `cooldown_persist_failed`, zero upstream requests, and outbox `RequestRecord` `refused: "cooldown_persist_failed"` + `usage: null` while leaving independent accounts operational and keeping listeners running when running health-snapshot writes fail until storage recovers and publishing `stopping` on shutdown, sibling selection, completion/quota-refusal/failure/timeout & shutdown propagation) & restart-unique outbox records (`cargo test --locked -p symbiotic-gateway cli::`):
    [`cli::tests::full_duplex_harness_and_gateway_cli_records_restart_unique_outbox_entry`](src/cli/mod.rs#L2091-L2265),
    [`cli::tests::full_duplex_harness_and_gateway_cli_transfers_escape_heavy_2mib_write_file`](src/cli/mod.rs#L2329-L2446),
    [`cli::tests::full_duplex_harness_substitutes_compact_error_when_tool_reply_exceeds_frame_limit`](src/cli/mod.rs#L2448-L2586),
    [`cli::tests::full_duplex_harness_rejects_17th_concurrent_mcp_request_without_blocking_stream`](src/cli/mod.rs#L5630-L5789),
    [`cli::mcp_relay::tests::mcp_relay_rejects_near_limit_frame_overflow_without_closing_stream`](src/cli/mcp_relay.rs#L419-L489),
    [`cli::mcp_relay::tests::mcp_relay_rejects_17th_request_before_reading_body_and_applies_to_notifications`](src/cli/mcp_relay.rs#L491-L621),
    [`cli::tests::gateway_cli_returns_uncertain_error_with_request_id_when_outbox_insert_fails`](src/cli/mod.rs#L3866-L3980),
    [`cli::tests::gateway_cli_shutdown_and_timeout_surface_receipt_persist_failure`](src/cli/mod.rs#L3982-L4106),
    [`cli::tests::gateway_cli_quota_refusal_surfaces_receipt_persist_failure_and_shutdown_error`](src/cli/mod.rs#L4333-L4435),
    [`cli::tests::gateway_cli_slot_remains_held_while_cooldown_persists`](src/cli/mod.rs#L4437-L4579),
    [`cli::tests::gateway_cli_cooldown_persist_failure_surfaces_error_and_halts_admission`](src/cli/mod.rs#L4581-L5077),
    [`cli::tests::cli_pool_skips_cooldown_failed_account_and_selects_healthy_sibling`](src/cli/mod.rs#L2038-L2089).
  - Saturation, deterministic sibling cooldown persistence, single-lookup acquisition, ungated startup-lookup skip, SQLite-confirmed gate persistence & identical-gate retry/dedup, HTTP open-gate fast path & initial lookup wait, post-acquire TOCTOU recheck, direct native-Core quota allowance (and pool-refusal `default_model` resolution) / missing-usage `reconcile` + indirect shared-gate `Records` passthrough fixtures (`window_reset` / `below_limit`, while native CLI boundary checks for those two reopenings remain unverified and Core reconciliation after legitimate reopening is tracked in `#229`), and Rust storage-interface + documented recovery-script `job_id` / exact `request_id` fixtures over `outbox.sqlite` and Core `events.since` (`cargo test --locked -p symbiotic-gateway cli::`, `request_record_tests`, `request_records_cli_empty_usage_maps_to_none`, and `--test cli_real_core`):
    [`cli::tests::codex_cli_account_honors_quota_gate_refusal`](src/cli/mod.rs#L1983-L2036),
    [`cli::tests::gateway_cli_socket_enforces_saturation_and_cooldown_refusals`](src/cli/mod.rs#L2588-L2730),
    [`cli::tests::cli_pool_rechecks_quota_and_cooldown_after_selection_delay`](src/cli/mod.rs#L3403-L3602),
    [`cli::tests::cli_pool_fetches_open_codex_budget_once_per_acquire`](src/cli/mod.rs#L3604-L3762),
    [`cli::tests::records_run_skips_startup_quota_lookup_for_ungated_native_accounts`](src/cli/mod.rs#L3764-L3864),
    [`cli::tests::gateway_cli_codex_quota_refusal_via_core_socket_and_offline_recovery`](src/cli/mod.rs#L3218-L3401),
    [`cli::tests::gateway_cli_closed_codex_gate_throttles_core_lookups_after_offline_restart`](src/cli/mod.rs#L2997-L3119),
    [`identical_budget_observation_skips_sqlite_upsert_and_persists_allowance_change`](src/request_record_tests.rs#L1275-L1361),
    [`failed_gate_write_recovers_on_identical_core_reading_and_survives_offline_restart`](src/request_record_tests.rs#L1517-L1607),
    [`open_http_gate_returns_without_waiting_on_native_refresh_lock`](src/request_record_tests.rs#L1363-L1441),
    [`http_gate_waits_for_in_flight_initial_core_lookup_before_admitting`](src/request_record_tests.rs#L1443-L1515),
    [`request_records_passed_weekly_reset_opens_the_gate_without_core`](src/request_record_tests.rs#L346-L374),
    [`closed_usage_below_limit_releases_waiting_requests_and_logs_one_transition`](src/quota_usage_tests.rs#L83-L138),
    [`records::tests::request_records_cli_empty_usage_maps_to_none`](src/records.rs#L726-L744),
    [`gateway_cli_codex_real_core_refusal_allowance_and_reconcile`](tests/cli_real_core.rs#L69-L594),
    [`gateway_cli_receipt_recovery_deduplicates_pending_outbox_and_core_events`](tests/cli_real_core.rs#L596-L769),
    [`gateway_cli_terminal_response_without_usage_appears_in_core_reconcile_without_usage`](tests/cli_real_core.rs#L771-L958),
    [`gateway_cli_exact_request_id_recovery_checks_pending_outbox_then_pages_core`](tests/cli_real_core.rs#L960-L1134),
    [`gateway_cli_documented_recovery_scripts_handle_dedup_and_later_page_failure`](tests/cli_real_core.rs#L1136-L1513).
  - Timeout error code, partial usage capture & connection-drained shutdown/receipt barrier (`cargo test --locked -p symbiotic-gateway cli::`):
    [`cli::tests::gateway_cli_emits_invocation_timed_out_and_preserves_usage`](src/cli/mod.rs#L3121-L3216),
    [`cli::tests::gateway_cli_clean_shutdown_drains_active_invocation_and_rejects_late_dispatch`](src/cli/mod.rs#L2732-L2995).
  - Native drivers, ACP permissions, usage projection & relay bearer auth (`cargo test --locked -p symbiotic-gateway cli::`):
    [`cli::drivers::agy_acp::tests::evaluate_permission_only_allows_worker_mcp_and_local_worker_schemas`](src/cli/drivers/agy_acp.rs#L627-L686),
    [`cli::drivers::agy_acp::tests::acp_stdio_session_gates_permissions_and_collects_usage`](src/cli/drivers/agy_acp.rs#L688-L784),
    [`cli::drivers::agy_print::tests::parses_agy_print_ndjson_events`](src/cli/drivers/agy_print.rs#L310-L343),
    [`cli::drivers::claude::tests::claude_driver_enforces_flags_on_launched_child_and_passes_prompt_via_stdin`](src/cli/drivers/claude.rs#L355-L415),
    [`cli::drivers::codex::tests::codex_driver_disables_shell_reads_stdin_and_uses_read_only_sandbox`](src/cli/drivers/codex.rs#L266-L331),
    [`cli::drivers::codex::tests::parses_codex_exec_jsonl_events`](src/cli/drivers/codex.rs#L333-L353),
    [`cli::mcp_relay::tests::mcp_relay_enforces_bearer_and_routes_rpc`](src/cli/mcp_relay.rs#L371-L417).
