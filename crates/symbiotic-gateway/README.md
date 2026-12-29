# Symbiotic Gateway

`symbiotic-gateway` forwards trusted same-user HTTP requests from a Unix socket to
configured HTTPS destinations. It injects owner-only static credentials or renewable
login credentials. Initial and pre-stream caller bodies pass through unmodified
(Responses retries after partial streamed output still generate continuations to finish
interrupted answers), while the gateway scrubs Chat Completions streams, Anthropic Messages streams, and Responses
failure events and joins Responses continuations across retries. POST routes can opt
in to read-only model allowlists, and `forward_headers` supports prefix or `*`
wildcards while keeping forbidden headers excluded. Account admission, cooldowns and
pacing use `symbiotic-ai-runtime`.

When configured, the health file reports route login state, cooldowns, retries,
waiting requests, rate limits and balance. Shutdown publishes `stopping`
before closing the listener. Login import converts a supported native login into
an owner-only renewable store.

## Configuration

The JSON configuration refuses unknown fields and has no `version` field:

- `log`: optional logging directives; `SYMBIOTIC_LOG` overrides them.
- `state_dir`: owner-only runtime directory containing the account database and `outbox.sqlite`.
- `core_socket_path`: optional absolute Unix socket path for the core service when running standalone HTTP passthrough (omit or set `null` to skip request-record queueing, delivery, and Core budget refreshes while preserving local quota observations). Required whenever `cli` is configured.
- `max_secret_bytes`: maximum credential bytes; at least 32.
- `max_header_bytes`: maximum HTTP/1.1 request header bytes on the `passthrough` listener; at least 4 124, preserving the previous top-level minimum. (The `cli` HTTP/2 `h2c` listener uses pinned `hyper 1.10.1`'s default `max_header_list_size` of **16 KiB** (`16 384` bytes).)
- `io_timeout_seconds`: positive caller socket I/O and core record-delivery timeout.
- `passthrough`: required server configuration with `socket_path`, optional `health_path`
  (requires at least one configured passthrough route; rejected at startup when
  `passthrough.routes` is empty), positive `max_connections`, `routes`,
  optional `retry_policies`, optional `forwarder`, and optional `egress_proxy`.
  `egress_proxy` is `unix:///absolute/socket/path` only; each route may override it.
  The same effective proxy carries the route's provider requests and login token
  refreshes through HTTP CONNECT. An absent proxy preserves direct egress.
  Routes sharing a login file must use the same effective `egress_proxy`.
  Invalid paths fail configuration validation. A missing socket or rejected CONNECT
  never falls back to direct egress. Passthrough routes pool their Unix CONNECT
  tunnels for sequential HTTP/1.1 requests. For forwarded provider requests, CONNECT
  429 and 503 retry on the same proxy for at most three total sends, with each
  delay capped at five seconds. Other CONNECT rejections fail immediately.
  Login token refreshes and closed-quota usage reads use the non-retrying client.
  If a refused refresh prevents forwarding, the gateway immediately returns
  `503 credential_unavailable`. TLS certificate and SNI checks still use the
  original upstream hostname.
- `cli`: optional native CLI/MCP listener configuration (`socket_path`,
  `group_readable`, `peer_uid`, positive `max_connections`, `runtime_root`, optional
  `egress_proxy`, and `accounts`; rejected if `cli.accounts` contains duplicate
  account `id` values across the listener even across different `tenant`s — see
  [`validate`](src/cli/mod.rs#L154-L209) and
  [Native CLI and MCP Bridge Sessions (`cli`)](#native-cli-and-mcp-bridge-sessions-cli)).
  When `group_readable` is `true`, `cli.peer_uid` is mandatory and must be set to
  the numeric UID of the connecting process (the forwarder/relay in forwarded
  setups) before starting or restarting the gateway; connections from any other
  peer UID are refused via `SO_PEERCRED` before HTTP/2 framing is read.

The `passthrough` object retains its existing JSON shape (`passthrough.routes`
may be empty only when `passthrough.health_path` is unset, e.g. when `cli` is the
active listener). Note for upgrades from `#264`: the temporary `force_json_fields`
route setting is retired and rejected at startup; remove `force_json_fields` from
route configs before restarting and have callers send required JSON fields
directly. Routes retain their
method/path bindings, destinations, secret sources, stream dialects, header
allowlists, byte limits, account policies, retry settings, balance polling and new-session settings. Secret backends are
`owner_only_file`, `login_file`, and opt-in `vault_socket`. The vault socket
requires an absolute path, an owner-only socket and directory, and a validated
credential name. See the
[passthrough contract](../../docs/architecture/model-egress.md#passthrough-routes-and-login-accounts)
for the route fields and validation rules.

The gateway protects the process before reading configuration or secrets. It
retains `credential-process.lock` so a gateway and typed credential process cannot
open the same state directory concurrently. Provision owner-only socket parent
directories (`0700`) for `passthrough.socket_path` and direct single-user
`cli.socket_path` (`group_readable: false`); for cross-user listeners
(`passthrough.forwarder.socket_path` and relay-forwarded `cli.socket_path`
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
symbiotic-gateway login import --family <chatgpt_codex|xai_grok|kimi_code|anthropic_claude> --native <path> --store <path> [--replace]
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

When `core_socket_path` is configured, every upstream attempt produces one record when that attempt ends, including
failures and continuations. (Standalone HTTP passthrough without `core_socket_path` skips writing request, listing, and quota-refusal records.) On the owner socket, attempt 1 uses the caller's `x-symbiotic-request-id`;
attempt n ≥ 2 uses `<request_id>.<n>`. Requests without a caller id receive a generated
`local-<uuid>` id (for example, `local-550e8400-e29b-41d4-a716-446655440000` for attempt 1
and `local-550e8400-e29b-41d4-a716-446655440000.2` for retry 2; Gateway emits
this `request_id` on the `model_request` span of its `info`-level `"request completed"`
log event when `info` logging is enabled). Every attempt's `job_id` removes the base id's final hyphen and suffix
(giving `local-550e8400-e29b-41d4-a716` in that example, or `""` when a caller id has a single leading hyphen such as `-retry`),
or keeps the whole caller id when it has no hyphen. Callers needing a deterministic pre-dispatch lookup key should send and retain `x-symbiotic-request-id` rather than omitting it. On a matched owner-socket route, an otherwise valid caller ID of the form `<nonempty base>.<canonical attempt number>` (`.2` through `.<u32::MAX>`, without leading zeros) gets HTTP 400 `request_id_invalid` before provider dispatch or receipt creation. Its completion log uses a generated `local-<uuid>` ID. This prevents `ticket.2` from colliding with retry 2 of `ticket`. `.2` (empty base) and `ticket.02` (leading zero) keep their existing validation. An unmatched route returns 404 `route_not_found` before the suffix check and retains a valid caller ID in its completion log. IDs such as `ticket` and Warden's `<model_job_id>-<n>` keep their existing validation. Other matched requests that end
before dispatch produces one local record. A quota refusal before a later attempt
uses that attempt's numbered id. Unmatched requests produce none. A job's cost in
the core is the sum of its attempts' records, so a retried or continued answer is
counted once per upstream call. For manual HTTP passthrough receipt lookup (which requires `core_socket_path` to be configured; standalone HTTP passthrough saves no request records) and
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
`retry-after`, `x-ratelimit-*`, `anthropic-ratelimit-*`, `anthropic-organization-id`, and Codex quota headers, remain in `meter.provider`.
Numeric readings use the provider's unit. DeepSeek's latest successful balance
poll adds its currency, remaining balance and poll time. Optional
`balance.allowance` is a decimal string in that currency and supplies the reading's limit.

When `core_socket_path` is configured, the gateway queues records to one SQLite writer as each attempt ends. Recording
never blocks or fails the call. `state_dir/outbox.sqlite` uses WAL,
`synchronous=FULL` and `user_version` 3. The schema creates `outbox`, which uses
`seq` as each row's identity, orders records by `seq`, allows repeated `request_id` values, and tracks `delivery_status`, and `gate`, which stores each
account's latest local and core observations, including `over_limit_allowed`.
Version 1 stores migrate to version 3 with existing receipts marked `pending`.
Version 2 stores migrate to version 3 while retaining each receipt's sequence and `pending` or `conflicted` status.
The native outbox cost is one insert per attempt, an indexed pending head read and one
delete per acknowledged delivery. A conflicting receipt gets one status update instead. Gate observations add one account upsert per
observation update. The writer keeps disk work off the request handler.
Failed writes log `outbox_write_failed` or `gate_write_failed`.

When `core_socket_path` is omitted or `null` (allowed only for standalone HTTP
passthrough without `cli`), the gateway skips queueing new request rows, core
delivery, and `budget.get` refreshes while still persisting local `gate`
observations across restarts. When `core_socket_path` is configured, one drain
task sends records in order over `core_socket_path` using the core's
`request.record` JSON-line protocol. It reuses its connection while draining. Each delivery uses `io_timeout_seconds`.
Success removes the row and updates the quota gate from the returned budgets.
`request_id_conflict` logs an error and retains the row as `conflicted` without selecting it again. The drain continues with the next pending receipt, including after a restart. Other failures retain
rows and retry with delays doubling from 1 s to 30 s. New records wake the drain.
Startup drains pending records retained across restarts.

A Codex percent reading carries a limit of 100 only when its window is 10 080
minutes. Other header readings carry no limit. Before every upstream attempt,
the gate compares each account's latest local reading with the core's latest
budget, using reading time. Used quota at or above its limit, or a core budget
marked `exhausted`, closes the gate unless the core's latest budget permits
`over_limit_allowed`. Only Codex readings gate requests (operator decision 5,
2026-11-01); a DeepSeek budget at its allowance warns through the core and does
not refuse. A passed reset time opens the gate, and an `over_limit_allowed`
answer lapses when its stored reset time arrives, when a newer reading falls below
the limit, or when its reset advances by more than 60 s into a new exhausted window.
An early reset can therefore refuse again while the core is unreachable. Closed gates return local
HTTP 402 with `quota_exhausted`; when `core_socket_path` is configured, every quota refusal also records
`refused: "quota_exhausted"` and null usage. Every gate transition logs the
account, reading name and reason.

When `core_socket_path` is configured, the gateway asks the core for `budget.get` at startup and at most once every 10 s
while closed gates receive requests. Each lookup times out after 2 s. A failed
lookup preserves the gate. An offline core does not prevent startup or forwarding
through open gates. Records accumulate in the outbox until delivery resumes.
Opening restores gate observations before admission.

When a request reaches a closed Codex gate, a route with a ChatGPT Codex login
also reads `GET <route-origin>/backend-api/wham/usage`. The destination must use
HTTPS, host `chatgpt.com` and port 443. The read uses the route's HTTP client and
login headers, including `chatgpt-account-id`. It sends no body or model name.
On HTTP 401, it renews the login token and retries the usage GET once.
If the retry also returns 401, renewal fails and sets the durable refusal fence;
a fresh login import is required. The initiating request still passes through
the quota gate and remains refused while that gate is closed.
It calls only the usage path, never a path that lists or consumes reset credits.
This read reports quota state and runs no model, so it cannot spend credits.

The 300 s interval counts refresh attempts per closed account, including failures.
Each attempt sends zero to two usage GETs. Near-expiry header retrieval and a first
HTTP 401 can each trigger a separate token exchange.
There are no usage reads while the gate is open or without an arriving request.
Requests for the account wait for an in-flight read before the gate
judges them. Login's 30 s exchange deadline governs token renewal during header
retrieval; each usage GET and the response body read have a 2 s limit. The read
uses the route's `max_response_bytes` bound. Failure preserves observations and logs one static diagnostic code without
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

An optional `cli` section on `GatewayConfig` serves `/agent/streams/harness` (`POST`, HTTP/2 `h2c` NDJSON) from `symbiotic-harness` over `cli.socket_path`, alongside or instead of HTTP passthrough.

- **Drivers (`cli.accounts[].driver`):** `agy-acp` (`agy acp`), `agy-print` and `agy-native` (`agy` print mode, `--output-format stream-json`), `claude-print` (`claude -p --output-format stream-json`), and `codex-exec` (`codex exec --json`). Only `agy-acp`, `claude-print`, and `codex-exec` support `mcp_bridge`; only `agy-native` serves `mode: "native"`; only `agy-print`, `agy-native`, `claude-print`, and `codex-exec` support `json_schema`. Antigravity drivers reject `api_key_file` and require `binary` and signed-in `home_dir` state.
- **No tools in the gateway:** An agent program here holds a login and reads text of strangers. It must have no file, command or web tool of its own; files and commands exist only as tools of the worker (`mcp_bridge`, or `native` with worker tools).
  - `agy` starts as the agent `worker-only` ([definition](src/cli/drivers/worker_only_agent.md)), which leaves out all built-in tools and with them the provider's own instructions. As a second line, `agy-acp` refuses every other permission request, and the print mode runs with [rules](src/cli/drivers/agy_native_settings.json) that allow only the worker's tools.
  - `agy` runs only in a tested version. Set `cli.accounts[].tested_binary_sha256` to the value that the marker test prints: `python3 crates/symbiotic-gateway/scripts/agy-marker-test.py --binary <path>`. Without it, or after the file changed, the gateway answers `agy_version_untested`. The test covers `agy acp` and the print mode. Repeat it with every update.
  - Every call gets its own `agy` process. Do not let calls share one: with this agent, `agy` 1.6.4 gave later sessions of a process no tools, or the tools of the first session's worker. Limit the memory with `max_in_flight`; `"env": {"GOGC": "30"}` in the account lowers the use of each process.
  - The model gets the description of each worker tool directly. By default `agy` keeps the descriptions in files that its agent cannot open. The print mode has a setting for this (`eager`). For `agy-acp` the gateway puts an empty file at `.gemini/antigravity-cli/mcp/worker` in the account's `home_dir`.
  - A tool answer with more than 10 000 bytes of text reaches the model as an error that asks for a smaller part. `agy` would cut it, or keep it in a file that its agent cannot open. Offer worker tools that can answer in parts.
  - After each call the gateway deletes what `agy` stored about the session in `home_dir`, with the task and every tool answer. The first 80 characters of the task stay in `conversation_summaries.db`. Sessions that run when the gateway itself is killed stay whole.
  - A prompt may have at most 160 KiB. `agy` 1.6.4 cuts a longer message after about 191 KB; only the model sees a remark about it, and the call still reports success. Put longer material into the worker's files: 230 000 tokens in 40 parts arrived completely that way.
  - Telemetry: `agy-acp` turns it off. The print mode has no switch, so turn off **Enable Telemetry** in the Antigravity account.
  - `claude-print` starts with `--tools ""` and has none either. `codex-exec` keeps functions of its own; do not enable it on a host that holds logins.
- **Calls wait when all places are taken:** `cli.max_queue_wait_seconds` (default `0`: refuse at once with `account_unavailable`) lets a call wait while every matching account is busy or on cooldown.
  - Calls that the same accounts can serve start in the order in which they came.
  - The caller gets a `waiting` frame at once and then every 30 s, so no connection on the way takes the call for dead.
  - After the limit the call ends with `queue_wait_timed_out`. The log line `cli_call_waited` records how long each call waited and how the wait ended.
  - A failed call puts its account on cooldown, and all waiting calls wait for its end. Keep `cooldown_secs` short when a family has one account.
- **Native byte-passthrough mode (`mode: "native"`, driver `agy-native`):** Streams raw child `stdout` and `stderr` chunks base64-encoded (`stdout` / `stderr` frames) as they arrive and finishes with an `exit` frame carrying the exit code or terminating signal. Non-zero exits and signals are normal results, while cancellation and timeouts kill the child process group. A request with `mcp_tools` gives the program the tools of the worker. The gateway reads a copy of `stdout` line by line for its `RequestRecord`s and for the name of the stored session; lines that it cannot read, or longer than 1 MiB, leave the usage unknown and still reach the caller.
- **Configuration & shared accounts:** Validate `[cli]` via `cli.socket_path`, `cli.group_readable` (Unix `0660` socket permission under setgid `02750` run dir), `cli.max_connections` (default `64`), `cli.runtime_root`, optional `cli.egress_proxy` (`http://`, `https://`, or `unix:///absolute/path`), and `cli.accounts[]` (`tenant`, `id`, `family`, `driver`, optional `egress_proxy` overriding `cli.egress_proxy`, `env`, `max_in_flight`, cooldown/limit policy, `default_model`). Configured `egress_proxy` always overrides the six proxy variables (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, and lowercase `http_proxy`, `https_proxy`, `no_proxy`) in `account.env`. Accounts sharing `(tenant, id)` with `passthrough.routes` must keep unpaced policies (`requests_per_minute == null`, `rate_burst_seconds == 0`) and matching `max_in_flight`.
- **Unix egress CONNECT bridge (`cli::egress_bridge`):** When the effective `egress_proxy` is `unix:///absolute/path`, each invocation spawns an ephemeral loopback HTTP `CONNECT` listener (`http://sp:<32-hex>@127.0.0.1:<port>`, `NO_PROXY=127.0.0.1,localhost`). Untrusted local loopback callers are authenticated per request against the ephemeral Basic credential in constant time (`407` before dialing the Unix socket on mismatch, `16 KiB` header cap, `10 s` header deadline, `64` concurrent tunnel cap; parser fuzzed in `harness_protocol`). Valid `CONNECT` headers are forwarded with `Proxy-Authorization`, `Proxy-Connection`, and caller `spaceport-egress-route` stripped, and `spaceport-egress-route` unconditionally injected as `cli-<family>` (or 64-byte `cli-<prefix43>-<fnv1a_16hex>` when `family` is `61..=64` chars). See [docs/architecture/boundary.md](../../docs/architecture/boundary.md#supported-modes-and-trusted-channels) for the authoritative trust boundary.
- **Reverse MCP relay (`cli::mcp_relay`):** Multiplexes loopback HTTP JSON-RPC (`tools/list`, `tools/call`) over the active `/agent/streams/harness` NDJSON stream with per-invocation Bearer auth, `16 MiB` request/frame bounds, `120 s` per-call reply timeout (`504 worker_mcp_timeout`), and provisional `32` TCP connection / `16` admitted call caps (`429 mcp_too_many_pending_calls`).
- **Headers & admission:** Optional `x-symbiotic-machine` (fallback `local-worker`) and `x-symbiotic-run` are validated as bounded ASCII tokens (`400` on invalid headers). Before launching a child, Gateway checks `AccountAdmission::send_gate` (quota + cooldown TOCTOU recheck) and caller channel liveness; pre-launch errors (except `quota_exhausted`) return without writing a `RequestRecord`.
- **Quota, cooldowns & receipts:** Native `codex-exec` accounts participate in Core weekly quota gating driven by shared-account `codex.*` meter producers (`passthrough`). A closed native account sharing a ChatGPT Codex login route uses that route's bounded usage read before admission. Every dispatched invocation and `quota_exhausted` refusal commits a durable `RequestRecord` (`route: "cli:<family>"`) to `outbox.sqlite` -> `symbiotic-core-service` (`RequestRecord.usage: null` when provider usage is empty); cooldown persistence failures halt admission for the affected account and mark `health_path` (`admission_error`) while keeping listeners live.
- **Reconciliation & shutdown:** Native CLI sessions never perform automatic same-attempt replay. For interrupted or timed-out runs, inspect pending rows in `<gateway_state_dir>/outbox.sqlite` and delivered `model.request` events in Core by starting at the first page (`symbiotic-core --socket <core_socket_path> events.since '{"after":0}'` for a shared Core socket, or `symbiotic-core --state <core_state_dir> events.since '{"after":0}'` for the default socket) and paging forward with `'{"after":<last_seq>}'` until the receipt is found or `events` is empty, matching by `job_id` (caller `--run-id` or forwarded `x-symbiotic-run`) or `request_id` (`cli-<uuid>`). Clean shutdown waits up to the drain grace window for active invocations and flushes `outbox.sqlite` before exiting.
