# Foundation boundary contract

Foundation owns model execution and its operational state. Memory owns access to
stored data and commits of derived data. The gateway authenticates callers; products
own business meaning. This is the authoritative contract for those boundaries.
[Architecture](../ARCHITECTURE.md) maps the crates;
[model egress](model-egress.md) and [AI runtime](ai-runtime.md) describe the current
implementation. Their existing APIs do not yet implement every requirement below.

```mermaid
flowchart TB
    Client["Product or agent\nparsed inputs, prompts, business meaning"]
    Gateway["Optional gateway\nauthentication and verified caller"]
    Memory["Memory\ncaller and provider data authorization\nderivation and embedding decisions"]
    Foundation["Foundation\nprovider adapters, retries, spend ledger\noperational persistence"]
    Credentials["Credential process and secrets store\nresolve tenant provider credentials"]
    Provider["Configured provider principal\nlocal or remote model endpoint"]
    Result["Foundation\nsettle or retain unknown charge\nreturn typed output and receipt"]
    Commit["Memory\ncheck commit guards\ncommit output and receipt reference"]
    Client --> Gateway
    Gateway --> Memory
    Client -->|"authentication none: local owner"| Memory
    Memory -->|"checked stored inputs and grant revision"| Foundation
    Foundation --> Credentials
    Credentials --> Provider
    Provider --> Result
    Result --> Commit
```

## Ownership

| Owner | Responsibility |
|---|---|
| Foundation | Provider-neutral model calls, provider adapters and capability discovery; credential resolution through the credential process/secrets store; execution queues, account pacing, retries and attempt bounds; the single canonical spend ledger; replay protection, receipts, recovery and operational persistence. |
| Memory | Data authorization for people, agents and provider principals; input and output access checks; registered derivation mechanics and guarded commits; record history, provenance and erasure; decisions about when and what to embed. |
| Gateway | Identity-provider assertions, login challenges, sessions, refresh and timeouts, session revocation, delegation tokens, ingress rate limits and operation-level allow/deny. It supplies a verified caller over a bound trusted channel. |
| Products | Fetching and parsing inputs, ingestion and classification meaning, prompts, result interpretation, registered task definitions and explicit derivation requests. Products register types and policies as data; Memory contains no business logic. |

Foundation does not interpret Memory's record access policies or authenticate end
users. Memory does not keep raw provider credentials, implement provider HTTP
transports, own provider retry queues or maintain a second canonical spend ledger.
The narrow Memory admission adapter conveys checked authority to Foundation without
moving Memory's policy engine into the credential process.

Products may submit their own parsed or derived results. They may also explicitly
request a registered classifier task through `derivations.run`: Memory authorizes
inputs and commits the result; Foundation runs the classifier; the product owns
what its labels and thresholds mean. Memory does not implicitly classify ingestion.
Unsupported provider capabilities return a typed unsupported result. A trait for
OCR, transcription or vision alone does not establish adapter support.

## Tenant provider bindings and data access

A **provider principal** is a tenant-configured local or cloud model endpoint with
an identity and group memberships. It follows the same access rules as a person
or agent. Local, cloud and CLI provider classes confer no special data authority.
Sensitivity labels, processing markings and approved-route policies are not part
of this contract.

Each tenant configures the providers it will use, including its search embedding
and reranking providers. A binding identifies the tenant, provider principal,
model, destination, effective transport configuration and configuration revision.
Calls and receipts also identify the logical invocation and attempt. Secrets are
referenced separately and resolved by Foundation, never carried in model input or
ordinary Memory data. A keyless local binding requires no invented secret.

Endpoint configuration determines the destination; it is not a separate route
allowlist replacing principal grants. Queue/account sharing is explicit in
configuration. Independent tenants or accounts must not accidentally share rate
buckets, cooldowns or spend budgets. Deduplication and result reuse must bind the
tenant, provider and effective configuration; sharing a model name is insufficient.

With `access_control: off`, every principal, including providers, can read all
of its tenant's data. Configuring only local providers keeps Memory-run calls local.
With `access_control: on`, a Memory-run model call checks both the requesting
principal and the provider against every stored input. This includes contextual
fields supplied alongside an embedding. A field with embedding disabled is never
embedded. Embedding is asynchronous: the write is acknowledged before embedding,
and search readiness is a separate state. Memory chooses the embedding work;
Foundation schedules and executes the provider calls.

Query text sent for search embedding or reranking has no per-query access check:
it goes to the tenant's configured search providers. Configure local search
providers when queries must stay local. This exemption covers query text only.
Candidate record text in a reranking payload requires the requesting principal's
and reranker principal's read access. A candidate the caller may read but the
reranker may not read stays in the results at its first-stage position, is not
reranked, and is flagged `rerank: skipped`. Nothing about that candidate is sent
to the reranker provider; query exemption does not authorize the complete payload.

For example, tenant A searches for `renewal date`. That text may go to its configured
search provider without a query grant. If candidate revision R is readable by the
caller but not by the reranker, Memory returns R at its first-stage position with
`rerank: skipped` and sends nothing about R in the reranking request.
If both have access, Foundation executes the admitted payload, and Memory stores
any resulting derivation with a receipt reference and checked input provenance.

Without an explicit release, derived output is readable by at most the intersection
of its inputs' readers. Widening requires an explicit Memory release grant: a
principal with release authority grants a specified reader set for the derived
record, which may include a provider principal. Memory updates that record's reader
set and the effective grant revision. The explicit release stands until changed by
another explicit release; later input-grant changes do not recompute its reader set.
The automatic input-intersection rule applies only to outputs without an explicit
release and carries provider restrictions into those outputs.
Initial readers for outputs using only product-supplied inputs are defined by
[Memory's redesign](https://github.com/symbiotic-sh/symbiotic-memory/issues/545).
Once data is returned to an agent, Memory cannot control which model that agent
subsequently uses.

## Grant revision and dispatch ordering

A **grant revision** identifies the current effective authorization of both the
requesting principal and the provider against the stored inputs. It covers their
authorization dependencies, including group memberships, group-derived grants
and input access rules. It is the linearization point: changes to either
principal's input authorization and dispatch acceptance must be ordered against
the same current revision. An old signed admission or issued permit is not
continuing permission to dispatch.

The ordered call contract is:

1. Memory checks the requesting principal and provider against all stored inputs
   and binds the signed admission to the effective grant revision, exact invocation
   inputs and an exclusive authority deadline covering the earliest applicable
   expiry of either principal's authority and its authorization dependencies.
2. Pending admissions, including queued work and retries, re-check the current
   grant revision for both the requesting principal and provider before dispatch.
   A changed revision requires current authorization of both against all stored
   inputs; a call no longer authorized is refused.
3. Foundation accepts a handoff only after the revision check is ordered with grant
   updates and its own clock is strictly before the signed authority deadline.
   Foundation checks that deadline inside the acceptance transaction, before permit
   consumption or reservation, and makes the attempt's reservation/replay state durable.
   An expired pending attempt is refused with a typed error, consumes no permit or
   attempt allowance, reserves nothing and is not a charge. Reauthorization can
   admit a new attempt for that invocation even without a grant revision change.
   The handoff is
   the acceptance of that specific provider attempt, not enqueue or permit issuance.
4. Foundation executes the accepted attempt and preserves its accounting and
   recovery state. Later revocation or authority expiry does not withdraw that accepted handoff or
   imply that data already sent can be recalled.
5. Memory checks current commit guards and output authority before committing a
   derivation. Execution success alone does not authorize an output commit.

The revision check and handoff must not leave a race in which either principal's
input authorization has changed but pending work can still dispatch under an old
revision. The trusted admission integration must establish this ordering;
wall-clock timestamps or asynchronous revocation notification alone do not
establish revision ordering. Ordinary authority expiry need not publish a grant
revision: the signed deadline independently closes the delay between Memory's
check and Foundation's acceptance. All protocol timestamps use absolute Unix
seconds (UTC), including record times, authority deadlines and recovery deadlines;
deadlines are exclusive. The v3 signed/digested `DurableAttempt.expires_at` carries
the authority deadline; `recovery_expires_at` separately bounds terminal-result recovery.

For example, Memory checks attempt D at Unix second 100 with `expires_at = 101`.
IPC or admission delay reaches Foundation's acceptance at second 101 or later.
Foundation refuses D with `AuthorityExpired` before consuming its permit or
reserving a request. A newly authorized attempt with the next ordinal, higher
record sequence and fresh deadline may proceed under the same grant revision.
Unissued attempts may leave ordinal gaps. Once a successor is issued, its unconsumed
predecessor remains invalidated even if the clock rolls back before its deadline.
An attempt accepted at second 100 keeps its execution, accounting and recovery
after second 101; a retry requires a new authority check and deadline.

For example, attempt A waits under revision 10. Removing the provider's input grant
publishes revision 11 before A's handoff is accepted. A is refused even if its
permit was issued under revision 10. Attempt B accepted before revision 11 may
finish; Foundation keeps B's spend and receipt. A retry of B is a new handoff and
must check revision 11.

Likewise, if the caller loses access to an input while attempt C is queued,
the grant revision changes even when the provider's grants remain unchanged.
C is refused before handoff; a later commit check cannot undo disclosure to
the provider.

Grant changes apply going forward. Stored outputs remain. Outputs without an
explicit release follow the input-intersection rule, so a provider that loses read
access to an input loses read access to those outputs. An explicitly released
output retains its specified readers, including provider principals, until another
explicit release changes them.

For example, provider P is an explicit reader of derived record D under a release
grant. Removing P's access to an input of D does not remove P's access to D; another
explicit release must change D's readers to do that. An output with the same inputs
but no explicit release loses P through the input-intersection rule.

The audit trail stays global. Read authority across tenants is defined by
[Memory's redesign](https://github.com/symbiotic-sh/symbiotic-memory/issues/545).
Changing the embedding provider triggers re-embedding. Re-embedding failure and
search readiness across embedding generations are defined by
[Memory's redesign](https://github.com/symbiotic-sh/symbiotic-memory/issues/545).
Products that want to regenerate
old outputs page `derivations.list` by producer and explicitly request new runs.

## Spend ledger and budgets

Foundation owns one durable spend ledger for tenant/account reservations,
settlement and recovery. Memory stores Foundation receipt references with its
derivation effects and provenance. Trace sinks, usage telemetry and Memory's
commit records are not alternative canonical accounting stores.

**Transport scope — two spend planes:**

- **Pre-dispatch reservation and authenticated recovery plane:** Queued Foundation
  runtime execution (`symbiotic-ai-runtime`) and direct credential-process dispatch
  (`symbiotic-credential-process`) follow the pre-dispatch reservation and
  authenticated same-attempt recovery rules below.
- **Direct gateway accounting plane (manual reconciliation on uncertain outcomes):**
  Direct gateway transports — legacy HTTP passthrough (pre-existing retry/disconnect
  behavior where configured retry policies may resend input under a new
  numbered attempt ID `.<n>`, tracked in
  [`#187`](https://github.com/symbiotic-build/symbiotic-foundation/issues/187)) and
  native CLI/MCP sessions (`symbiotic-gateway` `cli`, PR `#232`) — operate outside the
  queued reservation engine under the 2026-12-16 operator spend-scope decision
  ([`e3f6fff`](https://github.com/symbiotic-build/symbiotic-foundation/commit/e3f6fff)):
  they enforce `AccountAdmission` capacity and cooldowns, Core quota-window gating
  (Codex), and durable post-attempt `outbox.sqlite` -> `symbiotic-core-service`
  (`RequestRecord`) accounting. Native CLI/MCP never performs automatic
  same-attempt replay after uncertain timeouts, disconnects, or interruptions
  (reconcile uncertain native outcomes manually using the rules below; HTTP
  passthrough retains its legacy retry exception under `#187`). Reconcile uncertain gateway outcomes using the
  rules below ([Receipt Lookup and Reconciliation](../../crates/symbiotic-gateway/README.md#receipt-lookup-and-reconciliation)):
  - **By `job_id` (all attempts of an operation or retried HTTP request):**
    1. **Target the affected gateway instance's configured `state_dir/outbox.sqlite` and matching Core state directory first:** capture, print, and retain one full pending snapshot (`seq`, `request_id`, complete `record` JSON) before contacting Core so local receipts remain visible and reusable even when Core is slow or unreachable.
    2. **Paginate Core `events.since` from `"after": 0` through the empty
       page (`"events": []`) with bounded subprocess timeout** — even when pending rows exist — matching
       `kind == "model.request"` and `payload.job_id`, advancing `"after"` to
       each page's `"last_seq"` (accepted lead decision: full `events.since`
       scan is intentional for infrequent manual incident recovery so PR `#232`
       does not widen Core's RPC surface; indexed `job_id`/`request_id` query
       APIs remain a standalone future Core enhancement). If Core fails or times
       out, report the scan as incomplete (`Core delivered records remain unchecked`)
       rather than treating pending-only output as exhaustive.
    3. **Deduplicate by `request_id`** across the Step-1 pending snapshot and
       completed Core scan so every attempt (already delivered or still pending)
       is counted once.
  - **By exact `request_id` (single attempt lookup):** check pending
    `outbox.sqlite` first (stop if found); otherwise paginate Core
    `events.since` from `"after": 0` and stop at the matching
    `payload.request_id` or `"events": []`.
  - **If neither store contains a record**, treat the outcome as **uncertain**
    and inspect workspace and provider state before repeating paid work.

  Native `codex-exec` emits token usage without weekly quota-window headers;
  Core weekly quota gating for `<tenant>/<id>` is driven by a shared-account
  meter producer (such as a co-hosted unpaced `passthrough` route writing
  `codex.*` readings for that exact `<tenant>/<id>`). For `claude-print`,
  Gateway exposes Claude's top-level `total_cost_usd` only on the live
  `ServerFrame::Completed` reply (`UsageReport.reported_cost_usd`), while
  durable `RequestRecord.usage` in `outbox.sqlite` / Core stores only the
  nested provider `usage` object and normalized token counters (so after a
  lost reply, operators recover token usage from `outbox.sqlite` / Core and
  dollar spend from provider billing when it can attribute spend to the
  attempt; otherwise the dollar amount remains unknown because Core sums token
  and request counts rather than USD pricing).

  Transport lookup keys (`job_id` groups all attempts of an operation via
  **Procedure A**; `request_id` identifies individual provider attempts via
  **Procedure B**):
  - HTTP passthrough (owner socket): see
    [Request records and the quota gate](../../crates/symbiotic-gateway/README.md#request-records-and-the-quota-gate)
    and [Receipt Lookup and Reconciliation](../../crates/symbiotic-gateway/README.md#receipt-lookup-and-reconciliation);
    requests without a caller `x-symbiotic-request-id` receive a generated
    `local-<uuid>` attempt ID (logged in Gateway's `info`-level `"request
    completed"` tracing event inside the `model_request` span as `request_id`;
    callers needing a guaranteed pre-dispatch key must pass and retain
    `x-symbiotic-request-id`), and retries append `.<n>`. Match `job_id`
    (the base ID trimmed before its final `-`, full caller ID when hyphenless,
    or `""` for leading-hyphen caller IDs such as `-retry`) across all attempts
    (**Procedure A**), or individual attempt `request_id` (caller
    `x-symbiotic-request-id` or `local-<uuid>` for attempt 1, `<request_id>.<n>`
    for retries `>= 2`) (**Procedure B**). Example: attempt 1
    `local-550e8400-e29b-41d4-a716-446655440000`, retry 2
    `local-550e8400-e29b-41d4-a716-446655440000.2`, shared `job_id`
    `local-550e8400-e29b-41d4-a716`. Because owner-socket `job_id` strips only
    after its final `-` (keeping hyphenless IDs unchanged), standalone caller ID
    `ticket.2` records `job_id = "ticket.2"` (NOT `"ticket"`, so **Procedure A**
    with `RUN_ID=ticket` omits standalone `ticket.2`), whereas retry 2 of
    caller ID `ticket` records `request_id = "ticket.2"` with `job_id = "ticket"`.
    Meanwhile distinct hyphen-prefixed caller IDs (e.g. `ticket-east` and
    `ticket-west`, or `-retry` and `-retry.2` which share `job_id = ""`) share a
    `job_id` (tracked in
    [`#234`](https://github.com/symbiotic-build/symbiotic-foundation/issues/234)).
    **Procedure A** on owner-socket requests therefore returns **candidate rows**
    sharing that `job_id`, which operators must attribute via base `request_id`,
    retry `.<n>` IDs, and corroborating caller/provider records (keeping
    attribution **uncertain** when those records cannot distinguish them), while
    **Procedure B** on `<base>.<n>` may return an earlier retry if Core rejected
    a colliding caller-ID receipt with `request_id_conflict` and Gateway deleted
    the conflicting outbox row.
  - HTTP passthrough (forwarder socket): see
    [Forwarder socket](../../crates/symbiotic-gateway/README.md#forwarder-socket)
    and [Receipt Lookup and Reconciliation](../../crates/symbiotic-gateway/README.md#receipt-lookup-and-reconciliation);
    match the connection's `run <identity>` as `job_id` across all attempts
    (**Procedure A**), and `<identity>-<32-hex-uuid>` (attempt 1) or
    `<identity>-<32-hex-uuid>.<n>` (attempts `>= 2`, for example `.2`) as
    individual attempt `request_id`s (**Procedure B**).
  - Native CLI/MCP sessions (`cli`): see
    [Receipt Lookup and Reconciliation](../../crates/symbiotic-gateway/README.md#receipt-lookup-and-reconciliation);
    for direct calls, capture a unique `--run-id` before dispatch and match it
    as `job_id` (**Procedure A**, or match `cli-<uuid>` via **Procedure B**
    when a gateway diagnostic reports `request_id=cli-<uuid>`). When
    `--run-id` / `x-symbiotic-run` is omitted, Gateway assigns its generated
    `request_id` (`cli-<uuid>`) to `ServerFrame::Started.run_id`; direct
    protocol clients that capture `Started.run_id` before a timeout, driver
    failure, or disconnect must treat `Started.run_id` as `REQUEST_ID` (never as
    `RUN_ID` for Procedure A) and look up that exact `request_id` via
    **Procedure B** (rather than ambiguous machine-label **Procedure A**),
    whereas the bundled `symbiotic-harness` CLI returns terminal errors without
    surfacing `Started.run_id` and falls back to `x-symbiotic-machine` /
    `local-worker` candidate filtering via **Procedure A** unless a diagnostic
    emits `request_id=cli-<uuid>`. For Spaceport-forwarded calls,
    `spaceport-control` replaces any worker-supplied `x-symbiotic-run` /
    `--run-id`: when a diagnostic supplies `request_id=cli-<uuid>` (such as
    `receipt_persist_failed` or `cooldown_persist_failed`), query that
    `request_id` directly via **Procedure B**; ordinary `invocation_timed_out`
    with committed accounting or stream disconnects do not emit `request_id`,
    so **Procedure A** depends on the external Spaceport deployment retaining and
    exposing the control-forwarded `x-symbiotic-run` value in operator-accessible
    run/audit records (if a deployment does not expose that run ID, Procedure A
    cannot be used after an uncertain result lacking a `request_id`, and only
    **Procedure B** applies when a diagnostic emits `request_id`).
  A durable pre-launch `in_flight` crash journal for `SIGKILL`/host power-loss
  recovery is tracked in
  [`#233`](https://github.com/symbiotic-build/symbiotic-foundation/issues/233).

  **Gateway accounting requirements and bidirectional verification basis (`GW-ACC-*` anchors link to [`#test-gw-acc-*`](#acceptance-evidence-index), and each cited test links back here via relative `#req-gw-acc-*` comments):**
  - **Pre-launch vs post-launch receipt boundary (`cli/mod.rs`):** Pre-dispatch
    `gateway_stopping` refusals (`L980-L985`, `L1289-L1294`) return before a
    `request_id` is allocated and write no receipt. Once `request_id` is
    allocated ([`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1307-L1571)),
    every pre-launch error **except `quota_exhausted`** still returns before
    `drivers::run_driver` without writing an `outbox.sqlite` receipt —
    specifically non-quota `CliPool::acquire` refusals (`family_not_configured`,
    `unsupported_*`, `invalid_input`, `account_unavailable`,
    `cooldown_persist_failed` at `L1311-L1339`), post-admission `gateway_stopping`
    refusals (`L1341-L1347`, `L1459-L1469`), pre-launch caller disconnects or
    `protocol_error` frames observed before `ServerFrame::Started` (`L1348-L1354`,
    `L1459-L1469`, and `L1552-L1571`), runtime temp-dir `io_error` (`L1356-L1361`),
    `McpRelay::start` `mcp_relay_failed` (`L1365-L1373`), and pre-launch send-gate
    `cooldown_persist_failed` / `account_unavailable` (`L1507-L1550`) — so no
    child was spawned and no receipt reconciliation applies. Conversely,
    `quota_exhausted` (`L1314-L1336` and `L1471-L1505` via `persist_quota_refusal`)
    and every invocation entering `drivers::run_driver`
    ([`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1580-L1768)) —
    including driver failures returned before or after child spawn, post-dispatch
    malformed-frame `protocol_error` cancellations (`L1621-L1624`, `L1708-L1714`),
    `invocation_timed_out`, and post-dispatch shutdown cancellations — commit a
    durable `RequestRecord` to `outbox.sqlite` (`GW-ACC-1A`, `GW-ACC-1B`,
    `GW-ACC-1C`, `GW-ACC-7`).
  - <a id="req-gw-acc-1a"></a>`GW-ACC-1A` (**Active** · *Socket fault-injection test* · [Evidence](#test-gw-acc-1a)): **Durable completed/failed receipt persistence:**
    Every completed or failed native CLI/MCP invocation commits its
    post-attempt `RequestRecord` to `outbox.sqlite` (`insert_durable`) before
    returning `ServerFrame::Completed` or `ServerFrame::Error`, surfacing
    `receipt_persist_failed` with the generated `request_id` and latching clean
    shutdown drain to `StateUnavailable` if persistence fails — verified by
    [`cli::tests::gateway_cli_returns_uncertain_error_with_request_id_when_outbox_insert_fails`](../../crates/symbiotic-gateway/src/cli/mod.rs#L3866-L3980).
  - <a id="req-gw-acc-1b"></a>`GW-ACC-1B` (**Active** · *Socket timeout & shutdown fault-injection tests* · [Evidence](#test-gw-acc-1b)): **Timeout & post-dispatch shutdown receipt persistence with partial usage:**
    Timed-out (`invocation_timed_out`, `status: 504`) and post-dispatch
    cancelled invocations retain decoded partial usage on their durable
    `RequestRecord` (writing `usage: null` only when no usage fields arrived)
    and surface `receipt_persist_failed` + shutdown `StateUnavailable` on outbox
    write failure — verified by
    [`cli::tests::gateway_cli_emits_invocation_timed_out_and_preserves_usage`](../../crates/symbiotic-gateway/src/cli/mod.rs#L3121-L3216)
    and
    [`cli::tests::gateway_cli_shutdown_and_timeout_surface_receipt_persist_failure`](../../crates/symbiotic-gateway/src/cli/mod.rs#L3982-L4106).
  - <a id="req-gw-acc-1c"></a>`GW-ACC-1C` (**Active** · *Socket quota-refusal fault-injection test* · [Evidence](#test-gw-acc-1c)): **Quota-exhaustion refusal receipt persistence:**
    Native `quota_exhausted` refusals (`status: 402`) commit their durable
    `RequestRecord` to `outbox.sqlite` before closing/emitting the error frame,
    surfacing `receipt_persist_failed` and latching shutdown `StateUnavailable`
    if persistence fails — verified by
    [`cli::tests::gateway_cli_quota_refusal_surfaces_receipt_persist_failure_and_shutdown_error`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4333-L4435).
  - <a id="req-gw-acc-2a"></a>`GW-ACC-2A` (**Active** · *Native CLI + real Core integration test* · [Evidence](#test-gw-acc-2a)): **Codex weekly quota refusal, `default_model`/family fallback resolution, `allow_over_limit`, & clean `reconcile`:**
    Codex native accounts check Core weekly quota gating; on refusal,
    `POST /agent/streams/harness` (already open with HTTP `200`
    `application/x-ndjson`) emits `ServerFrame::Error { code: "quota_exhausted" }`
    while persisting `status: 402` (`refused: "quota_exhausted"`) with `model`
    resolved as `(1) invoke.model`, `(2) attributed exhausted account's default_model`
    (preserved across heterogeneous exhausted pools in [`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1324-L1328)),
    `(3) configured invoke.family label` (for example, `"coding"` when a
    `codex-exec` account is configured under `family: "coding"`), and reopens on
    Core `allow_over_limit` with registered `job.create` + captured usage passing
    daily `reconcile` (`passed: true`) — verified by
    [`gateway_cli_codex_real_core_refusal_allowance_and_reconcile`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L69-L594).
  - <a id="req-gw-acc-2b"></a>`GW-ACC-2B` (**Active** · *Unit + native CLI + real Core integration tests* · [Evidence](#test-gw-acc-2b)): **Absent/empty CLI usage -> `usage: null` -> Core `requests.without_usage`:**
    Completed native turns without provider usage fields emit `usage: null`
    rather than empty objects or fabricated zeros, causing Core daily
    `reconcile` to flag them under `requests.without_usage` — verified by
    [`records::tests::request_records_cli_empty_usage_maps_to_none`](../../crates/symbiotic-gateway/src/records.rs#L726-L744)
    and
    [`gateway_cli_terminal_response_without_usage_appears_in_core_reconcile_without_usage`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L771-L958).
  - <a id="req-gw-acc-2c"></a>`GW-ACC-2C` (**Active** · *Indirect shared-gate HTTP passthrough fixtures* · [Evidence](#test-gw-acc-2c)): **Shared quota gate `window_reset` and `below_limit` reopening:**
    Shared `Records` gates reopen on elapsed `resets_at` (`window_reset`) or
    newer `below_limit` usage readings via [`records.rs`](../../crates/symbiotic-gateway/src/records.rs#L493-L536)
    — evidenced indirectly by HTTP passthrough fixtures
    [`request_records_passed_weekly_reset_opens_the_gate_without_core`](../../crates/symbiotic-gateway/src/request_record_tests.rs#L346-L374)
    and
    [`closed_usage_below_limit_releases_waiting_requests_and_logs_one_transition`](../../crates/symbiotic-gateway/src/quota_usage_tests.rs#L83-L138)
    (native-boundary admission after `window_reset` or newer `below_limit`
    remains unverified at the native CLI socket boundary, and Core reconciliation
    after legitimate reopening is tracked in [`#229`](https://github.com/symbiotic-build/symbiotic-foundation/issues/229)).
  - <a id="req-gw-acc-3a"></a>`GW-ACC-3A` (**Active** · *Real SQLite + Core RPC integration test* · [Evidence](#test-gw-acc-3a)): **Operation (`job_id`) outbox-first lookup and Core `events.since` deduplication:**
    Collecting pending `outbox.sqlite` rows for `job_id` first and paginating
    Core `events.since` from `"after": 0` through `"events": []` deduplicates
    records by `request_id` — verified by
    [`gateway_cli_receipt_recovery_deduplicates_pending_outbox_and_core_events`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L596-L769).
  - <a id="req-gw-acc-3b"></a>`GW-ACC-3B` (**Active** · *Real SQLite + Core RPC integration test* · [Evidence](#test-gw-acc-3b)): **Exact `request_id` outbox-first lookup and Core pagination:**
    Checking pending `outbox.sqlite` by `request_id` first stops without calling
    Core on a pending hit and otherwise pages Core `events.since` from `"after": 0`
    until matched or `"events": []` — verified by
    [`gateway_cli_exact_request_id_recovery_checks_pending_outbox_then_pages_core`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L960-L1134).
  - <a id="req-gw-acc-3c"></a>`GW-ACC-3C` (**Active** · *Documented recovery `sh` script execution test* · [Evidence](#test-gw-acc-3c)): **Documented Procedures A & B shell scripts (`fail_page2`, multi-page `events.since`, empty `job_id`, unset guard, full receipt preservation, `not_found`):**
    Executing the four marker-delimited `README.md` scripts verifies
    `OUTBOX_SNAPSHOT` preservation & `INCOMPLETE:` exit `2` retaining the
    Step-1 pending count on `fail_page2`, clean multi-page nonempty
    `events.since` pagination & deduplication exit `0` preserving complete
    `record` JSON including `usage`, acceptance of `RUN_ID=""` for
    leading-hyphen empty `job_id`s while rejecting unset `RUN_ID`, and
    `not_found` exit `1` — verified by
    [`gateway_cli_documented_recovery_scripts_handle_dedup_and_later_page_failure`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L1136-L1513).
  - <a id="req-gw-acc-4a"></a>`GW-ACC-4A` (**Active** · *Socket header validation test* · [Evidence](#test-gw-acc-4a)): **Header identity validation & `local-worker` default:**
    Non-ASCII or invalid `x-symbiotic-machine` / `x-symbiotic-run` headers fail
    fast with HTTP `400` (`machine_identity_invalid` / `run_identity_invalid`) and
    spawn zero CLIs, while absent `x-symbiotic-machine` defaults to `local-worker`
    — verified by
    [`cli::tests::gateway_cli_rejects_non_ascii_machine_header_and_defaults_when_absent`](../../crates/symbiotic-gateway/src/cli/mod.rs#L5079-L5276).
  - <a id="req-gw-acc-4b"></a>`GW-ACC-4B` (**Active** · *Socket timeout reclaim fixture + `GOAWAY` code inspection* · [Evidence](#test-gw-acc-4b)): **Silent-socket & stalled initial `Invoke` upload timeout reclaim:**
    Silent initial connections close at `io_timeout_seconds` without an
    invocation frame, stalled initial `Invoke` uploads on an opened stream emit
    `ServerFrame::Error { code: "io_timeout", ... }` with zero CLI spawns,
    active sibling streams on the same HTTP/2 connection stay alive until their
    flow-controlled replies finish completing at the client, and once active
    streams complete a fresh connection acquires capacity up to
    `max_connections` — verified by
    [`cli::tests::gateway_cli_stalled_initial_upload_times_out_and_releases_connection_permit`](../../crates/symbiotic-gateway/src/cli/mod.rs#L5278-L5628)
    (with immediate HTTP/2 `GOAWAY` via `conn.as_mut().graceful_shutdown()` on
    `io_timeout` verified by code inspection in
    [`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L913-L970)).
  - <a id="req-gw-acc-5a"></a>`GW-ACC-5A` (**Active** · *Socket cooldown-slot synchronization test* · [Evidence](#test-gw-acc-5a)): **Account slot held across `queue.sqlite` cooldown persistence:**
    On unsuccessful invocations with cooldown enabled, Gateway holds the account
    slot across the `queue.sqlite` cooldown write before releasing admission —
    verified by
    [`cli::tests::gateway_cli_slot_remains_held_while_cooldown_persists`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4437-L4579).
  - <a id="req-gw-acc-5b"></a>`GW-ACC-5B` (**Active** · *Pool unit selection test* · [Evidence](#test-gw-acc-5b)): **Cooldown-failed account skipped in favor of healthy sibling:**
    Pool selection skips accounts marked `cooldown_persist_failed` and selects
    healthy sibling accounts — verified by
    [`cli::tests::cli_pool_skips_cooldown_failed_account_and_selects_healthy_sibling`](../../crates/symbiotic-gateway/src/cli/mod.rs#L2038-L2089).
  - <a id="req-gw-acc-5c"></a>`GW-ACC-5C` (**Active** · *Dual-listener cooldown fault-injection test* · [Evidence](#test-gw-acc-5c)): **Per-account `cooldown_persist_failed` isolation & HTTP `503` blocking:**
    Cooldown write failures are published scoped per account via shared
    `AccountAdmission` / `ModelRateState` under the send lock, latch shutdown
    drain to `StateUnavailable`, and cause shared HTTP passthrough routes on the
    affected account to check `is_cooldown_write_failed()` before quota/credential
    gates and return HTTP `503` `cooldown_persist_failed` with zero upstream
    calls and stored `refused: "cooldown_persist_failed"` + `usage: null`
    (excluded from Core's `requests.without_usage` and unauthorized-spending
    checks in [`reconcile.rs`](../../crates/symbiotic-core-service/src/reconcile.rs#L89-L131))
    — verified by
    [`cli::tests::gateway_cli_cooldown_persist_failure_surfaces_error_and_halts_admission`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4581-L5077).
  - <a id="req-gw-acc-6a"></a>`GW-ACC-6A` (**Active** · *Config validation unit test* · [Evidence](#test-gw-acc-6a)): **`passthrough.health_path` requires non-empty `passthrough.routes`:**
    Gateway config loading rejects `passthrough.health_path` when
    `passthrough.routes` is empty — verified by
    [`cli::tests::cli_config_rejects_passthrough_health_path_without_routes`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1909-L1932).
  - <a id="req-gw-acc-6b"></a>`GW-ACC-6B` (**Active** · *Dual-listener health-snapshot test* · [Evidence](#test-gw-acc-6b)): **Health publication resilience & `"stopping"` shutdown state:**
    Gateway publishes `"admission_error": "cooldown_persist_failed"` for an
    affected shared-account route while keeping both listeners running across
    transient health-snapshot write errors, and enforces `"state": "stopping"` on
    clean stop — verified by
    [`cli::tests::gateway_cli_cooldown_persist_failure_surfaces_error_and_halts_admission`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4581-L5077).
  - <a id="req-gw-acc-7"></a>`GW-ACC-7` (**Active** · *Socket shutdown drain fixture + `outbox.flush()` code inspection* · [Evidence](#test-gw-acc-7)): **Clean shutdown invocation drain & outbox flush barrier:**
    Graceful shutdown rejects late native dispatches (`gateway_stopping`),
    drains active invocations, and persists their durable receipts — verified by
    [`cli::tests::gateway_cli_clean_shutdown_drains_active_invocation_and_rejects_late_dispatch`](../../crates/symbiotic-gateway/src/cli/mod.rs#L2732-L2995)
    (with `outbox.flush().await` before exit verified by code inspection in
    [`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L780-L787)).
  - <a id="req-gw-acc-8"></a>`GW-ACC-8` (**Active** · *Harness CLI admission test + Gateway stand-in socket fixture; live CLIs & `codex-exec` socket boundary unverified* · [Evidence](#test-gw-acc-8)): **Driver `json_schema` admission bounds, `null` handling, & `structured_output` non-validation contract:**
    `agy-print`, `claude-print`, and `codex-exec` accept `json_schema`. Admission
    limits apply at three distinct layers before any child spawn (and write no
    `RequestRecord`): `(1)` `symbiotic-harness` CLI `--json-schema` file read
    ([`main.rs`](../../crates/symbiotic-harness/src/main.rs#L148-L164), verified by
    [`harness_binary_rejects_oversized_files_and_null_schema_before_socket_connect`](../../crates/symbiotic-harness/tests/cli_admission.rs#L4-L100))
    rejects files exceeding `16 MiB` (`MAX_NDJSON_FRAME_BYTES`) or explicit JSON
    `null` (`invalid_input`, non-zero exit) before dialing; `(2)`
    `symbiotic-harness` `Invoke` encoding before connect (verified by code
    inspection in [`lib.rs`](../../crates/symbiotic-harness/src/lib.rs#L1437-L1447))
    rejects any full serialized `ClientFrame::Invoke` NDJSON line exceeding
    `16 MiB` before dialing (`HarnessError::InvalidInput`, non-zero exit); `(3)`
    Gateway `claude-print` admission
    ([`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L544-L553),
    [`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L593-L609))
    enforces a `64 KiB` (`MAX_ARGV_ELEMENT_BYTES`) compact-JSON argv limit for
    `claude-print` only (`agy-print` and `codex-exec` pass schemas via temp
    files), refusing with `ServerFrame::Error { code: "invalid_input", ... }`.
    JSON `null` is treated as absent (`None`) across driver event parsers
    (`claude.rs`, `agy_print.rs`), fallback text extraction in
    [`try_extract_structured_output`](../../crates/symbiotic-gateway/src/cli/drivers/mod.rs#L214-L233),
    and wire `ServerFrame::Completed.structured_output` decoding. When `json_schema`
    is omitted (`None`), schema-free `agy-print` plain-text calls succeed with
    `status: "success"` (verified by
    [`cli::tests::gateway_cli_rejects_non_ascii_machine_header_and_defaults_when_absent`](../../crates/symbiotic-gateway/src/cli/mod.rs#L5079-L5276)).
    By stand-in socket fixture
    ([`cli::tests::gateway_cli_claude_delivers_json_schema_arg_and_refuses_oversized_schema`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4108-L4331)),
    `claude-print` receives `--json-schema`, refuses `>64 KiB` schemas with
    `invalid_input`, and emits `status: "success"`, `structured_output: None`
    when structured output is absent or fallback text is raw/fenced JSON `null`,
    while schema-present `agy-print` succeeds with `structured_output: Some({"ok": true})`
    on fenced `{"ok":true}` fallback text and fails with `driver_failed` on
    raw/fenced JSON `null` fallback text (live CLIs remain unverified). By code
    inspection, stored `RequestRecord.status == 502` on `driver_failed` is
    assigned separately in Gateway
    ([`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1588-L1599),
    [`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1707-L1743)),
    [`try_extract_structured_output`](../../crates/symbiotic-gateway/src/cli/drivers/mod.rs#L214-L233)
    checks only JSON syntax (`serde_json::from_str`) and does not validate parsed
    JSON against `json_schema` (so strict callers must validate both
    `HarnessResult.structured_output.is_some()` and schema conformance), and
    `codex-exec` emits `status: "success"`, `structured_output: None`
    ([`codex.rs`](../../crates/symbiotic-gateway/src/cli/drivers/codex.rs#L244-L258))
    when structured output is absent (socket boundary untested).

  #### Acceptance Evidence Index

  | Evidence ID | Requirement | Test / Verification Selectors |
  |---|---|---|
  | <a id="test-gw-acc-1a"></a>`TEST-GW-ACC-1A` | [`GW-ACC-1A`](#req-gw-acc-1a) | [`gateway_cli_returns_uncertain_error_with_request_id_when_outbox_insert_fails`](../../crates/symbiotic-gateway/src/cli/mod.rs#L3866-L3980) |
  | <a id="test-gw-acc-1b"></a>`TEST-GW-ACC-1B` | [`GW-ACC-1B`](#req-gw-acc-1b) | [`gateway_cli_emits_invocation_timed_out_and_preserves_usage`](../../crates/symbiotic-gateway/src/cli/mod.rs#L3121-L3216), [`gateway_cli_shutdown_and_timeout_surface_receipt_persist_failure`](../../crates/symbiotic-gateway/src/cli/mod.rs#L3982-L4106) |
  | <a id="test-gw-acc-1c"></a>`TEST-GW-ACC-1C` | [`GW-ACC-1C`](#req-gw-acc-1c) | [`gateway_cli_quota_refusal_surfaces_receipt_persist_failure_and_shutdown_error`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4333-L4435) |
  | <a id="test-gw-acc-2a"></a>`TEST-GW-ACC-2A` | [`GW-ACC-2A`](#req-gw-acc-2a) | [`gateway_cli_codex_real_core_refusal_allowance_and_reconcile`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L69-L594) |
  | <a id="test-gw-acc-2b"></a>`TEST-GW-ACC-2B` | [`GW-ACC-2B`](#req-gw-acc-2b) | [`request_records_cli_empty_usage_maps_to_none`](../../crates/symbiotic-gateway/src/records.rs#L726-L744), [`gateway_cli_terminal_response_without_usage_appears_in_core_reconcile_without_usage`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L771-L958) |
  | <a id="test-gw-acc-2c"></a>`TEST-GW-ACC-2C` | [`GW-ACC-2C`](#req-gw-acc-2c) | [`request_records_passed_weekly_reset_opens_the_gate_without_core`](../../crates/symbiotic-gateway/src/request_record_tests.rs#L346-L374), [`closed_usage_below_limit_releases_waiting_requests_and_logs_one_transition`](../../crates/symbiotic-gateway/src/quota_usage_tests.rs#L83-L138) |
  | <a id="test-gw-acc-3a"></a>`TEST-GW-ACC-3A` | [`GW-ACC-3A`](#req-gw-acc-3a) | [`gateway_cli_receipt_recovery_deduplicates_pending_outbox_and_core_events`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L596-L769) |
  | <a id="test-gw-acc-3b"></a>`TEST-GW-ACC-3B` | [`GW-ACC-3B`](#req-gw-acc-3b) | [`gateway_cli_exact_request_id_recovery_checks_pending_outbox_then_pages_core`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L960-L1134) |
  | <a id="test-gw-acc-3c"></a>`TEST-GW-ACC-3C` | [`GW-ACC-3C`](#req-gw-acc-3c) | [`gateway_cli_documented_recovery_scripts_handle_dedup_and_later_page_failure`](../../crates/symbiotic-gateway/tests/cli_real_core.rs#L1136-L1513) |
  | <a id="test-gw-acc-4a"></a>`TEST-GW-ACC-4A` | [`GW-ACC-4A`](#req-gw-acc-4a) | [`gateway_cli_rejects_non_ascii_machine_header_and_defaults_when_absent`](../../crates/symbiotic-gateway/src/cli/mod.rs#L5079-L5276) |
  | <a id="test-gw-acc-4b"></a>`TEST-GW-ACC-4B` | [`GW-ACC-4B`](#req-gw-acc-4b) | [`gateway_cli_stalled_initial_upload_times_out_and_releases_connection_permit`](../../crates/symbiotic-gateway/src/cli/mod.rs#L5278-L5628); HTTP/2 `GOAWAY` (`graceful_shutdown()`) verified by code inspection ([`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L913-L970)) |
  | <a id="test-gw-acc-5a"></a>`TEST-GW-ACC-5A` | [`GW-ACC-5A`](#req-gw-acc-5a) | [`gateway_cli_slot_remains_held_while_cooldown_persists`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4437-L4579) |
  | <a id="test-gw-acc-5b"></a>`TEST-GW-ACC-5B` | [`GW-ACC-5B`](#req-gw-acc-5b) | [`cli_pool_skips_cooldown_failed_account_and_selects_healthy_sibling`](../../crates/symbiotic-gateway/src/cli/mod.rs#L2038-L2089) |
  | <a id="test-gw-acc-5c"></a>`TEST-GW-ACC-5C` | [`GW-ACC-5C`](#req-gw-acc-5c) | [`gateway_cli_cooldown_persist_failure_surfaces_error_and_halts_admission`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4581-L5077) |
  | <a id="test-gw-acc-6a"></a>`TEST-GW-ACC-6A` | [`GW-ACC-6A`](#req-gw-acc-6a) | [`cli_config_rejects_passthrough_health_path_without_routes`](../../crates/symbiotic-gateway/src/cli/mod.rs#L1909-L1932) |
  | <a id="test-gw-acc-6b"></a>`TEST-GW-ACC-6B` | [`GW-ACC-6B`](#req-gw-acc-6b) | [`gateway_cli_cooldown_persist_failure_surfaces_error_and_halts_admission`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4581-L5077) |
  | <a id="test-gw-acc-7"></a>`TEST-GW-ACC-7` | [`GW-ACC-7`](#req-gw-acc-7) | [`gateway_cli_clean_shutdown_drains_active_invocation_and_rejects_late_dispatch`](../../crates/symbiotic-gateway/src/cli/mod.rs#L2732-L2995); `outbox.flush().await` verified by code inspection ([`cli/mod.rs`](../../crates/symbiotic-gateway/src/cli/mod.rs#L780-L787)) |
  | <a id="test-gw-acc-8"></a>`TEST-GW-ACC-8` | [`GW-ACC-8`](#req-gw-acc-8) | [`harness_binary_rejects_oversized_files_and_null_schema_before_socket_connect`](../../crates/symbiotic-harness/tests/cli_admission.rs#L4-L100), [`gateway_cli_claude_delivers_json_schema_arg_and_refuses_oversized_schema`](../../crates/symbiotic-gateway/src/cli/mod.rs#L4108-L4331); encode-before-connect verified by code inspection ([`lib.rs`](../../crates/symbiotic-harness/src/lib.rs#L1437-L1447)) |

On the covered `symbiotic-ai-runtime` and `symbiotic-credential-process` paths,
before accepting an attempt, Foundation durably reserves its enforceable charge
bound. It records the attempt identity so replay or a lost reply cannot allocate
a second dispatch or account for the same attempt twice. A known pre-transport
zero-charge failure can release the reservation; success settles measured usage.
Timeouts, uncertain provider failures and crashes retain an unknown charge and its
reservation until reconciliation. Missing usage is unknown, never fabricated zero.
Output-commit refusal in Memory does not release spend already incurred.

A lost dispatch reply is recovered by authenticated same-attempt status/receipt
lookup. It does not authorize replaying the provider request. Unknown external
outcomes stop automatic resubmission and require reconciliation. Single-use permits
protect Foundation handoff; they do not promise exactly-once external execution.
The local backend describes its [unresolved-request guard](model-egress.md#shared-direct-request-failure-budget),
[recovery status](model-egress.md#same-attempt-recovery-v4),
and [replay rules](model-egress.md#revocation-replay-and-unknown-charges).

Dispatch requires an explicit runtime `state_dir`; `Runtime::in_memory()` and
`state_dir: None` refuse with the typed `SpendLedgerUnavailable` error. Foundation
does not invent a default persistence path.

On those covered `symbiotic-ai-runtime` and `symbiotic-credential-process` paths,
automatic retry requires evidence that the failed attempt was pre-transport or
otherwise known zero-charge. An attempt whose transport may have started is never
blindly resent: an uncertain timeout or other unknown outcome enters Foundation's
same-attempt recovery and reconciliation path. An error class or unused attempt
allowance alone does not establish that retry is safe.
The current retry-class inventory is in [AI runtime](ai-runtime.md#policy-knobs).
The shared queued chat, embedding, rerank and classification paths retain unknown
charge after uncertain raw-provider failures and stop retries regardless of error class
or unused attempt allowance. A trusted adapter may explicitly establish KnownZero;
only that evidence permits release and retry. Credential permit consumption and ledger reservation are
one immediate SQLite transaction; completion and accounting settlement are also
atomic. The version-3 Memory-facing protocol returns the accepted attempt identity and a typed
Foundation receipt reference. Its spend state is a ledger observation, never a consumer
reservation or settlement instruction. The local backend orders authenticated grant
revision publication with acceptance as described in [model egress](model-egress.md#revocation-replay-and-unknown-charges).

For example, a request-bound invocation allows at most two provider requests. One
attempt is accepted, then times out after transport starts. Foundation retains its
reservation as unknown and returns recovery status; Memory stores the receipt
reference without committing an absent result. The unused second request does
not justify automatically retrying an uncertain first attempt.

Enforceable provider-request and attempt bounds are advertised separately from
measured or estimated money. Token counts, catalogue tariffs and provider-reported
cost may support monetary reporting, but an estimate is not an upper reservation.
No hard dollar ceiling is promised until an enforceable monetary reservation
contract is chosen. The current credential backend supports one provider request
per permit, finite invocation/attempt limits and no monetary budget unit; see
[model egress](model-egress.md#revocation-replay-and-unknown-charges).

## Storage and credentials

Memory's canonical data store is zvec. That choice does not constrain Foundation's
operational persistence: queue and attempt state, spend reservations, replay
records and recovery receipts are separate from Memory's canonical records.
Foundation may use SQLite for this state. It is not a second Memory database or
a duplicate data authorization engine.

Integration/provider credentials remain in the secrets store, accessed through
Foundation's credential boundary. Removing field-level encryption from Memory
does not remove provider secret protection. Secrets must not enter prompts,
protocol replies, tracked configuration values, ordinary logs or raw diagnostics.
Encryption at rest and physical deployment protections are the deployer's choice.
Memory access control protects callers of its API, not actors who can read its files.

Use the current state format only; there are no pre-release migration or legacy
reader requirements. Re-ingest rebuildable data from raw inputs. Unresolved paid
attempts must be reconciled before retiring replay/accounting state: rebuilding a
cache or Memory index does not authorize forgetting an uncertain provider charge.
Invalidation of cached and recoverable output when an input is erased before its
recovery deadline is defined by
[Memory's redesign](https://github.com/symbiotic-sh/symbiotic-memory/issues/545).

## Supported modes and trusted channels

Passthrough routes and native CLI sessions (`symbiotic-gateway` `cli`) serve
trusted same-UID hosts or authenticated Spaceport worker streams outside
Memory's data authorization. Under the two-plane spend contract above, both share
`AccountAdmission` capacity/cooldown gates and `outbox.sqlite` ->
`symbiotic-core-service` (`RequestRecord`) delivery without pre-dispatch spend
reservations or same-attempt replay recovery; callers must not blindly resubmit
interrupted or timed-out runs.

Foundation supports embedded and service use, local and remote provider bindings,
and keyless providers. Model execution does not require end-user login. Provider
authentication (such as an API key) is distinct from gateway authentication of callers.
The current backend's transport and capability limits are documented in
[model egress](model-egress.md#deployment-and-credentials); required adapter work
must pass through the same execution boundary.

Memory's instance setting is `authentication: none | gateway`, with a separate
`access_control` setting. These are Memory settings, not new Foundation API fields.

| Authentication | Access control | Caller contract |
|---|---|---|
| `none` | off | Single tenant and stable local owner, created atomically on first open. Every caller able to reach the API has owner authority; supplied credentials are refused with `AuthenticationNotConfigured`, and public `tenants.create` is refused. Agent names are provenance labels. |
| `gateway` | off | Only the configured gateway's authenticated channel attaches a verified caller; all tenant principals have data access. |
| `gateway` | on | The gateway supplies verified identity; Memory checks caller and provider data access. |
| `none` | on | Refused with `ModeConstraint`. |

Public clients cannot set the optional verified caller envelope. Gateway mode
requires a bound authenticated channel (for example, Unix peer credentials or
mutual TLS). Gateway revocation must cut off the caller's open feeds/streams;
its detailed stream contract belongs to the gateway, not the model scheduler.
Audit records distinguish local unverified and gateway-verified identity.

Switching from `none` to `gateway` requires an exclusive reopen, draining streams
and tasks and attaching the existing tenant/owner. Data is unchanged and history
is never retroactively authenticated. Switching to `none` is refused with multiple
tenants or access control enabled.

The Unix, same-UID credential process with owner-only files is one supported local
backend. Its requirements apply when that backend is chosen. They do not prescribe
OS users, hosts, sandboxes, file layout or transport for every deployment. Other
trusted transports require implementation and qualification when a deployment
needs them; the boundary contract does not claim they already exist.

## Bounds as labelled settings

A general claim that the runtime is bounded requires explicit admission and
maintenance settings. Each setting must state its unit, scope, default (or required
explicit value), enforcement point, hard versus soft behavior, and benchmark or
reasoning basis. Unmeasured values are labelled provisional settings, not proven
capacity or operator-chosen constants. Raising a qualified limit needs evidence
at the new size.

| Setting family | Required distinction |
|---|---|
| Pending admission | Count and bytes; refuse before exceeding a hard admission bound. An in-flight concurrency cap alone does not bound pending work. |
| Request/response | Encoded input, response and frame bytes, output tokens, timeouts and total attempts; enforced at the applicable admission/transport boundary. |
| Cache | Age and byte settings; label sweep-based targets as soft limits. A hard byte bound requires enforcement before allocation/write, not a later sweep. |
| Maintenance | Items/bytes processed per batch and idle cadence; retained history must not turn one request into an unbounded scan. |
| Account execution | Concurrency and pacing settings with explicit account sharing; distinguish configured limits from measured capacity. |

Existing runtime retention defaults are documented in [AI runtime](ai-runtime.md#persistence).
They do not establish pending count/byte bounds, hard cache admission or incremental
idle maintenance. Those remain implementation work under this contract; this
contract introduces no arbitrary numeric defaults for the existing HTTP runtime.

For the native CLI / MCP relay boundary, the following hard admission caps are
**provisional unmeasured settings** (not proven capacity or operator-chosen
constants; both total peak memory under concurrent load and the suitability of
the 32-connection headroom remain unverified, and raising them requires
measurement at the new size):

| Constant | Value & unit | Scope & enforcement point | Rationale & hard behavior |
|---|---|---|---|
| `MAX_RELAY_CONNECTIONS` | `32` TCP connections (count) | Per active gateway `McpRelay` loopback listener (pre-body accept gate) | Tentative unverified headroom for short-lived HTTP/1.1 connection churn above the 16-request limit while failing excess connections fast (`crates/symbiotic-gateway/src/cli/mcp_relay.rs`). |
| `MAX_PENDING_MCP_CALLS` | `16` admitted requests/notifications (count, `16 MiB` max encoded HTTP body each) | Per active `McpRelay` instance, acquired immediately after method/path/Bearer checks before body read | Caps aggregate incoming encoded HTTP body allowance to `16 * 16 MiB = 256 MiB` per active invocation (excluding per-handler decoded `serde_json::Value` and outgoing frame buffers; total peak memory remains unverified); excess calls fail fast with HTTP `429 mcp_too_many_pending_calls` (`crates/symbiotic-gateway/src/cli/mcp_relay.rs`). |
| `MAX_CONCURRENT_MCP_TASKS` | `16` concurrent worker tool tasks (count) | Per active `HarnessClient` stream loop via `try_acquire_owned()` before spawning or retaining body | Pairs 1:1 with `MAX_PENDING_MCP_CALLS`; excess requests drop the body immediately (retaining only scalar `rpc_id`) and emit `429 worker_too_many_pending_mcp_calls` without blocking terminal frames (`crates/symbiotic-harness/src/lib.rs`). |
