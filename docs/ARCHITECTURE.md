# Symbiotic Foundation Architecture

Status: execution infrastructure implemented; boundary alignment and consumer adoption
remain in progress.

This workspace contains reusable AI execution contracts. It is intentionally
not the Symbiotic product runtime and not the memory engine.

The [Foundation boundary contract](architecture/boundary.md) is authoritative for
ownership, provider-principal authorization, grant-revision ordering, spend,
storage scope and supported modes. This document maps the current crates; existing
APIs still require changes to meet that contract.

## Crate Boundaries

- [`symbiotic-core-service`](../crates/symbiotic-core-service/README.md) owns the local job, request, budget and decision store with append-only events and reconciliation.

```mermaid
flowchart TB
    Core["symbiotic-core\nids, labels, retry policy"]
    Queue["symbiotic-queue\ndurable work contracts"]
    Trace["symbiotic-trace\ninvocation traces and sinks"]
    Model["symbiotic-model\nprovider-neutral model contracts"]
    AiRuntime["symbiotic-ai-runtime\nstateful provider runtime"]
    Sqlite["symbiotic-queue-sqlite\npersistent backend"]

    Core --> Queue
    Core --> Trace
    Core --> Model
    Queue --> Trace
    Trace --> Model
    Model --> AiRuntime
    Queue --> Sqlite
    Sqlite --> AiRuntime

    Egress["symbiotic-egress\nversioned client and schema"] --> Model
    Credential["symbiotic-credential-process\nsecrets, permits, recovery"] --> Egress
    Credential --> AiRuntime
    Memory["Memory\ndata authorization and derivations"] --> Egress
```

### `symbiotic-core`

Owns tiny stable vocabulary, the dependency-light `retry` module, and the
serde-only contract modules `decision` and `event`
([crate README](../crates/symbiotic-core/README.md)):

- `TraceId`
- `QueueId`
- `QueueItemId`
- `ModelIdentity`
- `RoleBinding`
- `InvocationSource`
- `ModelTier`

`retry` exposes `parse_retry_after`, `backoff_ms`, and `delay_ms` with plain
inputs. It uses `httpdate` for dates and `thiserror` for typed errors; it has no
HTTP client, async runtime, queue, or database dependency. `symbiotic-model`
adapts HTTP headers and queue identities to this shared policy.

It must not accumulate product behavior. Existing policy vocabulary outside the
[boundary contract](architecture/boundary.md) is pending cleanup.

### `symbiotic-queue`

Owns durable execution vocabulary:

- enqueue;
- claim;
- heartbeat;
- complete;
- fail;
- dead-letter;
- reclaim expired leases;
- queue events.

It must not know about models, prompts, tokens, provider auth, usage, or cost.

Two backends implement it. `MemoryQueue` lives in this crate: it is
in-process, has no storage dependency and keeps a bounded terminal history.
The local SQLite backend is the separate `symbiotic-queue-sqlite` crate. Both
pass the shared conformance checks (`queue_backend_conformance!`, feature
`conformance`). The contracts above need no storage, and a
separate crate (not a feature) keeps it that way in any build: feature
unification cannot add SQLite to a graph that names only the contracts
(`symbiotic-trace`, `symbiotic-model`'s queue runtime, or a host with its own
queue). The backend supports
idempotent enqueue, active-key uniqueness across SQLite handles, claim leases,
lease-owner checks, heartbeat, complete, fail/retry/dead-letter, cooldowns,
expired-lease reclaim, queue events, reopen/resume tests, and multi-connection
claim/idempotency tests.

`complete`, `fail`, and `heartbeat` reject expired leases even if the worker id
still matches. That keeps an old process from acknowledging work after a restart
or lease handoff. A force enqueue may create a new item after a terminal
duplicate, but active duplicates share the existing item.

Apalis, taskmill, and qoxide remain references only unless an adapter proves a
clean fit.

### `symbiotic-model`

Owns provider-neutral model contracts:

- chat;
- embeddings;
- rerank;
- classification (typed Noul / Choice / Score questions answered with
  probabilities; see [classification](architecture/classification.md));
- OpenAI Responses requests with function tools, and the function calls in
  their answers (`responses`), for the agent runtime;
- future vision/media/agent-task capabilities;
- provider identity and capability descriptions;
- auth mode descriptions;
- credential resolution trait;
- provider-neutral errors.

Current implementations include hash/test providers, OpenAI-compatible chat,
Gemini and OpenAI/Ollama compatible embeddings, Cohere-compatible rerank,
TypeSafe System One classification (`JevClassifierProvider`),
chat-backed classification (`ChatClassifierProvider`), a static test
classifier, exact response cache, queue-bound chat/embedding/rerank/classifier
wrappers, and retry classification. Native interactive/session CLIs run in
`symbiotic-gateway` (`cli`), while `symbiotic-model`'s queued `genai` adapter
remains a migration target; the public contract remains ours.

`ModelRegistry` validates one JSON configuration of model entries, tenant/provider
bindings and account policies. Provider classes confer no data authority;
[Memory authorizes provider principals](architecture/boundary.md#tenant-provider-bindings-and-data-access).

The queue-bound wrappers (`QueuedChatProvider`, `QueuedEmbeddingProvider`,
`QueuedRerankProvider`, `QueuedClassifierProvider`) are the default `queue`
feature. With `default-features = false` the crate is the provider contracts
and HTTP providers alone. This build boundary does not authorize consumers to
duplicate Foundation scheduling. Neither configuration links SQLite.
`crates/symbiotic-model/tests/feature_graph.rs` checks the dependency graphs.

Hosts get queued providers from `symbiotic-ai-runtime` (below). Using the
`Queued*` types directly is unsupported outside Foundation.

Model aliases resolve to one entry with its adapter, supported operation and advisory
capabilities/pricing. Execution policy comes from configured accounts, never model
or operator strings. Invalid or unsupported configuration is refused before serving.
The [example registry](../examples/model-registry.json) configures no providers.
See [registry configuration](architecture/ai-runtime.md#configured-registry).

### `symbiotic-ai-runtime`

The one way hosts run model calls. `Runtime::open(RuntimeConfig { state_dir, .. })`
returns a runtime that hands out ready `Arc<dyn …Provider>`s per binding. It
currently implements queueing, retries, shared limits, cooldowns, attempt budgets,
the response cache, traces, receipts and persistence: SQLite under
`state_dir`; without one, dispatch returns `SpendLedgerUnavailable`. Alongside the SQLite backend and credential-process implementation, it
links SQLite; contract crates do not. Typed tenant/provider/revision/account identity scopes results; account sharing is
explicit. The canonical request-spend ledger shares the operational database with queue and attempt state. Details: [architecture/ai-runtime.md](architecture/ai-runtime.md).

### `symbiotic-agent`

Runs one job as bounded steps inside a sandbox
([crate README](../crates/symbiotic-agent/README.md)). It sends every model request
to the URL supplied by the launcher, through the gateway path. It uses neither
`symbiotic-ai-runtime` nor a provider adapter. `symbiotic-ai-runtime` remains the
host call layer.

### `symbiotic-egress` and `symbiotic-credential-process`

The versioned WP14 schema/client is `symbiotic-egress`; Memory consumes its
`EgressClient` trait. `symbiotic-credential-process` authenticates Memory's durable
attempt records, issues/consumes single-use permits, resolves `none`,
`owner_only_file`, `vault_socket`, or thread-mode `resolver` credentials and invokes HTTP adapters through `symbiotic-ai-runtime`. It extends the runtime database with durable replay metadata, has no second scheduler,
and disables response caching. Vault sockets send version 1 JSON in a 4-byte big-endian frame (at most 1 024 bytes), then shut down the client write side.
The reply has a 4-byte big-endian u32 length of 1..=max_secret_bytes and exact secret bytes.
The client requires EOF immediately after those bytes, rejecting truncation and trailing bytes; denial is an empty close.
The socket and parent require exact `0600`/`0700` modes, no symlinks, and an owner or root UID.
Peer checks use `getpeereid` or `SO_PEERCRED` on supported Unix hosts; others fail closed.
Each socket operation has a 2-second timeout; whole-lookup stalls remain tracked under [#77](https://github.com/symbiotic-build/symbiotic-foundation/issues/77).
Details: [model egress](architecture/model-egress.md).

### `symbiotic-gateway`

Owns the same-user Unix-socket HTTP passthrough, renewable login stores and login
import. It opens `symbiotic-ai-runtime` without a model registry for account
admission. It records each passthrough attempt in a SQLite outbox for the core
and persists quota observations for its Codex gate. The core owns budgets and
credit decisions. The gateway publishes the configured health file, and also hosts
the native CLI/MCP harness transport (`cli`, paired with `symbiotic-harness` over
sandbox relay `/agent/streams/harness`).
The typed credential process keeps the signed egress protocol.
Until that typed path retires, both binaries hold their own copies of process protection,
the state lock, the socket bind and the owner-only file reader; issue #207 tracks removing them.
Details: [gateway configuration and commands](../crates/symbiotic-gateway/README.md).

### `symbiotic-trace`

Owns normalized invocation traces:

- model identity;
- queue item reference;
- role binding;
- source;
- request/response hashes;
- cache status;
- token/media/cost usage;
- timing;
- outcome;
- audit references;
- pluggable sinks.

This is the central learning tap. The provider/queue layer emits traces, and
the host decides which optional telemetry sinks receive them. Optional usage
telemetry is distinct from Foundation's canonical spend ledger; see the
[boundary contract](architecture/boundary.md#spend-ledger-and-budgets).

Current sinks include JSONL, in-memory and fail-fast fanout for model invocation
traces. Queue event traces have separate JSONL and in-memory sinks.

## Auth Modes

Auth is modeled as provider modes, not as one global OAuth abstraction:

| mode | meaning |
| --- | --- |
| `none` | local or unauthenticated provider such as localhost Ollama |
| `api_key` | secret reference resolves to a bearer/key |
| `oauth_access_token` | secret reference resolves to a refreshable access token |
| `google_adc` | Google Application Default Credentials / service account |
| `oauth_mints_api_key` | OAuth flow returns a provider API key, e.g. OpenRouter |
| `cli_session` | local tool session, e.g. Codex ChatGPT sign-in |

These describe provider authentication, distinct from gateway authentication of
callers. Current owner-only-file and keyless support is described in
[model egress](architecture/model-egress.md). Native CLI agent/headless execution
lives in `symbiotic-gateway` (`cli`), paired with the credential-free worker
sandbox in `symbiotic-harness` over `/agent/streams/harness`.
The full mode and ownership contract is in
[boundary.md](architecture/boundary.md#supported-modes-and-trusted-channels).

## Policy and integration

See [boundary.md](architecture/boundary.md#ownership) for the ownership contract.
Provider-class metadata is described under
[tenant provider bindings and data access](architecture/boundary.md#tenant-provider-bindings-and-data-access).

## Non-Goals

- No Archive or memory fact model.
- No end-user authentication gateway or general credential platform. The current
  credential backend handles local provider credential injection and recovery.
- No Matrix/app event protocol.
- No product-specific agent role evolution.
- No benchmark-specific selectors or scoring logic.
- No global singleton provider registry.
