//! Provider-neutral model runtime contracts.
//!
//! Implementations may wrap HTTP SDKs, local CLIs, subscription-backed tools,
//! or host-owned adapters. Foundation owns execution policy and scheduling through
//! `symbiotic-ai-runtime`; Memory owns stored-input authorization and output commits.
//! The authoritative contract is `docs/architecture/boundary.md`.
//!
//! The default `queue` feature adds the `Queued*` providers, which run calls
//! through a `symbiotic-queue` backend. Without it, the crate is the provider
//! contracts and HTTP providers alone: no queue runtime and no SQLite.
//!
//! Hosts do not assemble the queued providers themselves: `symbiotic-ai-runtime`
//! opens one stateful runtime and hands out ready providers. The `Queued*`
//! types, [`ModelQueueConfig`] wiring and the queue backends are public because
//! that crate composes them; using them directly from a consumer is
//! unsupported.

use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::time::Instant;
/// Provider-neutral output item stream and wire adapters.
pub mod item_stream;
/// Responses requests with function tools, and the function calls in their answers.
pub mod responses;

pub use symbiotic_core::retry;
pub use symbiotic_core::{
    DiagnosticCode, FailureClass, ModelIdentity, ProviderPrincipalId, TenantId,
};
use symbiotic_core::{ModelName, Operation, Operator, QueueId, TraceId};
use symbiotic_trace::{
    CacheStatus, CacheTrace, InvocationOutcome, ModelInvocationTrace, TimingTrace, UsageTrace,
};
use thiserror::Error;

// The queue runtime behind the `Queued*` providers.
#[cfg(feature = "queue")]
use chrono::Duration as ChronoDuration;
#[cfg(feature = "queue")]
use std::sync::Mutex;
#[cfg(feature = "queue")]
use std::time::Duration;
#[cfg(feature = "queue")]
use symbiotic_core::QueueItemId;
#[cfg(feature = "queue")]
use symbiotic_queue::{
    EnqueueDisposition, EnqueueOutcome, EnqueueRequest, FailOutcome, Failure, QueueBackend,
    QueueItem, QueueStatus,
};
#[cfg(feature = "queue")]
use symbiotic_trace::TraceSink;

#[cfg(feature = "queue")]
pub mod private_fs;
#[cfg(feature = "queue")]
mod queue_runtime;
#[cfg(feature = "queue")]
pub use queue_runtime::{
    CacheEntry, CachedResponse, DirResponseCache, InMemoryReceiptSink, ModelAdmission, ModelJob,
    QueueReceipt, QueueReceiptSink, ReceiptStatus, ResponseCache,
};
#[cfg(feature = "queue")]
use queue_runtime::{QueueRuntime, queue_runtime_builders};

/// Key in a response trace's `metadata` listing diagnostics accompanying
/// a paid answer, as `[{"kind": ..., "error": ...}]`.
///
/// Once the provider has answered, the answer is returned and its usage
/// receipt recorded even when writing the response cache
/// (`response_cache_write_failed`), the trace (`trace_write_failed`) or the
/// queue completion (`queue_complete_failed`) fails. The usage receipt's
/// `metadata` carries the same list. Each side effect failure is also logged as a
/// `tracing` warning, as are failed cooldown and failure-trace writes of a
/// failed call, which keeps its own error.
pub const RUNTIME_DIAGNOSTICS: &str = "runtime_diagnostics";

// Spend receipt and state types are part of the provider contract that
// protocol clients (symbiotic-egress) use without the queue runtime.
mod spend;
pub use spend::*;

mod secrets;
pub use secrets::{CredentialBoundary, CredentialScrubber, SecretValue, credential_encodings};
mod registry;
pub use registry::*;
mod anthropic;
pub use anthropic::AnthropicChatProvider;
mod retrieval;
pub use retrieval::{CohereRerankProvider, CompatibleEmbeddingProvider};
mod classify;
pub mod wire;
#[cfg(feature = "queue")]
pub use classify::QueuedClassifierProvider;
pub use classify::{
    AnswerValue, ChatClassifierProvider, ChoiceDecision, ChoiceOption, ClassifierAnswer,
    ClassifierProvider, ClassifierQuestion, ClassifyRequest, ClassifyResponse, JEV_DEFAULT_MODEL,
    JEV_MAX_CHOICE_OPTIONS, JEV_MAX_REQUEST_TOKENS, JEV_MAX_SCORE_LEVELS,
    JEV_MAX_STATE_AND_LONGEST_QUESTION_TOKENS, JevClassifierProvider, OptionProbability,
    QuestionKind, StaticClassifierProvider, TYPESAFE_BASE_URL,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderClass {
    Local,
    Cloud,
    Aggregator,
    CliSession,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCapability {
    Chat,
    Embedding,
    Rerank,
    /// Typed questions about a JSON state answered with probabilities
    /// ([`ClassifierProvider`]).
    Classify,
    Vision,
    ImageGeneration,
    VideoGeneration,
    AgentTask,
}

/// Relative price band for advisory model selection. It does not establish an
/// enforceable monetary reservation; Foundation owns spend accounting and budgets
/// under `docs/architecture/boundary.md`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostClass {
    Free,
    Budget,
    #[default]
    Standard,
    Premium,
}

/// Reasoning capability of a model — distinct from `symbiotic_core::ModelTier`,
/// which is selection routing, not what the model can do.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningTier {
    #[default]
    None,
    Standard,
    Extended,
}

/// Capability flags for a model behind the engine seam: what the host can rely
/// on when planning a call. Distinct from [`ModelCapability`], which names the
/// operation kinds a provider serves (chat/embedding/rerank/...).
///
/// Advisory metadata supplied by the validated deployment registry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelCapabilities {
    /// Maximum context window in tokens, when known.
    pub context_window: Option<u32>,
    pub tool_use: bool,
    pub structured_output: bool,
    pub reasoning_tier: ReasoningTier,
    pub cost_class: CostClass,
    /// Published token tariff, when catalogued.
    pub pricing: Option<ModelPricing>,
}

/// A model's published per-token tariff in micro-USD per million tokens
/// (USD 1 per million tokens = 1_000_000). Advisory, like [`CostClass`]:
/// hosts use it for estimates; the provider's bill is authoritative.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelPricing {
    pub input_micro_usd_per_million_tokens: u64,
    pub output_micro_usd_per_million_tokens: u64,
}

impl ModelPricing {
    /// Estimated cost of one call in micro-USD, rounded up.
    pub fn cost_micro_usd(&self, input_tokens: u64, output_tokens: u64) -> u64 {
        let total = u128::from(input_tokens) * u128::from(self.input_micro_usd_per_million_tokens)
            + u128::from(output_tokens) * u128::from(self.output_micro_usd_per_million_tokens);
        u64::try_from(total.div_ceil(1_000_000)).unwrap_or(u64::MAX)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ProviderAuthMode {
    None,
    ApiKey {
        secret_ref: String,
    },
    OAuthAccessToken {
        token_ref: String,
    },
    GoogleAdc {
        account_ref: Option<String>,
    },
    OAuthMintsApiKey {
        provider: String,
        account_ref: String,
    },
    CliSession {
        tool: String,
        account_ref: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderDescriptor {
    pub identity: ModelIdentity,
    pub provider_class: ProviderClass,
    pub capabilities: Vec<ModelCapability>,
    pub auth_mode: ProviderAuthMode,
    pub metadata: Value,
}

impl ProviderDescriptor {
    pub fn queue_id(&self) -> QueueId {
        self.identity.queue_id()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    #[serde(default)]
    pub content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatRequest {
    pub messages: Vec<ChatMessage>,
    pub max_output_tokens: Option<u32>,
    pub temperature: Option<f32>,
    pub response_format: Option<String>,
    pub role_binding: Option<String>,
    pub source: Option<String>,
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatResponse {
    pub text: String,
    pub finish_reason: Option<String>,
    pub trace: ModelInvocationTrace,
    pub raw_provider_response: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingRequest {
    pub inputs: Vec<String>,
    pub dimensions: Option<usize>,
    pub task: Option<String>,
    pub role_binding: Option<String>,
    pub source: Option<String>,
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingResponse {
    pub vectors: Vec<Vec<f32>>,
    pub dimensions: usize,
    pub trace: ModelInvocationTrace,
    pub raw_provider_response: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RerankRequest {
    pub query: String,
    pub documents: Vec<String>,
    pub top_k: Option<usize>,
    pub role_binding: Option<String>,
    pub source: Option<String>,
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RerankHit {
    pub index: usize,
    pub score: f32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RerankResponse {
    pub hits: Vec<RerankHit>,
    pub trace: ModelInvocationTrace,
    pub raw_provider_response: Option<Value>,
}

/// Provider/runtime failures contain only a closed diagnostic code or capability.
/// Adapter output and validation text cannot become an error payload.
/// ```compile_fail
/// use symbiotic_model::ModelError;
/// let key = "synthetic-validation-key";
/// let error = ModelError::Auth(format!("invalid key {key}"));
/// ```
#[derive(Clone, Debug, Error)]
pub enum ModelError {
    /// Transport evidence that this attempt failed before sending a request.
    #[error(transparent)]
    HttpNotSent(HttpNotSentError),
    /// HTTP failure with the original class and safe response hints.
    #[error("{primary}; HTTP status {status}")]
    Http {
        /// Original closed failure class.
        #[source]
        primary: Box<ModelError>,
        /// Provider HTTP status; no response body is retained.
        status: u16,
        /// Retry-After delay in seconds, including HTTP-date normalization.
        retry_after_seconds: Option<u64>,
    },
    #[error("provider unavailable: {0}")]
    Unavailable(symbiotic_core::DiagnosticCode),
    #[error("provider auth failed: {0}")]
    Auth(symbiotic_core::DiagnosticCode),
    #[error("provider rate limited: {0}")]
    RateLimited(symbiotic_core::DiagnosticCode),
    #[error("budget exhausted: {0}")]
    BudgetExhausted(symbiotic_core::DiagnosticCode),
    #[error("provider timed out: {0}")]
    Timeout(symbiotic_core::DiagnosticCode),
    #[error("capability unsupported: {0:?}")]
    Unsupported(ModelCapability),
    #[error("invalid request: {0}")]
    InvalidRequest(symbiotic_core::DiagnosticCode),
    #[error("provider failed: {0}")]
    Provider(symbiotic_core::DiagnosticCode),
    #[error("model queue failed: {0}")]
    Queue(symbiotic_core::DiagnosticCode),
    #[error("model cache failed: {0}")]
    Cache(symbiotic_core::DiagnosticCode),
    /// Original failure with additional closed diagnostics from the same attempt.
    #[error("{primary}; secondary diagnostics: {secondary:?}")]
    Diagnostics {
        /// Original provider or runtime failure, preserving its class.
        #[source]
        primary: Box<ModelError>,
        /// Additional failures in append order; contains no adapter text.
        secondary: Vec<DiagnosticCode>,
    },
}

/// Evidence created only by Foundation's HTTP send boundary for a non-timeout
/// connect-phase failure (DNS, connection establishment or TLS setup).
/// The private field prevents callers from constructing evidence from a class.
#[derive(Clone, Debug, Error)]
#[error("{primary}")]
pub struct HttpNotSentError {
    #[source]
    primary: Box<ModelError>,
}

impl ModelError {
    /// Static diagnostic used by logs and durable queue failure records.
    pub const fn code(&self) -> DiagnosticCode {
        match self {
            Self::HttpNotSent(evidence) => evidence.primary.code(),
            Self::Unavailable(code) => *code,
            Self::Auth(code) => *code,
            Self::RateLimited(code) => *code,
            Self::BudgetExhausted(code) => *code,
            Self::Timeout(code) => *code,
            Self::InvalidRequest(code) => *code,
            Self::Provider(code) => *code,
            Self::Queue(code) => *code,
            Self::Cache(code) => *code,
            Self::Unsupported(_) => DiagnosticCode::InvalidConfiguration,
            Self::Diagnostics { primary, .. } | Self::Http { primary, .. } => primary.code(),
        }
    }

    /// Original class beneath transport evidence, HTTP hints and bookkeeping diagnostics.
    pub fn primary(&self) -> &Self {
        match self {
            Self::HttpNotSent(evidence) => evidence.primary.primary(),
            Self::Http { primary, .. } | Self::Diagnostics { primary, .. } => primary.primary(),
            _ => self,
        }
    }

    /// Provider status and retry hint, preserved beneath bookkeeping diagnostics.
    pub fn http_details(&self) -> Option<(u16, Option<u64>)> {
        match self {
            Self::Http {
                status,
                retry_after_seconds,
                ..
            } => Some((*status, *retry_after_seconds)),
            Self::Diagnostics { primary, .. } => primary.http_details(),
            _ => None,
        }
    }

    /// Additional closed diagnostics accompanying the original failure.
    pub fn diagnostics(&self) -> &[DiagnosticCode] {
        match self {
            Self::Diagnostics { secondary, .. } => secondary,
            _ => &[],
        }
    }

    fn failure_charge(&self) -> FailureCharge {
        match self {
            Self::HttpNotSent(_) => FailureCharge::KnownZero,
            Self::Diagnostics { primary, .. } => primary.failure_charge(),
            _ => FailureCharge::Unknown,
        }
    }

    fn with_diagnostics(self, diagnostics: impl IntoIterator<Item = DiagnosticCode>) -> Self {
        let mut diagnostics = diagnostics.into_iter().peekable();
        if diagnostics.peek().is_none() {
            return self;
        }
        match self {
            Self::Diagnostics {
                primary,
                mut secondary,
            } => {
                secondary.extend(diagnostics);
                Self::Diagnostics { primary, secondary }
            }
            primary => Self::Diagnostics {
                primary: Box::new(primary),
                secondary: diagnostics.collect(),
            },
        }
    }
}

/// Adapter evidence about a failed provider call; error class alone supplies none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureCharge {
    Unknown,
    KnownZero,
}

#[async_trait]
pub trait ModelProvider: Send + Sync {
    fn descriptor(&self) -> &ProviderDescriptor;
    /// Prepare an adapter owned by one job call before its dispatch boundary.
    /// The job lease monitors this work; cancellation releases unsent spend.
    async fn prepare_call(&self) -> Result<Self, ModelError>
    where
        Self: Sized + Clone,
    {
        Ok(self.clone())
    }
    /// Read per-attempt evidence from the shared HTTP transport by default.
    /// Override only with evidence that the failed attempt incurred no charge.
    fn failure_charge(&self, error: &ModelError) -> FailureCharge {
        error.failure_charge()
    }
    /// Refuse unsupported or unbounded transport configuration before execution.
    fn validate_configuration(&self) -> Result<(), ModelError> {
        Ok(())
    }

    /// A stable, non-secret fingerprint of the credential this provider
    /// calls with, or `None` when it has none. The queue runtime keys
    /// attempt budgets by it, so a rotated credential starts with a fresh
    /// budget instead of inheriting the exhausted budget of the old one. It
    /// must never be the credential or a reversible form of it; see
    /// [`api_key_fingerprint`]. The runtime does not store or trace it.
    fn credential_fingerprint(&self) -> Option<String> {
        None
    }

    /// Forward the opaque credential owner for composed adapter results.
    /// Foundation creates this guard; adapters cannot replace its result policy
    /// or read its secret. Credential-bearing adapters without a guard are refused.
    #[doc(hidden)]
    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        None
    }
}

impl<T> ModelProvider for Arc<T>
where
    T: ModelProvider + ?Sized,
{
    fn failure_charge(&self, error: &ModelError) -> FailureCharge {
        self.as_ref().failure_charge(error)
    }
    fn descriptor(&self) -> &ProviderDescriptor {
        (**self).descriptor()
    }

    fn validate_configuration(&self) -> Result<(), ModelError> {
        (**self).validate_configuration()
    }

    fn credential_fingerprint(&self) -> Option<String> {
        (**self).credential_fingerprint()
    }

    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        (**self).credential_boundary()
    }
}

/// The fingerprint of an API key for
/// [`ModelProvider::credential_fingerprint`]: SHA-256 over a fixed
/// domain-separation prefix and the key, in hex; `None` for an empty key.
/// One-way, so it identifies a key generation without revealing the key.
pub fn api_key_fingerprint(api_key: &str) -> Option<String> {
    if api_key.trim().is_empty() {
        return None;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"symbiotic-model/credential-fingerprint/v1\0");
    hasher.update(api_key.as_bytes());
    Some(hex::encode(hasher.finalize()))
}

#[async_trait]
pub trait ChatProvider: ModelProvider {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError>;
}

#[async_trait]
pub trait EmbeddingProvider: ModelProvider {
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse, ModelError>;
}

#[async_trait]
pub trait RerankProvider: ModelProvider {
    async fn rerank(&self, request: RerankRequest) -> Result<RerankResponse, ModelError>;
}

#[async_trait]
impl<T> ChatProvider for Arc<T>
where
    T: ChatProvider + ?Sized,
{
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        (**self).chat(request).await
    }
}

#[async_trait]
impl<T> EmbeddingProvider for Arc<T>
where
    T: EmbeddingProvider + ?Sized,
{
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse, ModelError> {
        (**self).embed(request).await
    }
}

#[async_trait]
impl<T> RerankProvider for Arc<T>
where
    T: RerankProvider + ?Sized,
{
    async fn rerank(&self, request: RerankRequest) -> Result<RerankResponse, ModelError> {
        (**self).rerank(request).await
    }
}

#[async_trait]
pub trait CredentialResolver: Send + Sync {
    async fn resolve_auth(&self, mode: &ProviderAuthMode) -> Result<ResolvedAuth, ModelError>;
}

/// Resolved provider authentication; secret material has no diagnostic representation.
/// ```compile_fail
/// use symbiotic_model::{ResolvedAuth, SecretValue};
/// let auth = ResolvedAuth::Bearer(SecretValue::from("synthetic"));
/// println!("{auth:?}");
/// ```
#[derive(Clone)]
pub enum ResolvedAuth {
    None,
    Bearer(SecretValue<String>),
    ApiKey(SecretValue<String>),
    Headers(Vec<(String, SecretValue<String>)>),
    LocalSession { tool: String, account: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelQueueConfig {
    /// Absolute durable account request allowance, separate from pacing and money.
    #[serde(default)]
    pub provider_request_limit: Option<u64>,
    pub max_in_flight: usize,
    pub lease_seconds: u64,
    pub logical_retry_attempts: u32,
    pub retry_attempts: u32,
    pub retry_jitter_seconds: u64,
    /// Longest provider call; execution requires a finite nonzero value. A caller that stops
    /// waiting does not cancel a call in flight (the runtime owns it), so
    /// this is also what bounds a call nobody waits for.
    pub request_timeout_seconds: Option<u64>,
    pub requests_per_minute: Option<u32>,
    pub input_units_per_minute: Option<u64>,
    pub response_cache_dir: Option<PathBuf>,
    /// Seconds of rate budget available as an initial burst. `0` (the
    /// default) paces from the first request; `60` lets one minute's budget
    /// through at once, as providers that meter per minute allow.
    #[serde(default)]
    pub rate_burst_seconds: u64,
    /// First retry delay; it doubles per attempt up to 32x, capped at 30 s,
    /// before jitter. The default is one second.
    #[serde(default = "default_retry_base_delay_ms")]
    pub retry_base_delay_ms: u64,
    /// Also retry `ModelError::Provider` failures (non-transient provider
    /// answers such as a 4xx or an unparsable body). Off by default: only
    /// unavailable, rate-limited and timed-out calls retry. Provider errors
    /// never start a cooldown.
    #[serde(default)]
    pub retry_provider_errors: bool,
    /// Write each request, serialized, to
    /// `{dir}/{kind}[/{scope}]/{request_hash}.json` before it is queued.
    /// Debugging only: requests may contain sensitive text.
    #[serde(default)]
    pub request_debug_dir: Option<PathBuf>,
    /// When a request's attempt budget ran out in an earlier call, a new call
    /// for the same request gets a fresh budget once this many seconds have
    /// passed. `None` (the default) keeps the exhausted budget while the queue
    /// remembers the request, so a persistent runtime does not pay for it
    /// again after a restart. `Some(0)` gives every call its own budget.
    #[serde(default)]
    pub budget_renewal_seconds: Option<u64>,
}

fn default_retry_base_delay_ms() -> u64 {
    1_000
}

impl Default for ModelQueueConfig {
    fn default() -> Self {
        Self {
            provider_request_limit: None,
            max_in_flight: 1,
            lease_seconds: 600,
            logical_retry_attempts: 3,
            retry_attempts: 3,
            retry_jitter_seconds: 20,
            request_timeout_seconds: Some(600),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: None,
            rate_burst_seconds: 0,
            retry_base_delay_ms: default_retry_base_delay_ms(),
            retry_provider_errors: false,
            request_debug_dir: None,
            budget_renewal_seconds: None,
        }
    }
}

#[cfg(feature = "queue")]
/// Queue-bound wrapper for a [`ChatProvider`].
///
/// Hosts get queued providers from `symbiotic-ai-runtime`'s `Runtime`, which
/// owns the backend, admission, caches and sinks. Constructing this type
/// directly is supported only inside Foundation.
#[derive(Clone)]
pub struct QueuedChatProvider<C> {
    inner: C,
    runtime: QueueRuntime,
}

#[cfg(feature = "queue")]
impl<C> QueuedChatProvider<C> {
    pub fn new(
        inner: C,
        queue: Arc<dyn QueueBackend>,
        worker_id: impl Into<String>,
        config: ModelQueueConfig,
    ) -> Self {
        Self {
            inner,
            runtime: QueueRuntime::new(queue, worker_id.into(), config),
        }
    }

    queue_runtime_builders!();
}

#[cfg(feature = "queue")]
#[async_trait]
impl<C> ModelProvider for QueuedChatProvider<C>
where
    C: ChatProvider + Clone + Send + Sync,
{
    fn descriptor(&self) -> &ProviderDescriptor {
        self.inner.descriptor()
    }

    fn validate_configuration(&self) -> Result<(), ModelError> {
        self.inner.validate_configuration()
    }

    fn credential_fingerprint(&self) -> Option<String> {
        self.inner.credential_fingerprint()
    }

    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        self.inner.credential_boundary()
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl<C> ChatProvider for QueuedChatProvider<C>
where
    C: ChatProvider + Clone + Send + Sync + 'static,
{
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        run_queued(
            &self.runtime,
            self.inner.descriptor().clone(),
            ModelCapability::Chat,
            "chat",
            request,
            |inner: C, request| async move { inner.chat(request).await },
            self.inner.clone(),
        )
        .await
    }
}

#[cfg(feature = "queue")]
/// Queue-bound wrapper for an [`EmbeddingProvider`]; see
/// [`QueuedChatProvider`] for who constructs it.
#[derive(Clone)]
pub struct QueuedEmbeddingProvider<E> {
    inner: E,
    runtime: QueueRuntime,
}

#[cfg(feature = "queue")]
impl<E> QueuedEmbeddingProvider<E> {
    pub fn new(
        inner: E,
        queue: Arc<dyn QueueBackend>,
        worker_id: impl Into<String>,
        config: ModelQueueConfig,
    ) -> Self {
        Self {
            inner,
            runtime: QueueRuntime::new(queue, worker_id.into(), config),
        }
    }

    queue_runtime_builders!();
}

#[cfg(feature = "queue")]
#[async_trait]
impl<E> ModelProvider for QueuedEmbeddingProvider<E>
where
    E: EmbeddingProvider + Clone + Send + Sync,
{
    fn descriptor(&self) -> &ProviderDescriptor {
        self.inner.descriptor()
    }

    fn validate_configuration(&self) -> Result<(), ModelError> {
        self.inner.validate_configuration()
    }

    fn credential_fingerprint(&self) -> Option<String> {
        self.inner.credential_fingerprint()
    }

    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        self.inner.credential_boundary()
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl<E> EmbeddingProvider for QueuedEmbeddingProvider<E>
where
    E: EmbeddingProvider + Clone + Send + Sync + 'static,
{
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse, ModelError> {
        run_queued(
            &self.runtime,
            self.inner.descriptor().clone(),
            ModelCapability::Embedding,
            "embedding",
            request,
            |inner: E, request| async move { inner.embed(request).await },
            self.inner.clone(),
        )
        .await
    }
}

#[cfg(feature = "queue")]
/// Queue-bound wrapper for a [`RerankProvider`], mirroring [`QueuedChatProvider`]
/// and [`QueuedEmbeddingProvider`]. Reranking is a first-class model seam (the
/// recall cascade's relevance stage), so it earns the same idempotency,
/// response-cache, cooldown, and trace machinery as chat and embedding rather
/// than a bespoke rate limiter.
#[derive(Clone)]
pub struct QueuedRerankProvider<R> {
    inner: R,
    runtime: QueueRuntime,
}

#[cfg(feature = "queue")]
impl<R> QueuedRerankProvider<R> {
    pub fn new(
        inner: R,
        queue: Arc<dyn QueueBackend>,
        worker_id: impl Into<String>,
        config: ModelQueueConfig,
    ) -> Self {
        Self {
            inner,
            runtime: QueueRuntime::new(queue, worker_id.into(), config),
        }
    }

    queue_runtime_builders!();
}

#[cfg(feature = "queue")]
#[async_trait]
impl<R> ModelProvider for QueuedRerankProvider<R>
where
    R: RerankProvider + Clone + Send + Sync,
{
    fn descriptor(&self) -> &ProviderDescriptor {
        self.inner.descriptor()
    }

    fn validate_configuration(&self) -> Result<(), ModelError> {
        self.inner.validate_configuration()
    }

    fn credential_fingerprint(&self) -> Option<String> {
        self.inner.credential_fingerprint()
    }

    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        self.inner.credential_boundary()
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl<R> RerankProvider for QueuedRerankProvider<R>
where
    R: RerankProvider + Clone + Send + Sync + 'static,
{
    async fn rerank(&self, request: RerankRequest) -> Result<RerankResponse, ModelError> {
        run_queued(
            &self.runtime,
            self.inner.descriptor().clone(),
            ModelCapability::Rerank,
            "rerank",
            request,
            |inner: R, request| async move { inner.rerank(request).await },
            self.inner.clone(),
        )
        .await
    }
}

/// Usage receipts of one queued call.
#[cfg(feature = "queue")]
struct CallReceipts {
    answer_recovery: AnswerRecovery,
    attempt_context: ExecutionAttemptContext,
    sink: Option<Arc<dyn QueueReceiptSink>>,
    binding: Option<symbiotic_core::BindingIdentity>,
    queue_id: QueueId,
    kind: String,
    request_hash: String,
    input_units: u64,
}

#[cfg(feature = "queue")]
struct AttemptTiming {
    queue_wait_ms: Option<u64>,
    throttle_wait_ms: Option<u64>,
    provider_ms: Option<u64>,
}

#[cfg(feature = "queue")]
impl AttemptTiming {
    const NONE: Self = Self {
        queue_wait_ms: None,
        throttle_wait_ms: None,
        provider_ms: None,
    };
}

#[cfg(feature = "queue")]
impl CallReceipts {
    async fn record(
        &self,
        status: ReceiptStatus,
        item: Option<&QueueItem>,
        trace: Option<&ModelInvocationTrace>,
        error: Option<DiagnosticCode>,
        timing: AttemptTiming,
    ) {
        self.record_attempt(
            status,
            item.map(|i| (&i.item_id, i.attempt)),
            trace,
            error,
            timing,
        )
        .await;
    }
    async fn record_attempt(
        &self,
        status: ReceiptStatus,
        item: Option<(&QueueItemId, u32)>,
        trace: Option<&ModelInvocationTrace>,
        error: Option<DiagnosticCode>,
        timing: AttemptTiming,
    ) {
        let Some(sink) = &self.sink else {
            return;
        };
        sink.record_receipt(QueueReceipt {
            spend_receipt: self
                .attempt_context
                .reference()
                .unwrap_or_else(|error| {
                    tracing::warn!(code = error.code().code(), "receipt context unavailable");
                    None
                })
                .filter(|_| item.is_some_and(|i| i.1 > 0)),
            binding: self.binding.clone(),
            queue_id: self.queue_id.clone(),
            kind: self.kind.clone(),
            item_id: item.map(|item| item.0.clone()),
            request_hash: self.request_hash.clone(),
            status,
            attempt: item.map_or(0, |item| item.1),
            request_units: 1,
            input_units: self.input_units,
            usage: trace.map(|trace| self.answer_recovery.stored_usage(trace.usage.clone())),
            cache: trace.map(|trace| trace.cache.clone()),
            metadata: trace.map_or(Value::Null, |trace| {
                self.answer_recovery.stored_metadata(&trace.metadata)
            }),
            error,
            queue_wait_ms: timing.queue_wait_ms,
            throttle_wait_ms: timing.throttle_wait_ms,
            provider_ms: timing.provider_ms,
            timestamp: Utc::now(),
        })
        .await;
    }
}

#[cfg(feature = "queue")]
fn load_cached<Res: for<'de> Deserialize<'de>>(
    cache: &dyn ResponseCache,
    entry: &CacheEntry<'_>,
) -> Result<Option<Res>, ModelError> {
    let Some(value) = cache.load(entry)? else {
        return Ok(None);
    };
    if value
        .pointer("/trace/metadata/result_scope")
        .and_then(Value::as_str)
        != entry.scope
        || value.pointer("/trace/request_hash").and_then(Value::as_str) != Some(entry.request_hash)
    {
        return Ok(None);
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(|_err| ModelError::Cache(symbiotic_core::DiagnosticCode::CacheFailure))
}

/// Run `work` on tokio's blocking pool and wait for it. A `ResponseCache`
/// is synchronous and may do file I/O, and (de)serializing a whole response
/// is CPU work. On an async worker thread either would stall every task
/// there, including the renewal of an attempt's lease.
#[cfg(feature = "queue")]
async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ModelError> + Send + 'static,
) -> Result<T, ModelError> {
    match tokio::task::spawn_blocking(work).await {
        Ok(output) => output,
        Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
        Err(_err) => Err(ModelError::Cache(
            symbiotic_core::DiagnosticCode::CacheFailure,
        )),
    }
}

#[cfg(feature = "queue")]
fn queue_error(_err: symbiotic_queue::QueueError) -> ModelError {
    ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure)
}

#[cfg(feature = "queue")]
fn elapsed_ms(since: tokio::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Whether a route retains provider answers for recovery. Numeric spend evidence is retained.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnswerRecovery {
    /// Retain answers under the existing recovery deadline and cache policy.
    #[default]
    Retain,
    /// Return answers only in memory; persist only completion and numeric spend evidence.
    Off,
}

impl AnswerRecovery {
    /// Omit provider text identities and invalid cost text when answers are not retained.
    pub fn stored_usage(self, mut usage: UsageTrace) -> UsageTrace {
        if self == Self::Off {
            usage.response_id = None;
            usage.served_model = None;
            if self.usage_diagnostic(&usage).is_some() {
                usage.reported_cost_usd = None;
            }
        }
        usage
    }

    fn usage_diagnostic(self, usage: &UsageTrace) -> Option<DiagnosticCode> {
        (self == Self::Off
            && usage
                .reported_cost_usd
                .as_deref()
                .is_some_and(|cost| !valid_reported_cost_usd(cost)))
        .then_some(DiagnosticCode::InvalidResponse)
    }

    #[cfg(feature = "queue")]
    fn stored_metadata(self, metadata: &Value) -> Value {
        if self == Self::Off {
            Value::Null
        } else {
            metadata.clone()
        }
    }

    #[cfg(feature = "queue")]
    fn stored_trace(
        self,
        trace: &ModelInvocationTrace,
        model: &ModelIdentity,
        queue_item_id: Option<&QueueItemId>,
    ) -> ModelInvocationTrace {
        let mut trace = trace.clone();
        if self == Self::Off {
            // Only the descriptor frozen before dispatch and Foundation's execution
            // identifiers may reach a sink; response trace identifiers are untrusted.
            trace.trace_id = TraceId::new();
            trace.model = model.clone();
            trace.queue_item_id = queue_item_id.cloned();
            trace.usage = self.stored_usage(trace.usage);
            trace.response_hash = None;
            trace.source = None;
            trace.role_binding = None;
            trace.audit_refs.clear();
            trace.metadata = self.stored_metadata(&trace.metadata);
        }
        trace
    }
}

/// What every attempt of one queued call shares: the backend and policy,
/// the request with its identity and cache entry, and the call's sinks.
#[cfg(feature = "queue")]
struct QueuedCall<Req> {
    _maintenance: Option<Arc<dyn Send + Sync>>,
    queue: Arc<dyn QueueBackend>,
    rate_state: ModelRateState,
    spend: Arc<dyn SpendLedger>,
    accepted_spend: Option<AcceptedSpendHandoff>,
    answer_recovery: AnswerRecovery,
    invocation: String,
    invocation_key: Option<String>,
    attempt_binding: String,
    attempt_context: ExecutionAttemptContext,
    worker_id: String,
    config: ModelQueueConfig,
    queue_id: QueueId,
    descriptor: ProviderDescriptor,
    result_owner: Arc<dyn ModelProvider>,
    capability: ModelCapability,
    kind: String,
    binding_identity: Option<symbiotic_core::BindingIdentity>,
    // Response-cache subdirectory under `kind`; see `run_queued`.
    cache_scope: Option<String>,
    cache: Option<Arc<dyn ResponseCache>>,
    trace_sink: Option<Arc<dyn TraceSink>>,
    receipts: CallReceipts,
    request: Req,
    request_hash: String,
    request_value: Value,
    idempotency_key: Option<String>,
}

#[cfg(feature = "queue")]
impl<Req> QueuedCall<Req> {
    async fn recovered<Res: Serialize + for<'de> Deserialize<'de>>(
        &self,
    ) -> Result<Option<Res>, ModelError> {
        if self.invocation_key.is_none() || self.accepted_spend.is_some() {
            return Ok(None);
        }
        let spend = self.spend.clone();
        let account = self.queue_id.0.clone();
        let invocation = self.invocation.clone();
        let binding = self.attempt_binding.clone();
        let context = self.attempt_context.clone();
        let answer_recovery = self.answer_recovery;
        run_blocking(move || {
            let receipt = spend.invocation(&account, &invocation)?;
            if receipt
                .as_ref()
                .is_some_and(|r| r.reservation.binding != binding)
            {
                return Err(spend::reconciliation());
            }
            let Some(receipt) = receipt else {
                return Ok(None);
            };
            if receipt.output.is_some() {
                context.capture(&receipt.reservation.reference)?;
                if answer_recovery == AnswerRecovery::Off {
                    return Err(ModelError::Queue(DiagnosticCode::InvocationCompleted));
                }

                return receipt
                    .recovery
                    .map(Some)
                    .ok_or(ModelError::Queue(DiagnosticCode::InvocationCompleted));
            }
            // An unresolved attempt may still belong to a live worker. Join its
            // queue item; the atomic Unknown guard refuses any new dispatch.
            if receipt.state == SpendState::Unknown {
                context.capture(&receipt.reservation.reference)?;
            }
            if receipt.state == SpendState::Released
                && receipt
                    .attempt_limit
                    .is_some_and(|limit| receipt.attempts_used >= limit)
            {
                context.capture(&receipt.reservation.reference)?;
                // Let retained queue items restore the last failure class.
                // If history was pruned, the atomic ledger ceiling still
                // refuses another reservation before provider dispatch.
            }
            Ok(None)
        })
        .await?
        .map(|output| {
            secrets::composed_result(
                self.result_owner.as_ref(),
                serde_json::from_value(output).map_err(|_| spend::storage()),
            )
        })
        .transpose()
    }

    async fn retry_state(&self, item: Option<&QueueItem>) -> Result<LogicalRetryState, ModelError> {
        if self.invocation_key.is_some() {
            let spend = self.spend.clone();
            let account = self.queue_id.0.clone();
            let invocation = self.invocation.clone();
            let receipt = run_blocking(move || spend.invocation(&account, &invocation)).await?;
            return Ok(LogicalRetryState {
                attempts_used: receipt.as_ref().map_or(0, |r| r.attempts_used),
                max_attempts: receipt
                    .and_then(|r| r.attempt_limit)
                    .unwrap_or_else(|| logical_max_attempts(&self.config)),
            });
        }
        match item {
            Some(item) => {
                let mut state = logical_retry_state(&item.payload)?;
                state.attempts_used = state
                    .attempts_used
                    .checked_add(self.provider_attempts(item).await?)
                    .ok_or(ModelError::Queue(DiagnosticCode::QueueFailure))?;
                Ok(state)
            }
            None => Ok(LogicalRetryState {
                attempts_used: 0,
                max_attempts: logical_max_attempts(&self.config),
            }),
        }
    }

    fn payload(&self, state: LogicalRetryState) -> Value {
        model_queue_payload(
            &self.capability,
            &self.request_hash,
            &self.descriptor,
            (self.invocation_key.is_none()).then_some(state),
        )
    }

    fn cache_entry(&self) -> CacheEntry<'_> {
        CacheEntry {
            kind: &self.kind,
            scope: self.cache_scope.as_deref(),
            request_hash: &self.request_hash,
            request: &self.request_value,
        }
    }

    /// Queue the request with a fresh attempt budget, or join the item an
    /// identical request already has.
    async fn enqueue(&self) -> Result<EnqueueOutcome, ModelError> {
        self.queue
            .enqueue(EnqueueRequest {
                queue_id: self.queue_id.clone(),
                kind: self.kind.clone(),
                // A fresh item starts with zero attempts; explicit invocations keep their
                // retry state in the ledger, so their payload carries none and needs no read.
                payload: model_queue_payload(
                    &self.capability,
                    &self.request_hash,
                    &self.descriptor,
                    (self.invocation_key.is_none()).then(|| LogicalRetryState {
                        attempts_used: 0,
                        max_attempts: logical_max_attempts(&self.config),
                    }),
                ),
                idempotency_key: self.idempotency_key.clone(),
                run_after: None,
                max_attempts: Some(item_max_attempts(&self.config)),
                force: false,
            })
            .await
            .map_err(queue_error)
            .and_then(validate_runtime_enqueue)
    }

    async fn renew_budget(&self, current: &QueueItemId) -> Result<EnqueueOutcome, ModelError> {
        if self.invocation_key.is_some() {
            return Err(ModelError::BudgetExhausted(
                DiagnosticCode::AttemptBudgetExhausted,
            ));
        }
        reenqueue_with_fresh_budget(
            self.queue.as_ref(),
            &self.queue_id,
            &self.descriptor,
            self.capability,
            &self.kind,
            &self.request_hash,
            &self.idempotency_key,
            &self.config,
            current,
        )
        .await
    }

    /// Every known-zero pre-transport exit settles both accounting and the queue.
    /// If ownership is already gone, the durable release still lets followers
    /// recover the unused provider attempt after lease reclaim.
    async fn abort_before_dispatch(
        &self,
        item: &QueueItem,
        reference: Option<&SpendReceiptRef>,
        mut err: ModelError,
    ) -> (ModelError, Result<FailOutcome, symbiotic_queue::QueueError>) {
        if self.accepted_spend.is_none()
            && let Some(reference) = reference
        {
            let spend = self.spend.clone();
            let reference = reference.clone();
            if let Err(release_err) =
                run_blocking(move || spend.release_before_dispatch(&reference)).await
            {
                err = release_err;
            }
        }
        let failed = self
            .queue
            .fail_with(
                &item.item_id,
                &self.worker_id,
                Failure {
                    error: err.code(),
                    error_class: Some(error_class(&err)),
                    run_after: None,
                },
            )
            .await;
        // A reclaimed item may already belong to another worker. Leave that
        // lease alone; the durable release preserves the unused attempt.
        let failed = match failed {
            Err(
                symbiotic_queue::QueueError::LeaseMismatch(_)
                | symbiotic_queue::QueueError::NotRunning(_),
            ) => Ok(FailOutcome::Stopped),
            other => other,
        };
        (err, failed)
    }

    /// Queue claims and provider attempts differ. Reservation must precede
    /// dispatch, so absent receipts and confirmed pre-dispatch releases cost
    /// no attempt; Unknown and ordinary Released receipts still count.
    async fn provider_attempts(&self, item: &QueueItem) -> Result<u32, ModelError> {
        if self.accepted_spend.is_some() {
            return Ok(item.attempt);
        }
        let spend = self.spend.clone();
        let item_id = item.item_id.0.clone();
        let claims = item.attempt;
        run_blocking(move || {
            let mut attempts = 0;
            for claim in 1..=claims {
                let reference = spend::runtime_reference(&item_id, claim)?;
                if spend
                    .receipt(&reference)?
                    .is_some_and(|r| !r.pre_dispatch_released)
                {
                    attempts += 1;
                }
            }
            Ok(attempts)
        })
        .await
    }

    // Reconsider accounting refusals and proven pre-dispatch storage/ownership
    // aborts. Other stopped failures, including rate failures, remain terminal.
    async fn reconsider_stopped(
        &self,
        item: &QueueItem,
    ) -> Result<Option<EnqueueOutcome>, ModelError> {
        if self.accepted_spend.is_some() {
            return Ok(None);
        }
        match item.last_error {
            Some(DiagnosticCode::SpendBudgetExhausted) => {}
            Some(DiagnosticCode::SpendReconciliationRequired) => {
                let spend = self.spend.clone();
                let account = self.queue_id.0.clone();
                let invocation = self.invocation.clone();
                let receipt = run_blocking(move || spend.invocation(&account, &invocation)).await?;
                if !receipt.is_some_and(|r| r.state == SpendState::Released) {
                    return Ok(None);
                }
            }
            Some(
                DiagnosticCode::SpendLedgerUnavailable
                | DiagnosticCode::QueueFailure
                | DiagnosticCode::LeaseExpired,
            ) => {
                let spend = self.spend.clone();
                let reference = spend::runtime_reference(&item.item_id.0, item.attempt)?;
                let receipt = run_blocking(move || spend.receipt(&reference)).await?;
                let unused =
                    receipt.as_ref().is_some_and(|r| r.pre_dispatch_released) || receipt.is_none();
                if !unused {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        }
        let state = self.retry_state(Some(item)).await?;
        let attempts_used = state.attempts_used;
        if attempts_used >= state.max_attempts {
            return if self.invocation_key.is_none()
                && budget_renewed(item, &self.config, self.queue.now())?
            {
                self.renew_budget(&item.item_id).await.map(Some)
            } else {
                Ok(None)
            };
        }
        let remaining = state.max_attempts - attempts_used;
        let payload = self.payload(state);
        self.queue
            .enqueue_replacing(
                EnqueueRequest {
                    queue_id: self.queue_id.clone(),
                    kind: self.kind.clone(),
                    payload,
                    idempotency_key: self.idempotency_key.clone(),
                    run_after: None,
                    max_attempts: Some(remaining.min(item_max_attempts(&self.config))),
                    force: true,
                },
                &item.item_id,
            )
            .await
            .map_err(queue_error)
            .and_then(validate_runtime_enqueue)
            .map(Some)
    }

    /// The next item of the request's retry chain after `dead`, or `None`
    /// once the request's attempts are used up.
    async fn continue_chain(
        &self,
        dead: &QueueItem,
        err: &ModelError,
    ) -> Result<Option<EnqueueOutcome>, ModelError> {
        let outcome = async {
            reenqueue_dead_item(
                self.queue.as_ref(),
                &self.queue_id,
                &self.descriptor,
                self.capability,
                &self.kind,
                &self.request_hash,
                &self.idempotency_key,
                dead,
                &self.config,
                err,
                self.retry_state(Some(dead)).await?,
                self.invocation_key.is_some(),
            )
            .await
        }
        .await;
        outcome.map_err(|failure| {
            err.clone().with_diagnostics(
                std::iter::once(failure.code()).chain(failure.diagnostics().iter().copied()),
            )
        })
    }
}

/// Response-cache work, which runs on the blocking pool with a handle to
/// the call.
#[cfg(feature = "queue")]
impl<Req: Send + Sync + 'static> QueuedCall<Req> {
    /// The cached response, traced and receipted as a cache hit on `item`.
    async fn cached<Res>(
        self: &Arc<Self>,
        item: Option<&QueueItem>,
    ) -> Result<Option<Res>, ModelError>
    where
        Res: Serialize + TraceCarrier + for<'de> Deserialize<'de> + Send + 'static,
    {
        let Some(cache) = self.cache.clone() else {
            return Ok(None);
        };
        let call = self.clone();
        let loaded =
            run_blocking(move || load_cached::<Res>(cache.as_ref(), &call.cache_entry())).await;
        let loaded = secrets::composed_result(self.result_owner.as_ref(), loaded)?;
        let Some(cached) = loaded else {
            return Ok(None);
        };
        // Trace first, so the receipt carries any diagnostic the trace write
        // added. The receipt repeats the original usage; its metadata is the
        // returned response's.
        let mut receipted = cached.trace().clone();
        let response = self
            .traced_cache_hit(cached, item.map(|item| item.item_id.clone()))
            .await;
        receipted.metadata = response.trace().metadata.clone();
        self.receipts
            .record(
                ReceiptStatus::CacheHit,
                item,
                Some(&receipted),
                None,
                AttemptTiming::NONE,
            )
            .await;
        Ok(Some(response))
    }

    /// Cache a successful attempt's response, then trace it. The provider
    /// has answered and been paid, so neither write can fail the call: a
    /// failure is noted on the response ([`note_side_effect`]).
    async fn record_success<Res>(
        self: &Arc<Self>,
        response: Res,
        queue_item_id: &QueueItemId,
    ) -> Res
    where
        Res: Serialize + TraceCarrier + Clone + Send + Sync + 'static,
    {
        self.record_success_diagnostic(response, queue_item_id)
            .await
            .0
    }
    async fn record_success_diagnostic<Res>(
        self: &Arc<Self>,
        response: Res,
        queue_item_id: &QueueItemId,
    ) -> (Res, Option<DiagnosticCode>)
    where
        Res: Serialize + TraceCarrier + Clone + Send + Sync + 'static,
    {
        let mut diagnostic = self
            .answer_recovery
            .usage_diagnostic(&response.trace().usage);
        let mut response = response;
        if let Some(cache) = self.cache.clone() {
            let call = self.clone();
            let shared = Arc::new(response);
            let stored = run_blocking({
                let shared = shared.clone();
                move || {
                    let value = serde_json::to_value(&*shared).map_err(|_err| {
                        ModelError::Cache(symbiotic_core::DiagnosticCode::CacheFailure)
                    })?;
                    cache.store(&call.cache_entry(), &value)
                }
            })
            .await;
            // The blocking task has dropped its handle by the time it is joined.
            response = Arc::try_unwrap(shared).unwrap_or_else(|shared| (*shared).clone());
            if let Err(err) = stored {
                diagnostic = Some(err.code());
                note_side_effect(
                    &mut response,
                    &self.queue_id,
                    "response_cache_write_failed",
                    err.code(),
                );
            }
        }
        if let Some(trace_sink) = &self.trace_sink
            && let Err(err) = trace_sink
                .record_model_invocation(self.answer_recovery.stored_trace(
                    response.trace(),
                    &self.descriptor.identity,
                    Some(queue_item_id),
                ))
                .await
        {
            diagnostic = Some(err.code());
            note_side_effect(
                &mut response,
                &self.queue_id,
                "trace_write_failed",
                err.code(),
            );
        }
        (response, diagnostic)
    }
}

#[cfg(feature = "queue")]
impl<Req> QueuedCall<Req> {
    /// A cached response, traced as a cache hit. A failed trace write is
    /// noted on the response; it does not fail the call.
    async fn traced_cache_hit<Res: TraceCarrier>(
        &self,
        mut response: Res,
        queue_item_id: Option<QueueItemId>,
    ) -> Res {
        let mut trace = response.trace().clone();
        trace.trace_id = TraceId::new();
        trace.queue_item_id = queue_item_id;
        trace.model = self.descriptor.identity.clone();
        trace.cache.response_cache = CacheStatus::Hit;
        trace.outcome = InvocationOutcome::Succeeded;
        trace.error_class = None;
        trace.timestamp = Utc::now();
        response.set_trace(trace.clone());
        if let Some(trace_sink) = &self.trace_sink
            && let Err(err) = trace_sink
                .record_model_invocation(self.answer_recovery.stored_trace(
                    &trace,
                    &self.descriptor.identity,
                    trace.queue_item_id.as_ref(),
                ))
                .await
        {
            note_side_effect(
                &mut response,
                &self.queue_id,
                "trace_write_failed",
                err.code(),
            );
        }
        response
    }

    /// Trace a failed call and return any trace write failure to the caller.
    async fn trace_failure(
        &self,
        queue_item_id: Option<QueueItemId>,
        err: &ModelError,
    ) -> Result<(), ModelError> {
        let Some(trace_sink) = &self.trace_sink else {
            return Ok(());
        };
        let written = trace_sink
            .record_model_invocation(ModelInvocationTrace {
                trace_id: TraceId::new(),
                queue_item_id,
                model: self.descriptor.identity.clone(),
                role_binding: None,
                source: None,
                request_hash: self.request_hash.clone(),
                response_hash: None,
                cache: CacheTrace::default(),
                usage: UsageTrace::default(),
                timing: TimingTrace::default(),
                outcome: InvocationOutcome::Failed,
                error_class: Some(error_class(err)),
                audit_refs: Vec::new(),
                metadata: serde_json::json!({"binding": self.binding_identity}),
                timestamp: Utc::now(),
            })
            .await;
        written.map_err(|trace_error| err.clone().with_diagnostics([trace_error.code()]))
    }
}

/// A side effect of a call (a cache, trace, cooldown or queue write)
/// failed. The call's outcome stands; the failure is logged as a warning.
#[cfg(feature = "queue")]
fn warn_side_effect(queue_id: &QueueId, kind: &str, error: DiagnosticCode) {
    tracing::warn!(
        queue_id = %queue_id.0,
        kind,
        error = error.code(),
        "model call side effect failed; the call's outcome stands"
    );
}

/// As [`warn_side_effect`], and also listed under [`RUNTIME_DIAGNOSTICS`] in
/// the response's trace metadata, which its usage receipt carries.
#[cfg(feature = "queue")]
fn note_side_effect<Res: TraceCarrier>(
    response: &mut Res,
    queue_id: &QueueId,
    kind: &str,
    error: DiagnosticCode,
) {
    warn_side_effect(queue_id, kind, error);
    let mut trace = response.trace().clone();
    note_trace_diagnostic(&mut trace, kind, error);
    response.set_trace(trace);
}

fn note_trace_diagnostic(trace: &mut ModelInvocationTrace, kind: &str, error: DiagnosticCode) {
    if !trace.metadata.is_object() {
        let original = std::mem::take(&mut trace.metadata);
        trace.metadata = if original.is_null() {
            serde_json::json!({})
        } else {
            serde_json::json!({ "value": original })
        };
    }
    let entry = serde_json::json!({ "kind": kind, "error": error.code() });
    match trace.metadata.get_mut(RUNTIME_DIAGNOSTICS) {
        Some(Value::Array(list)) => list.push(entry),
        _ => trace.metadata[RUNTIME_DIAGNOSTICS] = serde_json::json!([entry]),
    }
}

// The arguments are the queue execution boundary: one queued call.
#[cfg(feature = "queue")]
#[allow(clippy::too_many_arguments)]
async fn run_queued<P, Req, Res, F, Fut>(
    runtime: &QueueRuntime,
    mut descriptor: ProviderDescriptor,
    capability: ModelCapability,
    kind: &str,
    request: Req,
    call: F,
    provider: P,
) -> Result<Res, ModelError>
where
    P: ModelProvider + Clone + Send + Sync + 'static,
    Req: Clone + Serialize + for<'de> Deserialize<'de> + Send + Sync + 'static,
    Req: BudgetedModelRequest,
    Res: secrets::CredentialResponse
        + Clone
        + Serialize
        + for<'de> Deserialize<'de>
        + TraceCarrier
        + Send
        + Sync
        + 'static,
    F: FnOnce(P, Req) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<Res, ModelError>> + Send + 'static,
{
    runtime.config.validate()?;
    provider.validate_configuration()?;
    let queue_id = runtime
        .queue_id
        .clone()
        .unwrap_or_else(|| descriptor.queue_id());
    let request_hash = hash_json(&request)?;
    let request_value = serde_json::to_value(&request).map_err(|_err| {
        ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::InvalidConfiguration)
    })?;
    // The provider is part of the key: models pooled on one queue share its
    // limits, never each other's attempt budgets or results. So is its
    // credential's fingerprint, when it has one: a rotated credential gets
    // a fresh budget. Only a hash of the fingerprint is stored.
    descriptor.metadata = serde_json::json!({"configuration": descriptor.metadata, "binding": runtime.binding_identity});
    let provider_identity = hash_json(&(
        &descriptor,
        &runtime.binding_identity,
        provider.credential_fingerprint(),
    ))?;
    // Rebuild responses cached before request-text identity screening. Keep
    // this format version out of queue deduplication and paid attempt identity.
    let cache_scope = hash_json(&("request-screened-usage/v1", &provider_identity))?;
    // Credential generations partition queue/cache state, not charge recovery.
    let attempt_binding =
        hash_json(&(kind, &descriptor, &runtime.binding_identity, &request_hash))?;
    let invocation = match &runtime.invocation {
        Some(invocation) => execution_invocation_identity(
            runtime
                .binding_identity
                .as_ref()
                .ok_or(ModelError::InvalidRequest(
                    DiagnosticCode::BindingIdentityIsRequired,
                ))?,
            invocation,
        )?,
        None => attempt_binding.clone(),
    };
    // Only explicit invocations and cache-enabled implicit calls coordinate
    // through a queue key. Each accepted handoff owns its dispatch.
    let cache = if runtime.invocation.is_none() && runtime.accepted_spend.is_none() {
        runtime.cache()
    } else {
        None
    };
    let idempotency_key =
        if runtime.accepted_spend.is_none() && (runtime.invocation.is_some() || cache.is_some()) {
            Some(format!(
                "{}:{provider_identity}:{request_hash}:{}",
                queue_id.0,
                hash_json(&invocation)?
            ))
        } else {
            None
        };
    let attempt_context = runtime.attempt_context.clone().unwrap_or_default();
    let call_state = Arc::new(QueuedCall {
        _maintenance: runtime.maintenance.clone(),
        queue: runtime.queue.clone(),
        rate_state: runtime.rate_state.clone(),
        spend: runtime.spend.clone(),
        accepted_spend: runtime.accepted_spend.clone(),
        answer_recovery: runtime.answer_recovery,
        invocation,
        invocation_key: runtime.invocation.clone(),
        attempt_binding,
        attempt_context: attempt_context.clone(),
        worker_id: runtime.worker_id.clone(),
        config: runtime.config.clone(),
        receipts: CallReceipts {
            answer_recovery: runtime.answer_recovery,
            attempt_context,
            sink: runtime.receipt_sink.clone(),
            binding: runtime.binding_identity.clone(),
            queue_id: queue_id.clone(),
            kind: kind.to_string(),
            request_hash: request_hash.clone(),
            input_units: request.input_budget_units()?,
        },
        queue_id,
        descriptor,
        result_owner: Arc::new(provider.clone()),
        capability,
        kind: kind.to_string(),
        binding_identity: runtime.binding_identity.clone(),
        cache_scope: Some(cache_scope),
        cache,
        trace_sink: runtime.trace_sink.clone(),
        request,
        request_hash,
        request_value,
        idempotency_key,
    });
    let this = call_state.as_ref();
    let queue = &this.queue;
    let config = &this.config;
    let queue_id = &this.queue_id;
    if let Some(dir) = config.request_debug_dir.clone() {
        let call = call_state.clone();
        run_blocking(move || {
            DirResponseCache::new(dir).store(&call.cache_entry(), &call.request_value)
        })
        .await?;
    }
    if let Some(job) = &runtime.job {
        return run_job(runtime, job.clone(), call_state, provider, call).await;
    }
    // Ordinary cache hits retain their cache provenance and need no dispatch
    // store. Explicit invocation replay must validate its exact binding first.
    if let Some(cached) = call_state.cached::<Res>(None).await? {
        return Ok(cached);
    }
    if let Some(output) = this.recovered::<Res>().await? {
        return Ok(output);
    }
    let queued_at = tokio::time::Instant::now();
    // Cooldown + rate-bucket wait accumulated across loop iterations, so the
    // trace can report the throttle-wait vs http-time split (the measured
    // lesson) without changing `queued_ms` semantics.
    let mut throttle_wait = Duration::ZERO;
    let mut enqueue = this.enqueue().await?;
    this.receipts
        .record(
            ReceiptStatus::Queued,
            Some(&enqueue.item),
            None,
            None,
            AttemptTiming::NONE,
        )
        .await;
    // Completion may race the lookup before enqueue. A terminal queue duplicate
    // attaches to the receipt written before that terminal transition.
    if let Some(output) = this.recovered::<Res>().await? {
        return Ok(output);
    }
    if enqueue.disposition == EnqueueDisposition::TerminalDuplicate
        && enqueue.item.status == QueueStatus::Dead
        && let Some(next) = this.reconsider_stopped(&enqueue.item).await?
    {
        enqueue = next;
    }
    if enqueue.disposition == EnqueueDisposition::TerminalDuplicate {
        match enqueue.item.status {
            QueueStatus::Stopped => {
                if let Some(next) = this.reconsider_stopped(&enqueue.item).await? {
                    enqueue = next;
                } else {
                    return Err(dead_item_retry_error(&enqueue.item));
                }
            }
            QueueStatus::Dead
                if this.invocation_key.is_none()
                    && budget_renewed(&enqueue.item, config, queue.now())? =>
            {
                enqueue = this.renew_budget(&enqueue.item.item_id).await?;
            }
            QueueStatus::Dead => {
                let dead_err = dead_item_retry_error(&enqueue.item);
                if let Some(next) = this.continue_chain(&enqueue.item, &dead_err).await? {
                    enqueue = next;
                } else {
                    return Err(exhausted_request_error(
                        queue_id,
                        &enqueue.item,
                        config,
                        &dead_err,
                    ));
                }
            }
            // A finished identical request whose response is not cached (or
            // no cache is configured) runs again: queue records coordinate
            // calls, they do not hold answers.
            QueueStatus::Succeeded => {
                enqueue = this.renew_budget(&enqueue.item.item_id).await?;
            }
            QueueStatus::Pending | QueueStatus::Running | QueueStatus::Failed => {}
        }
    }

    // An attempt that waits for rate budget in slices keeps its start and
    // its throttle time across them, for its receipts.
    let mut waiting_attempt: Option<(tokio::time::Instant, Duration)> = None;
    loop {
        if let Some(output) = this.recovered::<Res>().await? {
            return Ok(output);
        }
        if let Some(cached) = call_state.cached::<Res>(Some(&enqueue.item)).await? {
            return Ok(cached);
        }
        let (attempt_started, mut attempt_throttle) = waiting_attempt
            .take()
            .unwrap_or_else(|| (tokio::time::Instant::now(), Duration::ZERO));
        let permit = match &runtime.admission {
            Some(admission) => Some(
                admission
                    .acquire(queue_id, config.max_in_flight.max(1))
                    .await?,
            ),
            None => None,
        };
        let throttle_started = tokio::time::Instant::now();
        wait_for_model_cooldown(&runtime.rate_state, queue.as_ref(), queue_id).await?;
        let rate = match check_model_budget(
            &runtime.rate_state,
            queue_id,
            config,
            &this.request,
            Some(queue.as_ref()),
        )
        .await?
        {
            RateCheck::Cleared(rate) => rate,
            RateCheck::Wait(wait) | RateCheck::Cooldown(wait) => {
                // Wait for budget in short slices without holding a model
                // slot, and look at the item and the cache in between: a
                // duplicate whose answer arrives returns without spending.
                drop(permit);
                tokio::time::sleep(wait.min(RATE_WAIT_SLICE)).await;
                let slice = throttle_started.elapsed();
                throttle_wait += slice;
                waiting_attempt = Some((attempt_started, attempt_throttle + slice));
                if let Followed::Answer(answer) = this
                    .waiting_on_item(&call_state, &mut enqueue, config)
                    .await?
                {
                    return Ok(answer);
                }
                continue;
            }
        };
        let throttled = throttle_started.elapsed();
        attempt_throttle += throttled;
        throttle_wait += throttled;

        // From its claim on, the attempt runs as a task of its own, holding
        // the model slot. A caller that stops waiting for it does not cancel
        // the provider call or strand the item's lease.
        let attempt = tokio::spawn(run_attempt(
            call_state.clone(),
            enqueue.item.item_id.clone(),
            permit,
            rate,
            provider.clone(),
            call.clone(),
            AttemptClock {
                queued_at,
                attempt_started,
                attempt_throttle,
                throttle_wait,
            },
        ));
        let ended = match attempt.await {
            Ok(ended) => ended?,
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(_err) => {
                return Err(ModelError::Queue(
                    symbiotic_core::DiagnosticCode::QueueFailure,
                ));
            }
        };
        match ended {
            AttemptEnd::Succeeded(response) => return Ok(response),
            AttemptEnd::Retry(Some(next)) => enqueue = *next,
            AttemptEnd::Retry(None) => {}
            // A retention-bounded backend evicted the item after it turned
            // terminal: queue the request again.
            AttemptEnd::Missing => enqueue = this.enqueue().await?,
            AttemptEnd::NotClaimed => match this
                .waiting_on_item(&call_state, &mut enqueue, config)
                .await?
            {
                Followed::Answer(answer) => return Ok(answer),
                Followed::Moved => {}
                Followed::Waiting => tokio::time::sleep(Duration::from_millis(25)).await,
            },
        }
    }
}

/// What a caller that cannot run its item found when it looked again.
#[cfg(feature = "queue")]
enum Followed<Res> {
    /// A finished identical call's cached answer.
    Answer(Res),
    /// `enqueue` now points at a fresh or renewed item: try it at once.
    Moved,
    /// Nothing to do yet (the item may have moved to the next item of its
    /// retry chain): look again shortly.
    Waiting,
}

#[cfg(feature = "queue")]
impl<Req: Send + Sync + 'static> QueuedCall<Req> {
    /// Follow the request's item while this caller cannot run it, and fail
    /// once the request's attempts are used up.
    async fn waiting_on_item<Res>(
        &self,
        call_state: &Arc<Self>,
        enqueue: &mut EnqueueOutcome,
        config: &ModelQueueConfig,
    ) -> Result<Followed<Res>, ModelError>
    where
        Res: Serialize + TraceCarrier + for<'de> Deserialize<'de> + Send + 'static,
    {
        if let Some(output) = self.recovered::<Res>().await? {
            return Ok(Followed::Answer(output));
        }
        let current = self
            .queue
            .get_item(&enqueue.item.item_id)
            .await
            .map_err(queue_error)?;
        let Some(current) = current else {
            *enqueue = self.enqueue().await?;
            return Ok(Followed::Moved);
        };
        if let Some(output) = self.recovered::<Res>().await? {
            return Ok(Followed::Answer(output));
        }
        if matches!(current.status, QueueStatus::Dead | QueueStatus::Failed)
            && current.last_error == Some(DiagnosticCode::LeaseExpired)
            && let Some(next) = self.reconsider_stopped(&current).await?
        {
            *enqueue = next;
            return Ok(Followed::Moved);
        }
        match current.status {
            QueueStatus::Stopped => {
                if let Some(next) = self.reconsider_stopped(&current).await? {
                    *enqueue = next;
                    Ok(Followed::Moved)
                } else {
                    Err(dead_item_retry_error(&current))
                }
            }
            QueueStatus::Dead
                if self.invocation_key.is_none()
                    && budget_renewed(&current, config, self.queue.now())? =>
            {
                *enqueue = self.renew_budget(&current.item_id).await?;
                Ok(Followed::Moved)
            }
            QueueStatus::Dead => {
                let dead_err = dead_item_retry_error(&current);
                match self.continue_chain(&current, &dead_err).await? {
                    Some(next) => {
                        *enqueue = next;
                        Ok(Followed::Waiting)
                    }
                    None => Err(exhausted_request_error(
                        &self.queue_id,
                        &current,
                        config,
                        &dead_err,
                    )),
                }
            }
            QueueStatus::Succeeded => {
                if let Some(cached) = call_state.cached::<Res>(Some(&current)).await? {
                    return Ok(Followed::Answer(cached));
                }
                *enqueue = self.renew_budget(&current.item_id).await?;
                Ok(Followed::Moved)
            }
            // Still waiting: the top of the caller's loop checks the cache.
            QueueStatus::Pending | QueueStatus::Running | QueueStatus::Failed => {
                Ok(Followed::Waiting)
            }
        }
    }
}

/// When an attempt started and what it waited for, for its receipts and trace.
#[cfg(feature = "queue")]
struct AttemptClock {
    /// When the call joined the queue.
    queued_at: tokio::time::Instant,
    /// When this attempt started waiting for a model slot.
    attempt_started: tokio::time::Instant,
    /// This attempt's cooldown and rate-bucket wait.
    attempt_throttle: Duration,
    /// The call's cooldown and rate-bucket wait over all its attempts.
    throttle_wait: Duration,
}

/// How an attempt ended, as far as its caller's loop is concerned.
#[cfg(feature = "queue")]
enum AttemptEnd<Res> {
    Succeeded(Res),
    /// A retryable failure is recorded. The request's next attempt runs on
    /// this item once its retry time comes (`None`), or on the next item of
    /// its retry chain.
    Retry(Option<Box<EnqueueOutcome>>),
    /// Not claimable now: an identical call holds it, its retry time has not
    /// come, or it has finished.
    NotClaimed,
    /// The backend no longer holds the item.
    Missing,
}

/// One attempt of a queued call, from claiming its item to recording the
/// outcome.
///
/// `run_queued` runs it as a task of its own and awaits it, so the runtime,
/// not the caller, owns the attempt once it holds a lease. A caller that
/// stops waiting (a dropped future, a timeout around the call) does not
/// cancel the provider call: the attempt still records its result or error
/// class, fills the response cache, completes or fails its item and frees
/// the model slot, and identical requests find the outcome through
/// deduplication and the cache. The call is bounded by the policy's
/// `request_timeout_seconds`, not by any caller.
///
/// The lease is renewed from the claim until the item is completed or
/// failed ([`settle`]), so slow receipt, trace, cache or cooldown writes
/// cannot let it expire, and every path after the claim releases it.
#[cfg(feature = "queue")]
async fn run_attempt<P, Req, Res, F, Fut>(
    call_state: Arc<QueuedCall<Req>>,
    item_id: QueueItemId,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    rate: ModelRequestGrant,
    provider: P,
    call: F,
    clock: AttemptClock,
) -> Result<AttemptEnd<Res>, ModelError>
where
    P: ModelProvider + Clone,
    Req: Clone + Send + Sync + 'static,
    Res: secrets::CredentialResponse
        + Serialize
        + for<'de> Deserialize<'de>
        + Clone
        + TraceCarrier
        + Send
        + Sync
        + 'static,
    F: FnOnce(P, Req) -> Fut,
    Fut: std::future::Future<Output = Result<Res, ModelError>>,
{
    let this = call_state.as_ref();
    let queue = this.queue.as_ref();
    let config = &this.config;
    let worker_id = this.worker_id.as_str();
    // Inspect expired claims before claiming them again: a queue claim that
    // never dispatched must retain its provider-attempt allowance.
    let mut current = queue.get_item(&item_id).await.map_err(queue_error)?;
    if current.as_ref().is_some_and(|item| {
        item.status == QueueStatus::Running
            && item.lease_until.is_some_and(|until| until < queue.now())
    }) {
        queue
            .reclaim_expired_leases(&this.queue_id)
            .await
            .map_err(queue_error)?;
        current = queue.get_item(&item_id).await.map_err(queue_error)?;
    }
    if let Some(current) = current
        && matches!(current.status, QueueStatus::Failed | QueueStatus::Dead)
        && current.last_error == Some(DiagnosticCode::LeaseExpired)
        && let Some(next) = this.reconsider_stopped(&current).await?
    {
        return Ok(AttemptEnd::Retry(Some(Box::new(next))));
    }
    let item = match queue
        .claim_item(
            &item_id,
            worker_id,
            config.lease_seconds,
            Some(config.max_in_flight.max(1)),
        )
        .await
    {
        Ok(Some(item)) => item,
        Ok(None) => return Ok(AttemptEnd::NotClaimed),
        Err(symbiotic_queue::QueueError::NotFound(_)) => return Ok(AttemptEnd::Missing),
        Err(err) => return Err(queue_error(err)),
    };
    let reference = this
        .attempt_context
        .clear()
        .and_then(|()| match &this.accepted_spend {
            Some(handoff) => Ok(handoff.reservation.reference.clone()),
            None => spend::runtime_reference(&item.item_id.0, item.attempt),
        });
    let reference = match reference {
        Ok(reference) => reference,
        Err(err) => {
            let (err, failed) = this.abort_before_dispatch(&item, None, err).await;
            failed.map_err(queue_error)?;
            return Err(err);
        }
    };
    let ownership_lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let settled = holding_lease(
        queue,
        &item.item_id,
        worker_id,
        config.lease_seconds,
        ownership_lost.clone(),
        async {
            // Another worker may have saved an answer since our last follow.
            let recovered = match this.recovered::<Res>().await {
                Ok(recovered) => recovered,
                Err(err) => {
                    let (err, failed) = this.abort_before_dispatch(&item, None, err).await;
                    failed.map_err(queue_error)?;
                    return Err(err);
                }
            };
            if let Some(response) = recovered {
                let completed = queue.complete(&item.item_id, worker_id).await;
                return Ok(Settled::Succeeded {
                    response,
                    provider_ms: 0,
                    completed,
                });
            }
            let state = call_state.clone();
            let reference_for_reserve = reference.clone();
            let owner = format!("{}:{}", item.item_id.0, item.attempt);
            let reserve = run_blocking(move || {
                if let Some(handoff) = &state.accepted_spend {
                    let identity = handoff_input_identity(
                        &state.kind,
                        state.binding_identity.as_ref(),
                        &state.request_hash,
                    )?;
                    state
                        .spend
                        .acquire_handoff(handoff, &state.queue_id.0, &identity, &owner)?;
                    Ok(true)
                } else {
                    let reservation = SpendReservation {
                        reference: reference_for_reserve,
                        account: state.queue_id.0.clone(),
                        invocation: state.invocation.clone(),
                        binding: state.attempt_binding.clone(),
                        request_limit: state.config.provider_request_limit,
                    };
                    if state.invocation_key.is_some() {
                        state
                            .spend
                            .reserve_explicit(&reservation, logical_max_attempts(&state.config))
                    } else {
                        state.spend.reserve(&reservation)
                    }
                }
            })
            .await;
            if matches!(reserve, Ok(true))
                && let Err(err) = this.attempt_context.capture(&reference)
            {
                let (err, failed) = this
                    .abort_before_dispatch(&item, Some(&reference), err)
                    .await;
                failed.map_err(queue_error)?;
                return Err(err);
            }
            // A blocking reservation can finish after ownership was lost. It
            // must never authorize a provider call under that stale claim.
            let ownership = if ownership_lost.load(std::sync::atomic::Ordering::SeqCst) {
                Err(ModelError::Queue(DiagnosticCode::QueueFailure))
            } else {
                queue
                    .heartbeat(&item.item_id, worker_id, config.lease_seconds)
                    .await
                    .map_err(queue_error)
            };
            if let Err(err) = ownership {
                let (err, failed) = this
                    .abort_before_dispatch(
                        &item,
                        matches!(reserve, Ok(true)).then_some(&reference),
                        err,
                    )
                    .await;
                failed.map_err(queue_error)?;
                return Err(err);
            }
            if !matches!(reserve, Ok(true)) {
                let err = reserve.err().unwrap_or_else(spend::reconciliation);
                // A parallel replay can finish between our recovery lookup
                // and the atomic reservation refusal. Its answer is paid for.
                let err = match this.recovered::<Res>().await {
                    Ok(Some(response)) => {
                        let completed = queue.complete(&item.item_id, worker_id).await;
                        return Ok(Settled::Succeeded {
                            response,
                            provider_ms: 0,
                            completed,
                        });
                    }
                    Ok(None) => err,
                    Err(recovery_err) => err.with_diagnostics([recovery_err.code()]),
                };
                let (err, failed) = this.abort_before_dispatch(&item, None, err).await;
                failed.map_err(queue_error)?;
                return Err(err);
            }
            // Retain the native account gate through the first transport poll.
            let dispatch = match rate.charge() {
                Ok(dispatch) => dispatch,
                Err(err) => {
                    let (err, failed) = this
                        .abort_before_dispatch(&item, Some(&reference), err)
                        .await;
                    failed.map_err(queue_error)?;
                    return Err(err);
                }
            };
            Ok(settle(
                &call_state,
                &item,
                provider,
                call,
                &clock,
                &reference,
                (&ownership_lost, dispatch),
            )
            .await)
        },
    )
    .await?;
    drop(permit);

    // The item is completed or failed: report what the writes returned, then
    // continue the request's retry chain if the item is dead.
    match settled {
        Settled::Succeeded {
            mut response,
            provider_ms,
            completed,
        } => {
            // The answer is paid for: a failed completion is noted, not
            // returned in its place.
            if let Err(err) = completed {
                note_side_effect(
                    &mut response,
                    &this.queue_id,
                    "queue_complete_failed",
                    err.code(),
                );
            }
            this.receipts
                .record(
                    ReceiptStatus::Succeeded,
                    Some(&item),
                    Some(response.trace()),
                    None,
                    AttemptTiming {
                        queue_wait_ms: None,
                        throttle_wait_ms: None,
                        provider_ms: Some(provider_ms),
                    },
                )
                .await;
            Ok(AttemptEnd::Succeeded(response))
        }
        Settled::Retryable { err, failed } => {
            if failed
                .map_err(|failure| err.clone().with_diagnostics([queue_error(failure).code()]))?
                == FailOutcome::RetryScheduled
            {
                return Ok(AttemptEnd::Retry(None));
            }
            let dead_item = queue
                .get_item(&item.item_id)
                .await
                .map_err(|failure| err.clone().with_diagnostics([queue_error(failure).code()]))?
                .unwrap_or(item);
            if let Some(next) = this.continue_chain(&dead_item, &err).await? {
                return Ok(AttemptEnd::Retry(Some(Box::new(next))));
            }
            this.trace_failure(Some(dead_item.item_id.clone()), &err)
                .await?;
            Err(exhausted_request_error(
                &this.queue_id,
                &dead_item,
                config,
                &err,
            ))
        }
        Settled::Failed { err, failed } => {
            failed
                .map_err(|failure| err.clone().with_diagnostics([queue_error(failure).code()]))?;
            this.trace_failure(Some(item.item_id), &err).await?;
            Err(err)
        }
    }
}

/// How the leased part of an attempt ended: the item is completed or failed,
/// with the result of that queue write.
#[cfg(feature = "queue")]
enum Settled<Res> {
    Succeeded {
        response: Res,
        provider_ms: u64,
        completed: Result<(), symbiotic_queue::QueueError>,
    },

    Retryable {
        err: ModelError,
        failed: Result<FailOutcome, symbiotic_queue::QueueError>,
    },
    Failed {
        err: ModelError,
        failed: Result<FailOutcome, symbiotic_queue::QueueError>,
    },
}

/// Shared transport boundary for direct calls and jobs already holding their slot.
#[cfg(feature = "queue")]
async fn dispatch_model<
    P: ModelProvider,
    T: secrets::CredentialResponse + Serialize + for<'de> Deserialize<'de> + TraceCarrier,
>(
    queue: &QueueId,
    config: &ModelQueueConfig,
    answer_recovery: AnswerRecovery,
    provider: &P,
    call: impl std::future::Future<Output = Result<T, ModelError>>,
    dispatch: ModelDispatch,
) -> Result<T, ModelError> {
    let mut response = secrets::composed_result(
        provider,
        within_timeout(queue, config.request_timeout_seconds, dispatch.start(call)).await,
    )?;
    // Direct keyless adapters return raw JSON; runtime bookkeeping never retains it.
    response.discard_raw();
    response.normalize_finish_reason();
    if let Some(error) = answer_recovery.usage_diagnostic(&response.trace().usage) {
        note_side_effect(&mut response, queue, "invalid_reported_cost", error);
    }
    Ok(response)
}

#[cfg(feature = "queue")]
async fn run_job<P, Req, Res, F, Fut>(
    runtime: &QueueRuntime,
    job: Arc<dyn ModelJob>,
    mut this: Arc<QueuedCall<Req>>,
    provider: P,
    call: F,
) -> Result<Res, ModelError>
where
    P: ModelProvider + Clone + Send + Sync + 'static,
    Req: Clone
        + Serialize
        + for<'de> Deserialize<'de>
        + Send
        + Sync
        + 'static
        + BudgetedModelRequest,
    Res: secrets::CredentialResponse
        + Clone
        + Serialize
        + for<'de> Deserialize<'de>
        + TraceCarrier
        + Send
        + Sync
        + 'static,
    F: FnOnce(P, Req) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<Res, ModelError>> + Send + 'static,
{
    let reservation = SpendReservation {
        reference: SpendReceiptRef::new(format!("job:{}", QueueItemId::new().0))?,
        account: this.queue_id.0.clone(),
        invocation: this.invocation.clone(),
        binding: this.attempt_binding.clone(),
        request_limit: this.config.provider_request_limit,
    };
    let owner = job.clone();
    let recover = reservation.clone();
    if run_blocking(move || owner.recover(&recover)).await? {
        return Err(ModelError::Queue(DiagnosticCode::InvocationCompleted));
    }
    // Rate waits happen before claim/reservation. The one admission owner is
    // shared with direct calls; the permit remains held through settlement.
    let permit = runtime.admission.as_ref().ok_or_else(spend::storage)?;
    let (_slot, rate) = {
        let admission = async {
            loop {
                let slot = permit
                    .acquire(&this.queue_id, this.config.max_in_flight)
                    .await?;
                wait_for_model_cooldown(&runtime.rate_state, this.queue.as_ref(), &this.queue_id)
                    .await?;
                match check_model_budget(
                    &runtime.rate_state,
                    &this.queue_id,
                    &this.config,
                    &this.request,
                    Some(this.queue.as_ref()),
                )
                .await?
                {
                    RateCheck::Cleared(rate) => break Ok::<_, ModelError>((slot, rate)),
                    RateCheck::Wait(wait) | RateCheck::Cooldown(wait) => {
                        drop(slot);
                        tokio::time::sleep(wait.min(RATE_WAIT_SLICE)).await;
                    }
                }
            }
        };
        tokio::pin!(admission);
        let mut eligibility = tokio::time::interval(RATE_WAIT_SLICE);
        loop {
            tokio::select! {
                biased;
                _ = eligibility.tick() => {
                    let owner = job.clone();
                    if !run_blocking(move || owner.eligible()).await? { return Err(ModelError::Queue(DiagnosticCode::InvocationCompleted)); }
                }
                result = &mut admission => break result?,
            }
        }
    };
    let reference = reservation.reference.clone();
    let owner = job.clone();
    let limit = logical_max_attempts(&this.config);
    let payload = run_blocking(move || owner.claim(&reservation, limit)).await?;
    let Some(payload) = payload else {
        return Err(ModelError::Queue(DiagnosticCode::InvocationCompleted));
    };
    // All preparation failures share the durable no-dispatch release path.
    // No transport future exists until this block succeeds.
    let attempt = job.attempt()?;
    let item_id = QueueItemId(reference.as_str().into());
    let mut monitoring = Vec::new();
    let prepared = holding_job_lease(&job, true, &mut monitoring, async {
        let request: Req = serde_json::from_slice(&payload)
            .map_err(|_| ModelError::InvalidRequest(DiagnosticCode::InvalidConfiguration))?;
        if hash_json(&request)? != this.request_hash {
            return Err(ModelError::InvalidRequest(
                DiagnosticCode::InvalidConfiguration,
            ));
        }
        Arc::get_mut(&mut this).ok_or_else(spend::storage)?.request = request;
        this.attempt_context.capture(&reference)?;
        this.receipts
            .record_attempt(
                ReceiptStatus::Queued,
                Some((&item_id, 0)),
                None,
                None,
                AttemptTiming::NONE,
            )
            .await;
        this.receipts
            .record_attempt(
                ReceiptStatus::Running,
                Some((&item_id, attempt)),
                None,
                None,
                AttemptTiming::NONE,
            )
            .await;
        let provider = provider.prepare_call().await?;
        let owner = job.clone();
        if run_blocking(move || owner.heartbeat()).await? {
            return Err(ModelError::Queue(DiagnosticCode::InvocationCompleted));
        }
        let dispatch = rate.charge()?;
        let fingerprint = provider.credential_fingerprint();
        let owner = job.clone();
        let admission = run_blocking(move || owner.admit_request(fingerprint)).await;
        Ok::<_, ModelError>((provider, admission, dispatch))
    })
    .await;
    let (provider, dispatch) = match prepared {
        Ok((provider, Ok(()), dispatch)) => (provider, dispatch),
        Ok((_, Err(error), _)) => {
            // Admission precedes every transport future, so its refusal is known
            // zero charge and remains visible in the canonical job result.
            let owner = job.clone();
            let failure = error.code();
            run_blocking(move || {
                owner.finish(SpendState::Released, None, None, Some(failure), false)
            })
            .await?;
            return Err(error);
        }
        Err(error) => {
            let owner = job.clone();
            let failure = error.code();
            if provider.failure_charge(&error) == FailureCharge::KnownZero {
                run_blocking(move || {
                    owner.finish(SpendState::Released, None, None, Some(failure), false)
                })
                .await?;
            } else {
                run_blocking(move || owner.release()).await?;
            }
            return Err(error);
        }
    };
    let provider_started = Instant::now();
    let send_guard = dispatch;
    let dispatch = this.clone();
    let transport_provider = provider.clone();
    let mut task = tokio::task::JoinSet::new();
    task.spawn(async move {
        dispatch_model(
            &dispatch.queue_id,
            &dispatch.config,
            dispatch.answer_recovery,
            &transport_provider,
            call(transport_provider.clone(), dispatch.request.clone()),
            send_guard,
        )
        .await
    });
    let transport = async {
        let (result, panicked) = match task.join_next().await {
            Some(Ok(result)) => (result, false),
            _ => (Err(ModelError::Queue(DiagnosticCode::QueueFailure)), true),
        };
        let mut side_error = None;
        if let Err(error) = &result
            && !panicked
            && !matches!(error, ModelError::Timeout(_))
            && provider.failure_charge(error) == FailureCharge::KnownZero
            && is_retryable(error, &this.config)
        {
            let owner = job.clone();
            let limit = logical_max_attempts(&this.config);
            let retry_allowed = match run_blocking(move || owner.can_retry(limit)).await {
                Ok(allowed) => allowed,
                Err(error) => {
                    side_error = Some(error);
                    false
                }
            };
            if retry_allowed {
                let delay = retry_delay_ms(
                    job.attempt()?,
                    &this.config,
                    &QueueItemId(reference.as_str().into()),
                    &this.request_hash,
                    error,
                )?;
                if is_transient(error) {
                    side_error = note_model_cooldown(
                        &this.rate_state,
                        this.queue.as_ref(),
                        &this.queue_id,
                        error,
                        delay,
                    )
                    .await
                    .err();
                }
                if side_error.is_none() {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
            }
        }
        Ok::<_, ModelError>((result, side_error, panicked))
    };
    let (mut result, side_error, panicked) =
        holding_job_lease(&job, false, &mut monitoring, transport).await?;
    let known_zero = result.as_ref().err().is_some_and(|error| {
        !panicked
            && !matches!(error, ModelError::Timeout(_))
            && provider.failure_charge(error) == FailureCharge::KnownZero
    });
    let retry = result.as_ref().err().is_some_and(|error| {
        known_zero && side_error.is_none() && is_retryable(error, &this.config)
    });
    if let Ok(response) = &mut result {
        let mut trace = response.trace().clone();
        trace.request_hash = this.request_hash.clone();
        if !trace.metadata.is_object() {
            trace.metadata = serde_json::json!({"value": trace.metadata});
        }
        trace.metadata["spend_receipt"] = serde_json::json!(reference);
        trace.metadata["binding"] = serde_json::json!(this.binding_identity);
        response.set_trace(trace);
    }
    let (state, usage, output, failure) = match &result {
        Ok(response) => {
            let usage = this
                .answer_recovery
                .stored_usage(response.trace().usage.clone());
            let measured = has_measured_usage(&usage);
            (
                if measured {
                    SpendState::Settled
                } else {
                    SpendState::Unknown
                },
                measured.then_some(usage),
                Some(serde_json::to_value(response).map_err(|_| spend::storage())?),
                None,
            )
        }
        Err(error) => (
            if known_zero {
                SpendState::Released
            } else {
                SpendState::Unknown
            },
            None,
            None,
            Some(error.code()),
        ),
    };
    let owner = job.clone();
    if let Err(error) =
        run_blocking(move || owner.finish(state, usage, output, failure, retry)).await
    {
        return combine_attempt_errors(
            result,
            std::iter::once(error).chain(side_error).chain(monitoring),
        );
    }
    let outcome = match result {
        Ok(response) => {
            let (response, diagnostic) = this.record_success_diagnostic(response, &item_id).await;
            this.receipts
                .record_attempt(
                    ReceiptStatus::Succeeded,
                    Some((&item_id, attempt)),
                    Some(response.trace()),
                    None,
                    AttemptTiming {
                        queue_wait_ms: None,
                        throttle_wait_ms: None,
                        provider_ms: Some(provider_started.elapsed().as_millis() as u64),
                    },
                )
                .await;
            if let Some(code) = diagnostic {
                Err(ModelError::Queue(code))
            } else {
                Ok(response)
            }
        }
        Err(error) => {
            this.receipts
                .record_attempt(
                    ReceiptStatus::Failed,
                    Some((&item_id, attempt)),
                    None,
                    Some(error.code()),
                    AttemptTiming {
                        queue_wait_ms: None,
                        throttle_wait_ms: None,
                        provider_ms: Some(provider_started.elapsed().as_millis() as u64),
                    },
                )
                .await;
            match this.trace_failure(None, &error).await {
                Ok(()) => Err(error),
                Err(trace_error) => Err(trace_error),
            }
        }
    };
    combine_attempt_errors(outcome, side_error.into_iter().chain(monitoring))
}

#[cfg(feature = "queue")]
fn combine_attempt_errors<T>(
    outcome: Result<T, ModelError>,
    diagnostics: impl IntoIterator<Item = ModelError>,
) -> Result<T, ModelError> {
    let mut diagnostics = diagnostics.into_iter();
    let primary = match outcome {
        Err(error) => error,
        Ok(value) => match diagnostics.next() {
            Some(error) => error,
            None => return Ok(value),
        },
    };
    Err(primary.with_diagnostics(diagnostics.flat_map(|error| {
        std::iter::once(error.code())
            .chain(error.diagnostics().iter().copied())
            .collect::<Vec<_>>()
    })))
}

// One renewal owner covers preparation, request admission and dispatched transport.
// Before dispatch, cancellation or renewal failure releases the reservation;
// after dispatch, accounting must finish before a renewal error reaches the caller.
#[cfg(feature = "queue")]
async fn holding_job_lease<T>(
    job: &Arc<dyn ModelJob>,
    before_dispatch: bool,
    monitoring: &mut Vec<ModelError>,
    work: impl std::future::Future<Output = Result<T, ModelError>>,
) -> Result<T, ModelError> {
    tokio::pin!(work);
    let mut timer = tokio::time::interval(job.heartbeat_interval());
    timer.tick().await;
    let mut fenced = false;
    loop {
        tokio::select! {
            biased;
            result = &mut work => return result,
            _ = timer.tick(), if !fenced => {
                let owner = job.clone();
                match run_blocking(move || owner.heartbeat()).await {
                    Ok(true) if before_dispatch => return Err(ModelError::Queue(DiagnosticCode::InvocationCompleted)),
                    Ok(_) => {},
                    Err(error) if before_dispatch => return Err(error),
                    Err(error) => {
                        fenced = error.code() == DiagnosticCode::QueueFailure;
                        if !monitoring.iter().any(|cause| cause.code() == error.code()) {
                            tracing::warn!(code = %error.code(), "model job heartbeat failed");
                            monitoring.push(error);
                        }
                    }
                }
            }
        }
    }
}

/// The leased part of an attempt: the running receipt, the provider call,
/// and recording its outcome up to completing or failing the item. Every
/// path ends with `complete` or `fail_with`, whatever the writes before it
/// returned. It shares its task with the lease renewal, so it never blocks
/// the thread: response-cache work runs on the blocking pool.
#[cfg(feature = "queue")]
async fn settle<P, Req, Res, F, Fut>(
    this: &Arc<QueuedCall<Req>>,
    item: &QueueItem,
    provider: P,
    call: F,
    clock: &AttemptClock,
    reference: &SpendReceiptRef,
    dispatch: (&std::sync::atomic::AtomicBool, ModelDispatch),
) -> Settled<Res>
where
    P: ModelProvider + Clone,
    Req: Clone + Send + Sync + 'static,
    Res: secrets::CredentialResponse
        + Serialize
        + for<'de> Deserialize<'de>
        + Clone
        + TraceCarrier
        + Send
        + Sync
        + 'static,
    F: FnOnce(P, Req) -> Fut,
    Fut: std::future::Future<Output = Result<Res, ModelError>>,
{
    let (ownership_lost, dispatch) = dispatch;
    let queue = this.queue.as_ref();
    let config = &this.config;
    let worker_id = this.worker_id.as_str();
    // Queue wait of this attempt: admission plus claim, without throttle.
    let attempt_throttle_ms = u64::try_from(clock.attempt_throttle.as_millis()).unwrap_or(u64::MAX);
    let attempt_queue_wait_ms =
        elapsed_ms(clock.attempt_started).saturating_sub(attempt_throttle_ms);
    this.receipts
        .record(
            ReceiptStatus::Running,
            Some(item),
            None,
            None,
            AttemptTiming {
                queue_wait_ms: Some(attempt_queue_wait_ms),
                throttle_wait_ms: Some(attempt_throttle_ms),
                provider_ms: None,
            },
        )
        .await;
    // Running telemetry may itself await. Validate ownership once more at
    // the actual transport boundary; after dispatch retain its outcome.
    if ownership_lost.load(std::sync::atomic::Ordering::SeqCst) {
        let (err, failed) = this
            .abort_before_dispatch(
                item,
                Some(reference),
                ModelError::Queue(DiagnosticCode::QueueFailure),
            )
            .await;
        return Settled::Failed { err, failed };
    }
    if let Err(err) = queue
        .heartbeat(&item.item_id, worker_id, config.lease_seconds)
        .await
    {
        let (err, failed) = this
            .abort_before_dispatch(item, Some(reference), queue_error(err))
            .await;
        return Settled::Failed { err, failed };
    }
    let provider_started = tokio::time::Instant::now();
    let result = dispatch_model(
        &this.queue_id,
        config,
        this.answer_recovery,
        &provider,
        call(provider.clone(), this.request.clone()),
        dispatch,
    )
    .await;
    let provider_ms = elapsed_ms(provider_started);
    let failed_timing = || AttemptTiming {
        queue_wait_ms: None,
        throttle_wait_ms: None,
        provider_ms: Some(provider_ms),
    };

    if let Err(err) = &result {
        this.receipts
            .record(
                ReceiptStatus::Failed,
                Some(item),
                None,
                Some(err.code()),
                failed_timing(),
            )
            .await;
    }
    let known_zero = result.as_ref().err().is_some_and(|err| {
        !matches!(err, ModelError::Timeout(_))
            && provider.failure_charge(err) == FailureCharge::KnownZero
    });
    let released = if known_zero && this.accepted_spend.is_none() {
        let spend = this.spend.clone();
        let reference = reference.clone();
        run_blocking(move || spend.finish(&reference, SpendState::Released, None, None, None)).await
    } else {
        Ok(())
    };
    if let Err(err) = released {
        let failed = queue
            .fail_with(
                &item.item_id,
                worker_id,
                Failure {
                    error: err.code(),
                    error_class: Some(error_class(&err)),
                    run_after: None,
                },
            )
            .await;
        let err = match result {
            Err(provider_err) => provider_err.with_diagnostics([err.code()]),
            Ok(_) => err,
        };
        return Settled::Failed { err, failed };
    }
    match result {
        Ok(mut response) => {
            let mut trace = response.trace().clone();
            trace.queue_item_id = Some(item.item_id.clone());
            trace.request_hash = this.request_hash.clone();
            let queued_ms = provider_started.duration_since(clock.queued_at).as_millis() as u64;
            let throttle_wait_ms = clock.throttle_wait.as_millis() as u64;
            trace.timing.queued_ms = Some(queued_ms);
            trace.timing.queue_wait_ms = Some(queued_ms.saturating_sub(throttle_wait_ms));
            trace.timing.throttle_wait_ms = Some(throttle_wait_ms);
            trace.timing.provider_ms = Some(provider_ms);
            trace.timing.total_ms = Some(clock.queued_at.elapsed().as_millis() as u64);
            if !trace.metadata.is_object() {
                trace.metadata = serde_json::json!({"value": trace.metadata});
            }
            trace.metadata["spend_receipt"] = serde_json::json!(reference);
            trace.metadata["result_scope"] = serde_json::json!(this.cache_scope);
            trace.metadata["binding"] =
                serde_json::to_value(&this.binding_identity).expect("binding identity serializes");
            response.set_trace(trace);
            if this.accepted_spend.is_none() {
                let usage = this
                    .answer_recovery
                    .stored_usage(response.trace().usage.clone());
                let state = if has_measured_usage(&usage) {
                    SpendState::Settled
                } else {
                    SpendState::Unknown
                };
                let response_to_save = response.clone();
                let spend = this.spend.clone();
                let reference = reference.clone();
                let invocation_key = this.invocation_key.clone();
                let answer_recovery = this.answer_recovery;
                let saved = run_blocking(move || {
                    let output = if answer_recovery == AnswerRecovery::Off {
                        serde_json::json!({"output_received": true})
                    } else {
                        serde_json::to_value(&response_to_save).map_err(|_| spend::storage())?
                    };
                    let usage = has_measured_usage(&usage).then_some(usage);
                    spend.finish(
                        &reference,
                        state,
                        usage,
                        Some(output),
                        invocation_key.as_deref(),
                    )
                })
                .await;
                if let Err(err) = saved {
                    let failed = queue
                        .fail_with(
                            &item.item_id,
                            worker_id,
                            Failure {
                                error: err.code(),
                                error_class: Some(error_class(&err)),
                                run_after: None,
                            },
                        )
                        .await;
                    return Settled::Failed { err, failed };
                }
            }
            let response = this.record_success(response, &item.item_id).await;
            let completed = queue.complete(&item.item_id, worker_id).await;
            Settled::Succeeded {
                response,
                provider_ms,
                completed,
            }
        }
        Err(err) if known_zero && is_retryable(&err, config) => {
            let delay_ms = match retry_delay_ms(
                item.attempt,
                config,
                &item.item_id,
                &this.request_hash,
                &err,
            ) {
                Ok(delay) => delay,
                Err(err) => {
                    let failed = queue
                        .fail_with(
                            &item.item_id,
                            worker_id,
                            Failure {
                                error: err.code(),
                                error_class: Some(error_class(&err)),
                                run_after: None,
                            },
                        )
                        .await;
                    return Settled::Failed { err, failed };
                }
            };
            // Failed limiter state refuses visibly and cannot admit a retry.
            if is_transient(&err)
                && let Err(cooldown_err) =
                    note_model_cooldown(&this.rate_state, queue, &this.queue_id, &err, delay_ms)
                        .await
            {
                let failed = queue
                    .fail_with(
                        &item.item_id,
                        worker_id,
                        Failure {
                            error: cooldown_err.code(),
                            error_class: Some(symbiotic_core::FailureClass::Queue),
                            run_after: None,
                        },
                    )
                    .await;
                return Settled::Failed {
                    err: err.with_diagnostics([cooldown_err.code()]),
                    failed,
                };
            }
            // One exact deadline, kept by the backend: this caller and any
            // duplicate waiting on the item retry no earlier than it.
            let failed = queue
                .fail_with(
                    &item.item_id,
                    worker_id,
                    Failure {
                        error: err.code(),
                        error_class: Some(error_class(&err)),
                        run_after: Some(
                            queue.now() + ChronoDuration::milliseconds(delay_ms as i64),
                        ),
                    },
                )
                .await;
            Settled::Retryable { err, failed }
        }
        Err(err) => {
            if is_transient(&err)
                && let Err(failure) = note_model_cooldown(
                    &this.rate_state,
                    queue,
                    &this.queue_id,
                    &err,
                    config.retry_base_delay_ms,
                )
                .await
            {
                let failed = queue
                    .fail_with(
                        &item.item_id,
                        worker_id,
                        Failure {
                            error: failure.code(),
                            error_class: Some(FailureClass::Queue),
                            run_after: None,
                        },
                    )
                    .await;
                return Settled::Failed {
                    err: err.with_diagnostics([failure.code()]),
                    failed,
                };
            }
            let failed = queue
                .fail_with(
                    &item.item_id,
                    worker_id,
                    Failure {
                        error: if known_zero {
                            err.code()
                        } else {
                            DiagnosticCode::SpendReconciliationRequired
                        },
                        error_class: Some(if known_zero {
                            error_class(&err)
                        } else {
                            FailureClass::Queue
                        }),
                        run_after: None,
                    },
                )
                .await;
            Settled::Failed { err, failed }
        }
    }
}

/// `call`, failed as a timeout once `timeout_seconds` have passed.
#[cfg(feature = "queue")]
async fn within_timeout<T>(
    _queue_id: &QueueId,
    timeout_seconds: Option<u64>,
    call: impl std::future::Future<Output = Result<T, ModelError>>,
) -> Result<T, ModelError> {
    let Some(timeout) = timeout_seconds else {
        return call.await;
    };
    tokio::time::timeout(Duration::from_secs(timeout), call)
        .await
        .unwrap_or_else(|_| {
            Err(ModelError::Timeout(
                symbiotic_core::DiagnosticCode::HttpTimeout,
            ))
        })
}

/// Run `work` while renewing its item's lease every third of the lease.
///
/// The renewal is part of this future, not a task of its own. An in-flight
/// heartbeat is drained before returning or propagating a panic from `work`,
/// because a backend may already have dispatched uncancellable database work.
/// No further renewal starts after `work` ends or a renewal fails.
#[cfg(feature = "queue")]
async fn holding_lease<T>(
    queue: &dyn QueueBackend,
    item_id: &QueueItemId,
    worker_id: &str,
    lease_seconds: u64,
    ownership_lost: Arc<std::sync::atomic::AtomicBool>,
    work: impl std::future::Future<Output = T>,
) -> T {
    let mut work = std::pin::pin!(work);
    let work = std::future::poll_fn(|cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => std::task::Poll::Ready(Err(panic)),
        }
    });
    let mut work = std::pin::pin!(work);
    let interval = Duration::from_millis((lease_seconds.saturating_mul(1000) / 3).clamp(1, 60_000));
    let output = loop {
        tokio::select! {
            biased;
            output = &mut work => break output,
            () = tokio::time::sleep(interval) => {},
        }
        let mut heartbeat = std::pin::pin!(queue.heartbeat(item_id, worker_id, lease_seconds));
        let (output, renewal) = tokio::select! {
            biased;
            // Start the heartbeat before polling work again, so the drain
            // never starts a previously unpolled renewal after work ends.
            renewal = &mut heartbeat => (None, renewal),
            output = &mut work => (Some(output), heartbeat.await),
        };
        let lost = renewal.is_err();
        if lost {
            ownership_lost.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        if let Some(output) = output {
            break output;
        }
        if lost {
            break work.await;
        }
    };
    match output {
        Ok(output) => output,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

#[async_trait]
pub trait TraceCarrier {
    fn trace(&self) -> &ModelInvocationTrace;
    fn set_trace(&mut self, trace: ModelInvocationTrace);
}

impl TraceCarrier for ChatResponse {
    fn trace(&self) -> &ModelInvocationTrace {
        &self.trace
    }

    fn set_trace(&mut self, trace: ModelInvocationTrace) {
        self.trace = trace;
    }
}

impl TraceCarrier for EmbeddingResponse {
    fn trace(&self) -> &ModelInvocationTrace {
        &self.trace
    }

    fn set_trace(&mut self, trace: ModelInvocationTrace) {
        self.trace = trace;
    }
}

impl TraceCarrier for RerankResponse {
    fn trace(&self) -> &ModelInvocationTrace {
        &self.trace
    }

    fn set_trace(&mut self, trace: ModelInvocationTrace) {
        self.trace = trace;
    }
}

#[cfg(feature = "queue")]
fn is_transient(err: &ModelError) -> bool {
    matches!(
        err.primary(),
        ModelError::Unavailable(_) | ModelError::RateLimited(_) | ModelError::Timeout(_)
    )
}

#[cfg(feature = "queue")]
fn is_retryable(err: &ModelError, config: &ModelQueueConfig) -> bool {
    is_transient(err)
        || (config.retry_provider_errors && matches!(err.primary(), ModelError::Provider(_)))
}

/// Adapt queue identity and error kind to the shared retry policy's seed.
#[cfg(feature = "queue")]
fn retry_delay_ms(
    attempt: u32,
    config: &ModelQueueConfig,
    item_id: &QueueItemId,
    request_hash: &str,
    err: &ModelError,
) -> Result<u64, ModelError> {
    let err_kind = match err.primary() {
        ModelError::RateLimited(_) => "rate_limited",
        ModelError::Unavailable(_) => "unavailable",
        ModelError::Timeout(_) => "timeout",
        _ => "other",
    };
    let mut hasher = Sha256::new();
    hasher.update(item_id.0.as_bytes());
    hasher.update(request_hash.as_bytes());
    hasher.update(attempt.to_le_bytes());
    hasher.update(err_kind.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    symbiotic_core::retry::delay_ms(
        attempt,
        config.retry_base_delay_ms,
        config.retry_jitter_seconds,
        u64::from_le_bytes(bytes),
    )
    .map_err(|_| ModelError::InvalidRequest(DiagnosticCode::InvalidConfiguration))
}

#[cfg(test)]
#[cfg(feature = "queue")]
fn retry_after_seconds(
    attempt: u32,
    max_jitter_seconds: u64,
    item_id: &QueueItemId,
    request_hash: &str,
    err: &ModelError,
) -> u64 {
    let config = ModelQueueConfig {
        retry_jitter_seconds: max_jitter_seconds,
        ..ModelQueueConfig::default()
    };
    retry_delay_ms(attempt, &config, item_id, request_hash, err)
        .unwrap()
        .div_ceil(1_000)
}

/// Whether a request another call exhausted (or that was exhausted before a
/// restart) gets a fresh attempt budget: only when the policy renews budgets
/// and the renewal time has passed since the request went dead.
#[cfg(feature = "queue")]
fn budget_renewed(
    item: &QueueItem,
    config: &ModelQueueConfig,
    now: chrono::DateTime<Utc>,
) -> Result<bool, ModelError> {
    let Some(seconds) = config.budget_renewal_seconds else {
        return Ok(false);
    };
    let deadline = i64::try_from(seconds)
        .ok()
        .and_then(ChronoDuration::try_seconds)
        .and_then(|duration| item.updated_at.checked_add_signed(duration))
        .ok_or(ModelError::InvalidRequest(
            symbiotic_core::DiagnosticCode::InvalidConfiguration,
        ))?;
    Ok(now >= deadline)
}

#[cfg(feature = "queue")]
/// The request's total provider attempts, across every queue item of its
/// retry chain.
fn logical_max_attempts(config: &ModelQueueConfig) -> u32 {
    config.logical_retry_attempts.max(1)
}

/// Provider attempts of one queue item: `retry_attempts`, never more than
/// the request's total.
#[cfg(feature = "queue")]
fn item_max_attempts(config: &ModelQueueConfig) -> u32 {
    config
        .retry_attempts
        .min(logical_max_attempts(config))
        .max(1)
}

/// Stable class name of an error, kept on failed queue items so a later
/// call reports the same class.
#[cfg(feature = "queue")]
fn error_class(err: &ModelError) -> FailureClass {
    match err {
        ModelError::HttpNotSent(evidence) => error_class(&evidence.primary),
        ModelError::Diagnostics { primary, .. } | ModelError::Http { primary, .. } => {
            error_class(primary)
        }
        ModelError::Unavailable(_) => FailureClass::Unavailable,
        ModelError::Auth(_) => FailureClass::Auth,
        ModelError::RateLimited(_) => FailureClass::RateLimited,
        ModelError::BudgetExhausted(_) => FailureClass::BudgetExhausted,
        ModelError::Timeout(_) => FailureClass::Timeout,
        ModelError::InvalidRequest(_) => FailureClass::InvalidRequest,
        ModelError::Provider(_) => FailureClass::Provider,
        ModelError::Queue(_) => FailureClass::Queue,
        ModelError::Cache(_) => FailureClass::Cache,
        ModelError::Unsupported(ModelCapability::Chat) => FailureClass::UnsupportedChat,
        ModelError::Unsupported(ModelCapability::Embedding) => FailureClass::UnsupportedEmbedding,
        ModelError::Unsupported(ModelCapability::Rerank) => FailureClass::UnsupportedRerank,
        ModelError::Unsupported(ModelCapability::Classify) => FailureClass::UnsupportedClassify,
        ModelError::Unsupported(ModelCapability::Vision) => FailureClass::UnsupportedVision,
        ModelError::Unsupported(ModelCapability::ImageGeneration) => {
            FailureClass::UnsupportedImageGeneration
        }
        ModelError::Unsupported(ModelCapability::VideoGeneration) => {
            FailureClass::UnsupportedVideoGeneration
        }
        ModelError::Unsupported(ModelCapability::AgentTask) => FailureClass::UnsupportedAgentTask,
    }
}

/// Restore only typed persisted class/code, never provider or stored text.
#[cfg(feature = "queue")]
fn dead_item_retry_error(item: &QueueItem) -> ModelError {
    let code = item.last_error.unwrap_or(DiagnosticCode::QueueFailure);
    match item.last_error_class {
        Some(FailureClass::Unavailable) => ModelError::Unavailable(code),
        Some(FailureClass::Auth) => ModelError::Auth(code),
        Some(FailureClass::RateLimited) => ModelError::RateLimited(code),
        Some(FailureClass::BudgetExhausted) => ModelError::BudgetExhausted(code),
        Some(FailureClass::Timeout) => ModelError::Timeout(code),
        Some(FailureClass::InvalidRequest) => ModelError::InvalidRequest(code),
        Some(FailureClass::Provider) => ModelError::Provider(code),
        Some(FailureClass::Queue) => ModelError::Queue(code),
        Some(FailureClass::Cache) => ModelError::Cache(code),
        Some(FailureClass::UnsupportedChat) => ModelError::Unsupported(ModelCapability::Chat),
        Some(FailureClass::UnsupportedEmbedding) => {
            ModelError::Unsupported(ModelCapability::Embedding)
        }
        Some(FailureClass::UnsupportedRerank) => ModelError::Unsupported(ModelCapability::Rerank),
        Some(FailureClass::UnsupportedClassify) => {
            ModelError::Unsupported(ModelCapability::Classify)
        }
        Some(FailureClass::UnsupportedVision) => ModelError::Unsupported(ModelCapability::Vision),
        Some(FailureClass::UnsupportedImageGeneration) => {
            ModelError::Unsupported(ModelCapability::ImageGeneration)
        }
        Some(FailureClass::UnsupportedVideoGeneration) => {
            ModelError::Unsupported(ModelCapability::VideoGeneration)
        }
        Some(FailureClass::UnsupportedAgentTask) => {
            ModelError::Unsupported(ModelCapability::AgentTask)
        }
        None => ModelError::Queue(DiagnosticCode::TerminalQueueItemIsMissingItsErrorClass),
    }
}

#[cfg(feature = "queue")]
#[derive(Clone, Copy, Debug)]
struct LogicalRetryState {
    attempts_used: u32,
    max_attempts: u32,
}

#[cfg(feature = "queue")]
fn model_queue_payload(
    capability: &ModelCapability,
    request_hash: &str,
    descriptor: &ProviderDescriptor,
    retry_state: Option<LogicalRetryState>,
) -> Value {
    let mut payload = serde_json::json!({
        "capability": capability, "request_hash": request_hash,
        "model": descriptor.identity, "binding": descriptor.metadata.get("binding"),
    });
    if let Some(state) = retry_state {
        payload["logical_retry"] = serde_json::json!({ "attempts_used": state.attempts_used, "max_attempts": state.max_attempts });
    }
    payload
}

#[cfg(feature = "queue")]
fn logical_retry_state(payload: &Value) -> Result<LogicalRetryState, ModelError> {
    let decode = |key| {
        payload
            .pointer(key)
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or(ModelError::Queue(DiagnosticCode::QueueFailure))
    };
    let attempts_used = decode("/logical_retry/attempts_used")?;
    let max_attempts = decode("/logical_retry/max_attempts")?;
    if max_attempts == 0 || attempts_used > max_attempts {
        return Err(ModelError::Queue(DiagnosticCode::QueueFailure));
    }
    Ok(LogicalRetryState {
        attempts_used,
        max_attempts,
    })
}

#[cfg(all(test, feature = "queue"))]
#[test]
fn implicit_retry_state_refuses_missing_or_invalid_budgets() {
    for payload in [
        serde_json::json!({}),
        serde_json::json!({"logical_retry":{"attempts_used":0,"max_attempts":0}}),
        serde_json::json!({"logical_retry":{"attempts_used":4,"max_attempts":3}}),
        serde_json::json!({"logical_retry":{"attempts_used":0,"max_attempts":4294967296u64}}),
    ] {
        assert!(logical_retry_state(&payload).is_err());
    }
    let valid = logical_retry_state(
        &serde_json::json!({"logical_retry":{"attempts_used":1,"max_attempts":3}}),
    )
    .unwrap();
    assert_eq!((valid.attempts_used, valid.max_attempts), (1, 3));
}

// Retry bookkeeping follows the same execution boundary rather than another state type.
#[cfg(feature = "queue")]
#[allow(clippy::too_many_arguments)]
async fn reenqueue_dead_item(
    queue: &dyn QueueBackend,
    queue_id: &QueueId,
    descriptor: &ProviderDescriptor,
    capability: ModelCapability,
    kind: &str,
    request_hash: &str,
    idempotency_key: &Option<String>,
    item: &QueueItem,
    config: &ModelQueueConfig,
    err: &ModelError,
    state: LogicalRetryState,
    explicit: bool,
) -> Result<Option<EnqueueOutcome>, ModelError> {
    let attempts_used = state.attempts_used;
    if item.status == QueueStatus::Stopped || attempts_used >= state.max_attempts {
        return Ok(None);
    }
    let remaining_attempts = state.max_attempts - attempts_used;
    let next_state = LogicalRetryState {
        attempts_used,
        max_attempts: state.max_attempts,
    };
    let payload = model_queue_payload(
        &capability,
        request_hash,
        descriptor,
        (!explicit).then_some(next_state),
    );
    let retry_after_ms = retry_delay_ms(item.attempt, config, &item.item_id, request_hash, err)?;
    // Replace the dead item only while it is still the newest for the
    // request: a caller holding a stale item must not start a second chain.
    let outcome = queue
        .enqueue_replacing(
            EnqueueRequest {
                queue_id: queue_id.clone(),
                kind: kind.to_string(),
                payload,
                idempotency_key: idempotency_key.clone(),
                run_after: Some(queue.now() + ChronoDuration::milliseconds(retry_after_ms as i64)),
                max_attempts: Some(remaining_attempts.min(config.retry_attempts.max(1)).max(1)),
                force: true,
            },
            &item.item_id,
        )
        .await
        .map_err(|_err| ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure))
        .and_then(validate_runtime_enqueue)?;
    Ok(Some(outcome))
}

// Same execution boundary as `reenqueue_dead_item`.
#[cfg(feature = "queue")]
#[allow(clippy::too_many_arguments)]
async fn reenqueue_with_fresh_budget(
    queue: &dyn QueueBackend,
    queue_id: &QueueId,
    descriptor: &ProviderDescriptor,
    capability: ModelCapability,
    kind: &str,
    request_hash: &str,
    idempotency_key: &Option<String>,
    config: &ModelQueueConfig,
    current: &QueueItemId,
) -> Result<EnqueueOutcome, ModelError> {
    let payload = model_queue_payload(
        &capability,
        request_hash,
        descriptor,
        Some(LogicalRetryState {
            attempts_used: 0,
            max_attempts: logical_max_attempts(config),
        }),
    );
    // Conditional on `current` still being the newest item, so a delayed
    // caller cannot renew over a budget another caller renewed meanwhile.
    queue
        .enqueue_replacing(
            EnqueueRequest {
                queue_id: queue_id.clone(),
                kind: kind.to_string(),
                payload,
                idempotency_key: idempotency_key.clone(),
                run_after: None,
                max_attempts: Some(item_max_attempts(config)),
                force: true,
            },
            current,
        )
        .await
        .map_err(|_err| ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure))
        .and_then(validate_runtime_enqueue)
}

// All model enqueue paths refuse IDs that cannot represent every u32 attempt.
#[cfg(feature = "queue")]
fn validate_runtime_enqueue(outcome: EnqueueOutcome) -> Result<EnqueueOutcome, ModelError> {
    spend::runtime_reference(&outcome.item.item_id.0, u32::MAX)?;
    Ok(outcome)
}

#[cfg(feature = "queue")]
fn exhausted_request_error(
    _queue_id: &QueueId,
    _item: &QueueItem,
    _config: &ModelQueueConfig,
    last_error: &ModelError,
) -> ModelError {
    match last_error {
        ModelError::Http { .. } | ModelError::HttpNotSent(_) => last_error.clone(),
        ModelError::Diagnostics { primary, secondary } => {
            exhausted_request_error(_queue_id, _item, _config, primary)
                .with_diagnostics(secondary.iter().copied())
        }
        ModelError::RateLimited(_) => {
            ModelError::RateLimited(DiagnosticCode::AttemptBudgetExhausted)
        }
        ModelError::Timeout(_) => ModelError::Timeout(DiagnosticCode::AttemptBudgetExhausted),
        ModelError::Unavailable(_) => {
            ModelError::Unavailable(DiagnosticCode::AttemptBudgetExhausted)
        }
        ModelError::Auth(_) => ModelError::Auth(DiagnosticCode::AttemptBudgetExhausted),
        ModelError::BudgetExhausted(_) => {
            ModelError::BudgetExhausted(DiagnosticCode::AttemptBudgetExhausted)
        }
        ModelError::InvalidRequest(_) => {
            ModelError::InvalidRequest(DiagnosticCode::AttemptBudgetExhausted)
        }
        ModelError::Queue(_) => ModelError::Queue(DiagnosticCode::AttemptBudgetExhausted),
        ModelError::Cache(_) => ModelError::Cache(DiagnosticCode::AttemptBudgetExhausted),
        ModelError::Provider(_) => ModelError::Provider(DiagnosticCode::AttemptBudgetExhausted),
        ModelError::Unsupported(capability) => ModelError::Unsupported(*capability),
    }
}

#[cfg(feature = "queue")]
type RateGates = HashMap<String, Arc<tokio::sync::Mutex<()>>>;

/// Rate state owned by a runtime and shared only through its account keys.
#[cfg(feature = "queue")]
#[derive(Clone)]
pub struct ModelRateState {
    buckets: Arc<Mutex<HashMap<String, RateBucket>>>,
    gates: Arc<Mutex<RateGates>>,
    cooldown_changes: tokio::sync::watch::Sender<()>,
    cooldown_write_failed: Arc<Mutex<HashMap<String, Option<chrono::DateTime<Utc>>>>>,
}

#[cfg(feature = "queue")]
impl Default for ModelRateState {
    fn default() -> Self {
        Self {
            buckets: Default::default(),
            gates: Default::default(),
            cooldown_changes: tokio::sync::watch::channel(()).0,
            cooldown_write_failed: Default::default(),
        }
    }
}

/// Whether an undecoded request may begin under the shared account gate.
#[cfg(feature = "queue")]
pub enum ModelRequestAdmission {
    /// A durable cooldown is active. Release admission and re-read its deadline.
    Cooldown,
    /// Request pacing needs this duration; no budget was charged.
    Wait(Duration),
    /// Holds admission until the transport starts or this value is dropped.
    Ready(ModelRequestGrant),
}

#[cfg(feature = "queue")]
impl ModelRateState {
    /// Observe durable cooldown writes for every account in this runtime.
    /// Notifications contain no account data; consumers re-read the queue backend.
    pub fn subscribe_cooldowns(&self) -> tokio::sync::watch::Receiver<()> {
        self.cooldown_changes.subscribe()
    }

    fn record_failed_cooldown(&self, queue_id: &QueueId, until: Option<chrono::DateTime<Utc>>) {
        let mut failed = self
            .cooldown_write_failed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let merged = match (failed.get(&queue_id.0).copied(), until) {
            (Some(Some(existing)), Some(new_until)) => Some(existing.max(new_until)),
            (Some(None), _) | (_, None) => None,
            (None, Some(new_until)) => Some(new_until),
        };
        failed.insert(queue_id.0.clone(), merged);
    }

    /// Returns whether durable cooldown persistence previously failed for `queue_id`.
    pub fn is_cooldown_write_failed(&self, queue_id: &QueueId) -> bool {
        self.cooldown_write_failed
            .lock()
            .map_or(true, |failed| failed.contains_key(&queue_id.0))
    }

    /// Returns the recorded failed cooldown state (`Some(until)` / `Some(None)` on overflow) for `queue_id`.
    pub fn failed_cooldown_until(
        &self,
        queue_id: &QueueId,
    ) -> Option<Option<chrono::DateTime<Utc>>> {
        self.cooldown_write_failed
            .lock()
            .map_or(Some(None), |failed| failed.get(&queue_id.0).copied())
    }

    /// Publish a non-storage cooldown write failure under the account send gate.
    pub async fn note_cooldown_write_failed(
        &self,
        queue_id: &QueueId,
        until: Option<chrono::DateTime<Utc>>,
    ) -> Result<(), ModelError> {
        let _gate = self.gate(queue_id).await?;
        self.record_failed_cooldown(queue_id, until);
        self.cooldown_changes.send_replace(());
        Ok(())
    }

    async fn gate(
        &self,
        queue_id: &QueueId,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, ModelError> {
        let gate = self
            .gates
            .lock()
            .map_err(|_| ModelError::Queue(DiagnosticCode::RateGateLockPoisoned))?
            .entry(queue_id.0.clone())
            .or_default()
            .clone();
        Ok(gate.lock_owned().await)
    }

    /// Check durable cooldown and request pacing under the existing account gate.
    /// Undecoded transports cannot use typed input or provider-request limits.
    pub async fn request_admission(
        &self,
        queue: &dyn QueueBackend,
        queue_id: &QueueId,
        config: &ModelQueueConfig,
    ) -> Result<ModelRequestAdmission, ModelError> {
        if config.input_units_per_minute.is_some() || config.provider_request_limit.is_some() {
            return Err(ModelError::InvalidRequest(
                DiagnosticCode::InvalidConfiguration,
            ));
        }
        match check_model_budget(self, queue_id, config, &(), Some(queue)).await? {
            RateCheck::Cleared(grant) => Ok(ModelRequestAdmission::Ready(grant)),
            RateCheck::Wait(wait) => Ok(ModelRequestAdmission::Wait(wait)),
            RateCheck::Cooldown(_) => Ok(ModelRequestAdmission::Cooldown),
        }
    }

    /// Hold the existing send-order gate for an account admission state change.
    pub async fn send_gate(
        &self,
        queue_id: &QueueId,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, ModelError> {
        self.gate(queue_id).await
    }

    /// Record a durable deadline ordered against every typed and undecoded send.
    pub async fn note_cooldown(
        &self,
        queue: &dyn QueueBackend,
        queue_id: &QueueId,
        until: chrono::DateTime<Utc>,
    ) -> Result<(), ModelError> {
        let _gate = self.gate(queue_id).await?;
        if let Err(err) = queue.note_cooldown(queue_id, until).await {
            self.record_failed_cooldown(queue_id, Some(until));
            self.cooldown_changes.send_replace(());
            return Err(queue_error(err));
        }
        self.cooldown_changes.send_replace(());
        Ok(())
    }
}

#[cfg(feature = "queue")]
impl BudgetedModelRequest for () {
    fn input_budget_units(&self) -> Result<u64, ModelError> {
        Ok(0)
    }
}

#[cfg(feature = "queue")]
trait BudgetedModelRequest {
    fn input_budget_units(&self) -> Result<u64, ModelError>;
}

#[cfg(feature = "queue")]
impl BudgetedModelRequest for ChatRequest {
    fn input_budget_units(&self) -> Result<u64, ModelError> {
        Ok(estimate_token_budget_units(
            self.messages.iter().map(|message| message.content.as_str()),
        ))
    }
}

#[cfg(feature = "queue")]
impl BudgetedModelRequest for EmbeddingRequest {
    fn input_budget_units(&self) -> Result<u64, ModelError> {
        Ok(estimate_token_budget_units(
            self.inputs.iter().map(String::as_str),
        ))
    }
}

#[cfg(feature = "queue")]
impl BudgetedModelRequest for RerankRequest {
    fn input_budget_units(&self) -> Result<u64, ModelError> {
        Ok(estimate_token_budget_units(
            std::iter::once(self.query.as_str()).chain(self.documents.iter().map(String::as_str)),
        ))
    }
}

#[cfg(feature = "queue")]
fn estimate_token_budget_units<'a>(parts: impl IntoIterator<Item = &'a str>) -> u64 {
    parts
        .into_iter()
        .map(|part| (part.chars().count() as u64).div_ceil(4))
        .sum::<u64>()
        .max(1)
}

#[cfg(feature = "queue")]
#[derive(Clone, Debug)]
struct RateBucket {
    tokens: f64,
    capacity: f64,
    rate_per_second: f64,
    updated_at: Instant,
}

#[cfg(feature = "queue")]
impl RateBucket {
    #[cfg(test)]
    fn new(per_minute: f64) -> Self {
        Self::with_burst(per_minute, 0)
    }

    /// A bucket that starts full with `burst_seconds` of budget (at least
    /// one unit), so an idle queue may spend that much at once.
    fn with_burst(per_minute: f64, burst_seconds: u64) -> Self {
        let rate_per_second = (per_minute / 60.0).max(0.000_001);
        let capacity = (rate_per_second * burst_seconds as f64).max(1.0);
        Self {
            tokens: capacity,
            capacity,
            rate_per_second,
            updated_at: Instant::now(),
        }
    }

    /// Add the budget earned since the last update. A request larger than
    /// the bucket raises its capacity, so it can still run once full.
    fn refill(&mut self, amount: f64) {
        if self.capacity < amount {
            self.capacity = amount;
        }
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.updated_at);
        self.updated_at = now;
        self.tokens =
            (self.tokens + elapsed.as_secs_f64() * self.rate_per_second).min(self.capacity);
    }

    /// How long until `amount` is available. Spends nothing.
    fn wait_for(&mut self, amount: f64) -> Option<Duration> {
        let amount = amount.max(1.0);
        self.refill(amount);
        (self.tokens < amount)
            .then(|| Duration::from_secs_f64((amount - self.tokens) / self.rate_per_second))
    }

    fn charge(&mut self, amount: f64) {
        let amount = amount.max(1.0);
        self.refill(amount);
        self.tokens -= amount;
    }
}

/// One rate bucket an attempt draws on.
#[cfg(feature = "queue")]
struct RateCharge {
    /// Keyed by policy too: providers of one model with the same limits
    /// share a bucket; a different policy gets its own.
    key: String,
    per_minute: f64,
    amount: f64,
}

/// Unspent pacing allowance held under the shared account rate gate.
///
/// Typed attempts retain the gate through their queue claim. Undecoded
/// transports call [`Self::start`] directly, without creating a queue item.
/// Dropping an unspent grant consumes nothing. A started transport releases
/// the gate after its first poll, before waiting for the response.
#[cfg(feature = "queue")]
pub struct ModelRequestGrant {
    state: ModelRateState,
    _gate: tokio::sync::OwnedMutexGuard<()>,
    charges: Vec<RateCharge>,
}

#[cfg(feature = "queue")]
impl ModelRequestGrant {
    fn charge(self) -> Result<ModelDispatch, ModelError> {
        let mut buckets = self.state.buckets.lock().map_err(|_| {
            ModelError::Queue(symbiotic_core::DiagnosticCode::RateBucketLockPoisoned)
        })?;
        for charge in &self.charges {
            buckets
                .get_mut(&charge.key)
                .ok_or({
                    ModelError::Queue(symbiotic_core::DiagnosticCode::RateBucketDisappeared)
                })?
                .charge(charge.amount);
        }
        drop(buckets);
        Ok(ModelDispatch { _gate: self._gate })
    }

    /// Charge once and start a transport while ordered against cooldown recording.
    /// Cancellation before this call charges nothing. The stream is not serialized.
    pub async fn start<F: std::future::Future>(
        self,
        transport: F,
    ) -> Result<F::Output, ModelError> {
        self.start_checked(|| Ok(Some(())), transport)
            .await?
            .ok_or(ModelError::InvalidRequest(
                DiagnosticCode::InvalidConfiguration,
            ))
    }

    /// Recheck consumer admission immediately before charging and the first transport poll.
    /// Returning None defers the send without charging pacing. The returned guard
    /// orders consumer state changes through that first poll, then drops before waiting.
    pub async fn start_checked<F, C, G>(
        self,
        check: C,
        transport: F,
    ) -> Result<Option<F::Output>, ModelError>
    where
        F: std::future::Future,
        C: FnOnce() -> Result<Option<G>, ModelError>,
    {
        tokio::pin!(transport);
        let mut admission = Some((self, check));
        std::future::poll_fn(|cx| {
            if let Some((grant, check)) = admission.take() {
                let _guard = match check() {
                    Ok(Some(g)) => g,
                    Ok(None) => return std::task::Poll::Ready(Ok(None)),
                    Err(e) => return std::task::Poll::Ready(Err(e)),
                };
                let dispatch = match grant.charge() {
                    Ok(d) => d,
                    Err(e) => return std::task::Poll::Ready(Err(e)),
                };
                let result = transport.as_mut().poll(cx);
                drop(dispatch);
                result.map(|out| Ok(Some(out)))
            } else {
                transport.as_mut().poll(cx).map(|out| Ok(Some(out)))
            }
        })
        .await
    }
}

#[cfg(feature = "queue")]
struct ModelDispatch {
    _gate: tokio::sync::OwnedMutexGuard<()>,
}
#[cfg(feature = "queue")]
impl ModelDispatch {
    async fn start<F: std::future::Future>(self, transport: F) -> F::Output {
        tokio::pin!(transport);
        let mut guard = Some(self);
        std::future::poll_fn(|cx| {
            let result = transport.as_mut().poll(cx);
            // The first poll initiates the send. Never hold the gate while waiting
            // for its answer or streaming its body, even if that poll returned Pending.
            drop(guard.take());
            result
        })
        .await
    }
}

/// Whether the queue's rate limits allow one more attempt of `request` now.
#[cfg(feature = "queue")]
enum RateCheck {
    /// Go ahead while retaining the account gate, including unpaced policies.
    Cleared(ModelRequestGrant),
    /// Not enough budget for this long. Nothing was spent.
    Wait(Duration),
    /// A cooldown was recorded before this request obtained the gate.
    Cooldown(Duration),
}

/// Check the queue's rate limits for one more attempt of `request`, without
/// spending anything; a cleared attempt spends its grant on a successful
/// claim.
#[cfg(feature = "queue")]
async fn check_model_budget<R>(
    state: &ModelRateState,
    queue_id: &QueueId,
    config: &ModelQueueConfig,
    request: &R,
    queue: Option<&dyn QueueBackend>,
) -> Result<RateCheck, ModelError>
where
    R: BudgetedModelRequest,
{
    let mut charges = Vec::new();
    if let Some(requests_per_minute) = config.requests_per_minute {
        charges.push(RateCharge {
            key: format!(
                "{}:requests:{requests_per_minute}:{}",
                queue_id.0, config.rate_burst_seconds
            ),
            per_minute: requests_per_minute as f64,
            amount: 1.0,
        });
    }
    if let Some(input_units_per_minute) = config.input_units_per_minute {
        charges.push(RateCharge {
            key: format!(
                "{}:input-units:{input_units_per_minute}:{}",
                queue_id.0, config.rate_burst_seconds
            ),
            per_minute: input_units_per_minute as f64,
            amount: request.input_budget_units()? as f64,
        });
    }
    let held = state.gate(queue_id).await?;
    if state.is_cooldown_write_failed(queue_id) {
        return Err(ModelError::Queue(
            symbiotic_core::DiagnosticCode::QueueFailure,
        ));
    }
    if let Some(queue) = queue
        && let Some(until) = queue.cooldown_until(queue_id).await.map_err(queue_error)?
        && let Ok(wait) = (until - queue.now()).to_std()
        && !wait.is_zero()
    {
        return Ok(RateCheck::Cooldown(wait));
    }
    let wait = {
        let mut buckets = state
            .buckets
            .lock()
            .map_err(|_| ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure))?;
        charges
            .iter()
            .filter_map(|charge| {
                buckets
                    .entry(charge.key.clone())
                    .or_insert_with(|| {
                        RateBucket::with_burst(charge.per_minute, config.rate_burst_seconds)
                    })
                    .wait_for(charge.amount)
            })
            .max()
    };
    Ok(match wait {
        None => RateCheck::Cleared(ModelRequestGrant {
            state: state.clone(),
            _gate: held,
            charges,
        }),
        Some(wait) => RateCheck::Wait(wait),
    })
}

/// Longest sleep of a caller waiting for rate budget before it looks again
/// at its item and the cache: a duplicate's answer may have arrived.
#[cfg(feature = "queue")]
const RATE_WAIT_SLICE: Duration = Duration::from_millis(250);

#[cfg(feature = "queue")]
async fn wait_for_model_cooldown(
    rate_state: &ModelRateState,
    queue: &dyn QueueBackend,
    queue_id: &QueueId,
) -> Result<(), ModelError> {
    loop {
        if rate_state.is_cooldown_write_failed(queue_id) {
            return Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::QueueFailure,
            ));
        }
        let durable_until = queue.cooldown_until(queue_id).await.map_err(queue_error)?;
        let sleep_for = durable_until.and_then(|until| (until - queue.now()).to_std().ok());
        match sleep_for {
            Some(duration) if !duration.is_zero() => tokio::time::sleep(duration).await,
            _ => return Ok(()),
        }
    }
}

#[cfg(feature = "queue")]
async fn note_model_cooldown(
    rate_state: &ModelRateState,
    queue: &dyn QueueBackend,
    queue_id: &QueueId,
    err: &ModelError,
    retry_delay_ms: u64,
) -> Result<(), ModelError> {
    let multiplier = match err.primary() {
        ModelError::RateLimited(_) => 4,
        ModelError::Unavailable(_) => 2,
        ModelError::Timeout(_) => 1,
        _ => 1,
    };
    let millis = retry_delay_ms.saturating_mul(multiplier).clamp(1, 60_000);
    let until_utc = queue.now() + ChronoDuration::milliseconds(millis as i64);
    rate_state
        .note_cooldown(queue, queue_id, until_utc)
        .await
        .map_err(|_err| ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure))?;
    Ok(())
}

/// Opaque revision of a serializable configuration. Never pass secret values.
pub fn configuration_revision(
    settings: &impl Serialize,
) -> Result<symbiotic_core::ConfigurationRevision, ModelError> {
    hash_json(settings).map(symbiotic_core::ConfigurationRevision)
}

fn hash_json<T: Serialize>(value: &T) -> Result<String, ModelError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_err| ModelError::Provider(symbiotic_core::DiagnosticCode::ProviderFailure))?;
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    Ok(hex::encode(hasher.finalize()))
}

#[derive(Clone)]
pub struct HashEmbeddingProvider {
    descriptor: ProviderDescriptor,
    dimensions: usize,
}

impl HashEmbeddingProvider {
    pub fn new(dimensions: usize) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("embedding", "hash", "hash-embedding-v1"),
                provider_class: ProviderClass::Local,
                capabilities: vec![ModelCapability::Embedding],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({ "dimensions": dimensions }),
            },
            dimensions,
        }
    }
}

impl Default for HashEmbeddingProvider {
    fn default() -> Self {
        Self::new(64)
    }
}

#[async_trait]
impl ModelProvider for HashEmbeddingProvider {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[async_trait]
impl EmbeddingProvider for HashEmbeddingProvider {
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse, ModelError> {
        let mut vectors = Vec::new();
        for input in &request.inputs {
            let mut vector = vec![0.0f32; self.dimensions];
            let mut hasher = Sha256::new();
            hasher.update(input.as_bytes());
            let bytes = hasher.finalize();
            for (idx, byte) in bytes.iter().enumerate() {
                vector[idx % self.dimensions] += (*byte as f32 / 255.0) - 0.5;
            }
            vectors.push(vector);
        }
        let trace = success_trace(
            &self.descriptor,
            request.role_binding.clone(),
            request.source.clone(),
            hash_json(&request)?,
            None,
        );
        Ok(EmbeddingResponse {
            dimensions: self.dimensions,
            vectors,
            trace,
            raw_provider_response: None,
        })
    }
}

#[derive(Clone)]
pub struct StaticChatProvider {
    descriptor: ProviderDescriptor,
    response: String,
}

impl StaticChatProvider {
    pub fn new(response: impl Into<String>) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("chat", "static", "static-chat-v1"),
                provider_class: ProviderClass::Local,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
            response: response.into(),
        }
    }
}

#[async_trait]
impl ModelProvider for StaticChatProvider {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[async_trait]
impl ChatProvider for StaticChatProvider {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        let trace = success_trace(
            &self.descriptor,
            request.role_binding.clone(),
            request.source.clone(),
            hash_json(&request)?,
            Some(&self.response),
        );
        Ok(ChatResponse {
            text: self.response.clone(),
            finish_reason: Some("stop".to_string()),
            trace,
            raw_provider_response: None,
        })
    }
}

#[derive(Clone)]
pub struct OpenAiCompatibleChatProvider {
    descriptor: ProviderDescriptor,
    client: HttpClient,
    base_url: String,
    api_key: CredentialBoundary,
    max_response_bytes: Option<usize>,
    max_request_bytes: Option<usize>,
    thinking: Option<ThinkingMode>,
    reasoning_effort: Option<String>,
    max_output_tokens: Option<u32>,
}

/// Provider extension supported by compatible APIs such as DeepSeek.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThinkingMode {
    /// Enable provider thinking.
    Enabled,
    /// Disable provider thinking; reasoning effort is refused.
    Disabled,
}

fn chat_output_tokens(requested: Option<u32>, ceiling: Option<u32>) -> Result<u32, ModelError> {
    let output = requested
        .or(ceiling)
        .filter(|n| *n > 0)
        .ok_or(ModelError::InvalidRequest(
            DiagnosticCode::FiniteOutputTokensAreRequired,
        ))?;
    if ceiling.is_some_and(|limit| output > limit) {
        return Err(ModelError::InvalidRequest(
            DiagnosticCode::OutputTokenLimitExceeded,
        ));
    }
    Ok(output)
}

/// Refuse settings that would otherwise be silently omitted from the wire.
fn validate_chat_settings(
    thinking: Option<ThinkingMode>,
    effort: Option<&str>,
) -> Result<(), ModelError> {
    if effort.is_some_and(|s| s.trim().is_empty())
        || (thinking == Some(ThinkingMode::Disabled) && effort.is_some())
    {
        return Err(ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::UnsupportedChatSettingsReasoningEffortRequiresThinkingAndMustBeNonempty));
    }
    Ok(())
}

impl OpenAiCompatibleChatProvider {
    /// Construct a compatible chat transport with shared byte defaults.
    /// A finite output-token bound is still required to execute.
    pub fn new(
        operator: impl Into<String>,
        model: impl Into<String>,
        base_url: impl Into<String>,
        api_key: impl Into<SecretValue<String>>,
    ) -> Self {
        let operator = operator.into();
        let model = model.into();
        let base_url = base_url.into();
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity {
                    operation: Operation::new("chat"),
                    operator: Operator::new(operator),
                    model: ModelName::new(model.clone()),
                },
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::ApiKey {
                    secret_ref: "runtime".to_string(),
                },
                metadata: serde_json::json!({ "wire": "openai-compatible", "endpoint": registry::validate_endpoint(&base_url).ok().map(|()| base_url.as_str()) }),
            },
            client: HttpClient::default(),
            base_url,
            api_key: CredentialBoundary::new(api_key.into()),
            max_response_bytes: None,
            max_request_bytes: None,
            thinking: None,
            reasoning_effort: None,
            max_output_tokens: None,
        }
        .with_request_limit(default_max_request_bytes())
        .with_response_limit(default_max_response_bytes())
    }

    /// Clients cannot be injected through the public API.
    /// ```compile_fail
    /// use symbiotic_model::OpenAiCompatibleChatProvider;
    /// OpenAiCompatibleChatProvider::new("op", "model", "http://localhost", "key")
    ///     .with_client(reqwest::Client::new());
    /// ```
    /// Set a finite timeout on a Foundation-owned redirect-free, direct client.
    pub fn with_timeout(mut self, timeout_seconds: u64) -> Result<Self, ModelError> {
        self.client = HttpClient(Ok(http_client(Some(timeout_seconds))?));
        Ok(self)
    }

    /// Bound the complete encoded HTTP request body before transmission.
    pub fn with_request_limit(mut self, max_bytes: usize) -> Self {
        self.descriptor.metadata["max_request_bytes"] = serde_json::json!(max_bytes);
        self.max_request_bytes = Some(max_bytes);
        self
    }

    /// Bound response bodies before buffering, including provider error bodies.
    pub fn with_response_limit(mut self, max_bytes: usize) -> Self {
        self.descriptor.metadata["max_response_bytes"] = serde_json::json!(max_bytes);
        self.max_response_bytes = Some(max_bytes);
        self
    }

    /// Configured output-token ceiling; requests above it are refused.
    pub fn with_output_limit(mut self, max_tokens: u32) -> Self {
        self.descriptor.metadata["max_output_tokens"] = serde_json::json!(max_tokens);
        self.max_output_tokens = Some(max_tokens);
        self
    }

    /// Configure thinking; combining disabled thinking with effort is refused.
    pub fn with_thinking(mut self, thinking: Option<ThinkingMode>) -> Self {
        self.descriptor.metadata["thinking"] =
            serde_json::to_value(thinking).expect("thinking serializes");
        self.thinking = thinking;
        self
    }

    /// Configure a nonempty reasoning effort; invalid settings are refused on binding or execution.
    pub fn with_reasoning_effort(mut self, effort: impl Into<String>) -> Self {
        let effort = effort.into();
        self.descriptor.metadata["reasoning_effort"] = Value::String(effort.clone());
        self.reasoning_effort = Some(effort);
        self
    }
}

#[async_trait]
impl ModelProvider for OpenAiCompatibleChatProvider {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }

    fn validate_configuration(&self) -> Result<(), ModelError> {
        registry::validate_endpoint(&self.base_url)?;
        self.client.get()?;
        required_byte_limit(self.max_request_bytes)?;
        required_byte_limit(self.max_response_bytes)?;
        if self.max_output_tokens == Some(0) {
            return Err(ModelError::InvalidRequest(
                symbiotic_core::DiagnosticCode::OutputTokenLimitMustBeNonzero,
            ));
        }
        validate_chat_settings(self.thinking, self.reasoning_effort.as_deref())
    }

    fn credential_fingerprint(&self) -> Option<String> {
        api_key_fingerprint(self.api_key.secret())
    }

    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        Some(&self.api_key)
    }
}

#[derive(Deserialize)]
struct OpenAiChatWireResponse {
    choices: Vec<OpenAiChoice>,
    usage: Option<OpenAiUsage>,
}

#[derive(Deserialize)]
struct OpenAiChoice {
    #[serde(default)]
    message: Option<OpenAiResponseMessage>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct OpenAiResponseMessage {
    content: Option<String>,
}

#[derive(Default, Deserialize)]
struct OpenAiUsage {
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    prompt_cache_hit_tokens: Option<u64>,
    prompt_cache_miss_tokens: Option<u64>,
    prompt_tokens_details: Option<OpenAiPromptDetails>,
    completion_tokens_details: Option<OpenAiCompletionDetails>,
}

#[derive(Deserialize)]
struct OpenAiPromptDetails {
    cached_tokens: Option<u64>,
}

#[derive(Deserialize)]
struct OpenAiCompletionDetails {
    reasoning_tokens: Option<u64>,
}

/// A cache label is meaningful only when numeric counters describe a consistent split.
pub fn prompt_cache_status(total: Option<u64>, hit: Option<u64>, miss: Option<u64>) -> CacheStatus {
    match (total, hit, miss) {
        (Some(total), Some(hit), Some(miss)) if hit.checked_add(miss) == Some(total) => {
            match (hit, miss) {
                (0, _) => CacheStatus::Miss,
                (_, 0) => CacheStatus::Hit,
                _ => CacheStatus::PartialHit,
            }
        }
        _ => CacheStatus::NotApplicable,
    }
}

/// Normalize supported cache counters, rejecting contradictory observations.
pub fn prompt_cache_counts(
    total: Option<u64>,
    hit: Option<u64>,
    miss: Option<u64>,
    nested_hit: Option<u64>,
) -> (Option<u64>, Option<u64>) {
    normalize_prompt_cache_counts(total, hit, miss, nested_hit).unwrap_or_default()
}

fn observed_prompt_cache_counts(
    total: Option<u64>,
    hit: Option<u64>,
    miss: Option<u64>,
    nested_hit: Option<u64>,
) -> Result<(Option<u64>, Option<u64>), ModelError> {
    let counts = normalize_prompt_cache_counts(total, hit, miss, nested_hit);
    if egress_observations_enabled() {
        counts
    } else {
        Ok(counts.unwrap_or_default())
    }
}

fn normalize_prompt_cache_counts(
    total: Option<u64>,
    hit: Option<u64>,
    miss: Option<u64>,
    nested_hit: Option<u64>,
) -> Result<(Option<u64>, Option<u64>), ModelError> {
    let invalid = || ModelError::Provider(DiagnosticCode::InvalidResponse);
    if hit.zip(nested_hit).is_some_and(|(a, b)| a != b) {
        return Err(invalid());
    }
    let hit = hit.or(nested_hit).or_else(|| {
        total
            .zip(miss)
            .and_then(|(total, miss)| total.checked_sub(miss))
    });
    let miss = miss.or_else(|| {
        total
            .zip(hit)
            .and_then(|(total, hit)| total.checked_sub(hit))
    });
    if total.zip(hit).is_some_and(|(total, hit)| hit > total)
        || total.zip(miss).is_some_and(|(total, miss)| miss > total)
        || total
            .zip(hit.zip(miss))
            .is_some_and(|(total, (hit, miss))| hit.checked_add(miss) != Some(total))
    {
        return Err(invalid());
    }
    Ok((hit, miss))
}

fn reported_cost_usd(raw: &Value) -> Option<String> {
    // Only explicit provider billing fields; never substitute token/rate estimates.
    let value = raw
        .pointer("/usage/cost")
        .or_else(|| raw.pointer("/usage/cost_usd"))?;
    let text = match value {
        Value::Number(value) => value.to_string(),
        Value::String(value) => value.clone(),
        _ => return None,
    };
    valid_reported_cost_usd(&text).then_some(text)
}

fn valid_reported_cost_usd(text: &str) -> bool {
    text.parse::<f64>()
        .is_ok_and(|number| number.is_finite() && number >= 0.0)
}

#[async_trait]
impl ChatProvider for OpenAiCompatibleChatProvider {
    async fn chat(&self, mut request: ChatRequest) -> Result<ChatResponse, ModelError> {
        secrets::credential_boundary(
            (async {
                self.validate_configuration()?;
                request.max_output_tokens = Some(chat_output_tokens(
                    request.max_output_tokens,
                    self.max_output_tokens,
                )?);
                let body = wire::openai_chat_body(
                    &self.descriptor.identity.model.0,
                    &request,
                    self.thinking,
                    self.reasoning_effort.as_deref(),
                    self.max_request_bytes,
                )?;
                let builder = self
                    .client
                    .get()?
                    .post(format!(
                        "{}/chat/completions",
                        self.base_url.trim_end_matches('/')
                    ))
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body);
                let builder = if self.api_key.secret().is_empty() {
                    builder
                } else {
                    builder.bearer_auth(self.api_key.secret())
                };
                let (raw, _) = provider_response_json(
                    builder,
                    self.max_response_bytes,
                    ModelError::Unavailable,
                )
                .await?;
                let parsed: OpenAiChatWireResponse =
                    serde_json::from_value(raw.clone()).map_err(|_err| {
                        ModelError::Unavailable(symbiotic_core::DiagnosticCode::InvalidResponse)
                    })?;
                let choice = parsed.choices.into_iter().next().ok_or({
                    ModelError::Provider(
                        symbiotic_core::DiagnosticCode::OpenaiCompatibleResponseHadNoChoices,
                    )
                })?;
                let usage = parsed.usage.unwrap_or_default();
                let content = choice
                    .message
                    .as_ref()
                    .and_then(|message| message.content.as_deref())
                    .unwrap_or_default();
                let mut trace = success_trace(
                    &self.descriptor,
                    request.role_binding.clone(),
                    request.source.clone(),
                    hash_json(&request)?,
                    Some(content),
                );
                trace.usage = UsageTrace {
                    input_tokens: usage.prompt_tokens,
                    output_tokens: usage.completion_tokens,
                    reasoning_tokens: usage
                        .completion_tokens_details
                        .and_then(|details| details.reasoning_tokens),
                    media_units: None,
                    cost_micro_usd: None,
                    reported_cost_usd: reported_cost_usd(&raw),
                    ..UsageTrace::default()
                };
                let nested_hit = usage
                    .prompt_tokens_details
                    .and_then(|details| details.cached_tokens);
                let (hit, miss) = observed_prompt_cache_counts(
                    usage.prompt_tokens,
                    usage.prompt_cache_hit_tokens,
                    usage.prompt_cache_miss_tokens,
                    nested_hit,
                )?;
                trace.usage.cache_hit_tokens = hit;
                trace.usage.cache_miss_tokens = miss;
                trace.metadata = serde_json::json!({
                    "provider": {
                        "response_id": raw.get("id").and_then(Value::as_str),
                        "served_model": raw.get("model").and_then(Value::as_str),
                        "created": raw.get("created").and_then(Value::as_i64),
                        "reasoning_tokens": trace.usage.reasoning_tokens,
                        "reported_cost_usd": trace.usage.reported_cost_usd,
                    },
                    "cache_miss_tokens": miss,
                    "observed_cache_tokens": {
                        "hit": usage.prompt_cache_hit_tokens,
                        "miss": usage.prompt_cache_miss_tokens,
                        "nested_hit": nested_hit,
                    },
                });
                provider_usage_identity(&mut trace, &raw, |identity| {
                    request
                        .messages
                        .iter()
                        .any(|message| message.content.contains(identity))
                });
                trace.cache = CacheTrace {
                    response_cache: CacheStatus::Miss,
                    prompt_cache: prompt_cache_status(usage.prompt_tokens, hit, miss),
                    cached_input_tokens: hit,
                };
                Ok(ChatResponse {
                    text: content.to_string(),
                    finish_reason: provider_finish_reason(&mut trace, choice.finish_reason),
                    trace,
                    raw_provider_response: Some(raw),
                })
            })
            .await,
            &self.api_key,
        )
    }
}

#[derive(Clone)]
pub struct GeminiEmbeddingProvider {
    descriptor: ProviderDescriptor,
    client: HttpClient,
    api_key: CredentialBoundary,
    max_response_bytes: Option<usize>,
    max_request_bytes: Option<usize>,
    dimensions: usize,
    #[cfg(test)]
    test_endpoint: Option<String>,
}

impl GeminiEmbeddingProvider {
    #[cfg(test)]
    fn at_test_endpoint(mut self, endpoint: String) -> Self {
        self.test_endpoint = Some(endpoint);
        self
    }

    fn endpoint(&self) -> &str {
        #[cfg(test)]
        if let Some(endpoint) = &self.test_endpoint {
            return endpoint;
        }
        "https://generativelanguage.googleapis.com/v1beta"
    }
    /// Construct a Gemini transport with an owned key and explicit dimensions.
    pub fn new(
        operator: impl Into<String>,
        model: impl Into<String>,
        api_key: impl Into<SecretValue<String>>,
        dimensions: usize,
    ) -> Self {
        let model = model.into();
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("embedding", operator, model),
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Embedding],
                auth_mode: ProviderAuthMode::ApiKey {
                    secret_ref: "runtime".to_string(),
                },
                metadata: serde_json::json!({ "dimensions": dimensions, "endpoint": "https://generativelanguage.googleapis.com/v1beta" }),
            },
            client: HttpClient::default(),
            api_key: CredentialBoundary::new(api_key.into()),
            max_response_bytes: None,
            max_request_bytes: None,
            dimensions,
            #[cfg(test)]
            test_endpoint: None,
        }
        .with_request_limit(default_max_request_bytes())
        .with_response_limit(default_max_response_bytes())
    }

    /// Clients cannot be injected through the public API.
    /// ```compile_fail
    /// use symbiotic_model::GeminiEmbeddingProvider;
    /// GeminiEmbeddingProvider::new("op", "model", "key", 2)
    ///     .with_client(reqwest::Client::new());
    /// ```
    /// Set a finite timeout on a Foundation-owned redirect-free, direct client.
    pub fn with_timeout(mut self, timeout_seconds: u64) -> Result<Self, ModelError> {
        self.client = HttpClient(Ok(http_client(Some(timeout_seconds))?));
        Ok(self)
    }

    /// Bound the complete encoded HTTP request body before transmission.
    pub fn with_request_limit(mut self, max_bytes: usize) -> Self {
        self.descriptor.metadata["max_request_bytes"] = serde_json::json!(max_bytes);
        self.max_request_bytes = Some(max_bytes);
        self
    }

    /// Bound response bodies before buffering, including provider error bodies.
    pub fn with_response_limit(mut self, max_bytes: usize) -> Self {
        self.descriptor.metadata["max_response_bytes"] = serde_json::json!(max_bytes);
        self.max_response_bytes = Some(max_bytes);
        self
    }
}

#[async_trait]
impl ModelProvider for GeminiEmbeddingProvider {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }

    fn validate_configuration(&self) -> Result<(), ModelError> {
        self.client.get()?;
        required_byte_limit(self.max_request_bytes)?;
        required_byte_limit(self.max_response_bytes)?;
        if self.dimensions == 0 {
            return Err(ModelError::InvalidRequest(
                symbiotic_core::DiagnosticCode::EmbeddingDimensionsMustBeNonzero,
            ));
        }
        Ok(())
    }

    fn credential_fingerprint(&self) -> Option<String> {
        api_key_fingerprint(self.api_key.secret())
    }

    fn credential_boundary(&self) -> Option<&CredentialBoundary> {
        Some(&self.api_key)
    }
}

#[derive(Deserialize)]
struct GeminiEmbedWireResponse {
    embedding: Option<GeminiEmbedding>,
}

#[derive(Deserialize)]
struct GeminiBatchEmbedWireResponse {
    embeddings: Option<Vec<GeminiEmbedding>>,
}

#[derive(Deserialize)]
struct GeminiEmbedding {
    values: Vec<f32>,
}

impl GeminiEmbedding {
    fn into_values(self, dimensions: usize) -> Result<Vec<f32>, ModelError> {
        if self.values.len() != dimensions {
            return Err(ModelError::Provider(
                symbiotic_core::DiagnosticCode::GeminiEmbeddingDimensionMismatch,
            ));
        }
        if self.values.iter().any(|value| !value.is_finite()) {
            return Err(ModelError::Provider(
                symbiotic_core::DiagnosticCode::GeminiEmbeddingContainsNonFiniteComponents,
            ));
        }
        Ok(self.values)
    }
}

#[async_trait]
impl EmbeddingProvider for GeminiEmbeddingProvider {
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse, ModelError> {
        secrets::credential_boundary(
            (async {
                self.validate_configuration()?;
                wire::validate_gemini_options(self.dimensions, &request)?;
                if request.inputs.is_empty() {
                    return Ok(EmbeddingResponse {
                        dimensions: self.dimensions,
                        vectors: Vec::new(),
                        trace: success_trace(
                            &self.descriptor,
                            request.role_binding.clone(),
                            request.source.clone(),
                            hash_json(&request)?,
                            None,
                        ),
                        raw_provider_response: None,
                    });
                }
                let model = self
                    .descriptor
                    .identity
                    .model
                    .0
                    .trim_start_matches("models/");
                let body = wire::gemini_embedding_body(
                    model,
                    self.dimensions,
                    &request,
                    self.max_request_bytes,
                )?;
                let raw_provider_response;
                let vectors = if request.inputs.len() == 1 {
                    let builder = self
                        .client
                        .get()?
                        .post(format!("{}/models/{model}:embedContent", self.endpoint()))
                        .header("x-goog-api-key", self.api_key.secret())
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .body(body);
                    let (raw, _) = provider_response_json(
                        builder,
                        self.max_response_bytes,
                        ModelError::Unavailable,
                    )
                    .await?;
                    raw_provider_response = Some(raw.clone());
                    let raw: GeminiEmbedWireResponse =
                        serde_json::from_value(raw).map_err(|_err| {
                            ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable)
                        })?;
                    vec![
                        raw.embedding
                            .ok_or({
                                ModelError::Provider(
                                    symbiotic_core::DiagnosticCode::GeminiResponseMissingEmbedding,
                                )
                            })?
                            .into_values(self.dimensions)?,
                    ]
                } else {
                    let builder = self
                        .client
                        .get()?
                        .post(format!(
                            "{}/models/{model}:batchEmbedContents",
                            self.endpoint()
                        ))
                        .header("x-goog-api-key", self.api_key.secret())
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .body(body);
                    let (raw, _) = provider_response_json(
                        builder,
                        self.max_response_bytes,
                        ModelError::Unavailable,
                    )
                    .await?;
                    raw_provider_response = Some(raw.clone());
                    let raw: GeminiBatchEmbedWireResponse =
                        serde_json::from_value(raw).map_err(|_err| {
                            ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable)
                        })?;
                    let embeddings = raw.embeddings.ok_or({
                        ModelError::Provider(
                            symbiotic_core::DiagnosticCode::GeminiBatchResponseMissingEmbeddings,
                        )
                    })?;
                    if embeddings.len() != request.inputs.len() {
                        return Err(ModelError::Provider(
                            symbiotic_core::DiagnosticCode::ProviderFailure,
                        ));
                    }
                    embeddings
                        .into_iter()
                        .map(|embedding| embedding.into_values(self.dimensions))
                        .collect::<Result<Vec<_>, _>>()?
                };
                Ok(EmbeddingResponse {
                    dimensions: self.dimensions,
                    vectors,
                    trace: success_trace(
                        &self.descriptor,
                        request.role_binding.clone(),
                        request.source.clone(),
                        hash_json(&request)?,
                        None,
                    ),
                    raw_provider_response,
                })
            })
            .await,
            &self.api_key,
        )
    }
}

// Keep infallible adapter constructors while surfacing client construction errors
// during configuration validation, before a binding can dispatch.
#[derive(Clone)]
struct HttpClient(Result<reqwest::Client, ()>);

impl Default for HttpClient {
    fn default() -> Self {
        Self(http_client_builder().build().map_err(|_| ()))
    }
}

impl HttpClient {
    fn get(&self) -> Result<&reqwest::Client, ModelError> {
        self.0.as_ref().map_err(|_| invalid_http_client())
    }
}

fn invalid_http_client() -> ModelError {
    ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::InvalidHttpClientConfiguration)
}

fn http_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .retry(reqwest::retry::never())
}

/// Boundary-owned HTTP client construction; no public client injection.
fn http_client(timeout_seconds: Option<u64>) -> Result<reqwest::Client, ModelError> {
    let timeout = timeout_seconds.filter(|n| *n > 0).ok_or({
        ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::FiniteTimeoutIsRequired)
    })?;
    http_client_builder()
        .timeout(std::time::Duration::from_secs(timeout))
        .build()
        .map_err(|_| invalid_http_client())
}

fn required_byte_limit(limit: Option<usize>) -> Result<usize, ModelError> {
    limit.filter(|n| *n > 0).ok_or({
        ModelError::InvalidRequest(
            symbiotic_core::DiagnosticCode::FiniteNonzeroRequestResponseByteLimitsAreRequired,
        )
    })
}

async fn bounded_response_bytes(
    mut response: reqwest::Response,
    max_bytes: Option<usize>,
) -> Result<Vec<u8>, ModelError> {
    let limit = required_byte_limit(max_bytes)?;
    if response
        .content_length()
        .is_some_and(|len| len > limit as u64)
    {
        return Err(ModelError::Provider(
            symbiotic_core::DiagnosticCode::ProviderResponseLimitExceeded,
        ));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| http_transport_error(error, DiagnosticCode::ProviderResponseReadFailed))?
    {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(ModelError::Provider(
                symbiotic_core::DiagnosticCode::ProviderResponseLimitExceeded,
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

tokio::task_local! {
    static EGRESS_HTTP_OBSERVATIONS: ();
}

/// Include safe HTTP observations in failures during credential-owned egress.
/// Ordinary adapter calls omit status/timeout observations; unsent-request
/// evidence is attached by the send boundary in either mode.
/// The scope lasts only for this future and does not propagate to spawned tasks.
pub async fn with_egress_http_observations<F: std::future::Future>(future: F) -> F::Output {
    EGRESS_HTTP_OBSERVATIONS.scope((), future).await
}

/// Bounded HTTP decoding. Credential policy belongs exclusively to the final
/// adapter-result boundary, including errors raised after this helper returns.
async fn provider_response_json(
    builder: reqwest::RequestBuilder,
    max_bytes: Option<usize>,
    invalid_json: fn(DiagnosticCode) -> ModelError,
) -> Result<(Value, String), ModelError> {
    let response = builder.send().await.map_err(http_send_error)?;
    let status = response.status();
    if !status.is_success() {
        let primary = if status.is_redirection() {
            ModelError::Provider(DiagnosticCode::ProviderRedirectRefused)
        } else {
            status_error(status.as_u16())
        };
        if !egress_observations_enabled() {
            return Err(primary);
        }
        let retry = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .map(|header| parse_retry_after(header, Utc::now()))
            .transpose();
        let (retry_after_seconds, hint_error) = match retry {
            Ok(delay) => (delay, None),
            Err(invalid) => (None, Some(invalid.code())),
        };
        return Err(ModelError::Http {
            primary: Box::new(primary),
            status: status.as_u16(),
            retry_after_seconds,
        }
        .with_diagnostics(hint_error));
    }
    let bytes = bounded_response_bytes(response, max_bytes).await?;
    let text = String::from_utf8(bytes).map_err(|_| {
        ModelError::Provider(symbiotic_core::DiagnosticCode::ProviderResponseIsNotValidUtf8)
    })?;
    let raw: Value = serde_json::from_str(&text)
        .map_err(|_err| invalid_json(DiagnosticCode::InvalidResponse))?;
    Ok((raw, text))
}

fn egress_observations_enabled() -> bool {
    EGRESS_HTTP_OBSERVATIONS.try_with(|_| ()).is_ok()
}

// Only send failures can prove that no request bytes were sent. Body-read
// failures never enter this evidence path, and timeouts remain uncertain even
// when reqwest also labels them as connect-phase errors.
fn http_send_error(error: reqwest::Error) -> ModelError {
    let not_sent = error.is_connect() && !error.is_timeout();
    let primary = http_transport_error(error, DiagnosticCode::HttpUnavailable);
    if not_sent {
        ModelError::HttpNotSent(HttpNotSentError {
            primary: Box::new(primary),
        })
    } else {
        primary
    }
}

fn http_transport_error(error: reqwest::Error, direct_code: DiagnosticCode) -> ModelError {
    if !egress_observations_enabled() {
        ModelError::Unavailable(direct_code)
    } else if error.is_timeout() {
        ModelError::Timeout(DiagnosticCode::HttpTimeout)
    } else {
        ModelError::Unavailable(DiagnosticCode::HttpUnavailable)
    }
}

fn parse_retry_after(
    header: &reqwest::header::HeaderValue,
    now: chrono::DateTime<Utc>,
) -> Result<u64, ModelError> {
    let invalid = || ModelError::Provider(DiagnosticCode::InvalidResponse);
    let text = header.to_str().map_err(|_| invalid())?;
    symbiotic_core::retry::parse_retry_after(text, now.timestamp()).map_err(|_| invalid())
}

fn is_known_finish_reason(reason: &str) -> bool {
    matches!(
        reason,
        "stop"
            | "end_turn"
            | "stop_sequence"
            | "length"
            | "max_tokens"
            | "model_context_window_exceeded"
            | "content_filter"
            | "tool_calls"
            | "function_call"
            | "other"
    )
}

fn provider_finish_reason(
    trace: &mut ModelInvocationTrace,
    reason: Option<String>,
) -> Option<String> {
    reason.map(|reason| {
        // Preserve the wire labels recognized by egress, without retaining arbitrary text.
        if is_known_finish_reason(&reason) {
            return reason;
        }
        note_trace_diagnostic(
            trace,
            "invalid_finish_reason",
            DiagnosticCode::InvalidResponse,
        );
        tracing::warn!(
            kind = "invalid_finish_reason",
            error = DiagnosticCode::InvalidResponse.code(),
            "provider finish reason replaced with other"
        );
        "other".to_owned()
    })
}

fn provider_usage_identity(
    trace: &mut ModelInvocationTrace,
    raw: &Value,
    request_contains_identity: impl Fn(&str) -> bool,
) {
    fn contains_identity(value: &Value, identity: &str, payload: bool) -> bool {
        match value {
            Value::String(text) => payload && text.contains(identity),
            Value::Array(values) => values
                .iter()
                .any(|value| contains_identity(value, identity, payload)),
            Value::Object(values) => values.iter().any(|(field, value)| {
                match field.as_str() {
                    // Finish labels are excluded only when they are recognized.
                    "type" | "role" => false,
                    "finish_reason" | "stop_reason" => value.as_str().is_some_and(|reason| {
                        !is_known_finish_reason(reason) && reason.contains(identity)
                    }),
                    _ => contains_identity(
                        value,
                        identity,
                        payload
                            || matches!(
                                field.as_str(),
                                "content"
                                    | "text"
                                    | "refusal"
                                    | "reasoning_content"
                                    | "reasoning"
                                    | "reasoning_details"
                                    | "thinking"
                                    | "signature"
                                    | "data"
                            ),
                    ),
                }
            }),
            _ => false,
        }
    }
    let mut invalid = false;
    let mut identity = |field: &str| {
        raw.get(field).and_then(|value| {
            let token = value.as_str().filter(|text| {
                (1..=128).contains(&text.len())
                    && text
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._:/-".contains(&byte))
                    // Borrow provider-visible request text; do not copy or retain it in usage.
                    && !request_contains_identity(text)
                    // Include top-level stop reasons as well as every choice/block.
                    && !contains_identity(raw, text, false)
            });
            invalid |= token.is_none();
            token.map(str::to_owned)
        })
    };
    trace.usage.response_id = identity("id");
    trace.usage.served_model = identity("model");
    trace.usage.created = raw.get("created").and_then(|value| {
        let seconds = value.as_i64().filter(|seconds| *seconds >= 0);
        invalid |= seconds.is_none();
        seconds
    });
    // Usage receipts also carry trace metadata; rejected identities must not
    // survive in the provider's duplicate presentation of those fields.
    if let Some(provider) = trace
        .metadata
        .get_mut("provider")
        .and_then(Value::as_object_mut)
    {
        for (field, present) in [
            ("response_id", trace.usage.response_id.is_some()),
            ("served_model", trace.usage.served_model.is_some()),
        ] {
            if !present {
                provider.remove(field);
            }
        }
    }
    if invalid {
        note_trace_diagnostic(
            trace,
            "invalid_usage_identity",
            DiagnosticCode::InvalidResponse,
        );
    }
}

fn status_error(status: u16) -> ModelError {
    match status {
        401 | 403 => ModelError::Auth(DiagnosticCode::AuthenticationRejected),
        402 => ModelError::BudgetExhausted(DiagnosticCode::HttpBudgetExhausted),
        408 | 504 => ModelError::Timeout(DiagnosticCode::HttpTimeout),
        429 => ModelError::RateLimited(DiagnosticCode::HttpRateLimited),
        500..=599 => ModelError::Unavailable(DiagnosticCode::HttpUnavailable),
        _ => ModelError::Provider(DiagnosticCode::HttpFailure),
    }
}

fn success_trace(
    descriptor: &ProviderDescriptor,
    role_binding: Option<String>,
    source: Option<String>,
    request_hash: String,
    response: Option<&str>,
) -> ModelInvocationTrace {
    ModelInvocationTrace {
        trace_id: TraceId::new(),
        queue_item_id: None,
        model: descriptor.identity.clone(),
        role_binding,
        source,
        request_hash,
        response_hash: response.map(hash_text),
        cache: CacheTrace {
            response_cache: CacheStatus::Miss,
            prompt_cache: CacheStatus::NotApplicable,
            cached_input_tokens: None,
        },
        usage: UsageTrace::default(),
        timing: TimingTrace::default(),
        outcome: InvocationOutcome::Succeeded,
        error_class: None,
        audit_refs: Vec::new(),
        metadata: serde_json::json!({}),
        timestamp: Utc::now(),
    }
}

fn hash_text(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    hex::encode(hasher.finalize())
}

#[cfg(all(test, feature = "queue"))]
extern crate self as symbiotic_model;
#[cfg(all(test, feature = "queue"))]
#[path = "../tests/support/spend.rs"]
mod test_spend;

#[cfg(all(test, feature = "queue"))]
#[path = "../../test-support/clock.rs"]
mod test_clock;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod credential_transport_tests;

#[cfg(test)]
mod egress_http_tests;
