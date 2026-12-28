//! Queued-provider behaviour hosts depend on: shared admission, usage
//! receipts, retry timing and classification, eviction recovery, request
//! capture, the response-cache seam, and attempts that outlive a caller who
//! stopped waiting. Loopback providers only.
#![cfg(feature = "queue")]

macro_rules! forward_fenced_to_inner {
    ($($map:ident)?) => {
        fn heartbeat_fenced<'a, 'b, 'c, 'd>(&'a self, id: &'b QueueItemId, w: &'c str, a: u32, l: u64)
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), QueueError>> + Send + 'd>>
        where 'a: 'd, 'b: 'd, 'c: 'd, Self: 'd {
            Box::pin(async move { forward_fenced_to_inner!(@call self heartbeat_fenced ($($map)?) id (w, a, l)) })
        }
        fn complete_fenced<'a, 'b, 'c, 'd>(&'a self, id: &'b QueueItemId, w: &'c str, a: u32)
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), QueueError>> + Send + 'd>>
        where 'a: 'd, 'b: 'd, 'c: 'd, Self: 'd {
            Box::pin(async move { forward_fenced_to_inner!(@call self complete_fenced ($($map)?) id (w, a)) })
        }
        fn fail_with_fenced<'a, 'b, 'c, 'd>(&'a self, id: &'b QueueItemId, w: &'c str, a: u32, f: Failure)
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<FailOutcome, QueueError>> + Send + 'd>>
        where 'a: 'd, 'b: 'd, 'c: 'd, Self: 'd {
            Box::pin(async move { forward_fenced_to_inner!(@call self fail_with_fenced ($($map)?) id (w, a, f)) })
        }
    };
    (@call $self:ident $m:ident () $id:ident ($($arg:ident),+)) => { $self.inner.$m($id, $($arg),+).await };
    (@call $self:ident $m:ident ($map:ident) $id:ident ($($arg:ident),+)) => { $self.inner.$m(&$self.$map($id), $($arg),+).await };
}

mod core_parity;
mod job_dispatch;
mod leases_and_abandonment;
mod rate_and_traces;
mod reconciliation;
mod reservation_and_recovery;
mod retry_deadlines_and_refs;

use job_dispatch::*;
use leases_and_abandonment::*;
use rate_and_traces::*;
use reconciliation::*;
use reservation_and_recovery::*;

use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use symbiotic_core::{ModelIdentity, QueueId, QueueItemId, TraceId};
use symbiotic_model::{
    CacheEntry, ChatMessage, ChatProvider, ChatRequest, ChatResponse, InMemoryReceiptSink,
    ModelAdmission, ModelCapability, ModelError, ModelProvider, ModelQueueConfig, ProviderAuthMode,
    ProviderClass, ProviderDescriptor, QueuedChatProvider, ReceiptStatus, ResponseCache,
};
use symbiotic_queue::{
    ClaimRequest, EnqueueOutcome, EnqueueRequest, FailOutcome, Failure, MemoryQueue, QueueBackend,
    QueueError, QueueItem, QueueStatus,
};
use symbiotic_queue_sqlite::SqliteQueue;
use symbiotic_trace::{
    CacheTrace, InvocationOutcome, ModelInvocationTrace, TimingTrace, UsageTrace,
};
use tokio::time::Instant;

static MODEL_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// A fresh model name per test: rate buckets and cooldowns are per model.
fn unique_identity() -> ModelIdentity {
    ModelIdentity::new(
        "chat",
        "loopback",
        format!("parity-{}", MODEL_COUNTER.fetch_add(1, Ordering::SeqCst)),
    )
}

#[path = "../../../test-support/clock.rs"]
mod test_clock;

fn memory_queue() -> MemoryQueue {
    MemoryQueue::new().with_clock(test_clock::clock())
}

fn config() -> ModelQueueConfig {
    ModelQueueConfig {
        max_in_flight: 1,
        lease_seconds: 60,
        logical_retry_attempts: 3,
        retry_attempts: 3,
        retry_jitter_seconds: 0,
        request_timeout_seconds: Some(10),
        retry_base_delay_ms: 20,
        ..ModelQueueConfig::default()
    }
}

fn request(text: &str) -> ChatRequest {
    ChatRequest {
        messages: vec![ChatMessage {
            role: "user".to_string(),
            content: text.to_string(),
        }],
        max_output_tokens: None,
        temperature: Some(0.0),
        response_format: None,
        role_binding: None,
        source: None,
        metadata: json!({}),
    }
}

/// Loopback chat: echoes the last message, reports usage and a provider
/// receipt, optionally fails first with scripted errors, and records the
/// peak number of concurrent calls.
#[derive(Clone)]
struct Loopback {
    descriptor: ProviderDescriptor,
    calls: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    failures: Arc<Mutex<Vec<ModelError>>>,
    starts: Arc<Mutex<Vec<Instant>>>,
    delay: Duration,
    uncertain_failures: bool,
    completion_gate: Option<Arc<tokio::sync::Notify>>,
    credential: Option<Arc<symbiotic_model::OpenAiCompatibleChatProvider>>,
    raw_response: Option<Value>,
}

impl Loopback {
    fn new(identity: ModelIdentity) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity,
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: json!({}),
            },
            calls: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
            failures: Arc::new(Mutex::new(Vec::new())),
            starts: Arc::new(Mutex::new(Vec::new())),
            delay: Duration::ZERO,
            uncertain_failures: false,
            completion_gate: None,
            credential: None,
            raw_response: None,
        }
    }

    fn failing_first(self, failures: Vec<ModelError>) -> Self {
        *self.failures.lock().unwrap() = failures;
        self
    }

    fn slow(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }
}

impl ModelProvider for Loopback {
    fn credential_fingerprint(&self) -> Option<String> {
        self.credential
            .as_ref()
            .and_then(|provider| provider.credential_fingerprint())
    }
    fn credential_boundary(&self) -> Option<&symbiotic_model::CredentialBoundary> {
        self.credential
            .as_ref()
            .and_then(|provider| provider.credential_boundary())
    }
    // Synthetic failures never perform transport or incur provider spend.
    fn failure_charge(&self, _: &ModelError) -> symbiotic_model::FailureCharge {
        if self.uncertain_failures {
            symbiotic_model::FailureCharge::Unknown
        } else {
            symbiotic_model::FailureCharge::KnownZero
        }
    }
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[async_trait]
impl ChatProvider for Loopback {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.starts.lock().unwrap().push(Instant::now());
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        // Count the call out even when it is cancelled mid-flight.
        let _active = Leaves(&self.active);
        tokio::time::sleep(self.delay).await;
        if let Some(gate) = &self.completion_gate {
            gate.notified().await;
        }
        drop(_active);
        let failure = {
            let mut failures = self.failures.lock().unwrap();
            (!failures.is_empty()).then(|| failures.remove(0))
        };
        if let Some(err) = failure {
            return Err(err);
        }
        Ok(ChatResponse {
            text: request.messages.last().unwrap().content.clone(),
            finish_reason: Some("stop".to_string()),
            trace: ModelInvocationTrace {
                trace_id: TraceId::new(),
                queue_item_id: None,
                model: self.descriptor.identity.clone(),
                role_binding: None,
                source: None,
                request_hash: String::new(),
                response_hash: None,
                cache: CacheTrace {
                    cached_input_tokens: Some(4),
                    ..CacheTrace::default()
                },
                usage: UsageTrace {
                    input_tokens: Some(10),
                    output_tokens: Some(2),
                    ..UsageTrace::default()
                },
                timing: TimingTrace::default(),
                outcome: InvocationOutcome::Succeeded,
                error_class: None,
                audit_refs: Vec::new(),
                metadata: json!({"provider": {"response_id": "loopback-1"}}),
                timestamp: Utc::now(),
            },
            raw_provider_response: self.raw_response.clone(),
        })
    }
}

/// Decrements a gauge when dropped.
struct Leaves<'a>(&'a AtomicUsize);

impl Drop for Leaves<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn queued(
    provider: Loopback,
    queue: Arc<dyn QueueBackend>,
    config: ModelQueueConfig,
) -> QueuedChatProvider<Loopback> {
    QueuedChatProvider::new(provider, queue, "worker", config)
        .with_spend_ledger(test_spend::ledger(), None)
}

fn queued_with_cache(
    provider: Loopback,
    queue: Arc<dyn QueueBackend>,
    config: ModelQueueConfig,
) -> QueuedChatProvider<Loopback> {
    queued(provider, queue, config).with_response_cache(Arc::new(TextKeyedCache::default()))
}

/// A 3 s lease, renewed every second, and a single attempt per request.
fn leased() -> ModelQueueConfig {
    ModelQueueConfig {
        lease_seconds: 3,
        logical_retry_attempts: 1,
        retry_attempts: 1,
        ..config()
    }
}

/// Forwards to a backend and counts lease renewals. Cooldown writes fail
/// while `fail_cooldown_writes` is set, and completions while
/// `fail_completions` is set.
struct CountsRenewals {
    inner: Arc<dyn QueueBackend>,
    renewals: AtomicUsize,
    fail_cooldown_writes: std::sync::atomic::AtomicBool,
    fail_completions: std::sync::atomic::AtomicBool,
    fail_transitions: std::sync::atomic::AtomicBool,
    fail_dead_reads: std::sync::atomic::AtomicBool,
    fail_replacements: std::sync::atomic::AtomicBool,
    fail_heartbeats: std::sync::atomic::AtomicBool,
    fail_heartbeat_at: AtomicUsize,
    heartbeat_entered: tokio::sync::Notify,
    completion_state: AtomicUsize,
    running_read: tokio::sync::Notify,
    cooldown_read: tokio::sync::Notify,
    pause_claim: std::sync::atomic::AtomicBool,
    claim_reached: tokio::sync::Notify,
    resume_claim: tokio::sync::Notify,
}

impl CountsRenewals {
    fn renewals(&self) -> usize {
        self.renewals.load(Ordering::SeqCst)
    }
}

fn counted(inner: Arc<dyn QueueBackend>) -> Arc<CountsRenewals> {
    Arc::new(CountsRenewals {
        inner,
        renewals: AtomicUsize::new(0),
        fail_cooldown_writes: std::sync::atomic::AtomicBool::new(false),
        fail_completions: std::sync::atomic::AtomicBool::new(false),
        fail_transitions: std::sync::atomic::AtomicBool::new(false),
        fail_dead_reads: std::sync::atomic::AtomicBool::new(false),
        fail_replacements: std::sync::atomic::AtomicBool::new(false),
        fail_heartbeats: std::sync::atomic::AtomicBool::new(false),
        fail_heartbeat_at: AtomicUsize::new(0),
        heartbeat_entered: tokio::sync::Notify::new(),
        completion_state: AtomicUsize::new(0),
        running_read: tokio::sync::Notify::new(),
        cooldown_read: tokio::sync::Notify::new(),
        pause_claim: std::sync::atomic::AtomicBool::new(false),
        claim_reached: tokio::sync::Notify::new(),
        resume_claim: tokio::sync::Notify::new(),
    })
}

/// Wrapper behavior is backend-independent; backend contracts have their own conformance suite.
macro_rules! on_memory_backend {
    ($($scenario:ident),* $(,)?) => {
        mod memory {
            use super::*;
            $(
                #[tokio::test(start_paused = true)]
                async fn $scenario() {
                    super::$scenario("memory", counted(Arc::new(memory_queue()))).await;
                }
            )*
        }

    };
}

on_memory_backend!(
    close_storage_failures_preserve_provider_error,
    post_claim_recovery_errors_release_capacity_without_changing_accounting,
    an_abandoned_call_completes_and_answers_the_next_identical_request,
    an_abandoned_call_that_fails_records_its_class_and_releases_its_lease,
    lease_renewal_ends_with_its_call_when_the_caller_left,
    a_failed_cache_write_still_releases_the_lease,
    an_abandoned_call_keeps_its_model_slot_until_it_finishes,
    a_provider_panic_reaches_its_caller_and_ends_lease_renewal,
    a_slow_trace_write_keeps_the_lease_until_the_item_completes,
    a_slow_failure_receipt_keeps_the_lease_until_the_failure_is_recorded,
    a_slow_cache_write_keeps_the_lease_until_the_item_completes,
    a_waiters_slow_cache_read_does_not_stall_lease_renewal,
    a_failed_trace_write_still_completes_the_item,
    a_slow_reservation_renews_its_lease_before_dispatch,
    lease_loss_during_reservation_refuses_dispatch,
    a_reservation_storage_failure_preserves_the_last_provider_attempt,
    lease_loss_at_transport_boundary_preserves_unused_provider_attempts,
    a_crash_before_reservation_preserves_the_last_provider_attempt,
    a_heartbeat_failure_before_transport_preserves_the_last_provider_attempt,
    reconciliation_reopens_an_unknown_attempt_within_its_budget,
    reconciliation_preserves_exhausted_attempt_limits,
    reconciliation_permits_an_explicit_budget_renewal,
    a_reclaimed_unknown_attempt_does_not_spend_a_second_attempt_on_refusal,
    restored_account_allowance_reconsiders_refusals_without_spending_attempts,
    a_joined_waiter_recovers_durable_output_from_every_queue_state,
    uncertain_charge_cooldown_failure_is_visible_and_terminal,
    settlement_failure_is_visible_retains_unknown_and_refuses_redispatch,
    a_failed_cooldown_write_refuses_retry_and_records_the_failure,
    a_failed_cooldown_write_stops_logical_chain_continuation,
    a_failed_trace_write_reaches_caller_and_receipt_keeps_provider_error,
    a_failed_completion_still_returns_the_paid_answer,
    an_unusable_cache_directory_still_returns_the_paid_answer_and_its_usage,
    a_retryable_errors_backoff_spends_no_rate_budget,
    identical_concurrent_requests_spend_rate_budget_once_per_attempt,
    a_duplicate_waiting_for_rate_budget_takes_the_answer_at_once,
    a_running_receipt_counts_the_whole_rate_budget_wait,
    a_request_limit_admits_its_burst_then_paces,
    an_input_unit_limit_paces_large_requests,
);

#[async_trait]
impl QueueBackend for CountsRenewals {
    fn now(&self) -> chrono::DateTime<Utc> {
        self.inner.now()
    }
    async fn enqueue(&self, request: EnqueueRequest) -> Result<EnqueueOutcome, QueueError> {
        self.inner.enqueue(request).await
    }
    async fn enqueue_replacing(
        &self,
        request: EnqueueRequest,
        current: &QueueItemId,
    ) -> Result<EnqueueOutcome, QueueError> {
        if self.fail_replacements.load(Ordering::SeqCst) {
            return Err(QueueError::Storage(
                symbiotic_core::DiagnosticCode::StorageFailure,
            ));
        }
        self.inner.enqueue_replacing(request, current).await
    }
    async fn claim(&self, request: ClaimRequest) -> Result<Vec<QueueItem>, QueueError> {
        self.inner.claim(request).await
    }
    async fn claim_item(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        lease_seconds: u64,
        max_in_flight: Option<usize>,
    ) -> Result<Option<QueueItem>, QueueError> {
        let item = self
            .inner
            .claim_item(item_id, worker_id, lease_seconds, max_in_flight)
            .await?;
        if item.is_some() && self.pause_claim.swap(false, Ordering::SeqCst) {
            self.claim_reached.notify_one();
            self.resume_claim.notified().await;
        }
        Ok(item)
    }
    async fn get_item(&self, item_id: &QueueItemId) -> Result<Option<QueueItem>, QueueError> {
        let item = self.inner.get_item(item_id).await?;
        if self.fail_dead_reads.load(Ordering::SeqCst)
            && item
                .as_ref()
                .is_some_and(|item| item.status == QueueStatus::Dead)
        {
            return Err(QueueError::Storage(
                symbiotic_core::DiagnosticCode::StorageFailure,
            ));
        }
        if item
            .as_ref()
            .is_some_and(|item| item.status == QueueStatus::Running)
        {
            self.running_read.notify_one();
        }
        Ok(item)
    }
    async fn heartbeat(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        lease_seconds: u64,
    ) -> Result<(), QueueError> {
        let renewal = self.renewals.fetch_add(1, Ordering::SeqCst) + 1;
        self.heartbeat_entered.notify_waiters();
        if self.fail_heartbeats.load(Ordering::SeqCst)
            || self.fail_heartbeat_at.load(Ordering::SeqCst) == renewal
        {
            return Err(QueueError::LeaseMismatch(
                symbiotic_core::DiagnosticCode::QueueFailure,
            ));
        }
        self.inner
            .heartbeat(item_id, worker_id, lease_seconds)
            .await
    }
    async fn complete(&self, item_id: &QueueItemId, worker_id: &str) -> Result<(), QueueError> {
        if self.fail_completions.load(Ordering::SeqCst) {
            match self.completion_state.load(Ordering::SeqCst) {
                1 => {
                    self.inner
                        .fail(
                            item_id,
                            worker_id,
                            symbiotic_core::DiagnosticCode::StorageFailure,
                            None,
                        )
                        .await?;
                }
                2 => {
                    self.inner
                        .fail(
                            item_id,
                            worker_id,
                            symbiotic_core::DiagnosticCode::StorageFailure,
                            Some(0),
                        )
                        .await?;
                }
                _ => {}
            }
            return Err(QueueError::Storage(
                symbiotic_core::DiagnosticCode::StorageFailure,
            ));
        }
        self.inner.complete(item_id, worker_id).await
    }
    forward_fenced_to_inner!();
    async fn fail(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        error: symbiotic_core::DiagnosticCode,
        retry_after_seconds: Option<u64>,
    ) -> Result<FailOutcome, QueueError> {
        self.inner
            .fail(item_id, worker_id, error, retry_after_seconds)
            .await
    }
    async fn fail_with(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        failure: Failure,
    ) -> Result<FailOutcome, QueueError> {
        if self.fail_transitions.load(Ordering::SeqCst) {
            return Err(QueueError::Storage(
                symbiotic_core::DiagnosticCode::StorageFailure,
            ));
        }
        self.inner.fail_with(item_id, worker_id, failure).await
    }
    async fn reclaim_expired_leases(&self, queue_id: &QueueId) -> Result<usize, QueueError> {
        self.inner.reclaim_expired_leases(queue_id).await
    }
    async fn cooldown_until(
        &self,
        queue_id: &QueueId,
    ) -> Result<Option<chrono::DateTime<Utc>>, QueueError> {
        let result = self.inner.cooldown_until(queue_id).await;
        self.cooldown_read.notify_one();
        result
    }
    async fn note_cooldown(
        &self,
        queue_id: &QueueId,
        until: chrono::DateTime<Utc>,
    ) -> Result<(), QueueError> {
        if self.fail_cooldown_writes.load(Ordering::SeqCst) {
            return Err(QueueError::Unavailable(
                symbiotic_core::DiagnosticCode::HttpUnavailable,
            ));
        }
        self.inner.note_cooldown(queue_id, until).await
    }
}

/// Start `text` and stop waiting after `after`, as a job timeout would,
/// while the provider is still working.
async fn abandon(provider: &QueuedChatProvider<Loopback>, text: &str, after: Duration) {
    let waited = tokio::time::timeout(after, provider.chat(request(text))).await;
    assert!(
        waited.is_err(),
        "the caller must stop waiting while the provider works"
    );
}

/// The item of the first call `receipts` saw queued.
fn queued_item(receipts: &InMemoryReceiptSink) -> QueueItemId {
    receipts
        .receipts()
        .iter()
        .find(|receipt| receipt.status == ReceiptStatus::Queued)
        .and_then(|receipt| receipt.item_id.clone())
        .expect("the call was queued")
}

/// `item_id` once it has left `Running`.
async fn settled(queue: &CountsRenewals, item_id: &QueueItemId, within: Duration) -> QueueItem {
    let deadline = Instant::now() + within;
    loop {
        let item = queue.get_item(item_id).await.unwrap().expect("item exists");
        if item.status != QueueStatus::Running {
            return item;
        }
        assert!(
            Instant::now() < deadline,
            "the item is still Running after {within:?}: its lease was renewed {} times, \
             now until {:?}",
            queue.renewals(),
            item.lease_until
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// No lease is renewed from now on: waits over two renewal intervals.
async fn assert_no_more_renewals(queue: &CountsRenewals, backend: &str) {
    let before = queue.renewals();
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(
        queue.renewals(),
        before,
        "{backend}: a lease was renewed after its call ended"
    );
}

/// A synchronous collaborator held until the test has exercised lease renewal.
#[derive(Default)]
struct BlockingGate {
    entered: tokio::sync::Notify,
    released: Mutex<bool>,
    wake: std::sync::Condvar,
}
impl BlockingGate {
    fn wait(&self) {
        self.entered.notify_one();
        let (released, _) = self
            .wake
            .wait_timeout_while(
                self.released.lock().unwrap(),
                Duration::from_secs(5),
                |released| !*released,
            )
            .unwrap();
        assert!(*released, "blocking fixture was not released");
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}

async fn advance_while_blocked(duration: Duration) {
    // Advance through each heartbeat deadline while a blocking collaborator is parked.
    for _ in 0..duration.as_millis().div_ceil(100) {
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
    }
}

/// A trace sink whose first write takes `delay`.
struct SlowFirstTrace {
    delay: Duration,
    slowed: std::sync::atomic::AtomicBool,
}

impl SlowFirstTrace {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            delay,
            slowed: std::sync::atomic::AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl symbiotic_trace::TraceSink for SlowFirstTrace {
    async fn record_model_invocation(
        &self,
        _trace: ModelInvocationTrace,
    ) -> Result<(), symbiotic_trace::TraceError> {
        if !self.slowed.swap(true, Ordering::SeqCst) {
            tokio::time::sleep(self.delay).await;
        }
        Ok(())
    }
}

/// A trace sink that cannot write.
struct BrokenTrace;

#[async_trait]
impl symbiotic_trace::TraceSink for BrokenTrace {
    async fn record_model_invocation(
        &self,
        _trace: ModelInvocationTrace,
    ) -> Result<(), symbiotic_trace::TraceError> {
        Err(symbiotic_trace::TraceError::Sink(
            symbiotic_core::DiagnosticCode::StorageFailure,
        ))
    }
}

/// Keeps receipts; recording the first `Failed` one takes `delay`.
struct SlowFirstFailureReceipt {
    receipts: InMemoryReceiptSink,
    delay: Duration,
    slowed: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl symbiotic_model::QueueReceiptSink for SlowFirstFailureReceipt {
    async fn record_receipt(&self, receipt: symbiotic_model::QueueReceipt) {
        if receipt.status == ReceiptStatus::Failed && !self.slowed.swap(true, Ordering::SeqCst) {
            tokio::time::sleep(self.delay).await;
        }
        self.receipts.record_receipt(receipt).await;
    }
}

/// Past the 3 s lease of `leased()`, while the attempt is still recording:
/// how many expired leases a claim on `queue_id` would reclaim now.
async fn reclaimable_after_the_lease(queue: &CountsRenewals, queue_id: &QueueId) -> usize {
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    queue.reclaim_expired_leases(queue_id).await.unwrap()
}

/// The kinds of the runtime diagnostics in a trace's metadata.
fn diagnostics(metadata: &Value) -> Vec<String> {
    metadata
        .get("runtime_diagnostics")
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(|entry| entry.get("kind").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn succeeded_receipts(receipts: &InMemoryReceiptSink) -> Vec<symbiotic_model::QueueReceipt> {
    receipts
        .receipts()
        .into_iter()
        .filter(|receipt| receipt.status == ReceiptStatus::Succeeded)
        .collect()
}

#[path = "../support/spend.rs"]
mod test_spend;

/// Observes actual reservations and can emulate a slow synchronous accounting store.
struct ObservedSpend {
    inner: Arc<dyn symbiotic_model::SpendLedger>,
    reservations: Mutex<Vec<symbiotic_model::SpendReservation>>,
    gate: Option<Arc<BlockingGate>>,
    fail_reservations: std::sync::atomic::AtomicBool,
    panic_reservation: std::sync::atomic::AtomicBool,
    fail_settlement: std::sync::atomic::AtomicBool,
    fail_releases: std::sync::atomic::AtomicBool,
    fail_invocations: std::sync::atomic::AtomicBool,
    before_explicit_reserve: Option<Box<dyn Fn() + Send + Sync>>,
}

impl ObservedSpend {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: test_spend::ledger(),
            reservations: Mutex::new(Vec::new()),
            gate: (!delay.is_zero()).then(|| Arc::new(BlockingGate::default())),
            fail_reservations: std::sync::atomic::AtomicBool::new(false),
            panic_reservation: std::sync::atomic::AtomicBool::new(false),
            fail_settlement: std::sync::atomic::AtomicBool::new(false),
            fail_releases: std::sync::atomic::AtomicBool::new(false),
            fail_invocations: std::sync::atomic::AtomicBool::new(false),
            before_explicit_reserve: None,
        })
    }

    fn last_reference(&self) -> symbiotic_model::SpendReceiptRef {
        self.reservations
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .reference
            .clone()
    }

    fn release_last(&self) {
        use symbiotic_model::SpendLedger;
        self.finish(
            &self.last_reference(),
            symbiotic_model::SpendState::Released,
            None,
            None,
            None,
        )
        .unwrap();
    }
}

impl symbiotic_model::SpendLedger for ObservedSpend {
    fn release_before_dispatch(
        &self,
        reference: &symbiotic_model::SpendReceiptRef,
    ) -> Result<(), ModelError> {
        self.inner.release_before_dispatch(reference)
    }
    fn reserve(&self, reservation: &symbiotic_model::SpendReservation) -> Result<bool, ModelError> {
        if let Some(gate) = &self.gate {
            gate.wait();
        }
        assert!(
            !self.panic_reservation.load(Ordering::SeqCst),
            "crashed before reservation"
        );
        if self.fail_reservations.load(Ordering::SeqCst) {
            return Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::SpendLedgerUnavailable,
            ));
        }
        let accepted = self.inner.reserve(reservation)?;
        if accepted {
            self.reservations.lock().unwrap().push(reservation.clone());
        }
        Ok(accepted)
    }

    fn reserve_explicit(
        &self,
        r: &symbiotic_model::SpendReservation,
        limit: u32,
    ) -> Result<bool, ModelError> {
        if let Some(hook) = &self.before_explicit_reserve {
            hook();
        }
        self.inner.reserve_explicit(r, limit)
    }
    fn discard_recovery(&self, a: &str, i: &str) -> Result<(), ModelError> {
        self.inner.discard_recovery(a, i)
    }
    fn purge_recovery(
        &self,
        matches: &dyn Fn(&Value) -> Result<bool, ModelError>,
    ) -> Result<usize, ModelError> {
        self.inner.purge_recovery(matches)
    }
    fn acquire_handoff(
        &self,
        handoff: &symbiotic_model::AcceptedSpendHandoff,
        account: &str,
        input_identity: &str,
        owner: &str,
    ) -> Result<(), ModelError> {
        self.inner
            .acquire_handoff(handoff, account, input_identity, owner)
    }

    fn receipt(
        &self,
        reference: &symbiotic_model::SpendReceiptRef,
    ) -> Result<Option<symbiotic_model::SpendReceipt>, ModelError> {
        self.inner.receipt(reference)
    }

    fn invocation(
        &self,
        account: &str,
        invocation: &str,
    ) -> Result<Option<symbiotic_model::SpendReceipt>, ModelError> {
        if self.fail_invocations.load(Ordering::SeqCst) {
            return Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::SpendLedgerUnavailable,
            ));
        }
        self.inner.invocation(account, invocation)
    }

    fn finish(
        &self,
        reference: &symbiotic_model::SpendReceiptRef,
        state: symbiotic_model::SpendState,
        usage: Option<UsageTrace>,
        output: Option<Value>,
        invocation: Option<&str>,
    ) -> Result<(), ModelError> {
        if (self.fail_settlement.load(Ordering::SeqCst) && output.is_some())
            || (self.fail_releases.load(Ordering::SeqCst)
                && state == symbiotic_model::SpendState::Released)
        {
            return Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::SpendLedgerUnavailable,
            ));
        }
        self.inner
            .finish(reference, state, usage, output, invocation)
    }
}

/// A host cache keyed by raw message text. The runtime still verifies binding scope.
#[derive(Default)]
struct TextKeyedCache {
    entries: Mutex<std::collections::HashMap<String, Value>>,
    stores: AtomicUsize,
}

impl TextKeyedCache {
    fn key(entry: &CacheEntry<'_>) -> Option<String> {
        entry.request["messages"][0]["content"]
            .as_str()
            .map(str::to_string)
    }
}

impl ResponseCache for TextKeyedCache {
    fn load(&self, entry: &CacheEntry<'_>) -> Result<Option<Value>, ModelError> {
        Ok(Self::key(entry).and_then(|key| self.entries.lock().unwrap().get(&key).cloned()))
    }

    fn store(&self, entry: &CacheEntry<'_>, response: &Value) -> Result<(), ModelError> {
        self.stores.fetch_add(1, Ordering::SeqCst);
        if let Some(key) = Self::key(entry) {
            self.entries.lock().unwrap().insert(key, response.clone());
        }
        Ok(())
    }
}

/// A chat provider with a bug: it panics mid-call.
#[derive(Clone)]
struct PanicsMidCall {
    descriptor: ProviderDescriptor,
    delay: Duration,
}

impl ModelProvider for PanicsMidCall {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[async_trait]
impl ChatProvider for PanicsMidCall {
    async fn chat(&self, _request: ChatRequest) -> Result<ChatResponse, ModelError> {
        tokio::time::sleep(self.delay).await;
        panic!("provider bug");
    }
}
