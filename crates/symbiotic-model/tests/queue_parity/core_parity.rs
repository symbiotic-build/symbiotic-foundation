use super::*;

#[tokio::test]
async fn providers_sharing_admission_share_one_model_cap() {
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let admission = ModelAdmission::new();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(20));
    let policy = ModelQueueConfig {
        max_in_flight: 2,
        ..config()
    };
    // Two roles bound to the same model.
    let first =
        queued(raw.clone(), queue.clone(), policy.clone()).with_admission(admission.clone());
    let second = queued(raw.clone(), queue.clone(), policy).with_admission(admission.clone());
    let calls = (0..12).map(|idx| {
        let provider = if idx % 2 == 0 {
            first.clone()
        } else {
            second.clone()
        };
        tokio::spawn(async move { provider.chat(request(&format!("call-{idx}"))).await })
    });
    for call in calls.collect::<Vec<_>>() {
        call.await.unwrap().unwrap();
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 12);
    assert!(raw.peak.load(Ordering::SeqCst) <= 2);
}

#[tokio::test]
async fn a_second_cap_for_an_admitted_model_is_a_configuration_error() {
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let admission = ModelAdmission::new();
    let raw = Loopback::new(unique_identity());
    let two = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            max_in_flight: 2,
            ..config()
        },
    )
    .with_admission(admission.clone());
    let three = queued(
        raw,
        queue,
        ModelQueueConfig {
            max_in_flight: 3,
            ..config()
        },
    )
    .with_admission(admission);
    two.chat(request("first")).await.unwrap();
    let err = three.chat(request("second")).await.unwrap_err();
    assert!(matches!(err, ModelError::InvalidRequest(_)), "{err:?}");
}

#[tokio::test]
async fn receipts_cover_each_step_and_a_cache_hit_keeps_the_original_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let sink = Arc::new(InMemoryReceiptSink::default());
    let raw = Loopback::new(unique_identity());
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            response_cache_dir: Some(dir.path().to_path_buf()),
            ..config()
        },
    )
    .with_receipt_sink(sink.clone());

    provider.chat(request("hello")).await.unwrap();
    let replay = provider.chat(request("hello")).await.unwrap();
    assert_eq!(replay.text, "hello");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);

    let receipts = sink.receipts();
    let statuses: Vec<_> = receipts.iter().map(|receipt| receipt.status).collect();
    assert_eq!(
        statuses,
        vec![
            ReceiptStatus::Queued,
            ReceiptStatus::Running,
            ReceiptStatus::Succeeded,
            ReceiptStatus::CacheHit,
        ]
    );
    let running = &receipts[1];
    assert_eq!(running.attempt, 1);
    assert!(running.queue_wait_ms.is_some() && running.throttle_wait_ms.is_some());
    let succeeded = &receipts[2];
    assert_eq!(succeeded.request_units, 1);
    assert!(succeeded.input_units >= 1);
    assert_eq!(succeeded.usage.as_ref().unwrap().input_tokens, Some(10));
    assert_eq!(
        succeeded.cache.as_ref().unwrap().cached_input_tokens,
        Some(4)
    );
    assert_eq!(succeeded.metadata["provider"]["response_id"], "loopback-1");
    assert!(succeeded.provider_ms.is_some());
    // The cache hit carries the original usage and receipt; it adds no call.
    let hit = &receipts[3];
    assert_eq!(hit.usage.as_ref().unwrap().output_tokens, Some(2));
    assert_eq!(hit.metadata["provider"]["response_id"], "loopback-1");
    assert!(hit.provider_ms.is_none());
}

#[tokio::test]
async fn retry_base_delay_allows_sub_second_backoff_and_receipts_record_the_failure() {
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let sink = Arc::new(InMemoryReceiptSink::default());
    let raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Unavailable(
        symbiotic_core::DiagnosticCode::HttpUnavailable,
    )]);
    let provider = queued(raw.clone(), queue, config()).with_receipt_sink(sink.clone());

    let started = Instant::now();
    provider.chat(request("retry me")).await.unwrap();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);
    // 20 ms backoff (plus the 20 ms x 2 cooldown) instead of the 1 s default.
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "{:?}",
        started.elapsed()
    );
    let failed: Vec<_> = sink
        .receipts()
        .into_iter()
        .filter(|receipt| receipt.status == ReceiptStatus::Failed)
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0].error,
        Some(symbiotic_core::DiagnosticCode::HttpUnavailable)
    );
    assert_eq!(failed[0].attempt, 1);
}

#[tokio::test]
async fn provider_errors_retry_only_when_the_policy_opts_in() {
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let strict = Loopback::new(unique_identity()).failing_first(vec![ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    )]);
    let err = queued(strict.clone(), queue.clone(), config())
        .chat(request("strict"))
        .await
        .unwrap_err();
    assert!(matches!(err, ModelError::Provider(_)), "{err:?}");
    assert_eq!(strict.calls.load(Ordering::SeqCst), 1);

    let lenient = Loopback::new(unique_identity()).failing_first(vec![ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    )]);
    let response = queued(
        lenient.clone(),
        queue,
        ModelQueueConfig {
            retry_provider_errors: true,
            ..config()
        },
    )
    .chat(request("lenient"))
    .await
    .unwrap();
    assert_eq!(response.text, "lenient");
    assert_eq!(lenient.calls.load(Ordering::SeqCst), 2);
}

/// A retention-bounded backend that evicts the caller's item just before
/// its first claim: another request finishes and pushes it out of a
/// one-item terminal window.
struct EvictsOnce {
    inner: MemoryQueue,
    evicted: Mutex<Option<QueueItemId>>,
}

impl EvictsOnce {
    fn new() -> Self {
        Self {
            inner: MemoryQueue::with_terminal_retention(1),
            evicted: Mutex::new(None),
        }
    }

    /// Finish `item_id` as another worker, then finish a filler item so the
    /// one-item terminal window drops it.
    async fn evict(&self, item_id: &QueueItemId) {
        self.inner
            .claim_item(item_id, "other-worker", 60, None)
            .await
            .unwrap()
            .expect("the target is claimable");
        self.inner.complete(item_id, "other-worker").await.unwrap();
        let filler = self
            .inner
            .enqueue(EnqueueRequest {
                queue_id: QueueId::new("chat:filler:filler"),
                kind: "chat".to_string(),
                payload: json!({}),
                idempotency_key: None,
                run_after: None,
                max_attempts: None,
                force: false,
            })
            .await
            .unwrap()
            .item;
        self.inner
            .claim_item(&filler.item_id, "other-worker", 60, None)
            .await
            .unwrap()
            .unwrap();
        self.inner
            .complete(&filler.item_id, "other-worker")
            .await
            .unwrap();
        assert!(self.inner.get_item(item_id).await.unwrap().is_none());
    }
}

#[async_trait]
impl QueueBackend for EvictsOnce {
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
        let first = {
            let mut evicted = self.evicted.lock().unwrap();
            let first = evicted.is_none();
            if first {
                *evicted = Some(item_id.clone());
            }
            first
        };
        if first {
            self.evict(item_id).await;
        }
        self.inner
            .claim_item(item_id, worker_id, lease_seconds, max_in_flight)
            .await
    }
    async fn get_item(&self, item_id: &QueueItemId) -> Result<Option<QueueItem>, QueueError> {
        self.inner.get_item(item_id).await
    }
    async fn heartbeat(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        lease_seconds: u64,
    ) -> Result<(), QueueError> {
        self.inner
            .heartbeat(item_id, worker_id, lease_seconds)
            .await
    }
    async fn complete(&self, item_id: &QueueItemId, worker_id: &str) -> Result<(), QueueError> {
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
        self.inner.fail_with(item_id, worker_id, failure).await
    }
    async fn reclaim_expired_leases(&self, queue_id: &QueueId) -> Result<usize, QueueError> {
        self.inner.reclaim_expired_leases(queue_id).await
    }
}

#[tokio::test]
async fn an_evicted_queue_item_is_queued_again_instead_of_failing() {
    let backend = Arc::new(EvictsOnce::new());
    let raw = Loopback::new(unique_identity());
    let response = queued(raw.clone(), backend.clone(), config())
        .chat(request("still here"))
        .await
        .unwrap();
    assert_eq!(response.text, "still here");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    let evicted = backend.evicted.lock().unwrap().clone().unwrap();
    let replacement = response
        .trace
        .queue_item_id
        .expect("the call ran on a queue item");
    assert_ne!(replacement, evicted, "a replacement item was created");
    assert!(
        backend
            .inner
            .get_item(&replacement)
            .await
            .unwrap()
            .is_some()
    );
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn request_debug_capture_writes_the_serialized_request() {
    let dir = tempfile::tempdir().unwrap();
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let raw = Loopback::new(unique_identity());
    queued(
        raw,
        queue,
        ModelQueueConfig {
            request_debug_dir: Some(dir.path().to_path_buf()),
            ..config()
        },
    )
    .chat(request("capture me"))
    .await
    .unwrap();
    let captured: Vec<_> = std::fs::read_dir(
        std::fs::read_dir(dir.path().join("chat"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path(),
    )
    .unwrap()
    .map(|entry| entry.unwrap().path())
    .collect();
    assert_eq!(captured.len(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&captured[0])
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    let body: Value = serde_json::from_slice(&std::fs::read(&captured[0]).unwrap()).unwrap();
    assert_eq!(body["messages"][0]["content"], "capture me");
}

#[tokio::test]
async fn a_host_response_cache_answers_before_the_queue() {
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let raw = Loopback::new(unique_identity());
    let cache = Arc::new(TextKeyedCache::default());
    let provider = queued(raw.clone(), queue, config()).with_response_cache(cache.clone());
    // A runtime-scoped response already present under the host's own key.
    provider.chat(request("seeded")).await.unwrap();

    let hit = provider.chat(request("seeded")).await.unwrap();
    assert_eq!(hit.text, "seeded");
    assert_eq!(
        hit.trace.cache.response_cache,
        symbiotic_trace::CacheStatus::Hit
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "the seed call only");

    provider.chat(request("fresh")).await.unwrap();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);
    assert_eq!(cache.stores.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn known_zero_retries_stop_at_an_uncertain_timeout() {
    let queue: Arc<dyn QueueBackend> = Arc::new(memory_queue());
    let raw = Loopback::new(unique_identity()).failing_first(vec![
        ModelError::RateLimited(symbiotic_core::DiagnosticCode::HttpRateLimited),
        ModelError::RateLimited(symbiotic_core::DiagnosticCode::HttpRateLimited),
        ModelError::Timeout(symbiotic_core::DiagnosticCode::HttpTimeout),
    ]);
    let err = queued(raw.clone(), queue, config())
        .chat(request("give up"))
        .await
        .unwrap_err();
    assert!(matches!(err, ModelError::Timeout(_)), "{err:?}");
    assert!(matches!(
        err,
        ModelError::Timeout(symbiotic_core::DiagnosticCode::HttpTimeout)
    ));
    assert_eq!(raw.calls.load(Ordering::SeqCst), 3);
}

#[derive(Clone)]
struct CountingClassifier {
    inner: symbiotic_model::StaticClassifierProvider,
    calls: Arc<AtomicUsize>,
}

impl ModelProvider for CountingClassifier {
    fn failure_charge(&self, _: &ModelError) -> symbiotic_model::FailureCharge {
        symbiotic_model::FailureCharge::KnownZero
    }
    fn descriptor(&self) -> &ProviderDescriptor {
        self.inner.descriptor()
    }
}

#[async_trait]
impl symbiotic_model::ClassifierProvider for CountingClassifier {
    async fn classify(
        &self,
        request: symbiotic_model::ClassifyRequest,
    ) -> Result<symbiotic_model::ClassifyResponse, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.classify(request).await
    }
}

#[tokio::test]
async fn an_invalid_classify_request_takes_no_queue_slot() {
    use symbiotic_model::ClassifierProvider as _;
    let queue = Arc::new(memory_queue());
    let raw = CountingClassifier {
        inner: symbiotic_model::StaticClassifierProvider::new([
            symbiotic_model::ClassifierAnswer::noul("goal", 0.7),
        ]),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let classifier = symbiotic_model::QueuedClassifierProvider::new(
        raw.clone(),
        queue.clone(),
        "worker",
        config(),
    )
    .with_spend_ledger(test_spend::ledger(), None);
    let mut state = serde_json::Map::new();
    state.insert("message".into(), json!("synthetic"));
    let err = classifier
        .classify(symbiotic_model::ClassifyRequest::new(state, Vec::new()))
        .await
        .unwrap_err();
    assert!(matches!(err, ModelError::InvalidRequest(_)), "{err:?}");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 0);
    assert!(queue.is_empty());
}

#[tokio::test]
async fn an_exhausted_budget_blocks_repeats_unless_the_policy_renews_it() {
    let down = || {
        Loopback::new(unique_identity()).failing_first(
            (0..4)
                .map(|_| ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable))
                .collect(),
        )
    };
    let once = ModelQueueConfig {
        logical_retry_attempts: 1,
        retry_attempts: 1,
        ..config()
    };

    let kept = down();
    let provider = queued_with_cache(kept.clone(), Arc::new(memory_queue()), once.clone());
    provider.chat(request("same")).await.unwrap_err();
    let err = provider.chat(request("same")).await.unwrap_err();
    assert!(matches!(
        err,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(kept.calls.load(Ordering::SeqCst), 1, "no second paid call");

    let renewed = down();
    let provider = queued_with_cache(
        renewed.clone(),
        Arc::new(memory_queue()),
        ModelQueueConfig {
            budget_renewal_seconds: Some(0),
            ..once
        },
    );
    provider.chat(request("same")).await.unwrap_err();
    provider.chat(request("same")).await.unwrap_err();
    assert_eq!(
        renewed.calls.load(Ordering::SeqCst),
        2,
        "each call has its own budget"
    );
}

#[tokio::test(start_paused = true)]
async fn a_retry_waits_the_whole_delay_for_every_caller_of_the_request() {
    let queue = counted(Arc::new(memory_queue()));
    let raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    )]);
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            retry_base_delay_ms: 1_500,
            retry_provider_errors: true,
            max_in_flight: 2,
            ..config()
        },
    )
    .with_binding_identity(symbiotic_core::BindingIdentity::new(
        "tenant", "provider", "1", "account",
    ))
    .with_invocation("retry-waiters".into());
    // Two callers of the same request: one runs the failing attempt, the
    // other waits on the same queue item.
    let queue_id = raw.descriptor.queue_id();
    let began = tokio::time::Instant::now();
    queue
        .note_cooldown(&queue_id, queue.now() + chrono::Duration::milliseconds(100))
        .await
        .unwrap();
    let caller = provider.clone();
    let first = tokio::spawn(async move { caller.chat(request("fractional")).await });
    // Observe the real backend's deadline read before extending the sleeping request.
    queue.cooldown_read.notified().await;
    let extended = queue.now() + chrono::Duration::milliseconds(250);
    queue.note_cooldown(&queue_id, extended).await.unwrap();
    // Drive the caller through the original deadline before checking for early dispatch.
    tokio::time::sleep(Duration::from_millis(249)).await;
    assert!(
        raw.starts.lock().unwrap().is_empty(),
        "dispatch preceded the extended cooldown"
    );
    let (first, second) = tokio::join!(first, provider.chat(request("fractional")));
    assert_eq!(first.unwrap().unwrap().text, "fractional");
    assert_eq!(second.unwrap().text, "fractional");
    let starts = raw.starts.lock().unwrap().clone();
    assert!(starts.len() >= 2, "{starts:?}");
    assert!(
        starts[0].duration_since(began) >= Duration::from_millis(250),
        "dispatch preceded the extended cooldown"
    );
    let waited = starts[1].duration_since(starts[0]);
    assert!(
        waited >= Duration::from_millis(1_490),
        "no attempt may start before the 1.5 s retry deadline: {waited:?}"
    );
    assert!(waited < Duration::from_millis(2_400), "{waited:?}");
}

/// Pauses the first enqueue after it is armed, after the backend answered
/// and before the caller sees the answer: a caller delayed while holding a
/// stale item.
struct PausesOneEnqueue {
    inner: MemoryQueue,
    armed: std::sync::atomic::AtomicBool,
    reached: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait]
impl QueueBackend for PausesOneEnqueue {
    fn now(&self) -> chrono::DateTime<Utc> {
        self.inner.now()
    }
    async fn enqueue(&self, request: EnqueueRequest) -> Result<EnqueueOutcome, QueueError> {
        let outcome = self.inner.enqueue(request).await;
        if self.armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.resume.notified().await;
        }
        outcome
    }
    async fn enqueue_replacing(
        &self,
        request: EnqueueRequest,
        current: &QueueItemId,
    ) -> Result<EnqueueOutcome, QueueError> {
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
        self.inner
            .claim_item(item_id, worker_id, lease_seconds, max_in_flight)
            .await
    }
    async fn get_item(&self, item_id: &QueueItemId) -> Result<Option<QueueItem>, QueueError> {
        self.inner.get_item(item_id).await
    }
    async fn heartbeat(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        lease_seconds: u64,
    ) -> Result<(), QueueError> {
        self.inner
            .heartbeat(item_id, worker_id, lease_seconds)
            .await
    }
    async fn complete(&self, item_id: &QueueItemId, worker_id: &str) -> Result<(), QueueError> {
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
        failure: symbiotic_queue::Failure,
    ) -> Result<FailOutcome, QueueError> {
        self.inner.fail_with(item_id, worker_id, failure).await
    }
    async fn reclaim_expired_leases(&self, queue_id: &QueueId) -> Result<usize, QueueError> {
        self.inner.reclaim_expired_leases(queue_id).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_delayed_caller_cannot_renew_over_a_budget_renewed_meanwhile() {
    let backend = Arc::new(PausesOneEnqueue {
        inner: memory_queue(),
        armed: std::sync::atomic::AtomicBool::new(false),
        reached: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    let raw = Loopback::new(unique_identity()).failing_first(
        (0..8)
            .map(|_| ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable))
            .collect(),
    );
    let cache = tempfile::tempdir().unwrap();
    let provider = queued(
        raw.clone(),
        backend.clone(),
        ModelQueueConfig {
            logical_retry_attempts: 1,
            retry_attempts: 1,
            budget_renewal_seconds: Some(1),
            response_cache_dir: Some(cache.path().to_path_buf()),
            ..config()
        },
    );
    provider.chat(request("renewal race")).await.unwrap_err();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    // The delayed caller sees the first, renewable, dead item and stalls.
    backend.armed.store(true, Ordering::SeqCst);
    let delayed = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("renewal race")).await }
    });
    backend.reached.notified().await;
    // Meanwhile another caller renews the budget and exhausts it.
    provider.chat(request("renewal race")).await.unwrap_err();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);

    backend.resume.notify_one();
    let err = delayed.await.unwrap().unwrap_err();
    assert!(matches!(
        err,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        2,
        "the fresh budget is still inside its renewal interval"
    );
}

// ---------------------------------------------------------------------------
// Once an attempt holds its lease, the runtime owns it, not the caller
// ---------------------------------------------------------------------------
