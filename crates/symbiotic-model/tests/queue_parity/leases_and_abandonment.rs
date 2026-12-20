use super::*;

pub(super) async fn an_abandoned_call_completes_and_answers_the_next_identical_request(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let cache = tempfile::tempdir().unwrap();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(1_500));
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            response_cache_dir: Some(cache.path().to_path_buf()),
            ..leased()
        },
    )
    .with_receipt_sink(receipts.clone());

    abandon(&provider, "abandoned", Duration::from_millis(300)).await;
    let item = settled(&queue, &queued_item(&receipts), Duration::from_secs(5)).await;
    assert_eq!(item.status, QueueStatus::Succeeded, "{backend}");
    assert!(item.lease_owner.is_none(), "{backend}: {item:?}");

    let answer = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("abandoned")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the identical request finishes"))
        .unwrap();
    assert_eq!(answer.text, "abandoned", "{backend}");
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: answered from the cache without a second provider call"
    );
}

pub(super) async fn an_abandoned_call_that_fails_records_its_class_and_releases_its_lease(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity())
        .slow(Duration::from_millis(1_500))
        .failing_first(vec![ModelError::Unavailable(
            symbiotic_core::DiagnosticCode::HttpUnavailable,
        )]);
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider =
        queued_with_cache(raw.clone(), queue.clone(), leased()).with_receipt_sink(receipts.clone());

    abandon(&provider, "doomed", Duration::from_millis(300)).await;
    let item = settled(&queue, &queued_item(&receipts), Duration::from_secs(5)).await;
    assert_eq!(
        item.status,
        QueueStatus::Dead,
        "{backend}: its only attempt failed"
    );
    assert_eq!(
        item.last_error_class,
        Some(symbiotic_core::FailureClass::Unavailable),
        "{backend}"
    );
    assert!(
        item.lease_owner.is_none() && item.lease_until.is_none(),
        "{backend}: {item:?}"
    );

    // The next identical request reports the recorded failure and does
    // not pay for another provider call.
    let err = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("doomed")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the identical request finishes"))
        .unwrap_err();
    assert!(
        matches!(err, ModelError::Unavailable(_)),
        "{backend}: {err:?}"
    );
    assert!(matches!(
        err,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn lease_renewal_ends_with_its_call_when_the_caller_left(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(2_200));
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(raw.clone(), queue.clone(), leased()).with_receipt_sink(receipts.clone());

    abandon(&provider, "renewed", Duration::from_millis(300)).await;
    let item = settled(&queue, &queued_item(&receipts), Duration::from_secs(5)).await;
    assert_eq!(item.status, QueueStatus::Succeeded, "{backend}");
    assert!(
        queue.renewals() >= 1,
        "{backend}: the lease is renewed while the provider works"
    );
    assert_no_more_renewals(&queue, backend).await;
}

/// A response cache that cannot store.
struct FullCache;

impl ResponseCache for FullCache {
    fn load(&self, _entry: &CacheEntry<'_>) -> Result<Option<Value>, ModelError> {
        Ok(None)
    }

    fn store(&self, _entry: &CacheEntry<'_>, _response: &Value) -> Result<(), ModelError> {
        Err(ModelError::Cache(
            symbiotic_core::DiagnosticCode::CacheFailure,
        ))
    }
}

pub(super) async fn a_failed_cache_write_still_releases_the_lease(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(1_200));
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(raw.clone(), queue.clone(), leased())
        .with_receipt_sink(receipts.clone())
        .with_response_cache(Arc::new(FullCache));

    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        provider.chat(request("uncacheable")),
    )
    .await
    .unwrap_or_else(|_| panic!("{backend}: the call finishes"))
    .unwrap_or_else(|err| panic!("{backend}: a cache failure is not the call's failure: {err}"));
    assert_eq!(
        diagnostics(&answer.trace.metadata),
        ["response_cache_write_failed"],
        "{backend}"
    );
    let item = settled(&queue, &queued_item(&receipts), Duration::from_secs(1)).await;
    assert_eq!(
        item.status,
        QueueStatus::Succeeded,
        "{backend}: the provider answered"
    );
    assert!(item.lease_owner.is_none(), "{backend}: {item:?}");
    assert_no_more_renewals(&queue, backend).await;
}

pub(super) async fn an_abandoned_call_keeps_its_model_slot_until_it_finishes(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(1_000));
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(raw.clone(), queue.clone(), leased())
        .with_admission(ModelAdmission::new())
        .with_receipt_sink(receipts.clone());

    abandon(&provider, "first", Duration::from_millis(300)).await;
    let answer = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("second")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the next call gets the model's slot"))
        .unwrap();
    assert_eq!(answer.text, "second", "{backend}");
    let first = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        first.status,
        QueueStatus::Succeeded,
        "{backend}: the abandoned call finishes before releasing its slot"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2, "{backend}");
    assert_eq!(
        raw.peak.load(Ordering::SeqCst),
        1,
        "{backend}: the next call waited for the abandoned one"
    );
}

pub(super) async fn a_provider_panic_reaches_its_caller_and_ends_lease_renewal(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = QueuedChatProvider::new(
        PanicsMidCall {
            descriptor: Loopback::new(unique_identity()).descriptor,
            delay: Duration::from_millis(4_200),
        },
        queue.clone(),
        "worker",
        leased(),
    )
    .with_spend_ledger(test_spend::ledger(), None)
    .with_receipt_sink(receipts.clone());
    let call = tokio::spawn(async move { provider.chat(request("boom")).await });
    let err = call.await.expect_err("the call panics");
    assert!(err.is_panic(), "{backend}: {err:?}");
    let item = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        item.status,
        QueueStatus::Running,
        "{backend}: panic leaves the claim for recovery"
    );
    assert!(
        item.lease_until.unwrap() > queue.now(),
        "{backend}: renewal kept the claim alive beyond its original three-second lease"
    );
    assert_no_more_renewals(&queue, backend).await;
}

#[tokio::test]
async fn provider_panic_drains_a_contended_sqlite_heartbeat_before_propagating() {
    #[derive(Clone)]
    struct PanicsWhenSignalled {
        descriptor: ProviderDescriptor,
        entered: Arc<tokio::sync::Notify>,
        panic_now: Arc<tokio::sync::Notify>,
        panicked: Arc<tokio::sync::Notify>,
    }

    impl ModelProvider for PanicsWhenSignalled {
        fn descriptor(&self) -> &ProviderDescriptor {
            &self.descriptor
        }
    }

    #[async_trait]
    impl ChatProvider for PanicsWhenSignalled {
        async fn chat(&self, _request: ChatRequest) -> Result<ChatResponse, ModelError> {
            self.entered.notify_one();
            self.panic_now.notified().await;
            self.panicked.notify_one();
            panic!("provider bug during a pending heartbeat");
        }
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        let dir = tempfile::tempdir_in(std::env::var_os("CARGO_MANIFEST_DIR").unwrap()).unwrap();
        let path = dir.path().join("queue.sqlite");
        let queue = counted(Arc::new(
            SqliteQueue::open(&path)
                .unwrap()
                .with_clock(test_clock::clock()),
        ));
        let entered = Arc::new(tokio::sync::Notify::new());
        let panic_now = Arc::new(tokio::sync::Notify::new());
        let panicked = Arc::new(tokio::sync::Notify::new());
        let provider = QueuedChatProvider::new(
            PanicsWhenSignalled {
                descriptor: Loopback::new(unique_identity()).descriptor,
                entered: entered.clone(),
                panic_now: panic_now.clone(),
                panicked: panicked.clone(),
            },
            queue.clone(),
            "worker",
            leased(),
        )
        .with_spend_ledger(test_spend::ledger(), None);
        let call = tokio::spawn(async move { provider.chat(request("contended panic")).await });
        entered.notified().await;
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let mut conn = rusqlite::Connection::open(path).unwrap();
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            locked_tx.send(()).unwrap();
            let released = release_rx.recv_timeout(Duration::from_secs(3)).is_ok();
            tx.rollback().unwrap();
            released
        });
        locked_rx.await.unwrap();
        // The real lock holder is ready before virtual time reaches the heartbeat.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::time::resume();
        queue.heartbeat_entered.notified().await;
        panic_now.notify_one();
        panicked.notified().await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let panic_escaped_while_locked = call.is_finished();
        release_tx.send(()).unwrap();
        let err = call
            .await
            .expect_err("provider panic must reach the caller");
        assert!(
            holder.join().unwrap(),
            "lock was released only by the guard"
        );
        assert!(err.is_panic());
        assert_eq!(
            *err.into_panic().downcast::<&str>().unwrap(),
            "provider bug during a pending heartbeat"
        );
        assert!(
            !panic_escaped_while_locked,
            "provider panic escaped before its pending heartbeat was drained"
        );
    })
    .await
    .expect("contended provider panic test exceeded its bound");
}

pub(super) async fn a_slow_trace_write_keeps_the_lease_until_the_item_completes(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let cache = tempfile::tempdir().unwrap();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(100));
    let queue_id = raw.descriptor.queue_id();
    let receipts = Arc::new(InMemoryReceiptSink::default());
    // Two attempts per item: a reclaimed item would be claimed and paid for
    // again.
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            response_cache_dir: Some(cache.path().to_path_buf()),
            logical_retry_attempts: 2,
            retry_attempts: 2,
            ..leased()
        },
    )
    .with_receipt_sink(receipts.clone())
    .with_trace_sink(SlowFirstTrace::new(Duration::from_millis(4_000)));

    let call = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("traced")).await }
    });
    assert_eq!(
        reclaimable_after_the_lease(&queue, &queue_id).await,
        0,
        "{backend}: the lease expired while the trace was written"
    );
    let answer = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .unwrap_or_else(|_| panic!("{backend}: the call finishes"))
        .unwrap()
        .unwrap();
    assert_eq!(answer.text, "traced", "{backend}");
    let item = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.status, QueueStatus::Succeeded, "{backend}: {item:?}");
    assert_eq!(item.attempt, 1, "{backend}: {item:?}");

    let again = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("traced")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the identical request finishes"))
        .unwrap();
    assert_eq!(again.text, "traced", "{backend}");
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: no second provider call"
    );
}

pub(super) async fn a_slow_failure_receipt_keeps_the_lease_until_the_failure_is_recorded(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity())
        .slow(Duration::from_millis(100))
        .failing_first(vec![ModelError::Unavailable(
            symbiotic_core::DiagnosticCode::HttpUnavailable,
        )]);
    let queue_id = raw.descriptor.queue_id();
    let receipts = Arc::new(SlowFirstFailureReceipt {
        receipts: InMemoryReceiptSink::default(),
        delay: Duration::from_millis(4_000),
        slowed: std::sync::atomic::AtomicBool::new(false),
    });
    let provider = queued(raw.clone(), queue.clone(), leased()).with_receipt_sink(receipts.clone());

    let call = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("refused")).await }
    });
    assert_eq!(
        reclaimable_after_the_lease(&queue, &queue_id).await,
        0,
        "{backend}: the lease expired while the failure receipt was written"
    );
    let err = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .unwrap_or_else(|_| panic!("{backend}: the call finishes"))
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(err, ModelError::Unavailable(_)),
        "{backend}: {err:?}"
    );
    let item = queue
        .get_item(&queued_item(&receipts.receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.status, QueueStatus::Dead, "{backend}: {item:?}");
    assert_eq!(
        item.last_error_class,
        Some(symbiotic_core::FailureClass::Unavailable),
        "{backend}: {item:?}"
    );
    assert_eq!(
        item.last_error,
        Some(symbiotic_core::DiagnosticCode::HttpUnavailable),
        "{backend}: the provider's failure, not an expired lease"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn a_failed_trace_write_still_completes_the_item(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let cache = tempfile::tempdir().unwrap();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(1_200));
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            response_cache_dir: Some(cache.path().to_path_buf()),
            ..leased()
        },
    )
    .with_receipt_sink(receipts.clone())
    .with_trace_sink(Arc::new(BrokenTrace));

    let answer = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("untraced")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the call finishes"))
        .unwrap_or_else(|err| {
            panic!("{backend}: a trace failure is not the call's failure: {err}")
        });
    assert_eq!(
        diagnostics(&answer.trace.metadata),
        ["trace_write_failed"],
        "{backend}"
    );
    let item = settled(&queue, &queued_item(&receipts), Duration::from_secs(1)).await;
    assert_eq!(
        item.status,
        QueueStatus::Succeeded,
        "{backend}: the provider answered"
    );
    assert!(item.lease_owner.is_none(), "{backend}: {item:?}");
    assert_no_more_renewals(&queue, backend).await;

    // The answer was cached despite the trace failure, and a cache hit whose
    // trace fails is still an answer.
    let again = provider
        .chat(request("untraced"))
        .await
        .unwrap_or_else(|err| panic!("{backend}: {err}"));
    assert_eq!(again.text, "untraced", "{backend}");
    assert_eq!(
        diagnostics(&again.trace.metadata),
        ["trace_write_failed"],
        "{backend}"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");

    // Each receipt's metadata matches the response it stands for.
    let receipted = |status: ReceiptStatus| {
        receipts
            .receipts()
            .into_iter()
            .filter(|receipt| receipt.status == status)
            .map(|receipt| diagnostics(&receipt.metadata))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        receipted(ReceiptStatus::Succeeded),
        [["trace_write_failed"]],
        "{backend}"
    );
    assert_eq!(
        receipted(ReceiptStatus::CacheHit),
        [["trace_write_failed"]],
        "{backend}"
    );
}

pub(super) async fn a_failed_cooldown_write_refuses_retry_and_records_the_failure(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    failed_cooldown_is_terminal(backend, queue, 3).await;
}

pub(super) async fn a_failed_cooldown_write_stops_logical_chain_continuation(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    failed_cooldown_is_terminal(backend, queue, 1).await;
}

async fn failed_cooldown_is_terminal(
    backend: &str,
    queue: Arc<CountsRenewals>,
    retry_attempts: u32,
) {
    queue.fail_cooldown_writes.store(true, Ordering::SeqCst);
    let raw = Loopback::new(unique_identity())
        .slow(Duration::from_millis(100))
        .failing_first(vec![ModelError::Unavailable(
            symbiotic_core::DiagnosticCode::HttpUnavailable,
        )]);
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued_with_cache(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            retry_attempts,
            logical_retry_attempts: 3,
            budget_renewal_seconds: Some(0),
            ..config()
        },
    )
    .with_receipt_sink(receipts.clone());
    let (first, waiter) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            provider.chat(request("cooling")),
            provider.chat(request("cooling"))
        )
    })
    .await
    .unwrap_or_else(|_| panic!("{backend}: callers finish"));
    let errors = [first.unwrap_err(), waiter.unwrap_err()];
    let error = errors
        .iter()
        .find(|error| matches!(error, ModelError::Diagnostics { .. }))
        .expect("dispatching caller retains the provider failure");
    assert_eq!(
        error.code(),
        symbiotic_core::DiagnosticCode::HttpUnavailable,
        "{backend}: {error:?}"
    );
    assert_eq!(
        error.diagnostics(),
        [symbiotic_core::DiagnosticCode::QueueFailure]
    );
    assert_eq!(
        errors
            .iter()
            .filter(|error| matches!(error, ModelError::Queue(_)))
            .count(),
        1,
        "{backend}: the joined waiter sees the durable refusal: {errors:?}"
    );
    let item = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(item.status).unwrap(),
        json!("stopped"),
        "{backend}: {item:?}"
    );
    assert_eq!(
        item.last_error_class,
        Some(symbiotic_core::FailureClass::Queue),
        "{backend}: {item:?}"
    );
    assert!(
        item.lease_owner.is_none() && item.lease_until.is_none(),
        "{backend}: {item:?}"
    );
    assert!(
        queue
            .claim_item(&item.item_id, "later-worker", 60, None)
            .await
            .unwrap()
            .is_none()
    );
    // Recovering the limiter does not clear a durable refusal, even with immediate budget renewal.
    queue.fail_cooldown_writes.store(false, Ordering::SeqCst);
    assert!(matches!(
        provider.chat(request("cooling")).await,
        Err(ModelError::Queue(_))
    ));
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

/// The directory cache, whose first store blocks its thread for `delay`, as
/// a slow disk would.
struct SlowFirstStore {
    gate: Arc<BlockingGate>,
    inner: symbiotic_model::DirResponseCache,
    slowed: std::sync::atomic::AtomicBool,
}

impl ResponseCache for SlowFirstStore {
    fn load(&self, entry: &CacheEntry<'_>) -> Result<Option<Value>, ModelError> {
        self.inner.load(entry)
    }

    fn store(&self, entry: &CacheEntry<'_>, response: &Value) -> Result<(), ModelError> {
        if !self.slowed.swap(true, Ordering::SeqCst) {
            self.gate.wait();
        }
        self.inner.store(entry, response)
    }
}

pub(super) async fn a_slow_cache_write_keeps_the_lease_until_the_item_completes(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(BlockingGate::default());
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(100));
    let queue_id = raw.descriptor.queue_id();
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            logical_retry_attempts: 2,
            retry_attempts: 2,
            ..leased()
        },
    )
    .with_receipt_sink(receipts.clone())
    .with_response_cache(Arc::new(SlowFirstStore {
        gate: gate.clone(),
        inner: symbiotic_model::DirResponseCache::new(dir.path()),
        slowed: std::sync::atomic::AtomicBool::new(false),
    }));

    let call = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("stored")).await }
    });
    gate.entered.notified().await;
    advance_while_blocked(Duration::from_millis(3_500)).await;
    let reclaimed = queue.reclaim_expired_leases(&queue_id).await.unwrap();
    gate.release();
    assert_eq!(
        reclaimed, 0,
        "{backend}: the lease expired while the response was stored"
    );
    let answer = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .unwrap_or_else(|_| panic!("{backend}: the call finishes"))
        .unwrap()
        .unwrap();
    assert_eq!(answer.text, "stored", "{backend}");
    let item = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.status, QueueStatus::Succeeded, "{backend}: {item:?}");
    assert_eq!(item.attempt, 1, "{backend}: {item:?}");

    let again = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("stored")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the identical request finishes"))
        .unwrap();
    assert_eq!(again.text, "stored", "{backend}");
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: no second provider call"
    );
}

/// The directory cache, whose next read after `slow_next_read` is set
/// blocks its thread for `delay`.
struct SlowNextRead {
    gate: Arc<BlockingGate>,
    inner: symbiotic_model::DirResponseCache,
    slow_next_read: std::sync::atomic::AtomicBool,
}

impl ResponseCache for SlowNextRead {
    fn load(&self, entry: &CacheEntry<'_>) -> Result<Option<Value>, ModelError> {
        if self.slow_next_read.swap(false, Ordering::SeqCst) {
            self.gate.wait();
        }
        self.inner.load(entry)
    }

    fn store(&self, entry: &CacheEntry<'_>, response: &Value) -> Result<(), ModelError> {
        self.inner.store(entry, response)
    }
}

pub(super) async fn a_waiters_slow_cache_read_does_not_stall_lease_renewal(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(BlockingGate::default());
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(5_000));
    let queue_id = raw.descriptor.queue_id();
    let cache = Arc::new(SlowNextRead {
        gate: gate.clone(),
        inner: symbiotic_model::DirResponseCache::new(dir.path()),
        slow_next_read: std::sync::atomic::AtomicBool::new(false),
    });
    let provider = queued(raw.clone(), queue.clone(), leased()).with_response_cache(cache.clone());

    let first = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("read")).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    // An identical caller arrives while the first call holds the lease; its
    // first cache read takes 4 s.
    cache.slow_next_read.store(true, Ordering::SeqCst);
    let waiter = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("read")).await }
    });
    gate.entered.notified().await;
    advance_while_blocked(Duration::from_millis(3_500)).await;
    let reclaimed = queue.reclaim_expired_leases(&queue_id).await.unwrap();
    gate.release();
    assert_eq!(
        reclaimed, 0,
        "{backend}: the lease expired while a waiter read the cache"
    );
    // A waiter that reclaimed the expired lease would make the first call's
    // completion fail.
    for call in [first, waiter] {
        let answer = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .unwrap_or_else(|_| panic!("{backend}: the call finishes"))
            .unwrap()
            .unwrap_or_else(|err| panic!("{backend}: {err}"));
        assert_eq!(answer.text, "read", "{backend}");
    }
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: no second provider call"
    );
}
