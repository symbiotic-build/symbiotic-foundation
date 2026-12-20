use super::*;

pub(super) async fn a_failed_trace_write_reaches_caller_and_receipt_keeps_provider_error(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    )]);
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(raw.clone(), queue, leased())
        .with_trace_sink(Arc::new(BrokenTrace))
        .with_receipt_sink(receipts.clone());

    let err = provider.chat(request("rejected")).await.unwrap_err();
    assert!(
        err.code() == symbiotic_core::DiagnosticCode::ProviderFailure
            && err.diagnostics() == [symbiotic_core::DiagnosticCode::StorageFailure],
        "{backend}: both failures must reach the caller: {err}"
    );
    assert!(
        receipts
            .receipts()
            .iter()
            .any(|receipt| receipt.status == ReceiptStatus::Failed
                && receipt.error == Some(symbiotic_core::DiagnosticCode::ProviderFailure))
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

pub(super) async fn a_failed_completion_still_returns_the_paid_answer(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    queue.fail_completions.store(true, Ordering::SeqCst);
    let raw = Loopback::new(unique_identity());
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(raw.clone(), queue.clone(), leased()).with_receipt_sink(receipts.clone());

    let answer = provider
        .chat(request("paid"))
        .await
        .unwrap_or_else(|err| panic!("{backend}: {err}"));
    assert_eq!(answer.text, "paid", "{backend}");
    assert_eq!(
        diagnostics(&answer.trace.metadata),
        ["queue_complete_failed"],
        "{backend}"
    );
    assert_eq!(succeeded_receipts(&receipts).len(), 1, "{backend}");
}

pub(super) async fn an_unusable_cache_directory_still_returns_the_paid_answer_and_its_usage(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    // A cache directory below a regular file cannot be created.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a-file");
    std::fs::write(&file, b"").unwrap();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(100));
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            response_cache_dir: Some(file.join("cache")),
            ..leased()
        },
    )
    .with_receipt_sink(receipts.clone());

    let answer = provider
        .chat(request("paid"))
        .await
        .unwrap_or_else(|err| panic!("{backend}: the paid answer is returned: {err}"));
    assert_eq!(answer.text, "paid", "{backend}");
    assert_eq!(
        diagnostics(&answer.trace.metadata),
        ["response_cache_write_failed"],
        "{backend}"
    );

    // Its usage is recorded once, and the receipt carries the diagnostic.
    let succeeded = succeeded_receipts(&receipts);
    assert_eq!(succeeded.len(), 1, "{backend}: {succeeded:?}");
    assert_eq!(
        succeeded[0]
            .usage
            .as_ref()
            .and_then(|usage| usage.input_tokens),
        Some(10),
        "{backend}"
    );
    assert_eq!(
        diagnostics(&succeeded[0].metadata),
        ["response_cache_write_failed"],
        "{backend}"
    );
    let item = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.status, QueueStatus::Succeeded, "{backend}: {item:?}");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

/// One request a minute with `burst` requests available at once: the
/// bucket barely refills during a test, so it counts what was charged.
fn slow_refill(burst: u64) -> ModelQueueConfig {
    ModelQueueConfig {
        requests_per_minute: Some(1),
        rate_burst_seconds: burst * 60,
        max_in_flight: 5,
        ..leased()
    }
}

pub(super) async fn a_retryable_errors_backoff_spends_no_rate_budget(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity())
        .slow(Duration::from_millis(20))
        .failing_first(vec![ModelError::Provider(
            symbiotic_core::DiagnosticCode::ProviderFailure,
        )]);
    // Three requests of budget: the failed attempt, its retry and one more.
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            retry_provider_errors: true,
            retry_base_delay_ms: 1_000,
            logical_retry_attempts: 3,
            retry_attempts: 3,
            ..slow_refill(3)
        },
    );

    // The retry waits a one-second backoff; polling through it is free.
    let answer = tokio::time::timeout(Duration::from_secs(5), provider.chat(request("retried")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the backoff spent the rate budget"))
        .unwrap();
    assert_eq!(answer.text, "retried", "{backend}");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2, "{backend}");

    tokio::time::timeout(Duration::from_secs(2), provider.chat(request("third")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the third request's budget was spent"))
        .unwrap();
    // Three provider attempts spent the three requests of budget.
    let fourth =
        tokio::time::timeout(Duration::from_secs(1), provider.chat(request("fourth"))).await;
    assert!(fourth.is_err(), "{backend}: the budget is spent");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 3, "{backend}");
}

pub(super) async fn identical_concurrent_requests_spend_rate_budget_once_per_attempt(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let cache = tempfile::tempdir().unwrap();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(300));
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            response_cache_dir: Some(cache.path().to_path_buf()),
            ..slow_refill(2)
        },
    );

    let identical: Vec<_> = (0..5)
        .map(|_| {
            let provider = provider.clone();
            tokio::spawn(async move { provider.chat(request("same")).await })
        })
        .collect();
    for call in identical {
        let answer = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .unwrap_or_else(|_| panic!("{backend}: waiting on a duplicate spent the budget"))
            .unwrap()
            .unwrap();
        assert_eq!(answer.text, "same", "{backend}");
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");

    // One attempt spent one request of budget: one more request runs now,
    // the next waits for the refill.
    tokio::time::timeout(Duration::from_secs(2), provider.chat(request("other")))
        .await
        .unwrap_or_else(|_| panic!("{backend}: the second request's budget was spent"))
        .unwrap();
    let third = tokio::time::timeout(Duration::from_secs(1), provider.chat(request("third"))).await;
    assert!(third.is_err(), "{backend}: the budget is spent");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2, "{backend}");
}

/// Provider start times of `count` distinct requests sent at once, relative
/// to the first.
async fn start_offsets(
    raw: &Loopback,
    provider: &QueuedChatProvider<Loopback>,
    texts: Vec<String>,
) -> Vec<Duration> {
    let calls: Vec<_> = texts
        .into_iter()
        .map(|text| {
            let provider = provider.clone();
            tokio::spawn(async move { provider.chat(request(&text)).await })
        })
        .collect();
    for call in calls {
        tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("paced, not stuck")
            .unwrap()
            .unwrap();
    }
    let mut starts = raw.starts.lock().unwrap().clone();
    starts.sort();
    starts.iter().map(|start| *start - starts[0]).collect()
}

pub(super) async fn a_request_limit_admits_its_burst_then_paces(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(10));
    // 60 requests a minute, three seconds of it at once.
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            requests_per_minute: Some(60),
            rate_burst_seconds: 3,
            max_in_flight: 5,
            ..leased()
        },
    );
    let offsets = start_offsets(
        &raw,
        &provider,
        (0..5).map(|idx| format!("request {idx}")).collect(),
    )
    .await;
    assert!(
        offsets[2] < Duration::from_millis(300),
        "{backend}: {offsets:?}"
    );
    assert!(
        offsets[3] >= Duration::from_millis(900),
        "{backend}: {offsets:?}"
    );
    assert!(
        offsets[4] >= Duration::from_millis(1_900),
        "{backend}: {offsets:?}"
    );
    assert!(
        offsets[4] < Duration::from_millis(3_500),
        "{backend}: {offsets:?}"
    );
}

pub(super) async fn an_input_unit_limit_paces_large_requests(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(10));
    // Ten input units a second, two seconds of it at once: one 20-unit
    // request (80 characters) runs now, the next two seconds later.
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            input_units_per_minute: Some(600),
            rate_burst_seconds: 2,
            max_in_flight: 5,
            ..leased()
        },
    );
    let offsets = start_offsets(
        &raw,
        &provider,
        (0..2)
            .map(|idx| format!("{idx}{}", "x".repeat(79)))
            .collect(),
    )
    .await;
    assert!(
        offsets[1] >= Duration::from_millis(1_900),
        "{backend}: {offsets:?}"
    );
    assert!(
        offsets[1] < Duration::from_millis(3_500),
        "{backend}: {offsets:?}"
    );
}

pub(super) async fn a_duplicate_waiting_for_rate_budget_takes_the_answer_at_once(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let cache = tempfile::tempdir().unwrap();
    let raw = Loopback::new(unique_identity()).slow(Duration::from_millis(300));
    // One request of budget, refilled once a minute: the first call spends
    // it, and the duplicates must not wait for the refill.
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            response_cache_dir: Some(cache.path().to_path_buf()),
            ..slow_refill(1)
        },
    );

    let started = Instant::now();
    let identical: Vec<_> = (0..5)
        .map(|_| {
            let provider = provider.clone();
            tokio::spawn(async move { provider.chat(request("same")).await })
        })
        .collect();
    for call in identical {
        let answer = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .unwrap_or_else(|_| panic!("{backend}: a duplicate waited for rate budget"))
            .unwrap()
            .unwrap();
        assert_eq!(answer.text, "same", "{backend}");
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{backend}: {:?}",
        started.elapsed()
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");

    // The one request of budget went to the one provider call.
    let other = tokio::time::timeout(Duration::from_secs(1), provider.chat(request("other"))).await;
    assert!(other.is_err(), "{backend}: the budget is spent");
}

pub(super) async fn a_running_receipt_counts_the_whole_rate_budget_wait(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity());
    let receipts = Arc::new(InMemoryReceiptSink::default());
    // One request a second, none in reserve: the second call waits about a
    // second for budget, in several slices.
    let provider = queued(
        raw.clone(),
        queue,
        ModelQueueConfig {
            requests_per_minute: Some(60),
            ..leased()
        },
    )
    .with_receipt_sink(receipts.clone());
    provider.chat(request("first")).await.unwrap();
    provider.chat(request("second")).await.unwrap();

    let running: Vec<_> = receipts
        .receipts()
        .into_iter()
        .filter(|receipt| receipt.status == ReceiptStatus::Running)
        .collect();
    assert_eq!(running.len(), 2, "{backend}");
    let throttled = running[1].throttle_wait_ms.unwrap_or_default();
    assert!(
        throttled >= 800,
        "{backend}: the second attempt's receipt reports {throttled} ms of throttle"
    );
    let queued_ms = running[1].queue_wait_ms.unwrap_or(u64::MAX);
    assert!(
        queued_ms < 500,
        "{backend}: the wait is throttle, not queue wait: {queued_ms} ms"
    );
}
