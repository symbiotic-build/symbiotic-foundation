use super::*;

pub(super) async fn reconciliation_reopens_an_unknown_attempt_within_its_budget(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let mut raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    )]);
    raw.uncertain_failures = true;
    let spend = ObservedSpend::new(Duration::ZERO);
    let provider = queued_with_cache(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            logical_retry_attempts: 2,
            retry_attempts: 2,
            ..config()
        },
    )
    .with_spend_ledger(spend.clone(), None);
    provider.chat(request("reconciled")).await.unwrap_err();
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: unknown attempt is not retried automatically"
    );
    provider.chat(request("reconciled")).await.unwrap_err();
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: repeat requires evidence"
    );
    spend.release_last();
    assert_eq!(
        provider.chat(request("reconciled")).await.unwrap().text,
        "reconciled",
        "{backend}"
    );
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        2,
        "{backend}: remaining provider attempt becomes available after reconciliation"
    );
}

pub(super) async fn reconciliation_preserves_exhausted_attempt_limits(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let mut raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    )]);
    raw.uncertain_failures = true;
    let spend = ObservedSpend::new(Duration::ZERO);
    let provider =
        queued_with_cache(raw.clone(), queue, leased()).with_spend_ledger(spend.clone(), None);
    provider.chat(request("last attempt")).await.unwrap_err();
    spend.release_last();
    provider.chat(request("last attempt")).await.unwrap_err();
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: reconciliation is not a new attempt allowance"
    );
}

pub(super) async fn restored_account_allowance_reconsiders_refusals_without_spending_attempts(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let mut raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    )]);
    raw.uncertain_failures = true;
    let spend = ObservedSpend::new(Duration::ZERO);
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued_with_cache(
        raw.clone(),
        queue,
        ModelQueueConfig {
            provider_request_limit: Some(1),
            ..leased()
        },
    )
    .with_spend_ledger(spend.clone(), None)
    .with_receipt_sink(receipts.clone());
    provider
        .chat(request("holds account allowance"))
        .await
        .unwrap_err();
    for _ in 0..3 {
        let err = provider
            .chat(request("waiting for allowance"))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            symbiotic_core::DiagnosticCode::SpendBudgetExhausted,
            "{backend}: denied reservation consumes no provider attempt"
        );
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
    assert!(
        receipts
            .receipts()
            .iter()
            .filter(|r| r.status == ReceiptStatus::Queued)
            .all(|r| r.spend_receipt.is_none()),
        "{backend}: denied claims must not invent receipt references"
    );
    spend.release_last();
    assert_eq!(
        provider
            .chat(request("waiting for allowance"))
            .await
            .unwrap()
            .text,
        "waiting for allowance",
        "{backend}"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2, "{backend}");
}

pub(super) async fn a_joined_waiter_recovers_durable_output_from_every_queue_state(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    for bookkeeping_state in [0, 1, 2] {
        let queue = counted(queue.inner.clone());
        let receipts = Arc::new(InMemoryReceiptSink::default());
        queue.fail_completions.store(true, Ordering::SeqCst);
        queue
            .completion_state
            .store(bookkeeping_state, Ordering::SeqCst);
        let gate = Arc::new(tokio::sync::Notify::new());
        let mut raw = Loopback::new(unique_identity());
        raw.completion_gate = Some(gate.clone());
        // Without caching, the paid answer exists only in the canonical ledger.
        let provider = queued(
            raw.clone(),
            queue.clone(),
            ModelQueueConfig {
                max_in_flight: 2,
                retry_attempts: if bookkeeping_state == 1 { 1 } else { 2 },
                logical_retry_attempts: 2,
                ..config()
            },
        )
        .with_binding_identity(symbiotic_core::BindingIdentity::new(
            "tenant", "provider", "1", "account",
        ))
        .with_invocation("joined-waiter".into())
        .with_receipt_sink(receipts.clone());
        let first = tokio::spawn({
            let provider = provider.clone();
            async move { provider.chat(request("durable answer")).await }
        });
        while raw.calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let waiter = tokio::spawn({
            let provider = provider.clone();
            async move { provider.chat(request("durable answer")).await }
        });
        tokio::time::timeout(Duration::from_secs(2), queue.running_read.notified())
            .await
            .expect("waiter joined before durable completion");
        gate.notify_one();
        assert_eq!(
            first.await.unwrap().unwrap().text,
            "durable answer",
            "{backend}"
        );
        let item = queue
            .get_item(&queued_item(&receipts))
            .await
            .unwrap()
            .unwrap();
        let expected =
            [QueueStatus::Running, QueueStatus::Dead, QueueStatus::Failed][bookkeeping_state];
        assert_eq!(
            item.status, expected,
            "{backend}: interrupted queue bookkeeping"
        );
        let answer = tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap_or_else(|_| panic!("{backend}: waiter misses saved output under bookkeeping state {bookkeeping_state}")).unwrap().unwrap();
        assert_eq!(
            answer.text, "durable answer",
            "{backend}: state {bookkeeping_state}"
        );
        assert_eq!(
            raw.calls.load(Ordering::SeqCst),
            1,
            "{backend}: saved answer never redispatches"
        );
    }
}

pub(super) async fn uncertain_charge_cooldown_failure_is_visible_and_terminal(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    queue.fail_cooldown_writes.store(true, Ordering::SeqCst);
    let mut raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Unavailable(
        symbiotic_core::DiagnosticCode::HttpUnavailable,
    )]);
    raw.uncertain_failures = true;
    let spend = ObservedSpend::new(Duration::ZERO);
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued_with_cache(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            budget_renewal_seconds: Some(0),
            ..config()
        },
    )
    .with_spend_ledger(spend.clone(), None)
    .with_receipt_sink(receipts.clone());
    let err = provider
        .chat(request("uncertain cooldown"))
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        symbiotic_core::DiagnosticCode::HttpUnavailable,
        "{backend}: {err:?}"
    );
    assert_eq!(
        err.diagnostics(),
        [symbiotic_core::DiagnosticCode::QueueFailure]
    );
    let failed: Vec<_> = receipts
        .receipts()
        .into_iter()
        .filter(|r| r.status == ReceiptStatus::Failed)
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0].error,
        Some(symbiotic_core::DiagnosticCode::HttpUnavailable)
    );
    let item = queue
        .get_item(&queued_item(&receipts))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.status, QueueStatus::Stopped, "{backend}");
    assert_eq!(
        item.last_error_class,
        Some(symbiotic_core::FailureClass::Queue),
        "{backend}"
    );
    use symbiotic_model::SpendLedger;
    assert_eq!(
        spend
            .receipt(&spend.last_reference())
            .unwrap()
            .unwrap()
            .state,
        symbiotic_model::SpendState::Unknown,
        "{backend}: storage failure cannot release uncertain spend"
    );
    queue.fail_cooldown_writes.store(false, Ordering::SeqCst);
    spend.release_last();
    assert!(
        matches!(
            provider.chat(request("uncertain cooldown")).await,
            Err(ModelError::Queue(_))
        ),
        "{backend}: cooldown persistence refusal remains terminal after reconciliation"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn reconciliation_permits_an_explicit_budget_renewal(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let mut raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    )]);
    raw.uncertain_failures = true;
    let spend = ObservedSpend::new(Duration::ZERO);
    let provider = queued_with_cache(
        raw.clone(),
        queue,
        ModelQueueConfig {
            budget_renewal_seconds: Some(0),
            ..leased()
        },
    )
    .with_spend_ledger(spend.clone(), None);
    provider
        .chat(request("renew reconciled attempt"))
        .await
        .unwrap_err();
    provider
        .chat(request("renew reconciled attempt"))
        .await
        .unwrap_err();
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "{backend}: renewal cannot bypass unknown charge"
    );
    spend.release_last();
    assert_eq!(
        provider
            .chat(request("renew reconciled attempt"))
            .await
            .unwrap()
            .text,
        "renew reconciled attempt",
        "{backend}"
    );
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        2,
        "{backend}: reconciled attempt obeys explicit fresh budget policy"
    );
}

pub(super) async fn a_reclaimed_unknown_attempt_does_not_spend_a_second_attempt_on_refusal(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::ZERO);
    let policy = ModelQueueConfig {
        lease_seconds: 1,
        logical_retry_attempts: 2,
        retry_attempts: 2,
        ..config()
    };
    let crashing = QueuedChatProvider::new(
        PanicsMidCall {
            descriptor: raw.descriptor.clone(),
            delay: Duration::ZERO,
        },
        queue.clone(),
        "crashed-worker",
        policy.clone(),
    )
    .with_spend_ledger(spend.clone(), None)
    .with_response_cache(Arc::new(TextKeyedCache::default()));
    let crashed =
        tokio::spawn(async move { crashing.chat(request("lost accepted attempt")).await });
    assert!(crashed.await.unwrap_err().is_panic(), "{backend}");
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(
        queue
            .reclaim_expired_leases(&raw.descriptor.queue_id())
            .await
            .unwrap(),
        1,
        "{backend}: old attempt reclaimed"
    );
    let provider =
        queued_with_cache(raw.clone(), queue, policy).with_spend_ledger(spend.clone(), None);
    let err = provider
        .chat(request("lost accepted attempt"))
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        symbiotic_core::DiagnosticCode::SpendReconciliationRequired,
        "{backend}: reclaimed claim is refused without a new accepted attempt"
    );
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        0,
        "{backend}: unknown attempt never redispatches"
    );
    assert_eq!(spend.reservations.lock().unwrap().len(), 1, "{backend}");
    spend.release_last();
    assert_eq!(
        provider
            .chat(request("lost accepted attempt"))
            .await
            .unwrap()
            .text,
        "lost accepted attempt",
        "{backend}: reservation refusal preserves the second provider attempt"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
    assert_eq!(
        spend.reservations.lock().unwrap().len(),
        2,
        "{backend}: one crashed and one successful accepted attempt"
    );
}

pub(super) async fn settlement_failure_is_visible_retains_unknown_and_refuses_redispatch(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    use symbiotic_model::SpendLedger;
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::ZERO);
    spend.fail_settlement.store(true, Ordering::SeqCst);
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let provider = queued(raw.clone(), queue.clone(), config())
        .with_spend_ledger(spend.clone(), None)
        .with_receipt_sink(receipts.clone());
    let error = provider
        .chat(request("settlement fails"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ModelError::Queue(symbiotic_core::DiagnosticCode::SpendLedgerUnavailable)
        ),
        "{backend}: {error:?}"
    );
    let receipt = spend.receipt(&spend.last_reference()).unwrap().unwrap();
    assert_eq!(
        receipt.state,
        symbiotic_model::SpendState::Unknown,
        "{backend}"
    );
    assert!(receipt.output.is_none(), "{backend}");
    spend.fail_settlement.store(false, Ordering::SeqCst);
    assert!(
        provider.chat(request("settlement fails")).await.is_err(),
        "{backend}"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
    let item_id = receipts
        .receipts()
        .into_iter()
        .find_map(|r| r.item_id)
        .unwrap();
    assert_eq!(
        queue.get_item(&item_id).await.unwrap().unwrap().status,
        QueueStatus::Stopped,
        "{backend}"
    );
}

struct AbortAtRunning(Arc<CountsRenewals>);
#[async_trait]
impl symbiotic_model::QueueReceiptSink for AbortAtRunning {
    async fn record_receipt(&self, receipt: symbiotic_model::QueueReceipt) {
        if receipt.status == symbiotic_model::ReceiptStatus::Running
            && !self.0.fail_heartbeats.swap(true, Ordering::SeqCst)
        {
            tokio::time::sleep(Duration::from_millis(1_100)).await;
        }
    }
}
pub(super) async fn lease_loss_at_transport_boundary_preserves_unused_provider_attempts(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    for attempts in [1, 2] {
        queue.fail_heartbeats.store(false, Ordering::SeqCst);
        let raw = Loopback::new(unique_identity());
        let spend = ObservedSpend::new(Duration::ZERO);
        let policy = ModelQueueConfig {
            lease_seconds: 1,
            logical_retry_attempts: attempts,
            retry_attempts: attempts,
            ..leased()
        };
        let provider = queued(raw.clone(), queue.clone(), policy.clone())
            .with_spend_ledger(spend.clone(), None)
            .with_receipt_sink(Arc::new(AbortAtRunning(queue.clone())));
        provider
            .chat(request("aborted transport"))
            .await
            .unwrap_err();
        assert_eq!(raw.calls.load(Ordering::SeqCst), 0, "{backend}");
        use symbiotic_model::SpendLedger;
        assert!(
            spend
                .receipt(&spend.last_reference())
                .unwrap()
                .unwrap()
                .pre_dispatch_released
        );
        queue.fail_heartbeats.store(false, Ordering::SeqCst);
        // Retry without the aborting telemetry hook; runtime itself reclaims the lease.
        let provider = queued(raw.clone(), queue.clone(), policy).with_spend_ledger(spend, None);
        assert_eq!(
            provider
                .chat(request("aborted transport"))
                .await
                .unwrap()
                .text,
            "aborted transport",
            "{backend}: budget {attempts}"
        );
        assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
    }
}
