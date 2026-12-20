use super::*;

#[tokio::test]
async fn refused_explicit_replay_returns_parallel_completed_answer_and_receipt() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let queue = Arc::new(memory_queue());
        let receipts = Arc::new(InMemoryReceiptSink::default());
        let mut spend = ObservedSpend::new(Duration::ZERO);
        let ledger = spend.inner.clone();
        let reserve_reached = Arc::new(tokio::sync::Notify::new());
        let (resume, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        let reached = reserve_reached.clone();
        Arc::get_mut(&mut spend).unwrap().before_explicit_reserve = Some(Box::new(move || {
            reached.notify_one();
            wait.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(2))
                .expect("parallel replay must finish before reservation resumes");
        }));
        let credential_owner = |generation| {
            Arc::new(symbiotic_model::OpenAiCompatibleChatProvider::new(
                "loopback",
                "synthetic",
                "http://127.0.0.1:1",
                format!("synthetic-generation-{generation}"),
            ))
        };
        let mut first_raw = Loopback::new(unique_identity());
        first_raw.credential = Some(credential_owner(1));
        let mut second_raw = first_raw.clone();
        second_raw.credential = Some(credential_owner(2));
        let configure = |raw, ledger| {
            QueuedChatProvider::new(
                raw,
                queue.clone(),
                "worker",
                ModelQueueConfig {
                    max_in_flight: 2,
                    ..config()
                },
            )
            .with_spend_ledger(ledger, None)
            .with_binding_identity(symbiotic_core::BindingIdentity::new(
                "tenant", "provider", "1", "account",
            ))
            .with_invocation("reservation-race".into())
            .with_receipt_sink(receipts.clone())
        };
        let first_provider = configure(first_raw.clone(), ledger);
        let second_provider = configure(second_raw, spend);
        let second =
            tokio::spawn(async move { second_provider.chat(request("durable answer")).await });
        reserve_reached.notified().await;
        // B's post-claim lookup has returned no answer. A now completes
        // before B's atomic reservation checks the same invocation.
        let original = first_provider
            .chat(request("durable answer"))
            .await
            .unwrap();
        resume.send(()).unwrap();
        let recovered = second.await.unwrap().unwrap();
        assert_eq!(recovered.text, original.text);
        assert_eq!(first_raw.calls.load(Ordering::SeqCst), 1);

        let succeeded: Vec<_> = receipts
            .receipts()
            .into_iter()
            .filter(|r| r.status == ReceiptStatus::Succeeded)
            .collect();
        assert_eq!(succeeded.len(), 2);
        assert!(succeeded[0].spend_receipt.is_some());
        assert_eq!(succeeded[1].spend_receipt, succeeded[0].spend_receipt);
        assert_ne!(succeeded[0].item_id, succeeded[1].item_id);
        for receipt in succeeded {
            let item = queue
                .get_item(&receipt.item_id.unwrap())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(item.status, QueueStatus::Succeeded);
            assert!(item.lease_until.is_none());
        }
    })
    .await
    .expect("reservation-race regression must finish within three seconds");
}

pub(super) async fn post_claim_recovery_errors_release_capacity_without_changing_accounting(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    use symbiotic_core::DiagnosticCode;
    use symbiotic_model::SpendLedger;

    for error in [
        DiagnosticCode::InvocationCompleted,
        DiagnosticCode::SpendLedgerUnavailable,
    ] {
        let spend = ObservedSpend::new(Duration::ZERO);
        let receipts = Arc::new(InMemoryReceiptSink::default());
        let completion = Arc::new(tokio::sync::Notify::new());
        let mut first_raw = Loopback::new(unique_identity());
        let credential_owner = || {
            Arc::new(symbiotic_model::OpenAiCompatibleChatProvider::new(
                "loopback",
                "synthetic",
                "http://127.0.0.1:1",
                TraceId::new().0.to_string(),
            ))
        };
        first_raw.credential = Some(credential_owner());
        first_raw.completion_gate = Some(completion.clone());
        let mut second_raw = first_raw.clone();
        second_raw.credential = Some(credential_owner());
        let policy = ModelQueueConfig {
            max_in_flight: 2,
            ..config()
        };
        let configure = |raw| {
            queued(raw, queue.clone(), policy.clone())
                .with_spend_ledger(spend.clone(), None)
                .with_binding_identity(symbiotic_core::BindingIdentity::new(
                    "tenant", "provider", "1", "account",
                ))
                .with_invocation("overlapping-repeat".into())
                .with_receipt_sink(receipts.clone())
        };
        let first_provider = configure(first_raw.clone());
        let second_provider = configure(second_raw);
        let first =
            tokio::spawn(async move { first_provider.chat(request("durable answer")).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while first_raw.calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // B passes all pre-claim recovery checks while A is still running.
        // Pause after B's actual backend claim, before its recovery check.
        queue.pause_claim.store(true, Ordering::SeqCst);
        let second =
            tokio::spawn(async move { second_provider.chat(request("durable answer")).await });
        tokio::time::timeout(Duration::from_secs(5), queue.claim_reached.notified())
            .await
            .unwrap();
        let queued_receipts: Vec<_> = receipts
            .receipts()
            .into_iter()
            .filter(|r| r.status == ReceiptStatus::Queued)
            .collect();
        assert_eq!(queued_receipts.len(), 2, "{backend}");
        let second_item = queued_receipts[1].item_id.as_ref().unwrap();
        assert_ne!(queued_receipts[0].item_id.as_ref().unwrap(), second_item);
        assert_eq!(
            queue.get_item(second_item).await.unwrap().unwrap().status,
            QueueStatus::Running,
            "{backend}"
        );

        completion.notify_one();
        let response = first.await.unwrap().unwrap();
        assert_eq!(response.text, "durable answer");
        let reference = receipts
            .receipts()
            .into_iter()
            .find(|r| r.status == ReceiptStatus::Succeeded)
            .unwrap()
            .spend_receipt
            .unwrap();
        let paid = spend.receipt(&reference).unwrap().unwrap();
        spend
            .discard_recovery(&paid.reservation.account, &paid.reservation.invocation)
            .unwrap();
        let accounting = serde_json::to_value(spend.receipt(&reference).unwrap().unwrap()).unwrap();
        assert_eq!(paid.state, symbiotic_model::SpendState::Settled);
        assert_eq!(paid.attempts_used, 1);
        assert!(paid.output.is_some());
        if error == DiagnosticCode::SpendLedgerUnavailable {
            spend.fail_invocations.store(true, Ordering::SeqCst);
        }
        queue.resume_claim.notify_one();
        let err = tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code(), error, "{backend}");
        let terminal = queue.get_item(second_item).await.unwrap().unwrap();
        assert_eq!(
            terminal.status,
            QueueStatus::Stopped,
            "{backend}: {error:?}"
        );
        assert_eq!(terminal.last_error, Some(error));
        assert!(terminal.lease_until.is_none());
        assert_eq!(first_raw.calls.load(Ordering::SeqCst), 1, "{backend}");
        assert_eq!(
            serde_json::to_value(spend.receipt(&reference).unwrap().unwrap()).unwrap(),
            accounting,
            "{backend}: B must not release or change A's accounting"
        );

        // A cap of one admits immediately only if neither A nor B is Running.
        let probe = queue
            .enqueue(EnqueueRequest {
                queue_id: first_raw.descriptor.queue_id(),
                kind: "chat".into(),
                payload: json!({}),
                idempotency_key: None,
                run_after: None,
                max_attempts: Some(1),
                force: false,
            })
            .await
            .unwrap();
        assert!(
            queue
                .claim_item(&probe.item.item_id, "capacity-probe", 60, Some(1))
                .await
                .unwrap()
                .is_some(),
            "{backend}: account capacity must be free before lease expiry"
        );
        queue
            .complete(&probe.item.item_id, "capacity-probe")
            .await
            .unwrap();
    }
}

pub(super) async fn a_slow_reservation_renews_its_lease_before_dispatch(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::from_millis(1_400));
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            lease_seconds: 1,
            ..leased()
        },
    )
    .with_spend_ledger(spend.clone(), None);
    let call = tokio::spawn(async move { provider.chat(request("slow accounting")).await });
    let gate = spend.gate.as_ref().unwrap();
    gate.entered.notified().await;
    advance_while_blocked(Duration::from_millis(1_400)).await;
    gate.release();
    call.await.unwrap().unwrap();
    assert!(
        queue.renewals() > 0,
        "{backend}: reservation must renew even on a current-thread executor"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn lease_loss_during_reservation_refuses_dispatch(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    queue.fail_heartbeats.store(true, Ordering::SeqCst);
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::from_millis(1_400));
    let provider = queued(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            lease_seconds: 1,
            ..leased()
        },
    )
    .with_spend_ledger(spend.clone(), None);
    let call_provider = provider.clone();
    let call =
        tokio::spawn(async move { call_provider.chat(request("lost reservation lease")).await });
    let gate = spend.gate.as_ref().unwrap();
    gate.entered.notified().await;
    advance_while_blocked(Duration::from_millis(1_400)).await;
    gate.release();
    let result = call.await.unwrap();
    assert!(
        matches!(result, Err(ModelError::Queue(_))),
        "{backend}: {result:?}"
    );
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        0,
        "{backend}: lost ownership refuses pre-dispatch transport"
    );
    use symbiotic_model::SpendLedger;
    assert_eq!(
        spend
            .receipt(&spend.last_reference())
            .unwrap()
            .unwrap()
            .state,
        symbiotic_model::SpendState::Released,
        "{backend}: no transport incurred a charge"
    );
    queue.fail_heartbeats.store(false, Ordering::SeqCst);
    // Reservation finished beyond the real lease: reclaim must preserve the attempt.
    queue
        .reclaim_expired_leases(&raw.descriptor.queue_id())
        .await
        .unwrap();
    assert_eq!(
        provider
            .chat(request("lost reservation lease"))
            .await
            .unwrap()
            .text,
        "lost reservation lease",
        "{backend}"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn a_reservation_storage_failure_preserves_the_last_provider_attempt(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::ZERO);
    spend.fail_reservations.store(true, Ordering::SeqCst);
    let provider =
        queued_with_cache(raw.clone(), queue, leased()).with_spend_ledger(spend.clone(), None);
    for _ in 0..2 {
        let err = provider
            .chat(request("storage recovers"))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            symbiotic_core::DiagnosticCode::SpendLedgerUnavailable,
            "{backend}"
        );
        assert_eq!(raw.calls.load(Ordering::SeqCst), 0, "{backend}");
        assert!(spend.reservations.lock().unwrap().is_empty());
    }
    spend.fail_reservations.store(false, Ordering::SeqCst);
    assert_eq!(
        provider
            .chat(request("storage recovers"))
            .await
            .unwrap()
            .text,
        "storage recovers",
        "{backend}"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn a_crash_before_reservation_preserves_the_last_provider_attempt(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::ZERO);
    spend.panic_reservation.store(true, Ordering::SeqCst);
    let provider = queued_with_cache(
        raw.clone(),
        queue.clone(),
        ModelQueueConfig {
            lease_seconds: 1,
            ..leased()
        },
    )
    .with_spend_ledger(spend.clone(), None);
    let crashed = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(request("crashed before accounting")).await }
    });
    assert!(crashed.await.unwrap_err().is_panic(), "{backend}");
    assert_eq!(raw.calls.load(Ordering::SeqCst), 0);
    assert!(spend.reservations.lock().unwrap().is_empty());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    queue
        .reclaim_expired_leases(&raw.descriptor.queue_id())
        .await
        .unwrap();
    spend.panic_reservation.store(false, Ordering::SeqCst);
    assert_eq!(
        provider
            .chat(request("crashed before accounting"))
            .await
            .unwrap()
            .text,
        "crashed before accounting",
        "{backend}"
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
}

pub(super) async fn a_heartbeat_failure_before_transport_preserves_the_last_provider_attempt(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    // Both ownership checks: immediately after reserve and after Running telemetry.
    for heartbeat in [1, 2] {
        let queue = counted(queue.inner.clone());
        queue.fail_heartbeat_at.store(heartbeat, Ordering::SeqCst);
        let raw = Loopback::new(unique_identity());
        let spend = ObservedSpend::new(Duration::ZERO);
        let provider = queued_with_cache(
            raw.clone(),
            queue,
            ModelQueueConfig {
                lease_seconds: 1,
                ..leased()
            },
        )
        .with_spend_ledger(spend.clone(), None);
        let input = format!("heartbeat {heartbeat}");
        provider.chat(request(&input)).await.unwrap_err();
        assert_eq!(raw.calls.load(Ordering::SeqCst), 0, "{backend}");
        // On the old implementation this expires into Dead at the final claim.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let answer = tokio::time::timeout(Duration::from_secs(3), provider.chat(request(&input)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer.text, input, "{backend}");
        assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}");
    }
}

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

/// Advertise a custom backend identity at enqueue or only after claiming.
struct ReferenceIds {
    inner: MemoryQueue,
    reference_id: QueueItemId,
    original_id: Mutex<Option<QueueItemId>>,
    refusal: Mutex<Option<Failure>>,
    advertise_at_enqueue: bool,
    fail_settlement: bool,
    prior_attempts: u32,
}

impl ReferenceIds {
    fn new(id: String, advertise_at_enqueue: bool, fail_settlement: bool) -> Self {
        Self {
            inner: memory_queue(),
            reference_id: QueueItemId(id),
            original_id: Mutex::new(None),
            refusal: Mutex::new(None),
            advertise_at_enqueue,
            fail_settlement,
            prior_attempts: 0,
        }
    }

    fn stored_id(&self, item_id: &QueueItemId) -> QueueItemId {
        if *item_id == self.reference_id {
            self.original_id.lock().unwrap().clone().unwrap()
        } else {
            item_id.clone()
        }
    }
}

#[async_trait]
impl QueueBackend for ReferenceIds {
    async fn enqueue(&self, request: EnqueueRequest) -> Result<EnqueueOutcome, QueueError> {
        let mut outcome = self.inner.enqueue(request).await?;
        if self.prior_attempts > 0 {
            // Seed failed attempts through the real backend, with deadlines already
            // elapsed so only the target provider attempt needs to run.
            for _ in 0..self.prior_attempts {
                self.inner
                    .claim_item(&outcome.item.item_id, "fixture", 60, Some(1))
                    .await?
                    .expect("prior attempt is ready");
                self.inner
                    .fail_with(
                        &outcome.item.item_id,
                        "fixture",
                        Failure {
                            error: symbiotic_core::DiagnosticCode::HttpUnavailable,
                            error_class: Some(symbiotic_core::FailureClass::Provider),
                            run_after: Some(Utc::now() - chrono::Duration::seconds(1)),
                        },
                    )
                    .await?;
            }
            outcome.item = self.inner.get_item(&outcome.item.item_id).await?.unwrap();
        }
        *self.original_id.lock().unwrap() = Some(outcome.item.item_id.clone());
        if self.advertise_at_enqueue {
            outcome.item.item_id = self.reference_id.clone();
        }
        Ok(outcome)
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
        let mut item = self
            .inner
            .claim_item(
                &self.stored_id(item_id),
                worker_id,
                lease_seconds,
                max_in_flight,
            )
            .await?;
        if let Some(item) = &mut item {
            item.item_id = self.reference_id.clone();
        }
        Ok(item)
    }

    async fn get_item(&self, item_id: &QueueItemId) -> Result<Option<QueueItem>, QueueError> {
        let mut item = self.inner.get_item(&self.stored_id(item_id)).await?;
        if self.advertise_at_enqueue
            && let Some(item) = &mut item
        {
            item.item_id = self.reference_id.clone();
        }
        Ok(item)
    }
    async fn heartbeat(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        lease_seconds: u64,
    ) -> Result<(), QueueError> {
        self.inner
            .heartbeat(&self.stored_id(item_id), worker_id, lease_seconds)
            .await
    }
    async fn complete(&self, item_id: &QueueItemId, worker_id: &str) -> Result<(), QueueError> {
        self.inner
            .complete(&self.stored_id(item_id), worker_id)
            .await
    }
    async fn fail(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        error: symbiotic_core::DiagnosticCode,
        retry_after_seconds: Option<u64>,
    ) -> Result<FailOutcome, QueueError> {
        self.inner
            .fail(
                &self.stored_id(item_id),
                worker_id,
                error,
                retry_after_seconds,
            )
            .await
    }
    async fn fail_with(
        &self,
        item_id: &QueueItemId,
        worker_id: &str,
        failure: Failure,
    ) -> Result<FailOutcome, QueueError> {
        *self.refusal.lock().unwrap() = Some(failure.clone());
        if self.fail_settlement {
            return Err(QueueError::Storage(
                symbiotic_core::DiagnosticCode::StorageFailure,
            ));
        }
        self.inner
            .fail_with(&self.stored_id(item_id), worker_id, failure)
            .await
    }
    async fn reclaim_expired_leases(&self, queue_id: &QueueId) -> Result<usize, QueueError> {
        self.inner.reclaim_expired_leases(queue_id).await
    }
}

#[tokio::test]
async fn queued_retry_deadlines_preserve_pre_extraction_delays() {
    use symbiotic_core::DiagnosticCode;
    use symbiotic_model::{SpendLedger, SpendReceiptRef, SpendReservation, SpendState};

    // Apply the pre-extraction policy (90d3c27, lib.rs:6290-6337) to
    // item-a and the serialized request("retry compatibility"). Its request
    // hash differs from that private test's literal "same-request-shape".
    // Preserve attempts 1, 2 and 7 with a 1 000 ms base and 0..=20 s jitter.
    let mut scenarios = Vec::new();
    for (error, expected) in [
        (
            ModelError::RateLimited(DiagnosticCode::HttpRateLimited),
            &[(1, 6_000), (2, 20_000), (7, 46_000)][..],
        ),
        (
            ModelError::Unavailable(DiagnosticCode::HttpUnavailable),
            &[(1, 16_000), (2, 5_000), (7, 49_000)][..],
        ),
        (
            ModelError::Provider(DiagnosticCode::ProviderFailure),
            &[(1, 17_000), (2, 21_000), (7, 45_000)][..],
        ),
        (
            // Bare timeouts have uncertain spend and do not retry. This
            // synthetic HTTP failure carries the fixture's known-zero charge.
            ModelError::Http {
                primary: Box::new(ModelError::Timeout(DiagnosticCode::HttpTimeout)),
                status: 408,
                retry_after_seconds: None,
            },
            &[(1, 14_000)][..],
        ),
    ] {
        for &(attempt, expected_ms) in expected {
            for wrapped in [false, true] {
                let error = if wrapped {
                    ModelError::Diagnostics {
                        primary: Box::new(ModelError::Http {
                            primary: Box::new(error.clone()),
                            status: 503,
                            retry_after_seconds: None,
                        }),
                        secondary: vec![DiagnosticCode::StorageFailure],
                    }
                } else {
                    error.clone()
                };
                scenarios.push(async move {
                    let mut backend = ReferenceIds::new("item-a".into(), true, false);
                    backend.prior_attempts = attempt - 1;
                    let backend = Arc::new(backend);
                    let raw = Loopback::new(unique_identity()).failing_first(vec![error]);
                    let spend = ObservedSpend::new(Duration::ZERO);
                    // Match the queued runtime's implicit invocation identity.
                    let input = request("retry compatibility");
                    let request_hash = symbiotic_model::configuration_revision(&input).unwrap().0;
                    let mut descriptor = raw.descriptor().clone();
                    descriptor.metadata =
                        json!({"configuration": descriptor.metadata, "binding": null});
                    let binding = symbiotic_model::configuration_revision(&(
                        "chat",
                        &descriptor,
                        Option::<symbiotic_core::BindingIdentity>::None,
                        &request_hash,
                    ))
                    .unwrap()
                    .0;
                    for prior in 1..attempt {
                        let reference =
                            SpendReceiptRef::new(format!("runtime:item-a:{prior}")).unwrap();
                        assert!(
                            spend
                                .reserve(&SpendReservation {
                                    reference: reference.clone(),
                                    account: descriptor.queue_id().0,
                                    invocation: binding.clone(),
                                    binding: binding.clone(),
                                    request_limit: None,
                                })
                                .unwrap()
                        );
                        // A known-zero provider failure still consumes an attempt.
                        spend
                            .finish(&reference, SpendState::Released, None, None, None)
                            .unwrap();
                    }
                    let provider = QueuedChatProvider::new(
                        raw.clone(),
                        backend.clone(),
                        "worker",
                        ModelQueueConfig {
                            logical_retry_attempts: attempt,
                            retry_attempts: attempt,
                            retry_base_delay_ms: 1_000,
                            retry_jitter_seconds: 20,
                            retry_provider_errors: true,
                            ..config()
                        },
                    )
                    .with_spend_ledger(spend, None);
                    let before = Utc::now();
                    let started = Instant::now();
                    provider
                        .chat(request("retry compatibility"))
                        .await
                        .unwrap_err();
                    let after = Utc::now();
                    // Bound the target failure from its provider start.
                    let last_start = *raw.starts.lock().unwrap().last().unwrap();
                    let before = before
                        + chrono::Duration::from_std(last_start.duration_since(started)).unwrap();
                    let item = backend
                        .get_item(&QueueItemId("item-a".into()))
                        .await
                        .unwrap()
                        .unwrap();
                    let delay = chrono::Duration::milliseconds(expected_ms);
                    assert_eq!(item.attempt, attempt, "wrapped={wrapped}: {item:?}");
                    assert_eq!(
                        item.status,
                        QueueStatus::Dead,
                        "attempt={attempt}, expected {expected_ms} ms, wrapped={wrapped}: {item:?}"
                    );
                    assert!(
                        (before + delay..=after + delay).contains(&item.run_after),
                        "attempt={attempt}, expected {expected_ms} ms, wrapped={wrapped}: {before} <= start <= {after}, deadline={}",
                        item.run_after,
                    );
                });
            }
        }
    }
    futures::future::join_all(scenarios).await;
}

#[tokio::test]
async fn receipt_ref_item_ids_are_bounded_at_enqueue_for_every_attempt() {
    // Reserve the runtime prefix, separator and all ten u32 attempt digits.
    let max_item_bytes = 256 - "runtime:".len() - 1 - u32::MAX.to_string().len();
    for id in [
        "a".repeat(max_item_bytes + 1),
        "é".repeat(max_item_bytes / 2 + 1),
    ] {
        let backend = Arc::new(ReferenceIds::new(id, true, false));
        let raw = Loopback::new(unique_identity());
        let error = queued(raw.clone(), backend.clone(), config())
            .chat(request("overlong enqueue identity"))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::SpendReceiptRefTooLong)
            ),
            "{error:?}"
        );
        let original = backend.original_id.lock().unwrap().clone().unwrap();
        let item = backend.inner.get_item(&original).await.unwrap().unwrap();
        assert_eq!(item.status, QueueStatus::Pending);
        assert_eq!(item.attempt, 0, "refuse before claiming");
        assert_eq!(raw.calls.load(Ordering::SeqCst), 0);
    }
    let backend = Arc::new(ReferenceIds::new("a".repeat(max_item_bytes), true, false));
    let raw = Loopback::new(unique_identity());
    queued(raw.clone(), backend, config())
        .chat(request("largest permitted identity"))
        .await
        .unwrap();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn receipt_ref_failure_after_claim_releases_lease_and_records_refusal() {
    let backend = Arc::new(ReferenceIds::new("a".repeat(256), false, false));
    let raw = Loopback::new(unique_identity());
    let spend = ObservedSpend::new(Duration::ZERO);
    let error = queued(raw.clone(), backend.clone(), config())
        .with_spend_ledger(spend.clone(), None)
        .chat(request("overlong claimed identity"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::SpendReceiptRefTooLong)
        ),
        "{error:?}"
    );
    let original = backend.original_id.lock().unwrap().clone().unwrap();
    let item = backend.inner.get_item(&original).await.unwrap().unwrap();
    assert_eq!(item.status, QueueStatus::Stopped);
    assert_eq!(
        item.last_error,
        Some(symbiotic_core::DiagnosticCode::SpendReceiptRefTooLong)
    );
    assert_eq!(
        item.last_error_class,
        Some(symbiotic_core::FailureClass::InvalidRequest)
    );
    assert!(item.lease_owner.is_none());
    assert!(item.lease_until.is_none());
    assert_eq!(raw.calls.load(Ordering::SeqCst), 0);
    assert!(spend.reservations.lock().unwrap().is_empty());
}

#[tokio::test]
async fn receipt_ref_failure_after_claim_propagates_settlement_error() {
    let backend = Arc::new(ReferenceIds::new("a".repeat(256), false, true));
    let raw = Loopback::new(unique_identity());
    let error = queued(raw.clone(), backend.clone(), config())
        .chat(request("refused settlement"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure)
        ),
        "{error:?}"
    );
    assert_eq!(
        backend.refusal.lock().unwrap().as_ref().unwrap().error,
        symbiotic_core::DiagnosticCode::SpendReceiptRefTooLong
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn trial_provider_and_trace_failures_visible_without_receipts() {
    let raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    )]);
    let provider =
        queued(raw, Arc::new(memory_queue()), config()).with_trace_sink(Arc::new(BrokenTrace));
    let error = provider.chat(request("both failures")).await.unwrap_err();
    assert!(matches!(&error, ModelError::Diagnostics { primary, .. }
        if matches!(primary.as_ref(), ModelError::Provider(symbiotic_core::DiagnosticCode::ProviderFailure))));
    assert_eq!(
        error.diagnostics(),
        [symbiotic_core::DiagnosticCode::StorageFailure]
    );
}

struct TrialJob {
    calls: Arc<AtomicUsize>,
    payload: Vec<u8>,
    renewals: AtomicUsize,
    recovered: Arc<tokio::sync::Notify>,
    finished: std::sync::atomic::AtomicBool,
}

struct AdmissionJob {
    payload: Vec<u8>,
    admitting: std::sync::atomic::AtomicBool,
    renewed: (Mutex<bool>, std::sync::Condvar),
    finished: std::sync::atomic::AtomicBool,
}
impl symbiotic_model::ModelJob for AdmissionJob {
    fn recover(&self, _: &symbiotic_model::SpendReservation) -> Result<bool, ModelError> {
        Ok(false)
    }
    fn claim(
        &self,
        _: &symbiotic_model::SpendReservation,
        _: u32,
    ) -> Result<Option<Vec<u8>>, ModelError> {
        Ok(Some(self.payload.clone()))
    }
    fn admit_request(&self, _: Option<String>) -> Result<(), ModelError> {
        self.admitting.store(true, Ordering::SeqCst);
        let (renewed, _) = self
            .renewed
            .1
            .wait_timeout_while(
                self.renewed.0.lock().unwrap(),
                Duration::from_secs(1),
                |renewed| !*renewed,
            )
            .unwrap();
        if *renewed {
            Ok(())
        } else {
            Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::QueueFailure,
            ))
        }
    }
    fn heartbeat(&self) -> Result<bool, ModelError> {
        if self.admitting.load(Ordering::SeqCst) {
            *self.renewed.0.lock().unwrap() = true;
            self.renewed.1.notify_one();
        }
        Ok(false)
    }
    fn finish(
        &self,
        state: symbiotic_model::SpendState,
        _: Option<UsageTrace>,
        _: Option<Value>,
        failure: Option<symbiotic_core::DiagnosticCode>,
        _: bool,
    ) -> Result<(), ModelError> {
        assert_eq!(state, symbiotic_model::SpendState::Settled);
        assert!(failure.is_none());
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn release(&self) -> Result<(), ModelError> {
        panic!("live admission must proceed")
    }
    fn refuse(&self, _: symbiotic_core::DiagnosticCode) -> Result<(), ModelError> {
        panic!("valid request")
    }
    fn eligible(&self) -> Result<bool, ModelError> {
        Ok(true)
    }
    fn can_retry(&self, _: u32) -> Result<bool, ModelError> {
        Ok(false)
    }
    fn attempt(&self) -> Result<u32, ModelError> {
        Ok(1)
    }
    fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(10)
    }
}

#[tokio::test]
async fn request_admission_renews_job_lease_before_transport() {
    let raw = Loopback::new(unique_identity());
    let input = request("renew during admission");
    let job = Arc::new(AdmissionJob {
        payload: serde_json::to_vec(&input).unwrap(),
        admitting: std::sync::atomic::AtomicBool::new(false),
        renewed: (Mutex::new(false), std::sync::Condvar::new()),
        finished: std::sync::atomic::AtomicBool::new(false),
    });
    let provider = queued(raw.clone(), Arc::new(memory_queue()), config())
        .with_admission(ModelAdmission::new())
        .with_binding_identity(symbiotic_core::BindingIdentity::new(
            "tenant", "provider", "1", "account",
        ))
        .with_invocation("admission-heartbeat".into())
        .with_job_owner(job.clone());
    tokio::time::timeout(Duration::from_secs(2), provider.chat(input))
        .await
        .expect("bounded admission")
        .expect("renewed admission sends");
    assert!(*job.renewed.0.lock().unwrap());
    assert!(job.finished.load(Ordering::SeqCst));
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

impl symbiotic_model::ModelJob for TrialJob {
    fn recover(&self, _: &symbiotic_model::SpendReservation) -> Result<bool, ModelError> {
        Ok(false)
    }
    fn claim(
        &self,
        _: &symbiotic_model::SpendReservation,
        _: u32,
    ) -> Result<Option<Vec<u8>>, ModelError> {
        Ok(Some(self.payload.clone()))
    }
    fn heartbeat(&self) -> Result<bool, ModelError> {
        if self.calls.load(Ordering::SeqCst) == 0 {
            return Ok(false);
        }
        match self.renewals.fetch_add(1, Ordering::SeqCst) {
            0 => Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::SpendLedgerUnavailable,
            )),
            1 => {
                self.recovered.notify_one();
                Ok(false)
            }
            _ => Ok(false),
        }
    }
    fn finish(
        &self,
        state: symbiotic_model::SpendState,
        _: Option<UsageTrace>,
        _: Option<Value>,
        failure: Option<symbiotic_core::DiagnosticCode>,
        _: bool,
    ) -> Result<(), ModelError> {
        assert_eq!(state, symbiotic_model::SpendState::Unknown);
        assert_eq!(
            failure,
            Some(symbiotic_core::DiagnosticCode::ProviderFailure)
        );
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn release(&self) -> Result<(), ModelError> {
        panic!("dispatched attempt must settle")
    }
    fn refuse(&self, _: symbiotic_core::DiagnosticCode) -> Result<(), ModelError> {
        panic!("valid request")
    }
    fn eligible(&self) -> Result<bool, ModelError> {
        Ok(true)
    }
    fn can_retry(&self, _: u32) -> Result<bool, ModelError> {
        Ok(false)
    }
    fn attempt(&self) -> Result<u32, ModelError> {
        Ok(1)
    }
    fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(1)
    }
}

#[tokio::test]
async fn trial_heartbeat_provider_and_trace_failures_all_visible() {
    let recovered = Arc::new(tokio::sync::Notify::new());
    let mut raw = Loopback::new(unique_identity()).failing_first(vec![ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    )]);
    raw.uncertain_failures = true;
    raw.completion_gate = Some(recovered.clone());
    let input = request("three failures");
    let job = Arc::new(TrialJob {
        calls: raw.calls.clone(),
        payload: serde_json::to_vec(&input).unwrap(),
        renewals: AtomicUsize::new(0),
        recovered,
        finished: std::sync::atomic::AtomicBool::new(false),
    });
    let provider = queued(raw, Arc::new(memory_queue()), config())
        .with_admission(ModelAdmission::new())
        .with_binding_identity(symbiotic_core::BindingIdentity::new(
            "tenant", "provider", "1", "account",
        ))
        .with_invocation("trial-heartbeat".into())
        .with_job_owner(job.clone())
        .with_trace_sink(Arc::new(BrokenTrace));
    let error = tokio::time::timeout(Duration::from_secs(5), provider.chat(input))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        job.finished.load(Ordering::SeqCst),
        "{error:?}; renewals={}",
        job.renewals.load(Ordering::SeqCst)
    );
    assert!(job.renewals.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        error.code(),
        symbiotic_core::DiagnosticCode::ProviderFailure
    );
    assert_eq!(
        error.diagnostics(),
        [
            symbiotic_core::DiagnosticCode::StorageFailure,
            symbiotic_core::DiagnosticCode::SpendLedgerUnavailable
        ]
    );
}

pub(super) async fn close_storage_failures_preserve_provider_error(
    backend: &str,
    queue: Arc<CountsRenewals>,
) {
    use symbiotic_core::DiagnosticCode;
    use symbiotic_model::{SpendLedger, SpendState};
    for fault in [
        "dead-read",
        "continuation",
        "transition",
        "cooldown",
        "release",
        "cooldown-and-transition",
        "release-and-transition",
    ] {
        for retryable in [false, true] {
            let continuing = matches!(fault, "dead-read" | "continuation");
            if continuing && !retryable {
                continue;
            }
            queue
                .fail_dead_reads
                .store(fault == "dead-read", Ordering::SeqCst);
            queue
                .fail_replacements
                .store(fault == "continuation", Ordering::SeqCst);
            queue
                .fail_transitions
                .store(fault.contains("transition"), Ordering::SeqCst);
            queue
                .fail_cooldown_writes
                .store(fault.contains("cooldown"), Ordering::SeqCst);
            let spend = ObservedSpend::new(Duration::ZERO);
            spend
                .fail_releases
                .store(fault.contains("release"), Ordering::SeqCst);
            let primary = if retryable || fault.contains("cooldown") {
                ModelError::Unavailable(DiagnosticCode::HttpUnavailable)
            } else {
                ModelError::Provider(DiagnosticCode::ProviderFailure)
            };
            let mut raw = Loopback::new(unique_identity()).failing_first(vec![primary.clone()]);
            raw.uncertain_failures = !retryable && fault.contains("cooldown");
            let receipts = Arc::new(InMemoryReceiptSink::default());
            let provider = queued_with_cache(
                raw.clone(),
                queue.clone(),
                ModelQueueConfig {
                    retry_attempts: if continuing { 1 } else { 3 },
                    ..config()
                },
            )
            .with_spend_ledger(spend.clone(), None)
            .with_receipt_sink(receipts.clone());
            let error = provider
                .chat(request("storage after provider failure"))
                .await
                .unwrap_err();
            assert_eq!(
                error.code(),
                primary.code(),
                "{backend}: {fault}, retryable={retryable}: {error:?}"
            );
            let ModelError::Diagnostics {
                primary: preserved, ..
            } = &error
            else {
                panic!("provider error lost diagnostics: {error:?}");
            };
            assert_eq!(
                std::mem::discriminant(preserved.as_ref()),
                std::mem::discriminant(&primary)
            );
            queue.fail_dead_reads.store(false, Ordering::SeqCst);
            queue.fail_replacements.store(false, Ordering::SeqCst);
            let expected = if fault.contains("release") {
                DiagnosticCode::SpendLedgerUnavailable
            } else {
                DiagnosticCode::QueueFailure
            };
            let count = if fault.contains("-and-") { 2 } else { 1 };
            assert_eq!(
                error.diagnostics(),
                &[expected, DiagnosticCode::QueueFailure][..count],
                "{backend}: {fault}"
            );
            let failed: Vec<_> = receipts
                .receipts()
                .into_iter()
                .filter(|r| r.status == ReceiptStatus::Failed)
                .collect();
            assert_eq!(failed.len(), 1, "{backend}: {fault}");
            assert_eq!(failed[0].error, Some(primary.code()));
            let receipt = spend.receipt(&spend.last_reference()).unwrap().unwrap();
            assert_eq!(
                receipt.state,
                if fault.contains("release") || raw.uncertain_failures {
                    SpendState::Unknown
                } else {
                    SpendState::Released
                },
                "{backend}: {fault}"
            );
            let item = queue
                .get_item(&queued_item(&receipts))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                item.status,
                if fault.contains("transition") {
                    QueueStatus::Running
                } else if continuing {
                    QueueStatus::Dead
                } else {
                    QueueStatus::Stopped
                },
                "{backend}: {fault}"
            );
            if !fault.contains("transition") && !continuing {
                queue.fail_cooldown_writes.store(false, Ordering::SeqCst);
                spend.fail_releases.store(false, Ordering::SeqCst);
                spend.release_last();
                assert!(
                    provider
                        .chat(request("storage after provider failure"))
                        .await
                        .is_err()
                );
            }
            assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "{backend}: {fault}");
        }
    }
}

#[tokio::test]
async fn regression_keyless_runtime_discards_raw_before_cache_and_recovery() {
    tokio::time::timeout(Duration::from_secs(3), async {
        for explicit in [false, true] {
            let mut raw = Loopback::new(unique_identity());
            raw.raw_response = Some(json!({"reasoning_content":"PRIVATE_REASONING"}));
            let cache = Arc::new(TextKeyedCache::default());
            let receipts = Arc::new(InMemoryReceiptSink::default());
            let spend = test_spend::ledger();
            let mut provider = queued(raw.clone(), Arc::new(memory_queue()), config())
                .with_spend_ledger(spend.clone(), None)
                .with_response_cache(cache.clone())
                .with_receipt_sink(receipts.clone())
                .with_binding_identity(symbiotic_core::BindingIdentity::new(
                    "tenant", "provider", "1", "account",
                ));
            if explicit {
                provider = provider.with_invocation("raw-disposal".into());
            }
            let response = provider.chat(request("OK")).await.unwrap();
            assert_eq!(response.text, "OK");
            assert!(response.raw_provider_response.is_none());
            let saved = if explicit {
                let reference = receipts
                    .receipts()
                    .into_iter()
                    .find_map(|r| r.spend_receipt)
                    .unwrap();
                spend
                    .receipt(&reference)
                    .unwrap()
                    .unwrap()
                    .recovery
                    .unwrap()
            } else {
                cache.entries.lock().unwrap().get("OK").cloned().unwrap()
            };
            assert_eq!(saved["text"], "OK");
            assert!(saved["raw_provider_response"].is_null());
            assert!(!saved.to_string().contains("PRIVATE_REASONING"));
            let replay = provider.chat(request("OK")).await.unwrap();
            assert_eq!(replay.text, "OK");
            assert!(replay.raw_provider_response.is_none());
            assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
        }
    })
    .await
    .expect("runtime raw disposal must finish within three seconds");
}
