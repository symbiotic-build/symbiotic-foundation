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
