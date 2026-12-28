use super::*;

#[tokio::test]
async fn execution_timeout_returns_receipt_without_telemetry_and_lookup_survives_restart() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).failing(ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    ));
    let calls = raw.calls.clone();
    let identity = binding(raw.clone()).identity.unwrap();
    let error = runtime
        .execute_chat(
            binding(raw)
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Off),
            "explicit-timeout-invocation",
            request("uncertain transport"),
        )
        .await
        .unwrap_err();
    assert!(matches!(error.source, ModelError::Timeout(_)));
    let status = error.attempt.unwrap().unwrap();
    assert_eq!(status.state, symbiotic_ai_runtime::SpendState::Unknown);
    assert!(!status.output_available);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop(runtime);

    let restarted = persistent(dir.path());
    assert_eq!(
        restarted
            .invocation_status(&identity, None, "explicit-timeout-invocation")
            .unwrap()
            .unwrap(),
        status
    );
    assert!(
        restarted
            .spend_receipt(&status.reference)
            .unwrap()
            .is_some()
    );
    let other_account =
        symbiotic_ai_runtime::BindingIdentity::new("other-tenant", "provider", "1", "account");
    assert!(
        restarted
            .invocation_status(&other_account, None, "explicit-timeout-invocation")
            .unwrap()
            .is_none()
    );
    restarted
        .reconcile_spend(
            &status.reference,
            symbiotic_ai_runtime::SpendState::Released,
            None,
        )
        .unwrap();
    assert_eq!(
        restarted
            .invocation_status(&identity, None, "explicit-timeout-invocation")
            .unwrap()
            .unwrap()
            .state,
        symbiotic_ai_runtime::SpendState::Released
    );
}

#[tokio::test]
async fn execution_success_returns_durable_receipt_and_same_invocation_recovers_output() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let calls = raw.calls.clone();
    let configured = binding(raw)
        .with_policy(policy())
        .with_response_cache(ResponseCacheMode::Off);
    let first = runtime
        .execute_chat(
            configured.clone(),
            "explicit-success",
            request("paid output"),
        )
        .await
        .unwrap();
    let status = first.attempt.unwrap().unwrap();
    assert!(status.output_available);
    // Loopback reports no usage: a successful output never fabricates zero charge.
    assert_eq!(status.state, symbiotic_ai_runtime::SpendState::Unknown);
    drop(runtime);
    let restarted = persistent(dir.path());
    let recovered = restarted
        .execute_chat(configured, "explicit-success", request("paid output"))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&recovered.output).unwrap(),
        serde_json::to_value(&first.output).unwrap()
    );
    assert_eq!(recovered.attempt.unwrap().unwrap(), status);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execution_distinct_explicit_invocations_do_not_share_an_accepted_attempt() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let calls = raw.calls.clone();
    let configured = binding(raw)
        .with_policy(policy())
        .with_response_cache(ResponseCacheMode::Off);
    let first = runtime
        .execute_chat(
            configured.clone(),
            "first-invocation",
            request("same input"),
        )
        .await
        .unwrap();
    let second = runtime
        .execute_chat(configured, "second-invocation", request("same input"))
        .await
        .unwrap();
    assert_ne!(
        first.attempt.unwrap().unwrap().reference,
        second.attempt.unwrap().unwrap().reference
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn execution_reusing_explicit_invocation_with_changed_inputs_is_refused() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let calls = raw.calls.clone();
    let configured = binding(raw).with_policy(policy());
    runtime
        .execute_chat(
            configured.clone(),
            "fixed-invocation",
            request("accepted input"),
        )
        .await
        .unwrap();
    // Prime a valid cache entry for the changed input under another invocation.
    runtime
        .execute_chat(
            configured.clone(),
            "cache-primer",
            request("different input"),
        )
        .await
        .unwrap();
    let error = runtime
        .execute_chat(configured, "fixed-invocation", request("different input"))
        .await
        .unwrap_err();
    assert!(matches!(
        error.source,
        ModelError::Queue(symbiotic_core::DiagnosticCode::SpendReconciliationRequired)
    ));
    assert!(error.attempt.unwrap().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn execution_known_zero_failure_returns_released_attempt_receipt() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).failing(ModelError::Auth(
        symbiotic_core::DiagnosticCode::InvalidConfiguration,
    ));
    let identity = binding(raw.clone()).identity.unwrap();
    let error = runtime
        .execute_chat(
            binding(raw)
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Off),
            "known-zero-invocation",
            request("refused before transport"),
        )
        .await
        .unwrap_err();
    let status = error.attempt.unwrap().unwrap();
    assert_eq!(status.state, symbiotic_ai_runtime::SpendState::Released);
    assert!(!status.output_available);
    assert_eq!(
        runtime
            .invocation_status(&identity, None, "known-zero-invocation")
            .unwrap()
            .unwrap(),
        status
    );
}

struct ReconcileAndReserveOnFailure {
    ledger: Arc<symbiotic_ai_runtime::spend::SqliteSpendLedger>,
    newer_reference: symbiotic_ai_runtime::SpendReceiptRef,
}

#[async_trait]
impl symbiotic_ai_runtime::QueueReceiptSink for ReconcileAndReserveOnFailure {
    async fn record_receipt(&self, receipt: symbiotic_ai_runtime::QueueReceipt) {
        if receipt.status != ReceiptStatus::Failed {
            return;
        }
        let ledger = self.ledger.clone();
        let newer_reference = self.newer_reference.clone();
        tokio::task::spawn_blocking(move || {
            use symbiotic_ai_runtime::{SpendLedger, SpendState};
            let reference = receipt.spend_receipt.unwrap();
            let old = ledger.receipt(&reference).unwrap().unwrap();
            ledger
                .finish(&reference, SpendState::Released, None, None, None)
                .unwrap();
            let mut newer = old.reservation;
            newer.reference = newer_reference;
            assert!(ledger.reserve(&newer).unwrap());
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn execution_error_keeps_its_exact_receipt_when_a_new_attempt_is_accepted_before_return() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).failing(ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    ));
    let identity = binding(raw.clone()).identity.unwrap();
    let newer_reference =
        symbiotic_ai_runtime::SpendReceiptRef::new("newer-accepted-attempt").unwrap();
    let sink = Arc::new(ReconcileAndReserveOnFailure {
        ledger: Arc::new(
            symbiotic_ai_runtime::spend::SqliteSpendLedger::open(
                &dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE),
            )
            .unwrap(),
        ),
        newer_reference: newer_reference.clone(),
    });
    let error = runtime
        .execute_chat(
            binding(raw)
                .with_policy(ModelQueueConfig {
                    logical_retry_attempts: 2,
                    ..policy()
                })
                .with_receipt_sink(sink)
                .with_response_cache(ResponseCacheMode::Off),
            "racing-invocation",
            request("original attempt"),
        )
        .await
        .unwrap_err();
    assert!(matches!(error.source, ModelError::Timeout(_)));
    let exact = error.attempt.unwrap().unwrap();
    assert_ne!(exact.reference, newer_reference);
    assert_eq!(exact.state, symbiotic_ai_runtime::SpendState::Released);
    let latest = runtime
        .invocation_status(&identity, None, "racing-invocation")
        .unwrap()
        .unwrap();
    assert_eq!(latest.reference, newer_reference);
    assert_eq!(latest.state, symbiotic_ai_runtime::SpendState::Unknown);
}

#[tokio::test]
async fn execution_explicit_invocations_are_isolated_by_binding_inside_a_shared_account() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let calls = raw.calls.clone();
    let sharing = symbiotic_ai_runtime::AccountSharingKey("explicit-shared-account".into());
    let identities = [
        symbiotic_ai_runtime::BindingIdentity::new("tenant-a", "provider-a", "1", "account"),
        symbiotic_ai_runtime::BindingIdentity::new("tenant-b", "provider-a", "1", "account"),
        symbiotic_ai_runtime::BindingIdentity::new("tenant-a", "provider-b", "1", "account"),
        symbiotic_ai_runtime::BindingIdentity::new("tenant-a", "provider-a", "2", "account"),
    ];
    let mut statuses = Vec::new();
    for identity in &identities {
        let result = runtime
            .execute_chat(
                ModelBinding::new(raw.clone())
                    .with_identity(identity.clone())
                    .with_account_sharing(sharing.clone())
                    .with_policy(policy())
                    .with_response_cache(ResponseCacheMode::Off),
                "same-caller-invocation",
                request("same input"),
            )
            .await
            .unwrap();
        let status = result.attempt.unwrap().unwrap();
        assert!(
            statuses.iter().all(
                |old: &symbiotic_ai_runtime::ExecutionAttemptStatus| old.reference
                    != status.reference
            )
        );
        statuses.push(status);
    }
    assert_eq!(calls.load(Ordering::SeqCst), identities.len());
    for (identity, status) in identities.iter().zip(statuses) {
        assert_eq!(
            runtime
                .invocation_status(identity, Some(&sharing), "same-caller-invocation")
                .unwrap()
                .unwrap(),
            status
        );
    }
}

#[tokio::test]
async fn execution_explicit_invocations_bypass_cache_and_recover_their_own_output_after_restart() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let configured = binding(raw.clone()).with_policy(policy());
    let primer = runtime
        .chat(configured.clone())
        .unwrap()
        .chat(request("X"))
        .await
        .unwrap();
    let selected = runtime
        .execute_chat(configured.clone(), "cached-invocation", request("X"))
        .await
        .unwrap();
    assert_eq!(
        selected.output.trace.cache.response_cache,
        symbiotic_trace::CacheStatus::NotApplicable
    );
    assert_ne!(
        selected.attempt.unwrap().unwrap().reference,
        serde_json::from_value::<symbiotic_ai_runtime::SpendReceiptRef>(
            primer.trace.metadata["spend_receipt"].clone()
        )
        .unwrap()
    );
    let identity = configured.identity.as_ref().unwrap();
    assert!(
        runtime
            .invocation_status(identity, None, "cached-invocation")
            .unwrap()
            .unwrap()
            .output_available
    );
    let error = runtime
        .execute_chat(configured.clone(), "cached-invocation", request("Y"))
        .await
        .unwrap_err();
    assert!(matches!(
        error.source,
        ModelError::Queue(symbiotic_core::DiagnosticCode::SpendReconciliationRequired)
    ));
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);
    // Evict the optional response cache while retaining this invocation's answer.
    DirResponseCache::new(dir.path().join(symbiotic_ai_runtime::RESPONSES_DIR))
        .purge(|_| true)
        .unwrap();
    drop(runtime);
    let restarted = persistent(dir.path());
    let recovered = restarted
        .execute_chat(configured, "cached-invocation", request("X"))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(recovered.output).unwrap(),
        serde_json::to_value(selected.output).unwrap()
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    assert_eq!(
        conn.query_row("SELECT used FROM spend_accounts", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM spend_receipts", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn spend_credential_rotation_cannot_bypass_an_unknown_timeout() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let mut original = Loopback::new(unique_identity()).slow(Duration::from_secs(2));
    original.credential = Some(Arc::new(
        symbiotic_ai_runtime::model::OpenAiCompatibleChatProvider::new(
            "loopback",
            "synthetic",
            "http://localhost",
            KEY_A,
        ),
    ));
    let mut rotated = original.clone().slow(Duration::ZERO);
    rotated.credential = Some(Arc::new(
        symbiotic_ai_runtime::model::OpenAiCompatibleChatProvider::new(
            "loopback",
            "synthetic",
            "http://localhost",
            KEY_B,
        ),
    ));
    let configure = |raw| {
        binding(raw)
            .with_policy(ModelQueueConfig {
                request_timeout_seconds: Some(1),
                ..policy()
            })
            .with_response_cache(ResponseCacheMode::Off)
    };
    let first = runtime.chat(configure(original.clone())).unwrap();
    assert!(matches!(
        first.chat(request("rotation timeout")).await,
        Err(ModelError::Timeout(_))
    ));
    let second = runtime.chat(configure(rotated)).unwrap();
    let error = second.chat(request("rotation timeout")).await.unwrap_err();
    assert!(
        matches!(
            error,
            ModelError::Queue(symbiotic_core::DiagnosticCode::SpendReconciliationRequired)
        ),
        "{error:?}"
    );
    assert_eq!(original.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execution_reconciled_invocation_retries_despite_a_warm_cache() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let mut raw = Loopback::new(unique_identity()).failing(ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    ));
    let configured = binding(raw.clone()).with_policy(ModelQueueConfig {
        logical_retry_attempts: 2,
        retry_attempts: 2,
        ..policy()
    });
    let error = runtime
        .execute_chat(configured.clone(), "A", request("X"))
        .await
        .unwrap_err();
    let first = error.attempt.unwrap().unwrap();
    runtime
        .reconcile_spend(
            &first.reference,
            symbiotic_ai_runtime::SpendState::Released,
            None,
        )
        .unwrap();
    raw.fail = None;
    let configured = binding(raw.clone()).with_policy(ModelQueueConfig {
        logical_retry_attempts: 2,
        retry_attempts: 2,
        ..policy()
    });
    // An implicit invocation warms the cache for exactly the same binding and input.
    runtime
        .chat(configured.clone())
        .unwrap()
        .chat(request("X"))
        .await
        .unwrap();
    let retried = runtime
        .execute_chat(configured, "A", request("X"))
        .await
        .unwrap();
    assert_ne!(retried.attempt.unwrap().unwrap().reference, first.reference);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 3);
}

struct RefuseCacheAccess;
impl symbiotic_ai_runtime::ResponseCache for RefuseCacheAccess {
    fn load(
        &self,
        _: &symbiotic_ai_runtime::model::CacheEntry<'_>,
    ) -> Result<Option<serde_json::Value>, ModelError> {
        panic!("explicit invocations must never read result cache");
    }
    fn store(
        &self,
        _: &symbiotic_ai_runtime::model::CacheEntry<'_>,
        _: &serde_json::Value,
    ) -> Result<(), ModelError> {
        panic!("explicit invocations must never write result cache");
    }
}

#[tokio::test]
async fn execution_with_invocation_never_accesses_custom_result_cache() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let configured = binding(raw.clone())
        .with_policy(policy())
        .with_invocation("A")
        .with_response_cache(ResponseCacheMode::Custom(Arc::new(RefuseCacheAccess)));
    let first = runtime
        .chat(configured.clone())
        .unwrap()
        .chat(request("X"))
        .await
        .unwrap();
    let recovered = runtime
        .chat(configured)
        .unwrap()
        .chat(request("X"))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(first).unwrap(),
        serde_json::to_value(recovered).unwrap()
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execution_changed_inputs_after_release_reports_no_accepted_attempt() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).failing(ModelError::Auth(
        symbiotic_core::DiagnosticCode::InvalidConfiguration,
    ));
    let configured = binding(raw.clone()).with_policy(policy());
    let first = runtime
        .execute_chat(configured.clone(), "A", request("X"))
        .await
        .unwrap_err();
    assert_eq!(
        first.attempt.unwrap().unwrap().state,
        symbiotic_ai_runtime::SpendState::Released
    );
    let refused = runtime
        .execute_chat(configured, "A", request("Y"))
        .await
        .unwrap_err();
    assert_eq!(
        refused.source.code(),
        symbiotic_core::DiagnosticCode::SpendReconciliationRequired
    );
    assert!(refused.attempt.unwrap().is_none());
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fdn_idle_runtime_deletes_expired_recovery_without_reopening() {
    let dir = private_tempdir();
    let runtime = Runtime::open(RuntimeConfig {
        clock: test_clock::clock(),
        state_dir: Some(dir.path().to_path_buf()),
        retention: Duration::from_secs(2),
        maintenance_interval: Duration::from_millis(100),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let raw = Loopback::new(unique_identity());
    runtime
        .execute_chat(
            binding(raw.clone()).with_policy(policy()),
            "idle-expiry",
            request("private"),
        )
        .await
        .unwrap();
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    let payload_count = || {
        conn.query_row(
            "SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL OR recovery_expires_at IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(payload_count(), 1);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::time::resume();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while payload_count() != 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(payload_count(), 0);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM spend_receipts", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn fdn_idle_maintenance_failure_remains_visible_after_success() {
    let dir = private_tempdir();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(dir.path().to_path_buf()),
        retention: Duration::from_secs(60),
        maintenance_interval: Duration::from_millis(10),
        ..RuntimeConfig::default()
    })
    .unwrap();
    runtime
        .execute_chat(
            binding(Loopback::new(unique_identity())).with_policy(policy()),
            "failure",
            request("private"),
        )
        .await
        .unwrap();
    assert!(runtime.last_maintenance_error().is_none());
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_expiry BEFORE UPDATE OF recovery ON spend_receipts WHEN NEW.recovery IS NULL BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;
        UPDATE spend_receipts SET recovery_expires_at='2000-01-01T00:00:00+00:00';").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while runtime.last_maintenance_error().is_none() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        runtime.last_maintenance_error().unwrap().code(),
        symbiotic_core::DiagnosticCode::SpendLedgerUnavailable
    );
    let payload_count = || {
        conn.query_row(
            "SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(payload_count(), 1);
    conn.execute_batch("DROP TRIGGER refuse_expiry;").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while payload_count() != 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(payload_count(), 0);
    assert_eq!(
        runtime.last_maintenance_error().unwrap().code(),
        symbiotic_core::DiagnosticCode::SpendLedgerUnavailable
    );
}

#[tokio::test]
async fn fdn_maintenance_lives_while_a_provider_survives_every_runtime() {
    let dir = private_tempdir();
    let runtime = Runtime::open(RuntimeConfig {
        clock: test_clock::clock(),
        state_dir: Some(dir.path().to_path_buf()),
        retention: Duration::from_secs(1),
        maintenance_interval: Duration::from_millis(100),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let retained = runtime.clone();
    let provider = runtime
        .chat(
            binding(Loopback::new(unique_identity()))
                .with_policy(policy())
                .with_invocation("lifetime"),
        )
        .unwrap();
    drop(runtime);
    drop(retained);
    provider.chat(request("private")).await.unwrap();
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    let payload_count = || {
        conn.query_row(
            "SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while payload_count() != 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(payload_count(), 0);
    drop(provider);
}

#[test]
fn fdn_zero_maintenance_interval_is_refused() {
    assert!(matches!(
        Runtime::open(RuntimeConfig {
            maintenance_interval: Duration::ZERO,
            ..RuntimeConfig::default()
        }),
        Err(ModelError::InvalidRequest(
            symbiotic_core::DiagnosticCode::InvalidConfiguration
        ))
    ));
    assert_eq!(
        RuntimeConfig::default().maintenance_interval,
        Duration::from_secs(60)
    );
    assert!(
        Runtime::in_memory()
            .unwrap()
            .last_maintenance_error()
            .is_none()
    );
}

#[tokio::test]
async fn fdn_saved_answer_expires_at_retention_without_reopening() {
    let dir = private_tempdir();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(dir.path().to_path_buf()),
        retention: Duration::ZERO,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let raw = Loopback::new(unique_identity());
    let configured = binding(raw.clone()).with_policy(policy());
    runtime
        .execute_chat(configured.clone(), "expiry", request("private"))
        .await
        .unwrap();
    let error = runtime
        .execute_chat(configured.clone(), "expiry", request("private"))
        .await
        .unwrap_err();
    assert_eq!(
        error.source.code(),
        symbiotic_core::DiagnosticCode::InvocationCompleted
    );
    assert!(!error.attempt.unwrap().unwrap().output_available);
    let identity = configured.identity.as_ref().unwrap();
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_status_writes BEFORE UPDATE ON spend_receipts BEGIN SELECT RAISE(ABORT, 'read must not write'); END;").unwrap();
    assert!(
        !runtime
            .invocation_status(identity, None, "expiry")
            .unwrap()
            .unwrap()
            .output_available
    );
    conn.execute_batch("DROP TRIGGER refuse_status_writes;")
        .unwrap();
    let ledger = symbiotic_ai_runtime::spend::SqliteSpendLedger::open(
        &dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    assert_eq!(ledger.expire_recovery().unwrap(), 1);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    drop(runtime);
    let error = persistent(dir.path())
        .execute_chat(configured, "expiry", request("private"))
        .await
        .unwrap_err();
    assert_eq!(
        error.source.code(),
        symbiotic_core::DiagnosticCode::InvocationCompleted
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execution_exhausted_invocation_preserves_failure_class_on_replay_and_restart() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).unavailable();
    let configured = binding(raw.clone())
        .with_policy(policy())
        .with_response_cache(ResponseCacheMode::Off);
    let first = runtime
        .execute_chat(
            configured.clone(),
            "exhausted-unavailable",
            request("retry"),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        first.source,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    let status = first.attempt.unwrap().unwrap();
    assert_eq!(status.state, symbiotic_ai_runtime::SpendState::Released);
    assert!(!status.output_available);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);

    let replay = runtime
        .execute_chat(
            configured.clone(),
            "exhausted-unavailable",
            request("retry"),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        replay.source,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(replay.attempt.unwrap().unwrap(), status);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    drop(runtime);

    let restarted = persistent(dir.path());
    let replay = restarted
        .execute_chat(configured, "exhausted-unavailable", request("retry"))
        .await
        .unwrap_err();
    assert!(matches!(
        replay.source,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(replay.attempt.unwrap().unwrap(), status);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fdn_explicit_limit_survives_pruning_and_never_renews() {
    let dir = private_tempdir();
    let raw = Loopback::new(unique_identity()).unavailable();
    let mut config = policy();
    config.budget_renewal_seconds = Some(0);
    let configured = binding(raw.clone()).with_policy(config);
    let runtime = persistent(dir.path());
    runtime
        .execute_chat(configured.clone(), "exhausted", request("retry"))
        .await
        .unwrap_err();
    runtime
        .execute_chat(configured.clone(), "exhausted", request("retry"))
        .await
        .unwrap_err();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    drop(runtime);
    rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE))
        .unwrap()
        .execute("DELETE FROM queue_items", [])
        .unwrap();
    let error = persistent(dir.path())
        .execute_chat(configured, "exhausted", request("retry"))
        .await
        .unwrap_err();
    assert!(matches!(
        error.source,
        ModelError::BudgetExhausted(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fdn_implicit_receipt_contains_only_completion_marker() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let response = runtime
        .chat(
            binding(Loopback::new(unique_identity()))
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Off),
        )
        .unwrap()
        .chat(request("private"))
        .await
        .unwrap();
    let reference =
        serde_json::from_value(response.trace.metadata["spend_receipt"].clone()).unwrap();
    assert_eq!(
        runtime.spend_receipt(&reference).unwrap().unwrap().output,
        Some(json!({"output_received": true}))
    );
}

#[tokio::test]
async fn fdn_discard_and_erasure_preserve_accounting_and_completion() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let mut raw = Loopback::new(unique_identity());
    raw.measured = true;
    let configured = binding(raw.clone())
        .with_policy(policy())
        .with_response_cache(ResponseCacheMode::Off);
    let identity = configured.identity.clone().unwrap();
    let mut a = request("first source");
    a.source = Some("source-a".into());
    let mut b = request("second source");
    b.source = Some("source-b".into());
    let first = runtime
        .execute_chat(configured.clone(), "a", a.clone())
        .await
        .unwrap();
    runtime
        .execute_chat(configured.clone(), "a2", a.clone())
        .await
        .unwrap();
    let second = runtime
        .execute_chat(configured.clone(), "b", b.clone())
        .await
        .unwrap();
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    let evidence = || {
        conn.prepare("SELECT reference,state,usage,output FROM spend_receipts ORDER BY rowid")
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let before = evidence();
    assert_eq!(
        runtime
            .purge_responses(|r| r.source.as_deref() == Some("source-a"))
            .unwrap(),
        2
    );
    assert_eq!(
        runtime
            .execute_chat(configured.clone(), "a2", a.clone())
            .await
            .unwrap_err()
            .source
            .code(),
        symbiotic_core::DiagnosticCode::InvocationCompleted
    );
    let error = runtime
        .execute_chat(configured.clone(), "a", a)
        .await
        .unwrap_err();
    assert_eq!(
        error.source.code(),
        symbiotic_core::DiagnosticCode::InvocationCompleted
    );
    assert_eq!(
        error.attempt.unwrap().unwrap().reference,
        first.attempt.unwrap().unwrap().reference
    );
    assert_eq!(
        runtime
            .execute_chat(configured.clone(), "b", b.clone())
            .await
            .unwrap()
            .attempt
            .unwrap(),
        second.attempt.unwrap()
    );
    runtime
        .discard_invocation_output(&identity, None, "b")
        .unwrap();
    runtime
        .discard_invocation_output(&identity, None, "b")
        .unwrap();
    assert_eq!(
        runtime
            .execute_chat(configured, "b", b)
            .await
            .unwrap_err()
            .source
            .code(),
        symbiotic_core::DiagnosticCode::InvocationCompleted
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 3);
    assert_eq!(evidence(), before);
    assert_eq!(
        conn.query_row("SELECT used FROM spend_accounts", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    assert_eq!(conn.query_row("SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL OR recovery_expires_at IS NOT NULL", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
}

#[tokio::test]
async fn fdn_implicit_success_is_never_recovered_and_unknown_still_blocks() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let mut raw = Loopback::new(unique_identity());
    raw.measured = true;
    let chat = runtime
        .chat(
            binding(raw.clone())
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Off),
        )
        .unwrap();
    let first = chat.chat(request("identical")).await.unwrap();
    let second = chat.chat(request("identical")).await.unwrap();
    assert_ne!(
        first.trace.metadata["spend_receipt"],
        second.trace.metadata["spend_receipt"]
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    assert_eq!(conn.query_row("SELECT count(*) FROM spend_receipts WHERE attempt_limit IS NOT NULL OR recovery IS NOT NULL OR attempts_used!=0", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    let unknown = Loopback::new(unique_identity()).failing(ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    ));
    let chat = runtime
        .chat(
            binding(unknown.clone())
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Off),
        )
        .unwrap();
    chat.chat(request("unknown")).await.unwrap_err();
    // Remove queue coordination; the exact Unknown ledger guard must still stop dispatch.
    conn.execute("DELETE FROM queue_items", []).unwrap();
    assert_eq!(
        chat.chat(request("unknown")).await.unwrap_err().code(),
        symbiotic_core::DiagnosticCode::SpendReconciliationRequired
    );
    assert_eq!(unknown.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fdn_original_ceiling_survives_reconciliation_and_changed_configuration() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).failing(ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    ));
    let mut initial = policy();
    initial.logical_retry_attempts = 3;
    let error = runtime
        .execute_chat(
            binding(raw.clone()).with_policy(initial),
            "frozen",
            request("input"),
        )
        .await
        .unwrap_err();
    runtime
        .reconcile_spend(
            &error.attempt.unwrap().unwrap().reference,
            symbiotic_ai_runtime::SpendState::Released,
            None,
        )
        .unwrap();
    let mut higher = policy();
    higher.logical_retry_attempts = 20;
    higher.budget_renewal_seconds = Some(0);
    let retry = binding(raw.clone().unavailable()).with_policy(higher);
    runtime
        .execute_chat(retry.clone(), "frozen", request("input"))
        .await
        .unwrap_err();
    runtime
        .execute_chat(retry, "frozen", request("input"))
        .await
        .unwrap_err();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 3);
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT attempt_limit, attempts_used FROM spend_receipts ORDER BY rowid DESC LIMIT 1",
            [],
            |r| Ok((r.get::<_, u32>(0)?, r.get::<_, u32>(1)?))
        )
        .unwrap(),
        (3, 3)
    );
    assert_eq!(conn.query_row("SELECT count(*) FROM queue_items WHERE json_type(payload_json, '$.logical_retry') IS NOT NULL", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
}

#[tokio::test]
async fn fdn_completed_replay_ignores_higher_and_lower_ceilings() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity());
    let original = runtime
        .execute_chat(
            binding(raw.clone()).with_policy(policy()),
            "completed",
            request("input"),
        )
        .await
        .unwrap();
    for ceiling in [1, 10] {
        let mut config = policy();
        config.logical_retry_attempts = ceiling;
        let replay = runtime
            .execute_chat(
                binding(raw.clone()).with_policy(config),
                "completed",
                request("input"),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(replay.output).unwrap(),
            serde_json::to_value(&original.output).unwrap()
        );
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fdn_unknown_replay_attaches_to_its_receipt_after_queue_pruning() {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let raw = Loopback::new(unique_identity()).failing(ModelError::Timeout(
        symbiotic_core::DiagnosticCode::HttpTimeout,
    ));
    let configured = binding(raw.clone()).with_policy(policy());
    let first = runtime
        .execute_chat(configured.clone(), "unknown", request("input"))
        .await
        .unwrap_err();
    let reference = first.attempt.unwrap().unwrap().reference;
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    conn.execute("DELETE FROM queue_items", []).unwrap();
    let replay = runtime
        .execute_chat(configured, "unknown", request("input"))
        .await
        .unwrap_err();
    assert_eq!(
        replay.source.code(),
        symbiotic_core::DiagnosticCode::SpendReconciliationRequired
    );
    assert_eq!(replay.attempt.unwrap().unwrap().reference, reference);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn refused_purge_preserves_retained_answers_and_cache_files() {
    for linked_root in [true, false] {
        let dir = private_tempdir();
        let runtime = persistent(dir.path());
        let raw = Loopback::new(unique_identity());
        let configured = binding(raw.clone()).with_policy(policy());
        let paid = runtime
            .execute_chat(configured.clone(), "retained", request("private"))
            .await
            .unwrap();
        let reference = paid.attempt.unwrap().unwrap().reference;
        let before = runtime.spend_receipt(&reference).unwrap().unwrap();
        assert!(before.recovery.is_some());
        let responses = dir.path().join(symbiotic_ai_runtime::RESPONSES_DIR);
        let bystander = private_tempdir();
        let file = bystander.path().join("precious.json");
        std::fs::write(&file, "private cache answer").unwrap();
        if linked_root {
            std::os::unix::fs::symlink(bystander.path(), &responses).unwrap();
        } else {
            std::fs::create_dir(&responses).unwrap();
            std::fs::write(responses.join("own.json"), "private cache answer").unwrap();
            std::os::unix::fs::symlink(bystander.path(), responses.join("linked")).unwrap();
        }
        assert!(matches!(
            runtime.purge_responses(|_| true),
            Err(ModelError::Cache(
                symbiotic_core::DiagnosticCode::CachePathRefused
            ))
        ));
        let after = runtime.spend_receipt(&reference).unwrap().unwrap();
        assert_eq!(after.recovery, before.recovery);
        assert_eq!(after.state, before.state);
        assert_eq!(after.output, before.output);
        assert!(file.exists());
        if !linked_root {
            assert!(responses.join("own.json").exists());
        }
        runtime
            .execute_chat(configured, "retained", request("private"))
            .await
            .unwrap();
        assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    }
}

// A is held in the provider before B starts, so overlap is deterministic.
async fn identical_implicit_calls(cache_on: bool, abandon_a: bool) {
    let dir = private_tempdir();
    let runtime = persistent(dir.path());
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let mut raw = Loopback::new(unique_identity());
    raw.measured = true;
    raw.start_gate = Some(gate.clone());
    let calls = raw.calls.clone();
    let configured = binding(raw)
        .with_policy(ModelQueueConfig {
            max_in_flight: 1,
            ..policy()
        })
        .with_response_cache(if cache_on {
            ResponseCacheMode::Default
        } else {
            ResponseCacheMode::Off
        });
    let a = runtime.chat(configured.clone()).unwrap();
    let b = runtime.chat(configured).unwrap();
    let a = tokio::spawn(async move { a.chat(request("identical")).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let b = b.chat(request("identical"));
    tokio::pin!(b);
    tokio::select! {
        result = &mut b => panic!("B finished before A: {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
    }
    let a = if abandon_a {
        a.abort();
        assert!(a.await.unwrap_err().is_cancelled());
        None
    } else {
        Some(a)
    };
    gate.wait().await;
    if !cache_on {
        tokio::select! {
            result = &mut b => panic!("B must dispatch its own attempt: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(1), gate.wait()) => {
                result.expect("cache-off B must reach the provider after A releases its slot");
            }
        }
    }
    let b = tokio::time::timeout(Duration::from_secs(1), b)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), if cache_on { 1 } else { 2 });
    assert_eq!(
        b.trace.cache.response_cache == symbiotic_trace::CacheStatus::Hit,
        cache_on
    );
    if let Some(a) = a {
        let a = a.await.unwrap().unwrap();
        assert_eq!(a.text, b.text);
        assert_eq!(a.trace.queue_item_id == b.trace.queue_item_id, cache_on);
        if !cache_on {
            assert_ne!(
                a.trace.metadata["spend_receipt"],
                b.trace.metadata["spend_receipt"]
            );
        }
    }
}

#[tokio::test]
async fn proc1_cache_off_identical_running_calls_dispatch_independently() {
    identical_implicit_calls(false, false).await;
}

#[tokio::test]
async fn proc1_cache_off_b_dispatches_after_a_is_abandoned() {
    identical_implicit_calls(false, true).await;
}

#[tokio::test]
async fn proc1_cache_on_identical_calls_share_only_the_cached_response() {
    identical_implicit_calls(true, false).await;
}

#[tokio::test]
async fn proc1_distinct_accepted_handoffs_consume_their_own_reservations() {
    use symbiotic_ai_runtime::{
        AcceptedSpendHandoff, SpendLedger, SpendReceiptRef, SpendReservation, SpendState,
        spend::SqliteSpendLedger,
    };
    for explicit in [false, true] {
        let dir = private_tempdir();
        let runtime = persistent(dir.path());
        let path = dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE);
        let gate = Arc::new(tokio::sync::Barrier::new(3));
        let mut raw = Loopback::new(unique_identity());
        raw.measured = true;
        raw.start_gate = Some(gate.clone());
        let calls = raw.calls.clone();
        let mut configured = binding(raw).with_policy(policy());
        if explicit {
            configured = configured.with_invocation("same-runtime-invocation");
        }
        let identity = configured.identity.as_ref().unwrap();
        let account = symbiotic_ai_runtime::account_scope(identity, None).unwrap();
        let input = request("handoff");
        let request_hash = symbiotic_ai_runtime::model::configuration_revision(&input)
            .unwrap()
            .0;
        let input_identity = symbiotic_ai_runtime::model::handoff_input_identity(
            "chat",
            Some(identity),
            &request_hash,
        )
        .unwrap();
        let mut conn = rusqlite::Connection::open(&path).unwrap();
        let handoffs: Vec<_> = (0..2)
            .map(|n| AcceptedSpendHandoff {
                reservation: SpendReservation {
                    reference: SpendReceiptRef::new(format!("accepted-{n}")).unwrap(),
                    account: account.clone(),
                    invocation: format!("handoff-{n}"),
                    binding: "accepted-binding".into(),
                    request_limit: Some(2),
                },
                input_identity: input_identity.clone(),
            })
            .collect();
        let tx = conn.transaction().unwrap();
        for handoff in &handoffs {
            assert!(SqliteSpendLedger::reserve_handoff_in(&tx, handoff).unwrap());
        }
        tx.commit().unwrap();
        let providers: Vec<_> = handoffs
            .iter()
            .map(|handoff| {
                let mut configured = configured.clone();
                configured.accepted_spend = Some(handoff.clone());
                runtime.chat(configured).unwrap()
            })
            .collect();
        let a = tokio::spawn({
            let a = providers[0].clone();
            let input = input.clone();
            async move { a.chat(input).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let b = providers[1].chat(input.clone());
        tokio::pin!(b);
        tokio::select! {
            result = &mut b => panic!("B finished before release: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(1), async {
                while calls.load(Ordering::SeqCst) != 2 { tokio::task::yield_now().await; }
            }) => result.expect("each handoff must dispatch independently"),
        }
        gate.wait().await;
        let outputs = [a.await.unwrap().unwrap(), b.await.unwrap()];
        let ledger = SqliteSpendLedger::open(&path).unwrap();
        for ((handoff, provider), output) in handoffs.iter().zip(&providers).zip(&outputs) {
            assert_eq!(
                serde_json::from_value::<SpendReceiptRef>(
                    output.trace.metadata["spend_receipt"].clone()
                )
                .unwrap(),
                handoff.reservation.reference
            );
            assert_eq!(
                ledger
                    .receipt(&handoff.reservation.reference)
                    .unwrap()
                    .unwrap()
                    .state,
                SpendState::Unknown
            );
            assert_eq!(
                provider.chat(input.clone()).await.unwrap_err().code(),
                symbiotic_core::DiagnosticCode::SpendReconciliationRequired
            );
        }
        let (used, owners): (i64, i64) = conn.query_row(
            "SELECT (SELECT used FROM spend_accounts WHERE account=?1), count(DISTINCT dispatch_owner) FROM spend_receipts WHERE dispatch_owner IS NOT NULL",
            [&account], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!((used, owners), (2, 2));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn regression_answer_recovery_off_disables_caches_recovery_and_answer_telemetry() {
    assert_answer_recovery_off_privacy(true, None).await;
}

#[tokio::test]
async fn regression_answer_recovery_off_rejects_invalid_cost_telemetry() {
    assert_answer_recovery_off_privacy(false, Some("RuntimeAnswerOffMarker910b")).await;
}

#[tokio::test]
async fn regression_answer_recovery_off_preserves_valid_cost_telemetry() {
    assert_answer_recovery_off_privacy(false, Some("0.000042123456789")).await;
}

async fn assert_answer_recovery_off_privacy(
    provider_fields: bool,
    reported_cost: Option<&'static str>,
) {
    const MARKER: &str = "RuntimeAnswerOffMarker910b";
    #[derive(Clone)]
    struct Answer {
        inner: symbiotic_ai_runtime::model::StaticChatProvider,
        calls: Arc<AtomicUsize>,
        measured: bool,
        provider_fields: bool,
        reported_cost: Option<&'static str>,
    }
    impl ModelProvider for Answer {
        fn descriptor(&self) -> &ProviderDescriptor {
            self.inner.descriptor()
        }
    }
    #[async_trait]
    impl ChatProvider for Answer {
        async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut response = self.inner.chat(request).await?;
            if self.provider_fields {
                response.trace.trace_id = TraceId(MARKER.into());
                response.trace.model = ModelIdentity::new(MARKER, MARKER, MARKER);
                response.trace.source = Some(MARKER.into());
                response.trace.role_binding = Some(MARKER.into());
                response.trace.audit_refs = vec![MARKER.into()];
            }
            response.trace.usage.reported_cost_usd = self.reported_cost.map(String::from);
            response.trace.response_hash = Some(MARKER.into());
            response.trace.metadata = json!({"diagnostic":MARKER});
            response.trace.usage.response_id = Some(MARKER.into());
            response.trace.usage.served_model = Some(MARKER.into());
            if self.measured {
                response.trace.usage.input_tokens = Some(7);
            }
            Ok(response)
        }
    }
    fn has_marker(path: &std::path::Path) -> bool {
        std::fs::read_dir(path).unwrap().any(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() {
                has_marker(&path)
            } else {
                std::fs::read(path)
                    .unwrap()
                    .windows(MARKER.len())
                    .any(|bytes| bytes == MARKER.as_bytes())
            }
        })
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        // Changing the policy never reads an earlier retained answer through recovery.
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(RuntimeConfig {
            state_dir: Some(dir.path().join("state")),
            ..RuntimeConfig::default()
        })
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let retain = binding(Answer {
            inner: symbiotic_ai_runtime::model::StaticChatProvider::new(MARKER),
            calls: calls.clone(),
            measured: true,
            provider_fields,
            reported_cost,
        })
        .with_policy(policy());
        assert!(
            runtime
                .execute_chat(retain.clone(), "retained", request("input"))
                .await
                .unwrap()
                .attempt
                .unwrap()
                .unwrap()
                .output_available
        );
        let off = retain.with_answer_recovery(symbiotic_ai_runtime::AnswerRecovery::Off);
        assert_eq!(
            runtime
                .execute_chat(off, "retained", request("input"))
                .await
                .unwrap_err()
                .source
                .code(),
            symbiotic_core::DiagnosticCode::InvocationCompleted
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        for token_usage in [false, true] {
            let invalid_cost = reported_cost == Some(MARKER);
            let measured = token_usage || reported_cost.is_some_and(|_| !invalid_cost);
            for custom_cache in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let trace = Arc::new(symbiotic_trace::InMemoryTraceSink::default());
                let receipts = Arc::new(InMemoryReceiptSink::default());
                let persistent_trace =
                    symbiotic_trace::JsonlTraceSink::open(dir.path().join("traces.jsonl")).unwrap();
                let runtime = Runtime::open(RuntimeConfig {
                    state_dir: Some(dir.path().join("state")),
                    trace_sink: Some(Arc::new(symbiotic_trace::FanoutTraceSink::new(vec![
                        Box::new((*trace).clone()),
                        Box::new(persistent_trace),
                    ]))),
                    receipt_sink: Some(receipts.clone()),
                    ..RuntimeConfig::default()
                })
                .unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let configured = binding(Answer {
                    inner: symbiotic_ai_runtime::model::StaticChatProvider::new(MARKER),
                    calls: calls.clone(),
                    measured: token_usage,
                    provider_fields,
                    reported_cost,
                })
                .with_policy(policy())
                .with_answer_recovery(symbiotic_ai_runtime::AnswerRecovery::Off)
                .with_response_cache(if custom_cache {
                    ResponseCacheMode::Custom(Arc::new(DirResponseCache::new(
                        dir.path().join("custom"),
                    )))
                } else {
                    ResponseCacheMode::Default
                });
                let provider = runtime.chat(configured.clone()).unwrap();
                let response = provider.chat(request("input")).await.unwrap();
                assert_eq!(response.text, MARKER);
                assert_eq!(
                    response.trace.usage.reported_cost_usd.as_deref(),
                    reported_cost
                );
                if invalid_cost {
                    assert!(
                        response.trace.metadata[symbiotic_ai_runtime::model::RUNTIME_DIAGNOSTICS]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|entry| entry["error"]
                                == symbiotic_core::DiagnosticCode::InvalidResponse.code())
                    );
                }
                if measured {
                    assert_eq!(provider.chat(request("input")).await.unwrap().text, MARKER);
                } else {
                    assert_eq!(
                        provider.chat(request("input")).await.unwrap_err().code(),
                        symbiotic_core::DiagnosticCode::SpendReconciliationRequired
                    );
                }
                let expected_calls = if measured { 3 } else { 2 };
                let executed = runtime
                    .execute_chat(configured.clone(), "explicit", request("input"))
                    .await
                    .unwrap();
                assert_eq!(executed.output.text, MARKER);
                let attempt = executed.attempt.unwrap().unwrap();
                assert!(!attempt.output_available);
                assert_eq!(
                    attempt.state,
                    if measured {
                        symbiotic_ai_runtime::SpendState::Settled
                    } else {
                        symbiotic_ai_runtime::SpendState::Unknown
                    }
                );
                let receipt = runtime.spend_receipt(&attempt.reference).unwrap().unwrap();
                assert!(receipt.recovery.is_none());
                assert_eq!(receipt.output, Some(json!({"output_received":true})));
                assert_eq!(
                    receipt.usage.as_ref().and_then(|u| u.input_tokens),
                    token_usage.then_some(7)
                );
                assert_eq!(
                    receipt
                        .usage
                        .as_ref()
                        .and_then(|u| u.reported_cost_usd.as_deref()),
                    reported_cost.filter(|_| !invalid_cost)
                );
                if invalid_cost {
                    assert!(
                        executed.output.trace.metadata
                            [symbiotic_ai_runtime::model::RUNTIME_DIAGNOSTICS]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|entry| entry["error"]
                                == symbiotic_core::DiagnosticCode::InvalidResponse.code())
                    );
                }
                assert_eq!(
                    runtime
                        .execute_chat(configured.clone(), "explicit", request("input"))
                        .await
                        .unwrap_err()
                        .source
                        .code(),
                    symbiotic_core::DiagnosticCode::InvocationCompleted
                );
                assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
                assert!(
                    !std::fs::read_to_string(dir.path().join("traces.jsonl"))
                        .unwrap()
                        .contains(MARKER)
                );
                for stored in trace.records() {
                    assert_eq!(stored.model, provider.descriptor().identity);
                }
                assert!(
                    !serde_json::to_string(&trace.records())
                        .unwrap()
                        .contains(MARKER)
                );
                assert!(
                    !serde_json::to_string(&receipts.receipts())
                        .unwrap()
                        .contains(MARKER)
                );
                assert!(!has_marker(dir.path()));
                drop(provider);
                drop(runtime);
                let runtime = Runtime::open(RuntimeConfig {
                    state_dir: Some(dir.path().join("state")),
                    ..RuntimeConfig::default()
                })
                .unwrap();
                assert_eq!(
                    runtime
                        .execute_chat(configured, "explicit", request("input"))
                        .await
                        .unwrap_err()
                        .source
                        .code(),
                    symbiotic_core::DiagnosticCode::InvocationCompleted
                );
                assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
                assert!(!has_marker(dir.path()));
            }
        }
    })
    .await
    .expect("bounded runtime privacy regression");
}
