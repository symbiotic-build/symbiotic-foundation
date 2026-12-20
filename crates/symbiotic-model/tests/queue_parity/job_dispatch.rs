use super::*;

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
