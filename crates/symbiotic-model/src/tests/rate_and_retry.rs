use super::*;

#[test]
fn credential_fingerprints_identify_a_key_without_revealing_it() {
    let key = "sk-live-0123456789abcdef";
    let fingerprint = api_key_fingerprint(key).unwrap();
    assert_eq!(api_key_fingerprint(key), Some(fingerprint.clone()));
    assert_ne!(
        api_key_fingerprint("sk-live-other"),
        Some(fingerprint.clone())
    );
    assert!(!fingerprint.contains(key) && !fingerprint.contains("0123456789"));
    assert_eq!(api_key_fingerprint(""), None);
    assert_eq!(api_key_fingerprint("  "), None);

    let provider = OpenAiCompatibleChatProvider::new("op", "m", "http://127.0.0.1:9", key);
    assert_eq!(provider.credential_fingerprint(), Some(fingerprint.clone()));
    let rotated = OpenAiCompatibleChatProvider::new("op", "m", "http://127.0.0.1:9", "sk-2");
    assert_eq!(
        provider.descriptor().identity,
        rotated.descriptor().identity
    );
    assert_ne!(
        provider.credential_fingerprint(),
        rotated.credential_fingerprint()
    );
    let shared: Arc<dyn ChatProvider> = Arc::new(provider);
    assert_eq!(shared.credential_fingerprint(), Some(fingerprint));
}

#[cfg(feature = "queue")]
#[test]
fn rate_bucket_waits_after_burst_without_consuming_request_timeout() {
    let mut bucket = RateBucket::new(60.0);
    assert!(bucket.wait_for(1.0).is_none());
    bucket.charge(1.0);
    assert!(bucket.wait_for(1.0).is_some());
}

#[cfg(feature = "queue")]
#[test]
fn rate_bucket_smooths_high_rpm_instead_of_cold_start_bursting() {
    let mut bucket = RateBucket::new(20_000.0);
    assert!(bucket.wait_for(1.0).is_none());
    bucket.charge(1.0);
    let wait = bucket
        .wait_for(1.0)
        .expect("second request should be paced even for high-rpm queues");
    assert!(
        wait < Duration::from_millis(10),
        "20k rpm should pace in milliseconds, not seconds: {wait:?}"
    );
}

#[cfg(feature = "queue")]
#[test]
fn every_error_class_survives_a_dead_item_and_exhaustion() {
    let errors = [
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable),
        ModelError::Auth(symbiotic_core::DiagnosticCode::AuthenticationRejected),
        ModelError::RateLimited(symbiotic_core::DiagnosticCode::HttpRateLimited),
        ModelError::BudgetExhausted(symbiotic_core::DiagnosticCode::HttpBudgetExhausted),
        ModelError::Timeout(symbiotic_core::DiagnosticCode::HttpTimeout),
        ModelError::Unsupported(ModelCapability::Rerank),
        ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::InvalidConfiguration),
        ModelError::Provider(symbiotic_core::DiagnosticCode::ProviderFailure),
        ModelError::Queue(symbiotic_core::DiagnosticCode::QueueFailure),
        ModelError::Cache(symbiotic_core::DiagnosticCode::CacheFailure),
        ModelError::Cache(symbiotic_core::DiagnosticCode::CachePathRefused),
    ];
    let now = Utc::now();
    for err in errors {
        let item = QueueItem {
            item_id: QueueItemId::new(),
            queue_id: QueueId::new("chat:test:classes"),
            kind: "chat".to_string(),
            payload: serde_json::json!({}),
            status: QueueStatus::Dead,
            attempt: 1,
            max_attempts: 1,
            run_after: now,
            lease_owner: None,
            lease_until: None,
            idempotency_key: None,
            last_error: Some(err.code()),
            last_error_class: Some(error_class(&err)),
            created_at: now,
            updated_at: now,
        };
        let replayed = dead_item_retry_error(&item);
        assert_eq!(replayed.code(), err.code());
        assert_eq!(
            std::mem::discriminant(&replayed),
            std::mem::discriminant(&err),
            "{err:?} came back as {replayed:?}"
        );
        let exhausted = exhausted_request_error(
            &item.queue_id,
            &item,
            &ModelQueueConfig::default(),
            &replayed,
        );
        assert_eq!(
            std::mem::discriminant(&exhausted),
            std::mem::discriminant(&err),
            "{err:?} exhausted as {exhausted:?}"
        );
        if let (ModelError::Unsupported(expected), ModelError::Unsupported(actual)) =
            (&err, &exhausted)
        {
            assert_eq!(expected, actual);
        }
        let mut missing_class = item;
        missing_class.last_error_class = None;
        missing_class.last_error = Some(DiagnosticCode::ProviderFailure);
        assert!(matches!(
            dead_item_retry_error(&missing_class),
            ModelError::Queue(
                symbiotic_core::DiagnosticCode::TerminalQueueItemIsMissingItsErrorClass
            )
        ));
    }
}

#[cfg(feature = "queue")]
#[test]
fn rate_bucket_burst_admits_one_window_then_paces() {
    let mut bucket = RateBucket::with_burst(60.0, 60);
    for _ in 0..60 {
        assert!(bucket.wait_for(1.0).is_none());
        bucket.charge(1.0);
    }
    let wait = bucket.wait_for(1.0).expect("the 61st request waits");
    assert!(wait <= Duration::from_millis(1_050), "{wait:?}");
}

#[cfg(feature = "queue")]
#[test]
fn retry_jitter_spreads_same_attempt_failures_deterministically() {
    let err = ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable);
    let first = QueueItemId("item-a".to_string());
    let second = QueueItemId("item-b".to_string());
    let request_hash = "same-request-shape";

    let first_delay = retry_after_seconds(1, 20, &first, request_hash, &err);
    let second_delay = retry_after_seconds(1, 20, &second, request_hash, &err);

    assert_eq!(
        first_delay,
        retry_after_seconds(1, 20, &first, request_hash, &err)
    );
    assert_ne!(first_delay, second_delay);
    assert!((1..=21).contains(&first_delay));
    assert!((1..=21).contains(&second_delay));
}

#[cfg(feature = "queue")]
#[tokio::test]
async fn model_budget_is_spent_only_by_a_charged_grant() {
    let config = ModelQueueConfig {
        max_in_flight: 1,
        lease_seconds: 60,
        logical_retry_attempts: 1,
        retry_attempts: 1,
        retry_jitter_seconds: 0,
        request_timeout_seconds: Some(1),
        requests_per_minute: Some(60),
        input_units_per_minute: None,
        response_cache_dir: None,
        ..ModelQueueConfig::default()
    };
    let queue_id = QueueId(format!(
        "test-budget-{}",
        TEST_QUEUE_COUNTER.fetch_add(1, Ordering::SeqCst)
    ));

    let state = ModelRateState::default();
    let cleared = |check: RateCheck| match check {
        RateCheck::Cleared(grant) => grant,
        RateCheck::Wait(wait) | RateCheck::Cooldown(wait) => {
            panic!("budget is available, but asked to wait {wait:?}")
        }
    };
    // Cleared without a claim: nothing is spent, and the next caller is
    // cleared at once.
    drop(cleared(
        check_model_budget(&state, &queue_id, &config, &chat_request("first"), None)
            .await
            .unwrap(),
    ));
    cleared(
        check_model_budget(&state, &queue_id, &config, &chat_request("first"), None)
            .await
            .unwrap(),
    )
    .charge()
    .unwrap();
    // Spent: the next caller waits about a second for the refill.
    match check_model_budget(&state, &queue_id, &config, &chat_request("second"), None)
        .await
        .unwrap()
    {
        RateCheck::Wait(wait) | RateCheck::Cooldown(wait) => {
            assert!(wait >= Duration::from_millis(900), "{wait:?}")
        }
        RateCheck::Cleared(_) => panic!("the budget was spent"),
    }
}

#[cfg(feature = "queue")]
#[tokio::test]
async fn rate_charge_failure_releases_reservation_and_stops_dispatch() {
    let cache = tempfile::tempdir().unwrap();
    for queue in [
        Arc::new(symbiotic_queue::MemoryQueue::new().with_clock(test_clock::clock()))
            as Arc<dyn QueueBackend>,
        Arc::new(
            SqliteQueue::in_memory()
                .unwrap()
                .with_clock(test_clock::clock()),
        ) as Arc<dyn QueueBackend>,
    ] {
        let rate_state = ModelRateState::default();
        let buckets = rate_state.buckets.clone();
        let spend = test_spend::ledger_with_after_reserve(Some(Box::new(move || {
            buckets.lock().unwrap().clear();
        })));
        let receipts = Arc::new(InMemoryReceiptSink::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let raw = SlowCountingChat::new(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            calls.clone(),
        );
        let config = ModelQueueConfig {
            requests_per_minute: Some(60),
            rate_burst_seconds: 60,
            logical_retry_attempts: 3,
            retry_attempts: 3,
            response_cache_dir: Some(cache.path().to_path_buf()),
            ..ModelQueueConfig::default()
        };
        let install = |rate| {
            QueuedChatProvider::new(raw.clone(), queue.clone(), "worker", config.clone())
                .with_rate_state(rate)
                .with_spend_ledger(spend.clone(), None)
                .with_receipt_sink(receipts.clone())
        };
        let error = install(rate_state)
            .chat(chat_request("rate failure"))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ModelError::Queue(DiagnosticCode::RateBucketDisappeared)
        ));
        let receipt = receipts.receipts().into_iter().next().unwrap();
        let item = queue
            .get_item(receipt.item_id.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.status, QueueStatus::Stopped);
        assert!(item.idempotency_key.is_some());
        let reference = spend::runtime_reference(&item.item_id.0, item.attempt).unwrap();
        let accounted = spend.receipt(&reference).unwrap().unwrap();
        assert_eq!(accounted.state, SpendState::Released);
        assert!(accounted.pre_dispatch_released);
        let repeated = install(ModelRateState::default())
            .chat(chat_request("rate failure"))
            .await
            .unwrap_err();
        assert_eq!(
            repeated.code(),
            DiagnosticCode::RateBucketDisappeared,
            "a refunded reservation cannot reopen a terminal rate failure"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            queue
                .claim(symbiotic_queue::ClaimRequest {
                    queue_id: item.queue_id,
                    worker_id: "later".into(),
                    limit: 1,
                    lease_seconds: 60,
                    max_in_flight: None
                })
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(feature = "queue")]
#[tokio::test]
async fn poisoned_rate_state_refuses_checks_and_charging() {
    let policy = ModelQueueConfig {
        requests_per_minute: Some(60),
        ..ModelQueueConfig::default()
    };
    let request = chat_request("x");
    let queue = QueueId::new("account");
    let state = ModelRateState::default();
    let RateCheck::Cleared(grant) = check_model_budget(&state, &queue, &policy, &request, None)
        .await
        .unwrap()
    else {
        panic!("fresh budget");
    };
    let buckets = state.buckets.clone();
    let _ = std::thread::spawn(move || {
        let _held = buckets.lock().unwrap();
        panic!("poison");
    })
    .join();
    assert!(matches!(grant.charge(), Err(ModelError::Queue(_))));
    assert!(matches!(
        check_model_budget(&state, &queue, &policy, &request, None).await,
        Err(ModelError::Queue(_))
    ));
    let state = ModelRateState::default();
    let gates = state.gates.clone();
    let _ = std::thread::spawn(move || {
        let _held = gates.lock().unwrap();
        panic!("poison");
    })
    .join();
    assert!(matches!(
        check_model_budget(&state, &queue, &policy, &request, None).await,
        Err(ModelError::Queue(_))
    ));
}

#[cfg(feature = "queue")]
#[derive(Clone)]
struct CountingRerank {
    descriptor: ProviderDescriptor,
    calls: Arc<AtomicUsize>,
}

#[cfg(feature = "queue")]
impl CountingRerank {
    fn new(calls: Arc<AtomicUsize>) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("rerank", "nemotron", "nemotron-rerank-1b"),
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Rerank],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
            calls,
        }
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ModelProvider for CountingRerank {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl RerankProvider for CountingRerank {
    async fn rerank(&self, request: RerankRequest) -> Result<RerankResponse, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        // Rank documents by descending length as a deterministic stand-in
        // for a real relevance model.
        let mut hits: Vec<RerankHit> = request
            .documents
            .iter()
            .enumerate()
            .map(|(index, doc)| RerankHit {
                index,
                score: doc.len() as f32,
            })
            .collect();
        hits.sort_by(|a, b| b.score.total_cmp(&a.score));
        if let Some(top_k) = request.top_k {
            hits.truncate(top_k);
        }
        Ok(RerankResponse {
            hits,
            trace: success_trace(
                &self.descriptor,
                request.role_binding.clone(),
                request.source.clone(),
                hash_json(&request)?,
                Some("ok"),
            ),
            raw_provider_response: None,
        })
    }
}

#[cfg(feature = "queue")]
fn rerank_request(query: &str) -> RerankRequest {
    RerankRequest {
        query: query.to_string(),
        documents: vec![
            "short".to_string(),
            "a much longer candidate document".to_string(),
            "medium length".to_string(),
        ],
        top_k: Some(2),
        role_binding: Some("memory.rerank".to_string()),
        source: Some("test".to_string()),
        metadata: serde_json::json!({}),
    }
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_rerank_provider_reuses_exact_response_cache_and_traces() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let trace_sink = Arc::new(InMemoryTraceSink::default());
    let provider = QueuedRerankProvider::new(
        CountingRerank::new(calls.clone()),
        queue,
        "worker",
        ModelQueueConfig {
            max_in_flight: 1,
            lease_seconds: 60,
            logical_retry_attempts: 2,
            retry_attempts: 2,
            retry_jitter_seconds: 0,
            request_timeout_seconds: Some(10),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: Some(dir.path().join("cache")),
            ..ModelQueueConfig::default()
        },
    )
    .with_spend_ledger(test_spend::ledger(), None)
    .with_trace_sink(trace_sink.clone());

    let first = provider.rerank(rerank_request("query")).await.unwrap();
    // Longest document ("a much longer candidate document") ranks first.
    assert_eq!(first.hits.len(), 2);
    assert_eq!(first.hits[0].index, 1);

    let second = provider.rerank(rerank_request("query")).await.unwrap();
    assert_eq!(second.hits[0].index, 1);

    // Second identical call is served from the response cache — the
    // underlying model runs exactly once.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = trace_sink.records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].cache.response_cache, CacheStatus::Miss);
    assert_eq!(records[1].cache.response_cache, CacheStatus::Hit);
}
