use super::*;

#[test]
fn failed_http_client_construction_refuses_chat_and_embedding_configuration() {
    let mut chat = OpenAiCompatibleChatProvider::new("op", "model", "http://localhost", "")
        .with_request_limit(1024)
        .with_response_limit(1024);
    let mut embedding = GeminiEmbeddingProvider::new("op", "model", "", 2)
        .with_request_limit(1024)
        .with_response_limit(1024);
    chat.client = HttpClient(Err(()));
    embedding.client = HttpClient(Err(()));
    for provider in [&chat as &dyn ModelProvider, &embedding] {
        assert!(matches!(
            provider.validate_configuration(),
            Err(ModelError::InvalidRequest(
                symbiotic_core::DiagnosticCode::InvalidHttpClientConfiguration
            ))
        ));
    }
}

#[test]
fn gemini_single_vectors_require_exact_configured_dimensions() {
    for length in [0, 1, 2, 4] {
        let raw: GeminiEmbedWireResponse =
            serde_json::from_value(serde_json::json!({"embedding": {"values": vec![0.5; length]}}))
                .unwrap();
        assert!(matches!(
            raw.embedding.unwrap().into_values(3),
            Err(ModelError::Provider(_))
        ));
    }
    assert_eq!(
        GeminiEmbedding {
            values: vec![0.5; 3]
        }
        .into_values(3)
        .unwrap()
        .len(),
        3
    );
}
#[test]
fn gemini_batch_checks_each_vectors_exact_length() {
    for length in [0, 1, 2, 4] {
        let raw: GeminiBatchEmbedWireResponse = serde_json::from_value(serde_json::json!({"embeddings": [{"values": [0.1, 0.2, 0.3]}, {"values": vec![0.5; length]}]})).unwrap();
        let result: Result<Vec<_>, _> = raw
            .embeddings
            .unwrap()
            .into_iter()
            .map(|embedding| embedding.into_values(3))
            .collect();
        assert!(matches!(result, Err(ModelError::Provider(_))));
    }
}
#[tokio::test]
async fn gemini_request_options_are_refused_even_for_empty_batches() {
    let provider = GeminiEmbeddingProvider::new("gemini", "synthetic", "", 3)
        .with_request_limit(1024)
        .with_response_limit(1024);
    let base = EmbeddingRequest {
        inputs: vec![],
        dimensions: None,
        task: None,
        role_binding: None,
        source: None,
        metadata: Value::Null,
    };
    for dimensions in [Some(0), Some(2), Some(4)] {
        let mut request = base.clone();
        request.dimensions = dimensions;
        assert!(matches!(
            provider.embed(request).await,
            Err(ModelError::InvalidRequest(_))
        ));
    }
    let mut request = base.clone();
    request.task = Some("retrieval_document".into());
    assert!(matches!(
        provider.embed(request).await,
        Err(ModelError::InvalidRequest(_))
    ));
    let mut request = base;
    request.dimensions = Some(3);
    let result = provider.embed(request).await.unwrap();
    assert_eq!(result.dimensions, 3);
    assert!(result.vectors.is_empty());
}

#[test]
fn gemini_single_embedding_rejects_non_finite_components() {
    for number in ["1e39", "-1e39"] {
        let raw: GeminiEmbedWireResponse =
            serde_json::from_str(&format!(r#"{{"embedding":{{"values":[0.25,{number}]}}}}"#))
                .unwrap();
        assert!(matches!(
            raw.embedding.unwrap().into_values(2),
            Err(ModelError::Provider(
                symbiotic_core::DiagnosticCode::GeminiEmbeddingContainsNonFiniteComponents
            ))
        ));
    }
    let raw: GeminiEmbedWireResponse =
        serde_json::from_str(r#"{"embedding":{"values":[0.25,-0.5,3e38]}}"#).unwrap();
    let values = raw.embedding.unwrap().into_values(3).unwrap();
    assert_eq!(values.len(), 3);
    assert!(values.iter().all(|value| value.is_finite()));
}

#[test]
fn gemini_batch_embedding_rejects_non_finite_components() {
    for number in ["1e39", "-1e39"] {
        let raw: GeminiBatchEmbedWireResponse = serde_json::from_str(&format!(
            r#"{{"embeddings":[{{"values":[0.25,0.5]}},{{"values":[-0.5,{number}]}}]}}"#
        ))
        .unwrap();
        let result: Result<Vec<_>, _> = raw
            .embeddings
            .unwrap()
            .into_iter()
            .map(|embedding| embedding.into_values(2))
            .collect();
        assert!(matches!(
            result,
            Err(ModelError::Provider(
                symbiotic_core::DiagnosticCode::GeminiEmbeddingContainsNonFiniteComponents
            ))
        ));
    }
    let raw: GeminiBatchEmbedWireResponse =
        serde_json::from_str(r#"{"embeddings":[{"values":[0.25,0.5]},{"values":[-0.5,3e38]}]}"#)
            .unwrap();
    let vectors: Vec<_> = raw
        .embeddings
        .unwrap()
        .into_iter()
        .map(|embedding| embedding.into_values(2))
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(vectors.len(), 2);
    assert!(vectors.iter().flatten().all(|value| value.is_finite()));
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_enforces_model_cap() {
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let raw = SlowCountingChat {
        // Hold each pair in the provider together: observing the full cap
        // must not depend on both dispatches fitting inside a 20 ms sleep.
        start_barrier: Some(Arc::new(tokio::sync::Barrier::new(2))),
        ..SlowCountingChat::new(active, max_seen.clone(), calls.clone())
    };
    let provider = QueuedChatProvider::new(
        raw,
        queue,
        "worker",
        ModelQueueConfig {
            max_in_flight: 2,
            lease_seconds: 60,
            logical_retry_attempts: 2,
            retry_attempts: 2,
            retry_jitter_seconds: 0,
            request_timeout_seconds: Some(10),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: None,
            ..ModelQueueConfig::default()
        },
    )
    .with_spend_ledger(test_spend::ledger(), None);
    let results = tokio::time::timeout(
        Duration::from_secs(5),
        futures::future::join_all((0..8).map(|idx| {
            let provider = provider.clone();
            async move { provider.chat(chat_request(&format!("request-{idx}"))).await }
        })),
    )
    .await
    .expect("the cap admits two concurrent calls");

    assert!(results.iter().all(Result::is_ok));
    assert_eq!(max_seen.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 8);
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_uses_exact_response_cache() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let trace_sink = Arc::new(InMemoryTraceSink::default());
    let provider = QueuedChatProvider::new(
        SlowCountingChat::new(active, max_seen, calls.clone()),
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

    let first = provider.chat(chat_request("hello")).await.unwrap();
    let second = provider.chat(chat_request("hello")).await.unwrap();

    assert_eq!(first.text, "hello");
    assert_eq!(second.text, "hello");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let records = trace_sink.records();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].cache.response_cache, CacheStatus::Miss);
    assert_eq!(records[1].cache.response_cache, CacheStatus::Hit);
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_trace_separates_queue_wait_from_provider_time() {
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let trace_sink = Arc::new(InMemoryTraceSink::default());
    let unique_model = format!(
        "timing-{}",
        TEST_QUEUE_COUNTER.fetch_add(1, Ordering::SeqCst)
    );
    let rate_state = ModelRateState::default();
    let provider = QueuedChatProvider::new(
        SlowCountingChat {
            // Reproduce a slow first request and a provider call above the old 500 ms bound.
            delay: Duration::from_millis(600),
            ..SlowCountingChat::new_with_identity(
                active,
                max_seen,
                calls,
                ModelIdentity::new("chat", "test", unique_model),
            )
        },
        queue,
        "worker",
        ModelQueueConfig {
            max_in_flight: 1,
            lease_seconds: 60,
            logical_retry_attempts: 1,
            retry_attempts: 1,
            retry_jitter_seconds: 0,
            request_timeout_seconds: Some(60),
            requests_per_minute: Some(60),
            input_units_per_minute: None,
            response_cache_dir: None,
            ..ModelQueueConfig::default()
        },
    )
    .with_rate_state(rate_state.clone())
    .with_spend_ledger(test_spend::ledger(), None)
    .with_trace_sink(trace_sink.clone());

    let observed_throttle_wait = tokio::time::timeout(Duration::from_secs(60), async {
        provider.chat(chat_request("first")).await.unwrap();

        // Keep the second request waiting for rate budget until this test
        // replenishes it, independently of how long the first call took.
        let budget_checked_at = {
            let mut buckets = rate_state.buckets.lock().unwrap();
            assert_eq!(buckets.len(), 1);
            let bucket = buckets.values_mut().next().unwrap();
            bucket.tokens = 0.0;
            bucket.rate_per_second = 0.001; // Cannot refill within the hang guard.
            bucket.updated_at = Instant::now();
            bucket.updated_at
        };
        tokio::time::advance(Duration::from_millis(1)).await;
        let mut second = std::pin::pin!(provider.chat(chat_request("second")));
        loop {
            assert!(
                futures::poll!(&mut second).is_pending(),
                "second call must wait for budget"
            );
            let checked = rate_state
                .buckets
                .lock()
                .unwrap()
                .values()
                .next()
                .unwrap()
                .updated_at
                != budget_checked_at;
            if checked {
                break;
            }
            tokio::task::yield_now().await;
        }
        // The budget check has happened and no grant is available. Observe
        // only the interval we control, excluding enqueue and provider work.
        // Leave the future parked in this rate sleep until replenishment,
        // so even a slow observer cannot include work between wait slices.
        let observed_at = Instant::now();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let observed = {
            let mut buckets = rate_state.buckets.lock().unwrap();
            let observed = observed_at.elapsed();
            let bucket = buckets.values_mut().next().unwrap();
            bucket.tokens = bucket.capacity;
            observed
        };
        second.await.unwrap();
        observed
    })
    .await
    .expect("queued chat calls must finish within the hang guard");

    let records = trace_sink.records();
    assert_eq!(records.len(), 2);
    assert!(observed_throttle_wait.as_millis() > 0);
    assert!(
        records[1]
            .timing
            .throttle_wait_ms
            .expect("throttle wait is recorded")
            >= observed_throttle_wait.as_millis() as u64,
        "controlled budget wait must be attributed to throttle time: {:?}; observed {observed_throttle_wait:?}",
        records[1].timing
    );
    for record in &records {
        let timing = &record.timing;
        let queued = timing.queued_ms.expect("queued time is recorded");
        let queue_wait = timing.queue_wait_ms.expect("queue wait is recorded");
        let throttle_wait = timing.throttle_wait_ms.expect("throttle wait is recorded");
        let provider = timing.provider_ms.expect("provider time is recorded");
        let total = timing.total_ms.expect("total time is recorded");
        assert_eq!(
            queued,
            queue_wait + throttle_wait,
            "queue and throttle wait must partition queued time: {timing:?}"
        );
        // Queue/throttle waits end before the provider starts. Counting either again
        // as provider time would exceed the total elapsed time.
        assert!(
            total >= queued + provider,
            "queued and provider time must not overlap: {timing:?}"
        );
    }
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_rate_budget_wait_does_not_hold_running_slot() {
    #[derive(Default)]
    struct Events(Mutex<Vec<symbiotic_queue::QueueEvent>>);
    #[async_trait]
    impl symbiotic_queue::QueueEventSink for Events {
        async fn record_queue_event(&self, event: symbiotic_queue::QueueEvent) {
            self.0.lock().unwrap().push(event);
        }
    }
    let events = Arc::new(Events::default());
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_event_sink(events.clone()),
    );
    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let unique_model = format!(
        "budget-slot-{}",
        TEST_QUEUE_COUNTER.fetch_add(1, Ordering::SeqCst)
    );
    let provider = QueuedChatProvider::new(
        SlowCountingChat::new_with_identity(
            active,
            max_seen,
            calls,
            ModelIdentity::new("chat", "test", unique_model),
        ),
        queue.clone(),
        "worker",
        ModelQueueConfig {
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
        },
    )
    .with_spend_ledger(test_spend::ledger(), None);

    provider.chat(chat_request("first")).await.unwrap();
    let second = tokio::spawn({
        let provider = provider.clone();
        async move { provider.chat(chat_request("second")).await }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut statuses = Vec::new();
    for event in events.0.lock().unwrap().iter() {
        if statuses
            .iter()
            .any(|(item_id, _): &(QueueItemId, QueueStatus)| *item_id == event.item_id)
        {
            continue;
        }
        if let Some(item) = queue.get(&event.item_id).unwrap() {
            statuses.push((item.item_id, item.status));
        }
    }

    assert!(
        statuses
            .iter()
            .any(|(_, status)| *status == QueueStatus::Pending),
        "rate-paced request should remain pending before it can claim a slot: {statuses:?}"
    );
    assert!(
        statuses
            .iter()
            .all(|(_, status)| *status != QueueStatus::Running),
        "rate-budget sleeps must not occupy running queue slots: {statuses:?}"
    );

    second.await.unwrap().unwrap();
}

#[cfg(feature = "queue")]
#[tokio::test]
async fn regression_prescreening_cache_misses_and_clean_rebuild_is_reusable() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let dir = tempfile::tempdir().unwrap();
        let cache = DirResponseCache::new(dir.path().to_path_buf());
        let queue = Arc::new(
            SqliteQueue::in_memory()
                .unwrap()
                .with_clock(test_clock::clock()),
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let raw = SlowCountingChat::new(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            calls.clone(),
        );
        let request = chat_request("PRIVATE_PROMPT");
        let request_hash = hash_json(&request).unwrap();
        let request_value = serde_json::to_value(&request).unwrap();
        let mut descriptor = raw.descriptor().clone();
        let binding: Option<symbiotic_core::BindingIdentity> = None;
        descriptor.metadata = serde_json::json!({
            "configuration": descriptor.metadata,
            "binding": binding,
        });
        // Pin the scope used before provider identities were screened against requests.
        let old_scope = hash_json(&(&descriptor, &binding, raw.credential_fingerprint())).unwrap();
        let mut old_trace = success_trace(
            raw.descriptor(),
            None,
            None,
            request_hash.clone(),
            Some("old answer"),
        );
        old_trace.usage.response_id = Some("PRIVATE_PROMPT".into());
        old_trace.metadata = serde_json::json!({
            "result_scope": old_scope,
            "provider": {"response_id": "PRIVATE_PROMPT"},
        });
        cache
            .store(
                &CacheEntry {
                    kind: "chat",
                    scope: Some(&old_scope),
                    request_hash: &request_hash,
                    request: &request_value,
                },
                &serde_json::to_value(ChatResponse {
                    text: "old answer".into(),
                    finish_reason: Some("stop".into()),
                    trace: old_trace,
                    raw_provider_response: None,
                })
                .unwrap(),
            )
            .unwrap();
        let traces = Arc::new(InMemoryTraceSink::default());
        let receipts = Arc::new(InMemoryReceiptSink::default());
        let spend = test_spend::ledger();
        let install = || {
            QueuedChatProvider::new(
                raw.clone(),
                queue.clone(),
                "worker",
                ModelQueueConfig {
                    request_timeout_seconds: Some(1),
                    response_cache_dir: Some(dir.path().to_path_buf()),
                    ..ModelQueueConfig::default()
                },
            )
            .with_spend_ledger(spend.clone(), None)
            .with_trace_sink(traces.clone())
            .with_receipt_sink(receipts.clone())
        };
        let rebuilt = install().chat(request.clone()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1, "old cache must miss");
        assert_eq!(rebuilt.trace.cache.response_cache, CacheStatus::Miss);
        assert_ne!(rebuilt.trace.metadata["result_scope"], old_scope);
        assert_eq!(rebuilt.text, "PRIVATE_PROMPT");

        // Cache format changes must not reset queue deduplication or spend attribution.
        let attempt_binding = hash_json(&("chat", &descriptor, &binding, &request_hash)).unwrap();
        let item = queue
            .get_item(rebuilt.trace.queue_item_id.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            item.idempotency_key,
            Some(format!(
                "{}:{old_scope}:{request_hash}:{}",
                descriptor.queue_id().0,
                hash_json(&attempt_binding).unwrap(),
            )),
        );
        // Reopen the wrapper with the same configuration, as after a restart.
        let reused = install().chat(request).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1, "clean cache must hit");
        assert_eq!(reused.trace.cache.response_cache, CacheStatus::Hit);
        assert_eq!(reused.text, rebuilt.text);
        assert_eq!(traces.records().len(), 2);
        for trace in traces.records() {
            assert_eq!(trace.usage.response_id, None);
            assert!(trace.metadata.pointer("/provider/response_id").is_none());
        }
        let receipts = receipts.receipts();
        assert!(receipts.iter().any(|r| r.status == ReceiptStatus::CacheHit));
        for receipt in receipts {
            if let Some(usage) = receipt.usage {
                assert_eq!(usage.response_id, None);
            }
            assert!(receipt.metadata.pointer("/provider/response_id").is_none());
        }
    })
    .await
    .expect("old-cache rebuild and reuse must finish within three seconds");
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_shares_cached_response_with_concurrent_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = QueuedChatProvider::new(
        SlowCountingChat::new(active, max_seen, calls.clone()),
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
    .with_spend_ledger(test_spend::ledger(), None);

    let results = futures::future::join_all((0..2).map(|_| {
        let provider = provider.clone();
        async move { provider.chat(chat_request("same request")).await }
    }))
    .await;

    assert!(results.iter().all(Result::is_ok));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_replays_succeeded_item_when_cache_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let request = chat_request("same request");
    let request_hash = hash_json(&request).unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let spend = test_spend::ledger();
    let provider = QueuedChatProvider::new(
        SlowCountingChat::new(active, max_seen, calls.clone()),
        queue.clone(),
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
    .with_spend_ledger(spend.clone(), None);

    let first = provider.chat(request.clone()).await.unwrap();
    assert_eq!(first.text, "same request");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let first_id = first.trace.queue_item_id.unwrap();
    assert_eq!(
        queue.get_item(&first_id).await.unwrap().unwrap().status,
        QueueStatus::Succeeded
    );
    let scope = std::fs::read_dir(dir.path().join("cache/chat"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let cached = scope.join(format!("{request_hash}.json"));
    assert!(cached.is_file());
    std::fs::remove_file(&cached).unwrap();

    // SlowCountingChat reports no usage, leaving spend Unknown even on success.
    // Reconcile with synthetic charge evidence before allowing another dispatch.
    let reference: SpendReceiptRef =
        serde_json::from_value(first.trace.metadata["spend_receipt"].clone()).unwrap();
    spend
        .finish(
            &reference,
            SpendState::Settled,
            Some(UsageTrace {
                input_tokens: Some(1),
                ..UsageTrace::default()
            }),
            None,
            None,
        )
        .unwrap();

    let response = provider.chat(request).await.unwrap();
    assert_eq!(response.text, "same request");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_ne!(response.trace.queue_item_id, Some(first_id));
    assert!(cached.is_file());
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_reenqueues_dead_item_until_logical_retry_limit() {
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = QueuedChatProvider::new(
        DeadThenSuccessChat::new(calls.clone()),
        queue,
        "worker",
        ModelQueueConfig {
            max_in_flight: 1,
            lease_seconds: 60,
            logical_retry_attempts: 2,
            retry_attempts: 1,
            retry_jitter_seconds: 0,
            request_timeout_seconds: Some(10),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: None,
            ..ModelQueueConfig::default()
        },
    )
    .with_spend_ledger(test_spend::ledger(), None);

    let response = provider.chat(chat_request("hello")).await.unwrap();

    assert_eq!(response.text, "hello");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_stops_at_logical_retry_limit() {
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = QueuedChatProvider::new(
        SlowUnavailableChat::new(calls.clone()),
        queue,
        "worker",
        ModelQueueConfig {
            max_in_flight: 1,
            lease_seconds: 60,
            logical_retry_attempts: 2,
            retry_attempts: 1,
            retry_jitter_seconds: 0,
            request_timeout_seconds: Some(10),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: None,
            ..ModelQueueConfig::default()
        },
    )
    .with_spend_ledger(test_spend::ledger(), None);

    let err = provider.chat(chat_request("hello")).await.unwrap_err();

    assert!(matches!(
        err,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_cache_off_calls_have_separate_logical_retry_envelopes() {
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = QueuedChatProvider::new(
        SlowUnavailableChat::new(calls.clone()),
        queue,
        "worker",
        ModelQueueConfig {
            max_in_flight: 1,
            lease_seconds: 60,
            logical_retry_attempts: 2,
            retry_attempts: 1,
            retry_jitter_seconds: 0,
            retry_base_delay_ms: 10,
            request_timeout_seconds: Some(10),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: None,
            ..ModelQueueConfig::default()
        },
    )
    .with_spend_ledger(test_spend::ledger(), None);

    let run = futures::future::join_all((0..2).map(|_| {
        let provider = provider.clone();
        async move { provider.chat(chat_request("same request")).await }
    }));
    let results = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("independent callers should finish their retry envelopes");

    assert!(results.iter().all(Result::is_err));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[cfg(feature = "queue")]
#[tokio::test(start_paused = true)]
async fn queued_chat_provider_heartbeats_long_provider_call() {
    let queue = Arc::new(
        SqliteQueue::in_memory()
            .unwrap()
            .with_clock(test_clock::clock()),
    );
    let provider = QueuedChatProvider::new(
        LeaseCrossingChat::new(),
        queue.clone(),
        "worker",
        ModelQueueConfig {
            max_in_flight: 1,
            lease_seconds: 2,
            logical_retry_attempts: 1,
            retry_attempts: 1,
            retry_jitter_seconds: 0,
            request_timeout_seconds: Some(10),
            requests_per_minute: None,
            input_units_per_minute: None,
            response_cache_dir: None,
            ..ModelQueueConfig::default()
        },
    )
    .with_spend_ledger(test_spend::ledger(), None);

    let response = provider.chat(chat_request("hello")).await.unwrap();

    let item = queue
        .get_item(response.trace.queue_item_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (response.text.as_str(), item.status, item.lease_until),
        ("hello", QueueStatus::Succeeded, None),
        "renewal must keep the claim valid through completion"
    );
}
