use super::*;

#[tokio::test]
async fn embeddings_share_attempt_binding_and_credential_boundary() {
    let mut fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    fixture.config.routes[0].provider = RouteProvider::GeminiEmbedding { dimensions: 8 };
    fixture.config.routes[0].destination =
        "https://generativelanguage.googleapis.com/v1beta".into();
    fixture.config.routes[0].model = "gemini-embedding-001".into();
    let process = fixture.process().await;
    std::fs::remove_file(fixture.dir.path().join("provider")).unwrap();
    let (mut admission, _) = fixture.attempt("embedding", 1, 1);
    let payload = ProviderPayload::Embedding(EmbeddingRequest {
        inputs: vec!["incoming input without a stored revision".into()],
        dimensions: Some(8),
        task: None,
        role_binding: None,
        source: None,
        metadata: serde_json::Value::Null,
    });
    admission.attempt.model = fixture.config.routes[0].model.clone();
    admission.attempt.input_digest = payload.digest().unwrap();
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    let granted = permit(&process, &admission).await;
    let mut changed = payload.clone();
    if let ProviderPayload::Embedding(request) = &mut changed {
        request.inputs[0] = "substituted".into();
    }
    assert!(matches!(
        exchange(
            &process,
            inject(admission.clone(), changed, granted.clone())
        )
        .await,
        Err(EgressError::InvalidRequest)
    ));
    let result = dispatched(
        exchange(&process, inject(admission, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::CredentialUnavailable);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn regression_http_connect_failure_releases_spend_and_allows_bounded_retry() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for classifier in [false, true] {
            let mut fixture = if classifier {
                consumer_profile_jev_fixture(None).await
            } else {
                Fixture::new(200, "unused".into(), Duration::ZERO).await
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            fixture.config.routes[0].destination =
                format!("http://{}/v1", listener.local_addr().unwrap());
            drop(listener);
            fixture.config.routes[0].provider_request_limit = Some(1);
            fixture.config.routes[0].timeout_seconds = 1;
            let process = fixture.process().await;
            let (first, payload) = if classifier {
                consumer_profile_classify_attempt(&fixture)
            } else {
                fixture.attempt("connect-failure", 1, 1)
            };
            for ordinal in 1..=fixture.config.routes[0].max_attempts {
                let mut attempt = first.attempt.clone();
                attempt.attempt_ordinal = ordinal;
                attempt.record_sequence = u64::from(ordinal);
                let admission = AdmissionKey::new(KEY.to_vec())
                    .unwrap()
                    .sign_attempt(attempt)
                    .unwrap();
                let granted = permit(&process, &admission).await;
                let result = dispatched(
                    exchange(
                        &process,
                        inject(admission.clone(), payload.clone(), granted),
                    )
                    .await
                    .unwrap(),
                );
                assert_eq!(result.receipt.status, DispatchStatus::ProviderFailed);
                assert_eq!(result.error, Some(EgressError::Transport));
                assert_eq!(result.receipt.spend_state, SpendState::Released);
                assert!(result.receipt_persisted);
                assert_eq!(ledger_totals(&fixture), (0, u64::from(ordinal)));
                let AttemptStatus::Failed { result: recovered } =
                    status(&process, &admission).await
                else {
                    panic!("refused connection must remain a visible failed attempt");
                };
                assert_eq!(recovered.receipt.spend_state, SpendState::Released);
                // Simulate expiry of the existing durable provider cooldown so
                // this accounting regression need not wait for production jitter.
                let db = rusqlite::Connection::open(
                    fixture
                        .config
                        .state_dir
                        .join(symbiotic_ai_runtime::QUEUE_DATABASE),
                )
                .unwrap();
                assert_eq!(
                    db.execute(
                        "UPDATE queue_cooldowns SET cooldown_until = ?1",
                        [(chrono::Utc::now() - chrono::Duration::seconds(1)).to_rfc3339()]
                    )
                    .unwrap(),
                    1
                );
            }
            let mut fourth = first.attempt;
            fourth.attempt_ordinal = 4;
            fourth.record_sequence = 4;
            let fourth = AdmissionKey::new(KEY.to_vec())
                .unwrap()
                .sign_attempt(fourth)
                .unwrap();
            assert!(matches!(
                exchange(&process, Operation::IssuePermit(fourth.into())).await,
                Err(EgressError::BudgetRefused)
            ));
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        }
    })
    .await
    .expect("connect failure retries must finish within five seconds");
}

#[tokio::test]
async fn known_zero_charge_releases_reservation_for_next_attempt() {
    let fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    std::fs::remove_file(fixture.dir.path().join("provider")).unwrap();
    for ordinal in 1..=3 {
        let (admission, payload) = fixture.attempt("zero-charge", ordinal, u64::from(ordinal));
        let admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(admission.attempt)
            .unwrap();
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert_eq!(result.receipt.spend_state, SpendState::Released);
    }
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    let (fourth, _) = fixture.attempt("zero-charge", 4, 4);
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(fourth.into())).await,
        Err(EgressError::BudgetRefused)
    ));
    assert_eq!(ledger_totals(&fixture), (0, 3));
}

#[tokio::test]
async fn expanded_gemini_wire_payload_is_refused_before_consumption() {
    expanded_wire_payload_is_refused(0).await;
}

#[tokio::test]
async fn expanded_chat_wire_payload_is_refused_before_consumption() {
    expanded_wire_payload_is_refused(1).await;
}

#[tokio::test]
async fn zero_request_pacing_is_refused_at_route_validation() {
    let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    fixture.config.routes[0].requests_per_minute = Some(0);
    assert_eq!(
        symbiotic_credential_process::validate_routes(
            &fixture.config.routes,
            fixture.config.max_frame_bytes,
        ),
        Err(EgressError::InvalidRequest)
    );
    assert!(matches!(
        CredentialProcess::open(fixture.config.clone()),
        Err(EgressError::InvalidRequest)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    fixture.config.routes[0].requests_per_minute = None;
    assert!(CredentialProcess::open(fixture.config).is_ok());
}

#[tokio::test]
async fn zero_input_pacing_is_refused_at_route_validation() {
    let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    fixture.config.routes[0].input_units_per_minute = Some(0);
    assert_eq!(
        symbiotic_credential_process::validate_routes(
            &fixture.config.routes,
            fixture.config.max_frame_bytes,
        ),
        Err(EgressError::InvalidRequest)
    );
    assert!(matches!(
        CredentialProcess::open(fixture.config.clone()),
        Err(EgressError::InvalidRequest)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    fixture.config.routes[0].input_units_per_minute = None;
    assert!(CredentialProcess::open(fixture.config).is_ok());
}

#[tokio::test]
async fn runtime_bookkeeping_failure_retains_paid_output_and_safe_diagnostic() {
    let fixture = Fixture::new(200, "paid answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let db = rusqlite::Connection::open(fixture.config.state_dir.join("queue.sqlite")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse_completion BEFORE UPDATE OF status ON queue_items
        WHEN NEW.status = 'succeeded'
        BEGIN SELECT RAISE(FAIL, 'private bookkeeping failure'); END;",
    )
    .unwrap();
    let (admission, payload) = fixture.attempt("completion-failure", 1, 1);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(&process, inject(admission.clone(), payload, granted))
            .await
            .unwrap(),
    );
    let wire = serde_json::to_value(&result).unwrap();
    assert_eq!(
        wire["diagnostics"],
        serde_json::json!(["queue_complete_failed"])
    );
    assert!(!wire.to_string().contains("private bookkeeping failure"));
    assert!(!wire.to_string().contains(SECRET));
    assert_eq!(result.error, None);
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert!(result.receipt_persisted);
    assert!(
        matches!(result.output, Some(ProviderOutput::Chat { text, .. }) if text == "paid answer")
    );
    assert_eq!(result.receipt.usage.input_tokens, Some(7));
    assert_eq!(result.receipt.usage.output_tokens, Some(3));
    assert_eq!(result.receipt.spend_state, SpendState::Settled);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    drop(process);
    let process = fixture.process().await;
    let AttemptStatus::Completed { result } = status(&process, &admission).await else {
        panic!("missing completed result");
    };
    assert_eq!(serde_json::to_value(result).unwrap(), wire);
}

#[tokio::test]
async fn conflicting_shared_route_limits_are_refused_at_startup() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    for field in ["concurrency", "requests", "input"] {
        let mut config = fixture.config.clone();
        config.routes[0].account_sharing_key =
            Some(symbiotic_ai_runtime::AccountSharingKey::new("shared"));
        let mut second = config.routes[0].clone();
        second.route = "second-route".into();
        second.tenant = "other-tenant".into();
        match field {
            "concurrency" => second.max_in_flight += 1,
            "requests" => second.requests_per_minute = Some(60),
            _ => second.input_units_per_minute = Some(1000),
        }
        config.routes.push(second);
        assert_eq!(
            symbiotic_credential_process::validate_routes(&config.routes, config.max_frame_bytes),
            Err(EgressError::InvalidRequest)
        );
        let opened = CredentialProcess::open(config);
        assert!(
            matches!(&opened, Err(EgressError::InvalidRequest)),
            "{field}: unexpected startup result {:?}",
            opened.err()
        );
    }
    let mut config = fixture.config.clone();
    let mut second = config.routes[0].clone();
    second.route = "same-limits".into();
    config.routes.push(second);
    assert!(CredentialProcess::open(config).is_ok());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn conflicting_shared_route_limits_are_validated_before_state_in_every_order() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let unopened = fixture.dir.path().join("unopened-state");
    let blocked = fixture.dir.path().join("state-is-a-file");
    std::fs::write(&blocked, b"untouched").unwrap();

    // Exhaust all 24 permutations of four routes, including two unrelated
    // account groups that must not hide the conflicting pair.
    let mut orders = vec![Vec::new()];
    for index in 0..4 {
        orders = orders
            .into_iter()
            .flat_map(|order| {
                (0..=order.len()).map(move |position| {
                    let mut next = order.clone();
                    next.insert(position, index);
                    next
                })
            })
            .collect();
    }
    assert_eq!(orders.len(), 24);
    for explicitly_shared in [false, true] {
        for field in ["concurrency", "requests", "input"] {
            // Cover both unrestricted-versus-paced and two distinct paced limits.
            for already_paced in [false, true] {
                let mut first = fixture.config.routes[0].clone();
                if explicitly_shared {
                    first.account_sharing_key =
                        Some(symbiotic_ai_runtime::AccountSharingKey::new("shared"));
                }
                if already_paced {
                    first.requests_per_minute = Some(30);
                    first.input_units_per_minute = Some(500);
                }
                let mut second = first.clone();
                second.route = "conflicting-route".into();
                if explicitly_shared {
                    second.tenant = "other-tenant".into();
                    second.account = "other-account".into();
                }
                match field {
                    "concurrency" => second.max_in_flight += 1,
                    "requests" => second.requests_per_minute = Some(60),
                    _ => second.input_units_per_minute = Some(1000),
                }
                let mut independent = first.clone();
                independent.route = "independent-route".into();
                independent.account = "independent-account".into();
                independent.account_sharing_key = None;
                let mut other_pool = first.clone();
                other_pool.route = "other-pool-route".into();
                other_pool.account_sharing_key =
                    Some(symbiotic_ai_runtime::AccountSharingKey::new("other-pool"));
                let routes = [first, second, independent, other_pool];
                for order in &orders {
                    let mut config = fixture.config.clone();
                    config.routes = order.iter().map(|&i| routes[i].clone()).collect();
                    assert_eq!(
                        symbiotic_credential_process::validate_routes(
                            &config.routes,
                            config.max_frame_bytes,
                        ),
                        Err(EgressError::InvalidRequest)
                    );
                    // Rebuilding the registry also varies its HashMaps' random seeds.
                    for state_dir in [&fixture.config.state_dir, &unopened, &blocked] {
                        let mut config = config.clone();
                        config.state_dir = state_dir.clone();
                        let opened = CredentialProcess::open(config);
                        assert!(
                            matches!(&opened, Err(EgressError::InvalidRequest)),
                            "{field}, shared={explicitly_shared}, paced={already_paced}, \
                             order={order:?}, state={state_dir:?}: {:?}",
                            opened.err()
                        );
                        assert!(!unopened.exists(), "invalid routes created state");
                        assert_eq!(std::fs::read(&blocked).unwrap(), b"untouched");
                    }
                }
            }
        }
    }
    // Valid configuration still reports actual lock/IO failures as state errors.
    assert!(matches!(
        CredentialProcess::open(fixture.config.clone()),
        Err(EgressError::StateUnavailable)
    ));
    let mut config = fixture.config.clone();
    config.state_dir = blocked;
    assert!(matches!(
        CredentialProcess::open(config),
        Err(EgressError::StateUnavailable)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    drop(process);
}

#[tokio::test]
async fn failure_before_dispatch_returns_safe_error_and_releases_reservation() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let db = rusqlite::Connection::open(fixture.config.state_dir.join("queue.sqlite")).unwrap();
    // Inject a real queue write failure after permit consumption, before HTTP.
    db.execute_batch(
        "CREATE TRIGGER refuse_queue BEFORE INSERT ON queue_items
        BEGIN SELECT RAISE(FAIL, 'synthetic queue unavailable'); END;",
    )
    .unwrap();
    let (first, payload) = fixture.attempt("pre-dispatch", 1, 1);
    let granted = permit(&process, &first).await;
    let result = dispatched(
        exchange(&process, inject(first.clone(), payload, granted))
            .await
            .unwrap(),
    );
    let wire = serde_json::to_value(&result).unwrap();
    assert_eq!(wire["error"], "state_unavailable");
    let decoded: DispatchResult = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(decoded.error, Some(EgressError::StateUnavailable));
    assert!(!wire.to_string().contains(SECRET));
    assert!(result.output.is_none());
    assert!(result.receipt_persisted);
    assert_eq!(result.receipt.spend_state, SpendState::Released);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    drop(process);
    db.execute_batch("DROP TRIGGER refuse_queue").unwrap();
    let process = fixture.process().await;
    let stored = exchange(&process, Operation::Receipt(signed_id(&first)))
        .await
        .unwrap();
    assert!(matches!(
        stored,
        Reply::Receipt(Some(DispatchReceipt {
            spend_state: SpendState::Released,
            ..
        }))
    ));
    let (retry, payload) = fixture.attempt("pre-dispatch", 2, 2);
    let granted = permit(&process, &retry).await;
    let result = dispatched(
        exchange(&process, inject(retry, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}
