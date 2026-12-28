use super::*;

#[tokio::test]
async fn recovery_lost_permit_reply_reattaches_after_restart() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("lost-permit", 1, 10);
    let committed = permit(&process, &admission).await;
    drop(process);
    let process = fixture.process().await;
    let recovered = permit(&process, &admission).await;
    assert_eq!(committed.token, recovered.token);
    assert_eq!(committed.attempt_digest, recovered.attempt_digest);
    let result = dispatched(
        exchange(&process, inject(admission, payload, recovered))
            .await
            .unwrap(),
    );
    assert!(result.error.is_none());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recovery_lost_completion_reply_survives_restart_with_output_and_usage() {
    let fixture = Fixture::new(200, "retained answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("lost-completion", 1, 10);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(
            &process,
            inject(admission.clone(), payload, granted.clone()),
        )
        .await
        .unwrap(),
    );
    assert!(result.receipt_persisted);
    assert_eq!(
        serde_json::to_value(&result.receipt.usage).unwrap()["reported_cost_usd"],
        "0.00001234567890123456789"
    );
    assert_eq!(result.receipt.usage.cost_micro_usd, None);
    assert!(matches!(result.receipt.spend_state, SpendState::Settled));
    drop(process);
    let process = fixture.process().await;
    let AttemptStatus::Completed { result: recovered } = status(&process, &admission).await else {
        panic!("missing result");
    };
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        serde_json::to_value(recovered).unwrap()
    );
    let Reply::Permit(reattached) = exchange(&process, Operation::IssuePermit(admission.into()))
        .await
        .unwrap()
    else {
        panic!("missing permit");
    };
    assert_eq!(reattached.permit.token, granted.token);
    assert!(matches!(reattached.status, AttemptStatus::Completed { .. }));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn recovery_same_identity_with_different_signed_digest_is_refused() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, _) = fixture.attempt("digest-mismatch", 1, 10);
    permit(&process, &admission).await;
    let key = AdmissionKey::new(KEY.to_vec()).unwrap();
    for field in 0..4 {
        let mut changed = admission.attempt.clone();
        match field {
            0 => changed.record_sequence += 1,
            1 => changed.input_digest = "c".repeat(64),
            2 => changed.recovery_expires_at += 1,
            _ => changed.expires_at += 1,
        }
        assert!(matches!(
            exchange(
                &process,
                Operation::IssuePermit(key.sign_attempt(changed).unwrap().into())
            )
            .await,
            Err(EgressError::InvalidRequest)
        ));
    }
    let mut signed_id = key.sign_attempt_id(admission.attempt.attempt_id()).unwrap();
    signed_id.attempt_id.tenant = "other".into();
    assert!(matches!(
        exchange(&process, Operation::AttemptStatus(signed_id.clone())).await,
        Err(EgressError::Unauthorized)
    ));
    assert!(matches!(
        exchange(&process, Operation::Receipt(signed_id)).await,
        Err(EgressError::Unauthorized)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_failed_status_preserves_safe_error_and_charge() {
    let fixture = Fixture::new(500, SECRET.into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("failed-status", 1, 10);
    let granted = permit(&process, &admission).await;
    exchange(&process, inject(admission.clone(), payload, granted))
        .await
        .unwrap();
    let AttemptStatus::Failed { result } = status(&process, &admission).await else {
        panic!("missing failure");
    };
    assert!(result.error.is_some());
    assert!(result.output.is_none());
    assert!(matches!(result.receipt.spend_state, SpendState::Unknown));
    assert!(!serde_json::to_string(&result).unwrap().contains(SECRET));
}

#[tokio::test]
async fn recovery_expired_status_does_not_retain_late_completion() {
    let fixture = Fixture::new(200, "expired answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (mut admission, payload) = fixture.attempt("expired-status", 1, 10);
    admission.attempt.recovery_expires_at = 102; // Declared window already elapsed.
    admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(&process, inject(admission.clone(), payload, granted))
            .await
            .unwrap(),
    );
    assert!(result.receipt_persisted);
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Expired
    ));
    drop(process);
    let process = fixture.process().await;
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Expired
    ));
    assert!(matches!(
        exchange(&process, Operation::Receipt(signed_id(&admission)))
            .await
            .unwrap(),
        Reply::Receipt(Some(_))
    ));
    let Reply::Permit(grant) = exchange(&process, Operation::IssuePermit(admission.into()))
        .await
        .unwrap()
    else {
        panic!("missing permit");
    };
    assert!(matches!(grant.status, AttemptStatus::Expired));
    let db = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM egress_permits WHERE result IS NOT NULL",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recovery_idle_server_purges_completed_results_at_deadline() {
    let fixture = Fixture::new(200, "short-lived answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("idle-expiry", 1, 10);
    let granted = permit(&process, &admission).await;
    exchange(&process, inject(admission.clone(), payload, granted))
        .await
        .unwrap();
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Completed { .. }
    ));
    let listener = server::bind(&process).unwrap();
    let task = tokio::spawn(server::serve(process.clone(), listener));
    let db = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    // Advance the stored deadline in this fixture so slow debug builds cannot
    // expire the answer before the test observes completion. The registry test
    // separately checks the exact signed deadline boundary with an injected time.
    db.execute("UPDATE egress_permits SET recovery_expires_at=0", [])
        .unwrap();
    // No further IPC/handle requests: the daemon must expire results while idle.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let retained: u64 = db
                .query_row(
                    "SELECT count(*) FROM egress_permits WHERE result IS NOT NULL",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap()
                .try_into()
                .unwrap();
            if retained == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Expired
    ));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn recovery_concurrent_permit_requests_share_one_capability() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, _) = fixture.attempt("concurrent-issue", 1, 10);
    let (first, second) = tokio::join!(permit(&process, &admission), permit(&process, &admission));
    assert_eq!(first.token, second.token);
    assert_eq!(first.attempt_digest, second.attempt_digest);
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Permitted
    ));
    let request = Request {
        version: 1,
        operation: Operation::IssuePermit(admission.into()),
    };
    assert!(matches!(
        InProcessEgressClient::new(process.clone())
            .exchange(request)
            .await
            .unwrap()
            .result,
        Err(EgressError::Version)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_disconnected_peer_does_not_stop_socket_server() {
    let fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let listener = server::bind(&process).unwrap();
    // Disconnect before accept/peer authentication, as can happen with a lost reply.
    let stream = tokio::net::UnixStream::connect(&fixture.config.socket_path)
        .await
        .unwrap();
    drop(stream);
    let task = tokio::spawn(server::serve(process, listener));
    tokio::task::yield_now().await;
    assert!(
        !task.is_finished(),
        "one disconnected peer stopped the server: {:?}",
        task.await
    );
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn independent_tenant_routes_accept_different_account_policies() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let mut config = fixture.config.clone();
    let mut second = config.routes[0].clone();
    second.tenant = "other-tenant".into();
    second.max_in_flight = 1;
    second.requests_per_minute = Some(60);
    config.routes.push(second);
    assert!(CredentialProcess::open(config).is_ok());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn spend_concurrent_dispatches_on_one_account_share_one_durable_budget() {
    let mut fixture = Fixture::new(200, "answer".into(), Duration::from_millis(30)).await;
    fixture.config.routes[0].provider_request_limit = Some(1);
    let process = fixture.process().await;
    let (a, pa) = fixture.attempt("first-account-call", 1, 1);
    let (b, pb) = fixture.attempt("second-account-call", 1, 2);
    let ap = permit(&process, &a).await;
    let bp = permit(&process, &b).await;
    let (ra, rb) = tokio::join!(
        exchange(&process, inject(a, pa, ap)),
        exchange(&process, inject(b, pb, bp))
    );
    assert_eq!([&ra, &rb].iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        [&ra, &rb]
            .iter()
            .filter(|r| matches!(r, Err(EgressError::BudgetRefused)))
            .count(),
        1
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn retrieval_dispatch_supports_keyless_permits_and_one_provider_request() {
    use symbiotic_ai_runtime::model::{ModelAdapter, RerankRequest};
    for adapter in [
        ModelAdapter::OpenAiEmbedding,
        ModelAdapter::OllamaEmbedding,
        ModelAdapter::CohereRerank,
    ] {
        for keyless in [false, true] {
            for measured_usage in [false, true] {
                let rerank = adapter == ModelAdapter::CohereRerank;
                let body = match adapter {
                    ModelAdapter::CohereRerank => {
                        r#"{"results":[{"index":0,"relevance_score":0.8}]}"#
                    }
                    ModelAdapter::OllamaEmbedding => r#"{"embedding":[1,2]}"#,
                    _ => r#"{"data":[{"index":0,"embedding":[1,2]}]}"#,
                };
                let mut body: serde_json::Value = serde_json::from_str(body).unwrap();
                if measured_usage {
                    body["usage"] = serde_json::json!({"cost": "0.001"});
                }
                let mut fixture = Fixture::with_http_response(
                    200,
                    body.to_string(),
                    Duration::ZERO,
                    "null",
                    true,
                    keyless,
                )
                .await;
                let route = &mut fixture.config.routes[0];
                route.provider_request_limit = Some(1);
                if keyless {
                    route.secret = SecretSource::None;
                    route.secret_ref.clear();
                }
                route.provider = if rerank {
                    RouteProvider::CohereRerank {
                        operator: "test".into(),
                        rerank_input_bytes: 64,
                        rerank_candidates: 2,
                        rerank_context_tokens: 16,
                        rerank_query_tokens: 8,
                    }
                } else {
                    RouteProvider::CompatibleEmbedding {
                        adapter,
                        operator: "test".into(),
                        dimensions: 2,
                        embedding_full_dimensions: 1024,
                        embedding_input_tokens: 16,
                    }
                };
                if !rerank {
                    let mut collision = fixture.config.clone();
                    let mut other = collision.routes[0].clone();
                    other.route = "other".into();
                    if let RouteProvider::CompatibleEmbedding { adapter, .. } = &mut other.provider
                    {
                        *adapter = if *adapter == ModelAdapter::OpenAiEmbedding {
                            ModelAdapter::OllamaEmbedding
                        } else {
                            ModelAdapter::OpenAiEmbedding
                        };
                    }
                    collision.routes.push(other);
                    assert!(CredentialProcess::open(collision).is_err());
                }
                let process = fixture.process().await;
                let (admission, _) = fixture.attempt("retrieval", 1, 10);
                let payload = if rerank {
                    ProviderPayload::Rerank(RerankRequest {
                        query: "query".into(),
                        documents: vec!["candidate".into()],
                        top_k: Some(1),
                        role_binding: None,
                        source: None,
                        metadata: serde_json::Value::Null,
                    })
                } else {
                    ProviderPayload::Embedding(EmbeddingRequest {
                        inputs: vec!["input".into()],
                        dimensions: Some(2),
                        task: None,
                        role_binding: None,
                        source: None,
                        metadata: serde_json::Value::Null,
                    })
                };
                let mut attempt = admission.attempt;
                {
                    let mut oversized = payload.clone();
                    match &mut oversized {
                        ProviderPayload::Rerank(request) => request.documents[0] = "x".repeat(17),
                        ProviderPayload::Embedding(request) => request.inputs[0] = "x".repeat(17),
                        _ => unreachable!(),
                    }
                    let (oversized_admission, _) =
                        fixture.attempt("retrieval-over-capacity", 1, 10);
                    let mut oversized_attempt = oversized_admission.attempt;
                    oversized_attempt.input_digest = oversized.digest().unwrap();
                    let oversized_admission = AdmissionKey::new(KEY.to_vec())
                        .unwrap()
                        .sign_attempt(oversized_attempt)
                        .unwrap();
                    let oversized_permit = permit(&process, &oversized_admission).await;
                    assert!(matches!(
                        exchange(
                            &process,
                            inject(oversized_admission.clone(), oversized, oversized_permit)
                        )
                        .await,
                        Err(EgressError::LimitExceeded)
                    ));
                    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
                    assert_eq!(ledger_totals(&fixture), (0, 0));
                    assert!(matches!(
                        status(&process, &oversized_admission).await,
                        AttemptStatus::Permitted
                    ));
                }
                attempt.input_digest = payload.digest().unwrap();
                let admission = AdmissionKey::new(KEY.to_vec())
                    .unwrap()
                    .sign_attempt(attempt)
                    .unwrap();
                let token = permit(&process, &admission).await;
                let operation = inject(admission.clone(), payload.clone(), token);
                let result = dispatched(exchange(&process, operation.clone()).await.unwrap());
                assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
                assert_eq!(
                    result.receipt.spend_state,
                    if measured_usage {
                        SpendState::Settled
                    } else {
                        SpendState::Unknown
                    }
                );
                assert!(result.error.is_none());
                assert!(result.output.is_some());
                assert!(result.receipt_persisted);
                let encoded = serde_json::to_string(&result).unwrap();
                serde_json::from_str::<DispatchResult>(&encoded).unwrap_or_else(|error| {
                    panic!(
                        "{adapter:?}, keyless={keyless}, measured_usage={measured_usage}: {error}"
                    )
                });
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
                assert!(exchange(&process, operation).await.is_err());
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
                assert_eq!(ledger_totals(&fixture), (1, 1));
                let ledger = symbiotic_ai_runtime::spend::SqliteSpendLedger::open(
                    &fixture
                        .config
                        .state_dir
                        .join(symbiotic_ai_runtime::QUEUE_DATABASE),
                )
                .unwrap();
                use symbiotic_ai_runtime::model::SpendLedger;
                let canonical = ledger.receipt(&result.receipt.reference).unwrap().unwrap();
                assert_eq!(
                    canonical.state,
                    if measured_usage {
                        symbiotic_ai_runtime::SpendState::Settled
                    } else {
                        symbiotic_ai_runtime::SpendState::Unknown
                    }
                );
                let mut next_attempt = admission.attempt.clone();
                next_attempt.invocation_id = "retrieval-next".into();
                let next = AdmissionKey::new(KEY.to_vec())
                    .unwrap()
                    .sign_attempt(next_attempt)
                    .unwrap();
                let next_permit = permit(&process, &next).await;
                assert!(matches!(
                    exchange(&process, inject(next, payload, next_permit)).await,
                    Err(EgressError::BudgetRefused)
                ));
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
                assert_eq!(ledger_totals(&fixture), (1, 1));
                drop(process);
                let reopened = fixture.process().await;
                let AttemptStatus::Completed { result: recovered } =
                    status(&reopened, &admission).await
                else {
                    panic!("retrieval completion missing after restart");
                };
                assert_eq!(
                    serde_json::to_value(&result).unwrap(),
                    serde_json::to_value(recovered).unwrap()
                );
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
                assert!(!serde_json::to_string(&result).unwrap().contains(SECRET));
            }
        }
    }
}

#[tokio::test]
async fn grant_revocation_preserves_accepted_handoff_and_accounting() {
    let response_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let fixture = Fixture::with_response_gate(
        200,
        "accepted answer".into(),
        Duration::ZERO,
        r#""0.00001234567890123456789""#,
        false,
        false,
        Some(response_gate.clone()),
    )
    .await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("accepted-before-revocation", 1, 10);
    let granted = permit(&process, &admission).await;
    let operation = inject(admission.clone(), payload, granted);
    let worker = process.clone();
    let task = tokio::spawn(async move { dispatched(exchange(&worker, operation).await.unwrap()) });
    let retained = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let AttemptStatus::Dispatched { receipt } = status(&process, &admission).await {
                break receipt;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(retained.attempt_id, admission.attempt.attempt_id());
    assert_eq!(retained.spend_state, SpendState::Unknown);
    revoke(&process, 11).await;
    response_gate.add_permits(1);
    let result = task.await.unwrap();
    assert_eq!(result.receipt.reference, retained.reference);
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert_eq!(result.receipt.spend_state, SpendState::Settled);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
    drop(process);
    let process = fixture.process().await;
    let AttemptStatus::Completed { result: recovered } = status(&process, &admission).await else {
        panic!("accepted handoff lost after revision change");
    };
    assert_eq!(recovered.receipt.reference, retained.reference);
    let Reply::Receipt(Some(receipt)) =
        exchange(&process, Operation::Receipt(signed_id(&admission)))
            .await
            .unwrap()
    else {
        panic!("accepted receipt lost");
    };
    assert_eq!(receipt.reference, retained.reference);
    assert_eq!(receipt.spend_state, SpendState::Settled);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn grant_revision_requires_authenticated_initial_publication() {
    let fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    let process = CredentialProcess::open(fixture.config.clone()).unwrap();
    let (admission, _) = fixture.attempt("no-publication", 1, 10);
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(admission.clone().into())).await,
        Err(EgressError::RouteRefused)
    ));
    let Operation::PublishGrantRevision(mut signed) = publish_revision(1) else {
        unreachable!()
    };
    signed.grant.revision = 2;
    assert!(matches!(
        exchange(&process, Operation::PublishGrantRevision(signed)).await,
        Err(EgressError::Unauthorized)
    ));
    revoke(&process, 1).await;
    revoke(&process, 1).await;
    permit(&process, &admission).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(ledger_totals(&fixture), (0, 0));
}

#[tokio::test]
async fn failed_settlement_keeps_typed_receipt_unknown_and_preserves_paid_output() {
    let fixture = Fixture::new(200, "paid answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("failed-settlement", 1, 10);
    let permit = permit(&process, &admission).await;
    let conn = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_completion BEFORE UPDATE OF finished ON egress_permits
        BEGIN SELECT RAISE(ABORT, 'synthetic completion failure'); END;",
    )
    .unwrap();
    let operation = inject(admission.clone(), payload, permit);
    let result = dispatched(exchange(&process, operation.clone()).await.unwrap());
    assert!(result.output.is_some());
    assert_eq!(result.receipt.usage.input_tokens, Some(7));
    assert!(!result.receipt_persisted);
    assert_eq!(result.receipt.spend_state, SpendState::Unknown);
    assert_eq!(ledger_totals(&fixture), (1, 1));
    let reference = result.receipt.reference;
    drop(conn);
    drop(process);
    let process = fixture.process().await;
    let AttemptStatus::Dispatched { receipt } = status(&process, &admission).await else {
        panic!("failed settlement lost its accepted receipt");
    };
    assert_eq!(receipt.reference, reference);
    assert_eq!(receipt.spend_state, SpendState::Unknown);
    assert!(matches!(
        exchange(&process, operation).await,
        Err(EgressError::PermitRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn frame_config_refuses_identity_fields_that_cannot_fit_with_the_response() {
    let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let response_bytes = fixture.config.routes[0].max_response_bytes;
    let largest_field = (fixture.config.max_frame_bytes as usize - 4096 - 4 * response_bytes) / 24;
    fixture.config.routes[0].max_field_bytes = largest_field;
    let process = CredentialProcess::open(fixture.config.clone()).unwrap();
    drop(process);
    for field_bytes in [
        largest_field + 1,
        fixture.config.max_frame_bytes as usize,
        usize::MAX,
    ] {
        fixture.config.routes[0].max_field_bytes = field_bytes;
        let error = CredentialProcess::open(fixture.config.clone())
            .err()
            .expect("oversized route must be refused");
        assert_eq!(
            symbiotic_credential_process::validate_routes(
                &fixture.config.routes,
                fixture.config.max_frame_bytes,
            ),
            Err(error)
        );
        for setting in ["max_frame_bytes", "max_field_bytes", "max_response_bytes"] {
            assert!(
                error.to_string().contains(setting),
                "missing {setting}: {error}"
            );
        }
    }
    fixture.config.routes[0].max_field_bytes = 1;
    fixture.config.routes[0].max_response_bytes = 1;
    fixture.config.routes[0].max_input_bytes = 1;
    for frame_bytes in [4096, 4123] {
        fixture.config.max_frame_bytes = frame_bytes;
        let error = CredentialProcess::open(fixture.config.clone())
            .err()
            .expect("frame must fit envelope and one field");
        assert_eq!(
            symbiotic_credential_process::validate_routes(
                &fixture.config.routes,
                fixture.config.max_frame_bytes,
            ),
            Err(error)
        );
        assert!(error.to_string().contains("max_frame_bytes"));
    }
    fixture.config.max_frame_bytes = 4124;
    CredentialProcess::open(fixture.config.clone()).unwrap();
}
