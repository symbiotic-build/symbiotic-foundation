use super::*;

const ANSWER_RECOVERY_MARKER: &str = "AnswerRecoveryOffMarker7e41";
const CLASSIFY_RECOVERY_MARKER: &str = "0.3141592653589793";

fn state_has_bytes(dir: &std::path::Path, marker: &str) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            state_has_bytes(&path, marker)
        } else {
            std::fs::read(&path)
                .unwrap()
                .windows(marker.len())
                .any(|bytes| bytes == marker.as_bytes())
        }
    })
}

async fn answer_recovery_fixture(classify: bool) -> Fixture {
    let body = if classify {
        serde_json::json!({"model":"test-model", "id":ANSWER_RECOVERY_MARKER,
            "answers":{"continue":{"type":"noul","noul":0.3141592653589793},
            "parent":{"type":"choice","choice":"none","probabilities":{"previous":0.25,"none":0.75}},
            "strength":{"type":"score","score":0.75,"probabilities":{"0":0.25,"1":0.75}}},
            "usage":{"input_tokens":7,"output_tokens":3,"cost":"0.001"},
            "debug":ANSWER_RECOVERY_MARKER})
    } else {
        serde_json::json!({"model":ANSWER_RECOVERY_MARKER, "id":ANSWER_RECOVERY_MARKER,
            "choices":[{"message":{"content":ANSWER_RECOVERY_MARKER,"reasoning_content":ANSWER_RECOVERY_MARKER},
                "finish_reason":ANSWER_RECOVERY_MARKER}],
            "usage":{"prompt_tokens":7,"completion_tokens":3,"cost":"0.001"}})
    };
    let mut fixture =
        Fixture::with_http_response(200, body.to_string(), Duration::ZERO, "0", true, false).await;
    if classify {
        fixture.config.routes[0].provider = RouteProvider::JevClassifier {
            operator: "test".into(),
        };
    }
    fixture
}

#[tokio::test]
async fn regression_answer_recovery_direct_never_writes_answers_or_usage_text() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for classify in [false, true] {
            for off in [false, true] {
                let mut fixture = answer_recovery_fixture(classify).await;
                if off {
                    fixture.config.routes[0].answer_recovery =
                        symbiotic_credential_process::AnswerRecovery::Off;
                }
                let process = fixture.process().await;
                let (mut admission, payload) = if classify {
                    consumer_profile_classify_attempt(&fixture)
                } else {
                    fixture.attempt("answer-recovery", 1, 1)
                };
                // Off does not require a future answer recovery window.
                if off {
                    admission.attempt.recovery_expires_at = admission.attempt.recorded_at;
                    admission = AdmissionKey::new(KEY.to_vec())
                        .unwrap()
                        .sign_attempt(admission.attempt)
                        .unwrap();
                }
                let granted = permit(&process, &admission).await;
                let result = dispatched(
                    exchange(
                        &process,
                        inject(admission.clone(), payload.clone(), granted.clone()),
                    )
                    .await
                    .unwrap(),
                );
                assert!(result.error.is_none() && result.receipt_persisted);
                let live = serde_json::to_string(&result.output).unwrap();
                assert!(live.contains(if classify {
                    CLASSIFY_RECOVERY_MARKER
                } else {
                    ANSWER_RECOVERY_MARKER
                }));
                let reference = result.receipt.reference.clone();
                assert_eq!(result.receipt.usage.input_tokens, Some(7));
                assert_eq!(
                    result.receipt.usage.reported_cost_usd.as_deref(),
                    Some("0.001")
                );
                // Check while WAL and shared-memory files exist, then after reopen too.
                assert_eq!(
                    state_has_bytes(&fixture.config.state_dir, ANSWER_RECOVERY_MARKER),
                    !off
                );
                if classify {
                    assert_eq!(
                        state_has_bytes(&fixture.config.state_dir, CLASSIFY_RECOVERY_MARKER),
                        !off
                    );
                }
                drop(result);
                drop(process);
                let process = fixture.process().await;
                let receipt = match status(&process, &admission).await {
                    AttemptStatus::FinishedWithoutAnswer { receipt } if off => receipt,
                    AttemptStatus::Completed { result } if !off => {
                        assert!(serde_json::to_string(&result.output).unwrap().contains(
                            if classify {
                                CLASSIFY_RECOVERY_MARKER
                            } else {
                                ANSWER_RECOVERY_MARKER
                            }
                        ));
                        result.receipt
                    }
                    _ => panic!("wrong recovered state"),
                };
                assert_eq!(receipt.reference, reference);
                assert_eq!(receipt.status, DispatchStatus::Succeeded);
                assert_eq!(receipt.spend_state, SpendState::Settled);
                assert_eq!(receipt.usage.input_tokens, Some(7));
                assert_eq!(receipt.usage.output_tokens, Some(3));
                assert_eq!(receipt.usage.reported_cost_usd.as_deref(), Some("0.001"));
                // The chat fixture's id and model repeat its reasoning_content, so they are never
                // stored as usage identity, with or without answer recovery (#93).
                let echoes_reasoning = !classify;
                assert_eq!(receipt.usage.response_id.is_none(), off || echoes_reasoning);
                assert_eq!(
                    receipt.usage.served_model.is_none(),
                    off || echoes_reasoning
                );
                assert_eq!(
                    state_has_bytes(&fixture.config.state_dir, ANSWER_RECOVERY_MARKER),
                    !off
                );
                assert!(matches!(
                    exchange(&process, inject(admission, payload, granted)).await,
                    Err(EgressError::PermitRefused)
                ));
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
                assert_eq!(ledger_totals(&fixture), (1, 1));
            }
        }
    })
    .await
    .expect("bounded direct answer recovery test");
}

#[tokio::test]
async fn regression_answer_recovery_jobs_never_write_paid_results() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for classify in [false, true] {
            let mut fixture = answer_recovery_fixture(classify).await;
            fixture.config.routes[0].answer_recovery =
                symbiotic_credential_process::AnswerRecovery::Off;
            let client = InProcessEgressClient::new(fixture.process().await);
            let mut input = queued(&fixture, "no-answer-job");
            if classify {
                let (_, payload) = consumer_profile_classify_attempt(&fixture);
                input.payload = payload;
                input.admission.attempt.input_digest = input.payload.digest().unwrap();
                input.admission = AdmissionKey::new(KEY.to_vec())
                    .unwrap()
                    .sign_attempt(input.admission.attempt)
                    .unwrap();
            }
            let id = enqueue_id(&client, input.clone()).await;
            let row = wait_job(&client, &id, JobState::Succeeded).await;
            let reference = row.receipt.clone().unwrap();
            assert!(row.result_expired && row.output.is_none());
            assert!(!state_has_bytes(
                &fixture.config.state_dir,
                ANSWER_RECOVERY_MARKER
            ));
            assert!(!state_has_bytes(
                &fixture.config.state_dir,
                CLASSIFY_RECOVERY_MARKER
            ));
            drop(client);
            let client = InProcessEgressClient::new(reopen_jobs(&fixture).await);
            let JobsReply::Completions(page) = job_call(
                &client,
                JobsCommand::Completions {
                    after: None,
                    limit: 1,
                    max_bytes: 65536,
                    wait_seconds: 0,
                },
            )
            .await
            .unwrap() else {
                panic!("completions")
            };
            assert_eq!(page.items.len(), 1);
            assert!(page.items[0].output.is_none());
            assert!(page.items[0].delivery.completion.result_expired);
            assert_eq!(page.items[0].delivery.completion.state, JobState::Succeeded);
            assert_eq!(
                page.items[0].delivery.completion.receipt.as_deref(),
                Some(reference.as_str())
            );
            let conn = rusqlite::Connection::open(
                fixture
                    .config
                    .state_dir
                    .join(symbiotic_ai_runtime::QUEUE_DATABASE),
            )
            .unwrap();
            let (usage, recovery, output): (String, Option<String>, String) = conn
                .query_row(
                    "SELECT usage,recovery,output FROM spend_receipts WHERE reference=?1",
                    [&reference],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            let usage: serde_json::Value = serde_json::from_str(&usage).unwrap();
            assert_eq!(usage["input_tokens"], 7);
            assert_eq!(usage["output_tokens"], 3);
            assert_eq!(usage["reported_cost_usd"], "0.001");
            assert!(usage["response_id"].is_null() && usage["served_model"].is_null());
            assert!(recovery.is_none());
            assert_eq!(output, r#"{"output_received":true}"#);
            assert_eq!(enqueue_id(&client, input).await, id);
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            assert_eq!(ledger_totals(&fixture), (1, 1));
            assert!(!state_has_bytes(
                &fixture.config.state_dir,
                ANSWER_RECOVERY_MARKER
            ));
        }
    })
    .await
    .expect("bounded queued answer recovery test");
}

#[tokio::test]
async fn regression_answer_recovery_crash_after_answer_before_consumption() {
    for classify in [false, true] {
        let mut fixture = answer_recovery_fixture(classify).await;
        fixture.config.routes[0].answer_recovery =
            symbiotic_credential_process::AnswerRecovery::Off;
        let config = fixture.dir.path().join("config.json");
        std::fs::write(&config, serde_json::to_vec(&fixture.config).unwrap()).unwrap();
        std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o600)).unwrap();
        let mut child = Child(
            std::process::Command::new(credential_process())
                .arg(config)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let client = socket::UnixEgressClient {
            path: fixture.config.socket_path.clone(),
            max_frame_bytes: fixture.config.max_frame_bytes,
            timeout: Duration::from_secs(2),
        };
        assert!(matches!(
            wait_for_child_startup(&mut child, || exchange_client(&client, publish_revision(1)))
                .await,
            Reply::GrantRevisionPublished
        ));
        let (admission, payload) = if classify {
            consumer_profile_classify_attempt(&fixture)
        } else {
            fixture.attempt("lost-answer", 1, 1)
        };
        let Reply::Permit(grant) =
            exchange_client(&client, Operation::IssuePermit(admission.clone().into()))
                .await
                .unwrap()
        else {
            panic!("permit")
        };
        let peer = send_without_reading(
            &client,
            inject(admission.clone(), payload.clone(), grant.permit.clone()),
        )
        .await;
        tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
            loop {
                let conn = rusqlite::Connection::open(
                    fixture
                        .config
                        .state_dir
                        .join(symbiotic_ai_runtime::QUEUE_DATABASE),
                )
                .unwrap();
                let finished: u8 = conn
                    .query_row("SELECT finished FROM egress_permits", [], |r| r.get(0))
                    .unwrap();
                if finished == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("answer must be durably finished before killing child");
        assert!(!state_has_bytes(
            &fixture.config.state_dir,
            ANSWER_RECOVERY_MARKER
        ));
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        drop(peer);
        let process = fixture.process().await;
        let AttemptStatus::FinishedWithoutAnswer { receipt } = status(&process, &admission).await
        else {
            panic!("finished without answer")
        };
        assert_eq!(receipt.spend_state, SpendState::Settled);
        assert_eq!(receipt.usage.input_tokens, Some(7));
        assert_eq!(ledger_totals(&fixture), (1, 1));
        assert!(matches!(
            exchange(&process, inject(admission, payload, grant.permit)).await,
            Err(EgressError::PermitRefused)
        ));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        assert!(!state_has_bytes(
            &fixture.config.state_dir,
            ANSWER_RECOVERY_MARKER
        ));
        assert!(!state_has_bytes(
            &fixture.config.state_dir,
            CLASSIFY_RECOVERY_MARKER
        ));
    }
}

#[tokio::test]
async fn regression_request_budget_answer_rejections_share_allowance_across_restart() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for restart in [true, false] {
            for (text, reason) in [
                ("{}".to_owned(), "length"),
                (
                    format!("{{\"invalid\":\"{ANSWER_RECOVERY_MARKER}\"}}"),
                    "stop",
                ),
            ] {
                let body = serde_json::json!({
                    "choices": [{"message": {"content": text}, "finish_reason": reason}]
                })
                .to_string();
                let mut fixture =
                    Fixture::with_http_response(200, body, Duration::ZERO, "null", true, false)
                        .await;
                fixture.config.routes[0].answer_recovery =
                    symbiotic_credential_process::AnswerRecovery::Off;
                configure_request_budget(&mut fixture, 3, None);
                let mut process = fixture.process().await;
                let mut results = Vec::new();
                for call in 0..6 {
                    if restart && call == 2 {
                        drop(process);
                        process = fixture.process().await;
                    }
                    let result = validated_request_budget_call(
                        &fixture,
                        &process,
                        &format!("invalid-{call}"),
                        |answer| {
                            matches!(answer, ProviderOutput::Chat {
                                text, finish_reason: Some(FinishReason::Stop),
                            } if text == "valid")
                        },
                    )
                    .await;
                    results.push(result);
                }
                assert_eq!(
                    fixture.calls.load(Ordering::SeqCst),
                    3,
                    "six rejected answers share three sends, restart={restart}"
                );
                for (call, result) in results.iter().enumerate() {
                    if call < 3 {
                        assert_eq!(result.error, Some(EgressError::Provider { status: None }));
                        assert_eq!(result.receipt.status, DispatchStatus::ProviderFailed);
                        assert_eq!(result.receipt.spend_state, SpendState::Unknown);
                        assert!(result.receipt_persisted && result.output.is_none());
                    } else {
                        assert_request_budget_refused(result);
                    }
                }
                let conn = rusqlite::Connection::open(
                    fixture
                        .config
                        .state_dir
                        .join(symbiotic_ai_runtime::QUEUE_DATABASE),
                )
                .unwrap();
                let failures: u32 = conn
                    .query_row(
                        "SELECT failed_sends FROM egress_request_failures",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap()
                    .try_into()
                    .unwrap();
                assert_eq!(failures, 3);
                let observed: u32 = conn.query_row(
                    "SELECT count(*) FROM spend_receipts WHERE output='{\"output_received\":true}'",
                    [], |row| row.get(0),
                ).unwrap();
                assert_eq!(
                    observed, 3,
                    "rejection preserves paid completion evidence without usage"
                );
                assert!(!state_has_bytes(
                    &fixture.config.state_dir,
                    ANSWER_RECOVERY_MARKER
                ));
                assert!(!state_has_bytes(
                    &fixture.config.state_dir,
                    "private test input"
                ));
                assert!(!state_has_bytes(&fixture.config.state_dir, SECRET));
            }
        }
    })
    .await
    .expect("bounded caller answer rejection regression");
}

#[tokio::test]
async fn regression_request_budget_answer_validation_precedes_completion_and_updates_renewal() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(200, "invalid".into(), Duration::ZERO).await;
        configure_request_budget(&mut fixture, 1, Some(60));
        let process = fixture.process().await;
        let database = fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE);
        let during_validation = database.clone();
        let completion_floor = unix_seconds();
        let result = validated_request_budget_call(&fixture, &process, "rejected", move |_| {
            let conn = rusqlite::Connection::open(&during_validation).unwrap();
            let finished: u32 = conn
                .query_row("SELECT finished FROM egress_permits", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                finished, 0,
                "validator must run before egress completion commits"
            );
            // Simulate elapsed time without sleeping: completion must replace
            // the older admission timestamp, preserving the existing renewal rule.
            assert_eq!(
                conn.execute(
                    "UPDATE egress_request_failures SET last_failure=?1",
                    [i64::try_from(completion_floor - 60).unwrap()]
                )
                .unwrap(),
                1
            );
            false
        })
        .await;
        assert_eq!(result.error, Some(EgressError::Provider { status: None }));
        assert!(result.receipt_persisted);
        let conn = rusqlite::Connection::open(&database).unwrap();
        let (failures, last_failure): (u32, u64) = conn
            .query_row(
                "SELECT failed_sends, last_failure FROM egress_request_failures",
                [],
                |row| Ok((row.get(0)?, u64::try_from(row.get::<_, i64>(1)?).unwrap())),
            )
            .unwrap();
        assert_eq!(failures, 1);
        assert!(
            last_failure >= completion_floor,
            "renewal starts at rejected completion"
        );
        assert_request_budget_refused(
            &validated_request_budget_call(&fixture, &process, "refused", |_| {
                panic!("exhausted budget must not reach validation")
            })
            .await,
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("bounded validation completion-order regression");
}

#[tokio::test]
async fn regression_request_budget_answer_validation_success_clears_allowance() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(200, "valid".into(), Duration::ZERO).await;
        configure_request_budget(&mut fixture, 1, None);
        let process = fixture.process().await;
        for call in 0..6 {
            let result = validated_request_budget_call(
                &fixture,
                &process,
                &format!("valid-{call}"),
                |answer| matches!(answer, ProviderOutput::Chat { text, .. } if text == "valid"),
            )
            .await;
            assert!(result.error.is_none() && result.output.is_some() && result.receipt_persisted);
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 6);
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        let rows: u32 = conn
            .query_row("SELECT count(*) FROM egress_request_failures", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 0);
    })
    .await
    .expect("bounded accepted answer regression");
}

#[tokio::test]
async fn regression_request_budget_answer_rejected_then_valid_resets_allowance() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
        configure_request_budget(&mut fixture, 2, None);
        let process = fixture.process().await;
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        for (call, accepted, failures) in
            [(0, false, 1), (1, true, 0), (2, false, 1), (3, false, 2)]
        {
            let result = validated_request_budget_call(
                &fixture,
                &process,
                &format!("sequence-{call}"),
                move |_| accepted,
            )
            .await;
            assert_eq!(result.error.is_none(), accepted);
            assert_eq!(
                result.receipt.spend_state,
                SpendState::Settled,
                "rejection keeps measured usage"
            );
            assert_eq!(result.receipt.usage.input_tokens, Some(7));
            let count: u32 = conn
                .query_row(
                    "SELECT coalesce(sum(failed_sends), 0) FROM egress_request_failures",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, failures);
        }
        assert_request_budget_refused(
            &validated_request_budget_call(&fixture, &process, "sequence-exhausted", |_| {
                panic!("no answer to validate when exhausted")
            })
            .await,
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 4);
    })
    .await
    .expect("bounded rejected then accepted answer regression");
}

#[tokio::test]
async fn regression_request_budget_answer_rejections_preserve_per_call_routes() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for configured in [false, true] {
            let mut fixture = Fixture::new(200, "invalid".into(), Duration::ZERO).await;
            if configured {
                configure_request_budget(&mut fixture, 3, Some(0));
            }
            let process = fixture.process().await;
            for call in 0..6 {
                let result = validated_request_budget_call(
                    &fixture,
                    &process,
                    &format!("per-call-{call}"),
                    |_| false,
                )
                .await;
                assert_eq!(result.error, Some(EgressError::Provider { status: None }));
                assert!(result.output.is_none() && result.receipt_persisted);
            }
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 6);
        }
    })
    .await
    .expect("bounded unchanged per-call answer validation regression");
}

#[tokio::test]
async fn regression_unresolved_request_different_input_proceeds_until_reconciliation() {
    for policy in [None, Some(None), Some(Some(0))] {
        // Each completed policy case is progress; retain a per-case hang guard.
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
            if let Some(renewal) = policy {
                configure_request_budget(&mut fixture, 3, renewal);
            }
            let process = fixture.process().await;
            let mut conn = rusqlite::Connection::open(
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
            let original =
                request_budget_call(&fixture, &process, "unfinished", false, false).await;
            assert!(!original.receipt_persisted);
            assert_eq!(original.receipt.spend_state, SpendState::Unknown);
            conn.execute_batch("DROP TRIGGER reject_completion")
                .unwrap();
            let different =
                request_budget_call(&fixture, &process, "different-input", false, true).await;
            assert!(different.error.is_none() && different.output.is_some());
            assert_reconciliation_required(
                &request_budget_call(&fixture, &process, "same-input", false, false).await,
            );
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
            // Existing canonical reconciliation resolves the original reservation.
            // Reconciliation writes after reading the receipt; take the writer first,
            // as production does, so a concurrent runner cannot invalidate the snapshot.
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            symbiotic_ai_runtime::spend::SqliteSpendLedger::finish_in(
                &tx,
                &original.receipt.reference,
                SpendState::Settled,
                Some(original.receipt.usage.clone()),
                None,
            )
            .unwrap();
            tx.commit().unwrap();
            let resolved = request_budget_call(&fixture, &process, "resolved", false, false).await;
            assert!(resolved.error.is_none() && resolved.output.is_some());
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
        })
        .await
        .expect("bounded unresolved request identity policy case");
    }
}

#[tokio::test]
async fn regression_request_budget_durable_completion_failure_keeps_allowance_consumed() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for (status_code, pre_send_failure, reject_answer) in [
            (400, false, false),
            (200, false, false),
            (400, true, false),
            (200, false, true),
        ] {
            for restart in [false, true] {
                let mut fixture = Fixture::new(status_code, "answer".into(), Duration::ZERO).await;
                configure_request_budget(&mut fixture, 3, None);
                if pre_send_failure {
                    // A trusted pre-send failure must keep its debit if the
                    // transaction that would undo it cannot commit.
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    fixture.config.routes[0].destination =
                        format!("http://{}/v1", listener.local_addr().unwrap());
                    drop(listener);
                }
                let mut process = fixture.process().await;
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
                let result = if reject_answer {
                    validated_request_budget_call(&fixture, &process, "unfinished", |_| false).await
                } else {
                    request_budget_call(&fixture, &process, "unfinished", false, false).await
                };
                assert!(!result.receipt_persisted);
                assert_eq!(result.receipt.spend_state, SpendState::Unknown);
                assert_eq!(
                    result.output.is_some(),
                    status_code == 200 && !reject_answer
                );
                if reject_answer {
                    assert_eq!(result.error, Some(EgressError::Provider { status: None }));
                }
                conn.execute_batch("DROP TRIGGER reject_completion")
                    .unwrap();
                if restart {
                    drop(process);
                    process = fixture.process().await;
                }
                assert_reconciliation_required(
                    &request_budget_call(&fixture, &process, "different-invocation", false, false)
                        .await,
                );
                assert_eq!(
                    fixture.calls.load(Ordering::SeqCst),
                    usize::from(!pre_send_failure)
                );
            }
        }
    })
    .await
    .expect("bounded completion-failure budget regression");
}

#[tokio::test]
async fn regression_request_budget_durable_admission_write_failure_refuses_before_http() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for existing_budget in [false, true] {
            let mut fixture = Fixture::new(400, "rejected".into(), Duration::ZERO).await;
            configure_request_budget(&mut fixture, 2, None);
            let process = fixture.process().await;
            if existing_budget {
                let result = request_budget_call(&fixture, &process, "first", false, false).await;
                assert!(matches!(
                    result.error,
                    Some(EgressError::Provider { status: Some(400) })
                ));
            }
            let conn = rusqlite::Connection::open(
                fixture
                    .config
                    .state_dir
                    .join(symbiotic_ai_runtime::QUEUE_DATABASE),
            )
            .unwrap();
            let operation = if existing_budget { "UPDATE" } else { "INSERT" };
            conn.execute_batch(&format!(
                "CREATE TRIGGER reject_admission BEFORE {operation} ON egress_request_failures
                 BEGIN SELECT RAISE(ABORT, 'synthetic admission failure'); END;",
            ))
            .unwrap();
            let result = request_budget_call(&fixture, &process, "refused", false, false).await;
            assert_eq!(result.error, Some(EgressError::StateUnavailable));
            assert_eq!(result.receipt.spend_state, SpendState::Released);
            assert!(result.receipt_persisted);
            assert_eq!(
                fixture.calls.load(Ordering::SeqCst),
                usize::from(existing_budget)
            );
        }
    })
    .await
    .expect("bounded admission-write budget regression");
}

#[tokio::test]
async fn regression_request_budget_durable_crash_after_send_blocks_different_invocation() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let response_gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut fixture = Fixture::with_response_gate(
            400,
            "rejected".into(),
            Duration::ZERO,
            "null",
            false,
            false,
            Some(response_gate.clone()),
        )
        .await;
        configure_request_budget(&mut fixture, 3, None);
        fixture.config.routes[0].timeout_seconds = 5;
        let config = fixture.dir.path().join("config.json");
        std::fs::write(&config, serde_json::to_vec(&fixture.config).unwrap()).unwrap();
        std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o600)).unwrap();
        let mut child = Child(
            std::process::Command::new(credential_process())
                .arg(config)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let client = socket::UnixEgressClient {
            path: fixture.config.socket_path.clone(),
            max_frame_bytes: fixture.config.max_frame_bytes,
            timeout: Duration::from_secs(2),
        };
        assert!(matches!(
            wait_for_child_startup(&mut child, || exchange_client(&client, publish_revision(1)))
                .await,
            Reply::GrantRevisionPublished
        ));
        let (admission, payload) = fixture.attempt("crashed", 1, 1);
        let Reply::Permit(grant) =
            exchange_client(&client, Operation::IssuePermit(admission.clone().into()))
                .await
                .unwrap()
        else {
            panic!("permit")
        };
        let peer =
            send_without_reading(&client, inject(admission.clone(), payload, grant.permit)).await;
        tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
            while fixture.calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("provider must observe the send before the crash");
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        drop(peer);
        response_gate.add_permits(1);
        let process = fixture.process().await;
        let AttemptStatus::Dispatched { receipt } = status(&process, &admission).await else {
            panic!("crashed attempt must remain uncertain")
        };
        assert_eq!(receipt.spend_state, SpendState::Unknown);
        assert_eq!(receipt.attempt_id, admission.attempt.attempt_id());
        let recovered = permit(&process, &admission).await;
        assert_eq!(
            recovered.attempt_digest,
            digest(&admission.attempt).unwrap()
        );
        assert_reconciliation_required(
            &request_budget_call(&fixture, &process, "after-crash", false, false).await,
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        let failures: u32 = conn
            .query_row(
                "SELECT failed_sends FROM egress_request_failures",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(failures, 1, "two attempts remain unused");
        let AttemptStatus::Dispatched { receipt: original } = status(&process, &admission).await
        else {
            panic!("original attempt must remain recoverable")
        };
        assert_eq!(original.reference, receipt.reference);
        assert_eq!(original.spend_state, SpendState::Unknown);
    })
    .await
    .expect("bounded crash/restart budget regression");
}

#[tokio::test]
async fn regression_request_budget_failed_sends_survive_restart_without_content() {
    tokio::time::timeout(Duration::from_secs(15), async {
        for restart in [false, true] {
            let mut fixture =
                Fixture::new(400, ANSWER_RECOVERY_MARKER.into(), Duration::ZERO).await;
            fixture.config.routes[0].provider = RouteProvider::JevClassifier {
                operator: "test".into(),
            };
            fixture.config.routes[0].answer_recovery =
                symbiotic_credential_process::AnswerRecovery::Off;
            configure_request_budget(&mut fixture, 3, None);
            let mut process = fixture.process().await;
            for call in 0..6 {
                if restart && call == 3 {
                    drop(process);
                    process = fixture.process().await;
                }
                let result =
                    request_budget_call(&fixture, &process, &format!("budget-{call}"), true, false)
                        .await;
                if call < 3 {
                    assert!(matches!(
                        result.error,
                        Some(EgressError::Provider { status: Some(400) })
                    ));
                    assert_eq!(result.receipt.spend_state, SpendState::Unknown);
                } else {
                    assert_request_budget_refused(&result);
                }
            }
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
            assert!(!state_has_bytes(&fixture.config.state_dir, "hello"));
            assert!(!state_has_bytes(
                &fixture.config.state_dir,
                "Does m000 continue"
            ));
            assert!(!state_has_bytes(
                &fixture.config.state_dir,
                ANSWER_RECOVERY_MARKER
            ));
            assert!(!state_has_bytes(&fixture.config.state_dir, SECRET));
        }
    })
    .await
    .expect("bounded request budget restart regression");
}

#[tokio::test]
async fn regression_request_budget_zero_renewal_and_omission_send_every_call() {
    tokio::time::timeout(Duration::from_secs(15), async {
        for configured in [false, true] {
            let mut fixture = Fixture::new(400, "rejected".into(), Duration::ZERO).await;
            if configured {
                configure_request_budget(&mut fixture, 3, Some(0));
            }
            let process = fixture.process().await;
            for call in 0..6 {
                let result =
                    request_budget_call(&fixture, &process, &format!("renew-{call}"), false, false)
                        .await;
                assert!(matches!(
                    result.error,
                    Some(EgressError::Provider { status: Some(400) })
                ));
            }
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 6);
        }
    })
    .await
    .expect("bounded per-call budget regression");
}

#[tokio::test]
async fn regression_request_budget_input_and_rotated_credentials_have_fresh_budgets() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut fixture = Fixture::new(401, "revoked".into(), Duration::ZERO).await;
        configure_request_budget(&mut fixture, 2, None);
        let process = fixture.process().await;
        for call in 0..3 {
            let result =
                request_budget_call(&fixture, &process, &format!("revoked-{call}"), false, false)
                    .await;
            if call < 2 {
                assert!(matches!(
                    result.error,
                    Some(EgressError::Provider { status: Some(401) })
                ));
                assert_eq!(result.receipt.spend_state, SpendState::Unknown);
            } else {
                assert_request_budget_refused(&result);
            }
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
        for call in 0..3 {
            let result = request_budget_call(
                &fixture,
                &process,
                &format!("different-{call}"),
                false,
                true,
            )
            .await;
            if call == 2 {
                assert_request_budget_refused(&result);
            }
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 4);
        std::fs::write(
            fixture.dir.path().join("provider"),
            format!("{SECRET}-rotated"),
        )
        .unwrap();
        for call in 0..3 {
            let result =
                request_budget_call(&fixture, &process, &format!("rotated-{call}"), false, false)
                    .await;
            if call == 2 {
                assert_request_budget_refused(&result);
            }
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 6);
    })
    .await
    .expect("bounded request budget key regression");
}

#[tokio::test]
async fn regression_request_budget_unrelated_routes_complete_while_provider_is_blocked() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for shared_account in [false, true] {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let mut a = Fixture::with_response_gate(
                200,
                "answer A".into(),
                Duration::ZERO,
                "null",
                false,
                false,
                Some(gate.clone()),
            )
            .await;
            let mut b = Fixture::new(200, "answer B".into(), Duration::ZERO).await;
            configure_request_budget(&mut a, 3, None);
            configure_request_budget(&mut b, 3, None);
            a.config.routes[0].timeout_seconds = 30;
            b.config.routes[0].timeout_seconds = 30;
            b.config.routes[0].route = "independent".into();
            if !shared_account {
                b.config.routes[0].account = "independent".into();
            }
            a.config.routes.push(b.config.routes[0].clone());
            let process = a.process().await;
            let (admission, payload) = a.attempt("blocked-provider", 1, 1);
            let granted = permit(&process, &admission).await;
            let first = tokio::spawn({
                let process = process.clone();
                async move {
                    dispatched(
                        exchange_wire(&process, inject(admission, payload, granted))
                            .await
                            .unwrap(),
                    )
                }
            });
            a.arrivals.acquire().await.unwrap().forget();

            let (signed, payload) = b.attempt("independent-provider", 1, 1);
            let mut attempt = signed.attempt;
            attempt.route = b.config.routes[0].route.clone();
            let admission = AdmissionKey::new(KEY.to_vec())
                .unwrap()
                .sign_attempt(attempt)
                .unwrap();
            let granted = permit(&process, &admission).await;
            let result = dispatched(
                exchange_wire(&process, inject(admission, payload, granted))
                    .await
                    .unwrap(),
            );
            assert_eq!(result.error, None);
            assert!(result.receipt_persisted);
            assert_eq!(b.calls.load(Ordering::SeqCst), 1);
            assert!(
                !first.is_finished(),
                "A must still be waiting on its response barrier"
            );
            gate.add_permits(1);
            let result = first.await.unwrap();
            assert_eq!(result.error, None);
            assert!(result.receipt_persisted);
        }
    })
    .await
    .expect("bounded unrelated request budget concurrency regression");
}

#[tokio::test]
async fn regression_request_budget_concurrent_dispatches_cannot_overspend() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut fixture = Fixture::with_response_gate(
            400,
            "rejected".into(),
            Duration::ZERO,
            "null",
            false,
            false,
            Some(gate.clone()),
        )
        .await;
        configure_request_budget(&mut fixture, 3, None);
        fixture.config.routes[0].timeout_seconds = 30;
        let process = fixture.process().await;
        let calls = async {
            tokio::join!(
                request_budget_call(&fixture, &process, "parallel-a", false, false),
                request_budget_call(&fixture, &process, "parallel-b", false, false),
                request_budget_call(&fixture, &process, "parallel-c", false, false),
                request_budget_call(&fixture, &process, "parallel-d", false, false),
                request_budget_call(&fixture, &process, "parallel-e", false, false),
                request_budget_call(&fixture, &process, "parallel-f", false, false),
            )
        };
        let release = async {
            for admitted in 1..=3 {
                fixture.arrivals.acquire().await.unwrap().forget();
                assert_eq!(fixture.calls.load(Ordering::SeqCst), admitted);
                let db = rusqlite::Connection::open(
                    fixture
                        .config
                        .state_dir
                        .join(symbiotic_ai_runtime::QUEUE_DATABASE),
                )
                .unwrap();
                let debits: usize = db
                    .query_row(
                        "SELECT failed_sends FROM egress_request_failures",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap()
                    .try_into()
                    .unwrap();
                assert_eq!(
                    debits, admitted,
                    "same-key admission must wait for completion"
                );
                gate.add_permits(1);
            }
        };
        let ((a, b, c, d, e, f), ()) = tokio::join!(calls, release);
        let results = [a, b, c, d, e, f];
        assert_eq!(
            results
                .iter()
                .filter(|r| r.receipt.spend_state == SpendState::Unknown)
                .count(),
            3
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| r.error == Some(EgressError::RequestBudgetExhausted))
                .count(),
            3
        );
        for result in results
            .iter()
            .filter(|r| r.error == Some(EgressError::RequestBudgetExhausted))
        {
            assert_request_budget_refused(result);
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
    })
    .await
    .expect("bounded concurrent request budget regression");
}

#[tokio::test]
async fn regression_request_budget_positive_renewal_and_success_clear() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut fixture = Fixture::new(400, "rejected".into(), Duration::ZERO).await;
        configure_request_budget(&mut fixture, 2, Some(60));
        let process = fixture.process().await;
        for call in 0..2 {
            request_budget_call(&fixture, &process, &format!("initial-{call}"), false, false).await;
        }
        let database = fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE);
        let conn = rusqlite::Connection::open(&database).unwrap();
        // Simulate time, including rollback, without waiting for production renewal.
        conn.execute(
            "UPDATE egress_request_failures SET last_failure=?1",
            [i64::try_from(unix_seconds() + 3600).unwrap()],
        )
        .unwrap();
        assert_request_budget_refused(
            &request_budget_call(&fixture, &process, "rollback", false, false).await,
        );
        conn.execute(
            "UPDATE egress_request_failures SET last_failure=?1",
            [i64::try_from(unix_seconds() - 60).unwrap()],
        )
        .unwrap();
        let renewed = request_budget_call(&fixture, &process, "renewed", false, false).await;
        assert!(matches!(
            renewed.error,
            Some(EgressError::Provider { status: Some(400) })
        ));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
        let count: u32 = conn
            .query_row(
                "SELECT failed_sends FROM egress_request_failures",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        drop(process);
        // Change the configured destination of the same route to a successful mock.
        // Its failure key is still the route+credential+input, independent of revision.
        let success = Fixture::new(200, ANSWER_RECOVERY_MARKER.into(), Duration::ZERO).await;
        fixture.config.routes[0].destination = success.config.routes[0].destination.clone();
        fixture.config.routes[0].answer_recovery =
            symbiotic_credential_process::AnswerRecovery::Off;
        let process = fixture.process().await;
        let result = request_budget_call(&fixture, &process, "success", false, false).await;
        assert!(result.error.is_none());
        assert!(result.output.is_some());
        assert_eq!(success.calls.load(Ordering::SeqCst), 1);
        let rows: u32 = conn
            .query_row("SELECT count(*) FROM egress_request_failures", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 0);
        assert!(!state_has_bytes(
            &fixture.config.state_dir,
            ANSWER_RECOVERY_MARKER
        ));
        assert!(!state_has_bytes(
            &fixture.config.state_dir,
            "private test input"
        ));
    })
    .await
    .expect("bounded renewal and success regression");
}

#[tokio::test]
async fn regression_request_budget_config_omission_and_zero_refusal() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(200, "ok".into(), Duration::ZERO).await;
        let original = serde_json::to_value(&fixture.config.routes[0]).unwrap();
        assert!(original.get("request_budget").is_none());
        let mut explicit_none = original.clone();
        explicit_none["request_budget"] = serde_json::Value::Null;
        let route: RouteConfig = serde_json::from_value(explicit_none).unwrap();
        assert_eq!(serde_json::to_value(&route).unwrap(), original);
        configure_request_budget(&mut fixture, 0, None);
        assert!(matches!(
            CredentialProcess::open(fixture.config.clone()),
            Err(EgressError::InvalidRequest)
        ));
        assert!(!fixture.config.state_dir.exists());
    })
    .await
    .expect("bounded request budget configuration regression");
}

#[tokio::test]
async fn regression_request_budget_pre_send_failures_leave_allowance_unused() {
    tokio::time::timeout(Duration::from_secs(15), async {
        for credential_failure in [false, true] {
            let mut fixture = Fixture::new(400, "rejected".into(), Duration::ZERO).await;
            configure_request_budget(&mut fixture, 1, None);
            let destination = fixture.config.routes[0].destination.clone();
            if credential_failure {
                std::fs::remove_file(fixture.dir.path().join("provider")).unwrap();
            } else {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                fixture.config.routes[0].destination =
                    format!("http://{}/v1", listener.local_addr().unwrap());
                drop(listener);
            }
            let process = fixture.process().await;
            for call in 0..if credential_failure { 2 } else { 1 } {
                let result = request_budget_call(
                    &fixture,
                    &process,
                    &format!("unsent-{call}"),
                    false,
                    false,
                )
                .await;
                assert!(result.error.is_some());
                assert_ne!(result.error, Some(EgressError::RequestBudgetExhausted));
                assert_eq!(result.receipt.spend_state, SpendState::Released);
                assert!(result.receipt_persisted);
            }
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
            let conn = rusqlite::Connection::open(
                fixture
                    .config
                    .state_dir
                    .join(symbiotic_ai_runtime::QUEUE_DATABASE),
            )
            .unwrap();
            let rows: u32 = conn
                .query_row("SELECT count(*) FROM egress_request_failures", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(rows, 0);
            // A connection failure starts the existing provider cooldown. Its
            // empty budget table proves the allowance was not consumed without
            // waiting for, bypassing or changing that independent runtime policy.
            if !credential_failure {
                continue;
            }
            drop(process);
            fixture.config.routes[0].destination = destination;
            if credential_failure {
                let path = fixture.dir.path().join("provider");
                std::fs::write(&path, SECRET).unwrap();
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            let process = fixture.process().await;
            let sent = request_budget_call(&fixture, &process, "first-send", false, false).await;
            assert!(matches!(
                sent.error,
                Some(EgressError::Provider { status: Some(400) })
            ));
            assert_request_budget_refused(
                &request_budget_call(&fixture, &process, "exhausted", false, false).await,
            );
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
    })
    .await
    .expect("bounded pre-send budget regression");
}

#[tokio::test]
async fn regression_request_budget_lookup_failure_refuses_before_http() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(400, "rejected".into(), Duration::ZERO).await;
        configure_request_budget(&mut fixture, 2, None);
        let process = fixture.process().await;
        let database = fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE);
        let conn = rusqlite::Connection::open(database).unwrap();
        conn.execute("DROP TABLE egress_request_failures", [])
            .unwrap();
        let result = request_budget_call(&fixture, &process, "unavailable", false, false).await;
        assert_eq!(result.error, Some(EgressError::StateUnavailable));
        assert_eq!(result.receipt.spend_state, SpendState::Released);
        assert!(result.receipt_persisted);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        drop(process);
        assert!(matches!(
            CredentialProcess::open(fixture.config.clone()),
            Err(EgressError::StateUnavailable)
        ));
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='egress_request_failures')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            !exists,
            "restart must not recreate lost canonical budget state"
        );
    })
    .await
    .expect("bounded budget storage-failure regression");
}
