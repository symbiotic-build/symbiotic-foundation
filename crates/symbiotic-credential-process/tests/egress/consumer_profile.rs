use super::*;

#[tokio::test]
async fn consumer_profile_unset_settings_preserve_route_identity_and_job_reattachment() {
    let fixture = Fixture::new(200, "reattached answer".into(), Duration::ZERO).await;
    let route = &fixture.config.routes[0];
    // This is the provider encoding before optional OpenAI settings existed.
    assert_eq!(
        serde_json::to_string(&route.provider).unwrap(),
        r#"{"kind":"open_ai_chat","operator":"test"}"#
    );
    let revision = symbiotic_ai_runtime::model::configuration_revision(route).unwrap();
    for (thinking, reasoning_effort) in [(Some("enabled"), None), (None, Some("low"))] {
        let mut configured = route.clone();
        configured.provider = serde_json::from_value(serde_json::json!({
            "kind": "open_ai_chat", "operator": "test",
            "thinking": thinking, "reasoning_effort": reasoning_effort
        }))
        .unwrap();
        assert_ne!(
            symbiotic_ai_runtime::model::configuration_revision(&configured).unwrap(),
            revision
        );
    }

    let client = InProcessEgressClient::new(fixture.process().await);
    let mut input = queued(&fixture, "reattach");
    input.admission.attempt.expires_at = unix_seconds();
    input.admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(input.admission.attempt)
        .unwrap();
    let id = enqueue_id(&client, input.clone()).await;
    wait_job(&client, &id, JobState::AwaitingAdmission).await;
    drop(client);

    let client = InProcessEgressClient::new(reopen_jobs(&fixture).await);
    assert_eq!(enqueue_id(&client, input).await, id);
    let (admission, _) = fixture.job_attempt("reattach", 2, 2);
    job_call(
        &client,
        JobsCommand::AdmitJob {
            job: id.clone(),
            admission: Box::new(admission),
        },
    )
    .await
    .unwrap();
    wait_job(&client, &id, JobState::Succeeded).await;
    let new_id = enqueue_id(&client, queued(&fixture, "new-job")).await;
    wait_job(&client, &new_id, JobState::Succeeded).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn unset_thinking_retry_preserves_prechange_spend_binding_after_reopen() {
    use symbiotic_ai_runtime::{
        BindingIdentity, ModelBinding, ModelProvider, SpendLedger, SpendReceiptRef,
        SpendReservation, SpendState,
        jobs::model_job_payload,
        model::{OpenAiCompatibleChatProvider, configuration_revision},
        spend::SqliteSpendLedger,
    };
    use symbiotic_queue::jobs::{
        Execution, JobLimits, JobRequest, JobResolution, JobResponse, JobSpec,
    };
    use symbiotic_queue_sqlite::jobs::jobs_in_transaction;

    tokio::time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(200, "authorized retry".into(), Duration::ZERO).await;
        // Initialize the same route registry and grant revision, without starting a worker.
        drop(fixture.process().await);
        let route = &fixture.config.routes[0];
        let input = queued(&fixture, "prechange-reservation");
        let scope = jobs_scope();
        let invocation =
            serde_json::to_string(&(&scope, &input.admission.attempt.invocation_id)).unwrap();
        let ProviderPayload::Chat(mut request) = input.payload else {
            panic!("chat payload")
        };
        request.source = Some(invocation.clone());

        // Historical adapter construction: optional thinking/effort setters were absent.
        let legacy =
            OpenAiCompatibleChatProvider::new("test", &route.model, &route.destination, "")
                .with_timeout(route.timeout_seconds)
                .unwrap()
                .with_request_limit(route.max_input_bytes)
                .with_response_limit(route.max_response_bytes)
                .with_output_limit(route.max_output_tokens);
        let binding = ModelBinding::new(legacy).with_identity(BindingIdentity::new(
            &route.tenant,
            &route.route,
            configuration_revision(route).unwrap().0,
            &route.account,
        ));
        let mut descriptor = binding.provider.descriptor().clone();
        descriptor.metadata = serde_json::json!({
            "configuration": descriptor.metadata, "binding": binding.identity
        });
        let reservation = SpendReservation {
            reference: SpendReceiptRef::new("job:prechange-reservation").unwrap(),
            account: symbiotic_ai_runtime::account_scope(binding.identity.as_ref().unwrap(), None)
                .unwrap(),
            invocation: symbiotic_ai_runtime::model::execution_invocation_identity(
                binding.identity.as_ref().unwrap(),
                &invocation,
            )
            .unwrap(),
            binding: configuration_revision(&(
                "chat",
                &descriptor,
                &binding.identity,
                configuration_revision(&request).unwrap().0,
            ))
            .unwrap()
            .0,
            request_limit: route.provider_request_limit,
        };
        let path = fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE);
        let ledger = SqliteSpendLedger::open(&path).unwrap();
        assert!(
            ledger
                .reserve_explicit(&reservation, route.max_attempts)
                .unwrap()
        );
        drop(ledger);
        let mut conn = rusqlite::Connection::open(&path).unwrap();
        let mut tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let JobResponse::Enqueued(items) = jobs_in_transaction(
            &mut tx,
            &scope,
            &fixture.config.jobs,
            chrono::Utc::now(),
            JobRequest::Enqueue(vec![JobSpec {
                key: input.admission.attempt.invocation_id.clone(),
                kind: route.route.clone(),
                group: input.group,
                owners: input.owners,
                execution: Execution::Model,
                payload: model_job_payload(&binding, &request).unwrap(),
                admission: Some(serde_json::to_vec(&input.admission).unwrap()),
                limits: JobLimits {
                    max_attempts: route.max_attempts,
                },
                recovery_until: chrono::DateTime::from_timestamp(
                    input.admission.attempt.recovery_expires_at as i64,
                    0,
                ),
            }]),
        )
        .unwrap() else {
            panic!("historical enqueue")
        };
        let Enqueued::Inserted(id) = &items[0] else {
            panic!("historical job")
        };
        let id = id.clone();
        assert!(matches!(
            jobs_in_transaction(
                &mut tx,
                &scope,
                &fixture.config.jobs,
                chrono::Utc::now(),
                JobRequest::ClaimPaid {
                    job: id.clone(),
                    receipt: reservation.reference.as_str().into(),
                },
            )
            .unwrap(),
            JobResponse::Job(Some(_))
        ));
        tx.commit().unwrap();
        drop(conn); // Crash after reservation, before HTTP.
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);

        // Trusted evidence that transport never started releases the historical receipt.
        let ledger = SqliteSpendLedger::open(&path).unwrap();
        ledger
            .release_before_dispatch(&reservation.reference)
            .unwrap();
        let receipt = ledger.receipt(&reservation.reference).unwrap().unwrap();
        assert_eq!(receipt.state, SpendState::Released);
        assert!(receipt.pre_dispatch_released);
        assert_eq!(receipt.attempt_limit, Some(route.max_attempts));
        assert_eq!(receipt.attempts_used, 0);
        drop(ledger);
        let mut conn = rusqlite::Connection::open(&path).unwrap();
        let mut tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        jobs_in_transaction(
            &mut tx,
            &scope,
            &fixture.config.jobs,
            chrono::Utc::now(),
            JobRequest::Resolve {
                job: id.clone(),
                generation: 1,
                resolution: JobResolution::KnownZeroCharge {
                    receipt: reservation.reference.as_str().into(),
                },
            },
        )
        .unwrap();
        tx.commit().unwrap();
        drop(conn);

        let client = InProcessEgressClient::new(reopen_jobs(&fixture).await);
        let waiting = wait_job(&client, &id, JobState::AwaitingAdmission).await;
        assert_eq!(
            waiting.receipt.as_deref(),
            Some(reservation.reference.as_str())
        );
        assert_eq!(waiting.generation, 1);
        let (admission, _) = fixture.job_attempt("prechange-reservation", 2, 2);
        job_call(
            &client,
            JobsCommand::AdmitJob {
                job: id.clone(),
                admission: Box::new(admission),
            },
        )
        .await
        .unwrap();
        let completed = wait_job(&client, &id, JobState::Succeeded).await;
        assert_eq!(completed.generation, 2);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        let ledger = SqliteSpendLedger::open(&path).unwrap();
        let receipt = ledger
            .receipt(&SpendReceiptRef::new(completed.receipt.unwrap()).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt.state, SpendState::Settled);
        assert_eq!(receipt.reservation.binding, reservation.binding);
        let new_id = enqueue_id(&client, queued(&fixture, "after-retry")).await;
        wait_job(&client, &new_id, JobState::Succeeded).await;
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
    })
    .await
    .expect("released historical reservation must retry within five seconds");
}

#[tokio::test]
async fn consumer_profile_jobs_preserve_canonical_completion_shapes() {
    for classify in [false, true] {
        let mut fixture = if classify {
            consumer_profile_jev_fixture(None).await
        } else {
            Fixture::with_http_response(
                200,
                serde_json::json!({"choices":[{"message":{"content":"answer"},
                    "finish_reason":"content_filter"}],
                    "usage":{"prompt_tokens":7,"completion_tokens":3}})
                .to_string(),
                Duration::ZERO,
                "0",
                true,
                false,
            )
            .await
        };
        fixture.config.routes[0].provider_request_limit = None;
        let process = fixture.process().await;
        let (admission, payload) = if classify {
            consumer_profile_classify_attempt(&fixture)
        } else {
            fixture.attempt("direct-shape", 1, 1)
        };
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission, payload.clone(), granted))
                .await
                .unwrap(),
        );
        assert!(result.error.is_none());
        let direct = serde_json::to_value(result.output).unwrap();
        if classify {
            assert_eq!(direct.as_object().unwrap().len(), 2); // kind and answers
        } else {
            assert_eq!(direct["finish_reason"], "other");
        }

        let client = InProcessEgressClient::new(process);
        let mut input = queued(&fixture, "job-shape");
        input.payload = payload;
        input.admission.attempt.input_digest = input.payload.digest().unwrap();
        input.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(input.admission.attempt)
            .unwrap();
        let id = enqueue_id(&client, input).await;
        wait_job(&client, &id, JobState::Succeeded).await;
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
        let output = page.items[0].output.as_ref().unwrap();
        assert!(output["raw_provider_response"].is_null());
        assert!(output["trace"].is_object());
        let metadata = output["trace"]["metadata"].as_object().unwrap();
        assert!(metadata["value"].is_null());
        assert!(metadata.get("provider").is_none());
        assert!(metadata["spend_receipt"].is_string());
        if classify {
            assert_eq!(output["served_model"], "test-model");
            assert_eq!(output["answers"], direct["answers"]);
        } else {
            assert_eq!(output["finish_reason"], "content_filter");
            assert_eq!(output["text"], direct["text"]);
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn consumer_profile_deepseek_settings_reach_wire_only_when_configured() {
    for configured in [false, true] {
        let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
        if configured {
            fixture.config.routes[0].provider = serde_json::from_value(serde_json::json!({
                "kind":"open_ai_chat", "operator":"test",
                "thinking":"enabled", "reasoning_effort":"low"
            }))
            .unwrap();
        }
        let process = fixture.process().await;
        let (admission, payload) = fixture.attempt("deepseek", 1, 1);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert!(result.error.is_none());
        let requests = fixture.requests.lock().unwrap();
        let body = &requests[0].1;
        if configured {
            assert_eq!(body["thinking"], serde_json::json!({"type":"enabled"}));
            assert_eq!(body["reasoning_effort"], "low");
        } else {
            assert!(body.get("thinking").is_none());
            assert!(body.get("reasoning_effort").is_none());
        }
    }
}

#[tokio::test]
async fn consumer_profile_chat_finish_reasons_survive_in_process_and_recovery() {
    for (anthropic, reason, expected) in [
        (false, "stop", "stop"),
        (false, "length", "length"),
        (false, "content_filter", "other"),
        (false, "", "absent"),
        (true, "end_turn", "stop"),
        (true, "stop_sequence", "stop"),
        (true, "max_tokens", "length"),
        (true, "model_context_window_exceeded", "length"),
        (true, "tool_use", "refused"),
    ] {
        let mut body = if anthropic {
            serde_json::json!({"content":[{"type":"text","text":"answer"}],"stop_reason":reason,
                "usage":{"input_tokens":7,"output_tokens":3}})
        } else {
            serde_json::json!({"choices":[{"message":{"content":"answer"},"finish_reason":reason}],
                "usage":{"prompt_tokens":7,"completion_tokens":3}})
        };
        if expected == "absent" {
            body["choices"][0]
                .as_object_mut()
                .unwrap()
                .remove("finish_reason");
        }
        let mut fixture =
            Fixture::with_http_response(200, body.to_string(), Duration::ZERO, "0", true, false)
                .await;
        if anthropic {
            fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
                operator: "test".into(),
                thinking: None,
            };
        }
        let process = fixture.process().await;
        let (admission, payload) = fixture.attempt("finish", 1, 1);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission.clone(), payload, granted))
                .await
                .unwrap(),
        );
        if expected == "refused" {
            assert_eq!(result.error, Some(EgressError::Provider { status: None }));
            assert!(result.output.is_none());
            assert_eq!(result.receipt.spend_state, SpendState::Unknown);
            drop(process);
            let process = fixture.process().await;
            assert!(matches!(
                status(&process, &admission).await,
                AttemptStatus::Failed { .. }
            ));
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            continue;
        }
        assert!(result.error.is_none(), "{reason}: {:?}", result.error);
        let output = serde_json::to_value(&result.output).unwrap();
        if expected == "absent" {
            assert!(output["finish_reason"].is_null());
        } else {
            assert_eq!(output["finish_reason"], expected);
        }
        assert!(result.receipt_persisted);
        drop(process);
        let process = fixture.process().await;
        let AttemptStatus::Completed { result: recovered } = status(&process, &admission).await
        else {
            panic!("missing chat completion")
        };
        assert_eq!(serde_json::to_value(recovered.output).unwrap(), output);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn consumer_profile_classification_charges_once_and_recovers_typed_answers() {
    let fixture = consumer_profile_jev_fixture(None).await;
    let process = fixture.process().await;
    let (admission, payload) = consumer_profile_classify_attempt(&fixture);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(
            &process,
            inject(admission.clone(), payload.clone(), granted.clone()),
        )
        .await
        .unwrap(),
    );
    assert!(result.error.is_none());
    assert!(result.receipt_persisted);
    assert_eq!(result.receipt.spend_state, SpendState::Settled);
    assert_eq!(result.receipt.usage.input_tokens, Some(612));
    assert_eq!(
        result.receipt.usage.reported_cost_usd.as_deref(),
        Some("0.001")
    );
    let output = serde_json::to_value(&result.output).unwrap();
    assert_eq!(output["kind"], "classify");
    assert_eq!(output["answers"][0]["question_id"], "continue");
    assert_eq!(output["answers"][0]["value"]["noul"]["probability"], 0.12);
    assert_eq!(output["answers"][1]["value"]["choice"]["chosen"], "none");
    assert_eq!(output["answers"][2]["value"]["score"]["value"], 0.75);
    assert!(output.get("raw_provider_response").is_none());
    {
        let requests = fixture.requests.lock().unwrap();
        assert!(requests[0].0.starts_with("POST /v1/systemone "));
        assert_eq!(requests[0].1["state"]["lines"]["m000"]["text"], "hello");
        assert_eq!(
            requests[0].1["state"]["lines"]["m000"]["seconds_since_previous"],
            12
        );
        assert_eq!(requests[0].1["state"]["lines"]["m000"]["weight"], 0.25);
        assert_eq!(requests[0].1["questions"]["continue"]["type"], "noul");
        assert!(requests[0].1.get("metadata").is_none());
    }
    drop(process);
    let process = fixture.process().await;
    let AttemptStatus::Completed { result: recovered } = status(&process, &admission).await else {
        panic!("missing classification")
    };
    assert_eq!(serde_json::to_value(recovered.output).unwrap(), output);
    assert!(matches!(
        exchange(&process, inject(admission, payload, granted)).await,
        Err(EgressError::PermitRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn consumer_profile_classification_crash_never_resends_or_charges_again() {
    let fixture =
        consumer_profile_jev_fixture(Some(Arc::new(tokio::sync::Semaphore::new(0)))).await;
    let config = fixture.dir.path().join("config.json");
    std::fs::write(&config, serde_json::to_vec(&fixture.config).unwrap()).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut command = std::process::Command::new(credential_process());
    command
        .arg(&config)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        command.env_remove(name);
    }
    let mut child = Child(command.spawn().unwrap());
    let client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(2),
    };
    assert!(matches!(
        wait_for_child_startup(&mut child, || exchange_client(&client, publish_revision(1))).await,
        Reply::GrantRevisionPublished
    ));
    let (admission, payload) = consumer_profile_classify_attempt(&fixture);
    let Reply::Permit(grant) =
        exchange_client(&client, Operation::IssuePermit(admission.clone().into()))
            .await
            .unwrap()
    else {
        panic!("missing permit")
    };
    let peer = send_without_reading(
        &client,
        inject(admission.clone(), payload.clone(), grant.permit.clone()),
    )
    .await;
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        while fixture.calls.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    drop(peer);
    let before = ledger_totals(&fixture);
    let process = fixture.process().await;
    let AttemptStatus::Dispatched { receipt } = status(&process, &admission).await else {
        panic!("crash must retain unknown dispatch")
    };
    assert_eq!(receipt.spend_state, SpendState::Unknown);
    assert!(matches!(
        exchange(&process, inject(admission.clone(), payload, grant.permit)).await,
        Err(EgressError::PermitRefused)
    ));
    let reattached = permit(&process, &admission).await;
    assert!(!reattached.token.is_empty());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), before);
}

#[tokio::test]
async fn consumer_profile_classification_validation_precedes_consumption() {
    let fixture = consumer_profile_jev_fixture(None).await;
    let process = fixture.process().await;
    for (invocation, questions) in [
        ("empty", vec![]),
        (
            "options",
            vec![ClassifierQuestion::choice(
                "parent",
                "Which line?",
                (0..256).map(|i| (format!("m{i}"), "Earlier line")),
            )],
        ),
    ] {
        let request = ClassifyRequest::new(serde_json::Map::new(), questions);
        let payload: ProviderPayload =
            serde_json::from_value(serde_json::json!({"kind":"classify","request":request}))
                .unwrap();
        let (signed, _) = fixture.attempt(invocation, 1, 1);
        let mut attempt = signed.attempt;
        attempt.input_digest = payload.digest().unwrap();
        let signed = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(attempt)
            .unwrap();
        let granted = permit(&process, &signed).await;
        assert!(matches!(
            exchange(&process, inject(signed.clone(), payload, granted)).await,
            Err(EgressError::InvalidRequest)
        ));
        assert!(matches!(
            status(&process, &signed).await,
            AttemptStatus::Permitted
        ));
    }
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(ledger_totals(&fixture), (0, 0));
}

#[tokio::test]
async fn consumer_profile_classification_jobs_reuse_runner_and_strip_raw_response() {
    let fixture = consumer_profile_jev_fixture(None).await;
    let client = InProcessEgressClient::new(fixture.process().await);
    let (signed, payload) = consumer_profile_classify_attempt(&fixture);
    let mut attempt = signed.attempt;
    attempt.job_queue = Some(jobs_scope().queue);
    let input = EnqueueJob {
        group: None,
        owners: vec![],
        payload,
        admission: AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(attempt)
            .unwrap(),
    };
    let id = enqueue_id(&client, input.clone()).await;
    assert_eq!(enqueue_id(&client, input).await, id);
    wait_job(&client, &id, JobState::Succeeded).await;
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
        panic!("missing completion")
    };
    let output = page.items[0].output.as_ref().unwrap();
    assert_eq!(output["answers"][0]["question_id"], "continue");
    assert_eq!(output["answers"][1]["value"]["choice"]["chosen"], "none");
    assert!(output["raw_provider_response"].is_null());
    assert!(!output.to_string().contains("private-provider-debug"));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn route_byte_defaults_and_overrides_work_in_process() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(200, "default answer".into(), Duration::ZERO).await;
        let mut config = serde_json::to_value(&fixture.config).unwrap();
        // Keep the existing frame boundary: fourfold response plus identities/envelope.
        config["max_frame_bytes"] = serde_json::json!(8 * DEFAULT_MAX_RESPONSE_BYTES);
        for omitted in [
            vec!["max_input_bytes"],
            vec!["max_response_bytes"],
            vec!["max_input_bytes", "max_response_bytes"],
        ] {
            let mut value = config.clone();
            let route = value["routes"][0].as_object_mut().unwrap();
            for field in &omitted {
                route.remove(*field);
            }
            let parsed: ProcessConfig =
                serde_json::from_value(value).expect("route limits may be omitted");
            assert_eq!(
                symbiotic_credential_process::validate_routes(
                    &parsed.routes,
                    parsed.max_frame_bytes,
                ),
                Ok(())
            );
            assert_eq!(
                parsed.routes[0].max_input_bytes,
                if omitted.contains(&"max_input_bytes") {
                    DEFAULT_MAX_REQUEST_BYTES
                } else {
                    32768
                }
            );
            assert_eq!(
                parsed.routes[0].max_response_bytes,
                if omitted.contains(&"max_response_bytes") {
                    DEFAULT_MAX_RESPONSE_BYTES
                } else {
                    32768
                }
            );
        }
        for field in ["max_input_bytes", "max_response_bytes"] {
            config["routes"][0].as_object_mut().unwrap().remove(field);
        }
        fixture.config = serde_json::from_value(config).unwrap();
        for field in ["max_input_bytes", "max_response_bytes"] {
            let mut zero = serde_json::to_value(&fixture.config).unwrap();
            zero["routes"][0][field] = serde_json::json!(0);
            let invalid: ProcessConfig = serde_json::from_value(zero).unwrap();
            assert_eq!(
                symbiotic_credential_process::validate_routes(
                    &invalid.routes,
                    invalid.max_frame_bytes,
                ),
                Err(EgressError::InvalidRequest)
            );
            assert!(matches!(
                CredentialProcess::open(invalid),
                Err(EgressError::InvalidRequest)
            ));
            assert!(
                !fixture.config.state_dir.exists(),
                "invalid limits must fail before state creation"
            );
        }
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process.clone());
        let (admission, payload) = fixture.attempt("default-byte-limits", 1, 1);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange_client(&client, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert!(matches!(result.output,
            Some(ProviderOutput::Chat { text, .. }) if text == "default answer"));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("default-limit in-process dispatch must finish within five seconds");
}

#[tokio::test]
async fn consumer_profile_usage_metadata_round_trips_in_process_and_recovery() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for anthropic in [false, true] {
            let body = if anthropic {
                serde_json::json!({"id":"response-fixture","model":"test-model",
                    "content":[{"type":"text","text":""}],"stop_reason":"max_tokens",
                    "usage":{"input_tokens":20,"cache_read_input_tokens":70,
                        "cache_creation_input_tokens":10,"output_tokens":3}})
            } else {
                serde_json::json!({"id":"response-fixture","model":"test-model","created":1789603200,
                    "choices":[{"message":{"content":"","reasoning_content":"private reasoning"},"finish_reason":"length"}],
                    "usage":{"prompt_tokens":100,"prompt_cache_hit_tokens":70,"prompt_cache_miss_tokens":30,
                        "completion_tokens":3,"completion_tokens_details":{"reasoning_tokens":2}}})
            };
            let mut fixture = Fixture::with_http_response(200, body.to_string(), Duration::ZERO, "0", true, false).await;
            if anthropic {
                fixture.config.routes[0].provider = RouteProvider::AnthropicChat {operator:"test".into(), thinking:None};
            }
            let process = fixture.process().await;
            let client = InProcessEgressClient::new(process.clone());
            let (admission, payload) = fixture.attempt("usage", 1, 1);
            let granted = permit(&process, &admission).await;
            let result = dispatched(exchange_client(&client, inject(admission.clone(), payload, granted)).await.unwrap());
            assert!(result.error.is_none());
            let usage = serde_json::to_value(&result.receipt.usage).unwrap();
            assert_eq!(usage["input_tokens"], 100);
            assert_eq!(usage["output_tokens"], 3);
            assert_eq!(usage["cache_hit_tokens"], 70);
            assert_eq!(usage["cache_miss_tokens"], 30);
            assert_eq!(usage["response_id"], "response-fixture");
            assert_eq!(usage["served_model"], "test-model");
            if anthropic { assert!(usage["created"].is_null()); }
            else { assert_eq!(usage["created"], 1789603200); assert_eq!(usage["reasoning_tokens"], 2); }
            assert!(matches!(&result.output, Some(ProviderOutput::Chat {text, finish_reason:Some(FinishReason::Length)}) if text.is_empty()));
            let serialized = serde_json::to_string(&result).unwrap();
            assert!(!serialized.contains("private reasoning"));
            assert!(!serialized.contains(SECRET));
            drop(client);
            drop(process);
            let process = fixture.process().await;
            let AttemptStatus::Completed {result:recovered} = status(&process, &admission).await else {panic!("missing result")};
            assert_eq!(serde_json::to_value(recovered.receipt.usage).unwrap(), usage);
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
    }).await.expect("usage dispatch and recovery must finish within five seconds");
}

#[tokio::test]
async fn consumer_profile_failure_classes_round_trip_in_process_and_recovery() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for anthropic in [false, true] {
            for (http_status, delay, expected) in [
                (0, Duration::ZERO, serde_json::json!("transport")),
                (
                    429,
                    Duration::ZERO,
                    serde_json::json!({"rate_limited":{"retry_after_seconds":7}}),
                ),
                (
                    500,
                    Duration::ZERO,
                    serde_json::json!({"provider":{"status":500}}),
                ),
                (200, Duration::from_secs(2), serde_json::json!("timeout")),
            ] {
                let mut fixture =
                    Fixture::new(http_status, "private provider error".into(), delay).await;
                if anthropic {
                    fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
                        operator: "test".into(),
                        thinking: None,
                    };
                }
                let process = fixture.process().await;
                let client = InProcessEgressClient::new(process.clone());
                let (admission, payload) = fixture.attempt("failure-class", 1, 1);
                let granted = permit(&process, &admission).await;
                let operation = inject(admission.clone(), payload, granted);
                let reply = if delay.is_zero() {
                    exchange_client(&client, operation).await
                } else {
                    exchange_after_provider_timeout(&fixture, &process, operation).await
                };
                let result = dispatched(reply.unwrap());
                assert_eq!(serde_json::to_value(result.error).unwrap(), expected);
                assert_eq!(result.receipt.spend_state, SpendState::Unknown);
                let serialized = serde_json::to_string(&result).unwrap();
                assert!(!serialized.contains("private provider error"));
                assert!(!serialized.contains(SECRET));
                drop(client);
                drop(process);
                let process = fixture.process().await;
                let AttemptStatus::Failed { result: recovered } =
                    status(&process, &admission).await
                else {
                    panic!("missing failure")
                };
                assert_eq!(serde_json::to_value(recovered.error).unwrap(), expected);
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            }
        }
    })
    .await
    .expect("failure dispatch and recovery must finish within thirty seconds (hang guard)");
}

#[tokio::test]
async fn consumer_profile_classification_usage_metadata_survives_projection() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let fixture = consumer_profile_jev_fixture(None).await;
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process.clone());
        let (admission, payload) = consumer_profile_classify_attempt(&fixture);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange_client(&client, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert!(result.error.is_none());
        let usage = serde_json::to_value(&result.receipt.usage).unwrap();
        assert_eq!(usage["input_tokens"], 612);
        assert_eq!(usage["output_tokens"], 20);
        assert_eq!(usage["served_model"], "test-model");
        assert_eq!(usage["response_id"], "classification-fixture");
        assert_eq!(usage["created"], 1789603200);
        assert_eq!(usage["cache_hit_tokens"], 600);
        assert_eq!(usage["cache_miss_tokens"], 12);
        assert!(
            !serde_json::to_string(&result)
                .unwrap()
                .contains("private-provider-debug")
        );
    })
    .await
    .expect("classification usage must finish within five seconds");
}

#[tokio::test]
async fn consumer_profile_response_identity_without_token_usage_recovers() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let body = serde_json::json!({"id":"response-fixture","model":"test-model","created":1789603200,
            "choices":[{"message":{"content":"answer"},"finish_reason":"stop"}]});
        let fixture = Fixture::with_http_response(200,body.to_string(),Duration::ZERO,"0",true,false).await;
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process.clone());
        let (admission,payload) = fixture.attempt("identity-only",1,1);
        let granted = permit(&process,&admission).await;
        let result = dispatched(exchange_client(&client,inject(admission.clone(),payload,granted)).await.unwrap());
        assert!(result.error.is_none());
        assert_eq!(result.receipt.spend_state,SpendState::Unknown);
        assert_eq!(serde_json::to_value(&result.receipt.usage).unwrap()["response_id"], "response-fixture");
        assert!(result.receipt.usage.input_tokens.is_none());
        assert!(result.receipt.usage.output_tokens.is_none());
        let usage = serde_json::to_value(result.receipt.usage).unwrap();
        drop(client);
        drop(process);
        let process = fixture.process().await;
        let AttemptStatus::Completed {result} = status(&process,&admission).await else {panic!("missing completion")};
        assert_eq!(serde_json::to_value(result.receipt.usage).unwrap(),usage);
        assert_eq!(result.receipt.spend_state,SpendState::Unknown);
        assert_eq!(fixture.calls.load(Ordering::SeqCst),1);
    }).await.expect("identity-only recovery must finish within five seconds");
}

#[tokio::test]
async fn regression_egress_drops_malformed_usage_identity_and_recovers_diagnostic() {
    for anthropic in [false, true] {
        for (field, value) in [
            ("id", serde_json::json!("answer\nprivate text")),
            ("id", serde_json::json!({})),
            ("id", serde_json::json!("a".repeat(129))),
            ("model", serde_json::json!("answer with spaces")),
            ("created", serde_json::json!("invalid")),
            ("created", serde_json::json!(-1)),
        ] {
            let completion = tokio::spawn(async move {
                let mut body = if anthropic {
                    serde_json::json!({"content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn"})
                } else {
                    serde_json::json!({"choices":[{"message":{"content":"answer"}}]})
                };
                body[field] = value;
                let mut fixture = Fixture::with_http_response(
                    200,
                    body.to_string(),
                    Duration::ZERO,
                    "0",
                    true,
                    false,
                )
                .await;
                if anthropic {
                    fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
                        operator: "test".into(),
                        thinking: None,
                    };
                }
                let process = fixture.process().await;
                let (admission, payload) = fixture.attempt("invalid-identity", 1, 1);
                let granted = permit(&process, &admission).await;
                let result = dispatched(
                    exchange(&process, inject(admission.clone(), payload, granted))
                        .await
                        .unwrap(),
                );
                assert_eq!(result.error, None, "{field}, anthropic={anthropic}");
                assert!(
                    matches!(&result.output, Some(ProviderOutput::Chat {text, ..}) if text == "answer")
                );
                assert_eq!(
                    serde_json::to_value(&result.receipt.usage).unwrap()[match field {
                        "id" => "response_id",
                        "model" => "served_model",
                        _ => "created",
                    }],
                    serde_json::Value::Null
                );
                assert_eq!(
                    serde_json::to_value(&result.diagnostics).unwrap(),
                    serde_json::json!(["invalid_usage_identity"])
                );
                let AttemptStatus::Completed { result: recovered } =
                    status(&process, &admission).await
                else {
                    panic!("missing answer")
                };
                assert_eq!(recovered.diagnostics, result.diagnostics);
            });
            completion.await.expect("identity fixture task panicked");
        }
    }
}

#[tokio::test]
async fn regression_egress_cache_only_usage_settles_and_recovers() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for field in ["prompt_cache_hit_tokens", "prompt_cache_miss_tokens"] {
            let mut body =
                serde_json::json!({"choices":[{"message":{"content":"answer"}}],"usage":{}});
            body["usage"][field] = serde_json::json!(7);
            let fixture = Fixture::with_http_response(
                200,
                body.to_string(),
                Duration::ZERO,
                "0",
                true,
                false,
            )
            .await;
            let process = fixture.process().await;
            let (admission, payload) = fixture.attempt("cache-only", 1, 1);
            let granted = permit(&process, &admission).await;
            let result = dispatched(
                exchange(&process, inject(admission.clone(), payload, granted))
                    .await
                    .unwrap(),
            );
            assert!(result.error.is_none());
            assert_eq!(result.receipt.spend_state, SpendState::Settled);
            let usage = serde_json::to_value(result.receipt.usage).unwrap();
            assert!(usage["input_tokens"].is_null());
            drop(process);
            let process = fixture.process().await;
            let AttemptStatus::Completed { result } = status(&process, &admission).await else {
                panic!("missing completion")
            };
            assert_eq!(result.receipt.spend_state, SpendState::Settled);
            assert_eq!(serde_json::to_value(result.receipt.usage).unwrap(), usage);
        }
    })
    .await
    .expect("cache-only fixtures must finish within five seconds");
}

#[tokio::test]
async fn regression_egress_classification_rejects_cache_contradictions() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let body = serde_json::json!({"model":"test-model", "answers":{
            "continue":{"type":"noul","noul":0.12},
            "parent":{"type":"choice","choice":"none","probabilities":{"previous":0.25,"none":0.75}},
            "strength":{"type":"score","score":0.75,"probabilities":{"0":0.25,"1":0.75}}
        },"usage":{"input_tokens":100,"cache_hit_tokens":80,"cache_miss_tokens":30}});
        let mut fixture = Fixture::with_http_response(200,body.to_string(),Duration::ZERO,"0",true,false).await;
        fixture.config.routes[0].provider = RouteProvider::JevClassifier {operator:"test".into()};
        let process = fixture.process().await;
        let (admission,payload) = consumer_profile_classify_attempt(&fixture);
        let granted = permit(&process,&admission).await;
        let result = dispatched(exchange(&process,inject(admission,payload,granted)).await.unwrap());
        assert_eq!(result.error,Some(EgressError::Provider {status:None}));
        assert!(result.output.is_none());
    }).await.expect("contradictory classification must finish within five seconds");
}

#[tokio::test]
async fn regression_wrong_shape_matches_unparsable_send_count_openai() {
    let wrong_shape = invalid_provider_json_preserves_charge_and_budget(false, "{}").await;
    let unparsable = invalid_provider_json_preserves_charge_and_budget(false, "invalid JSON").await;
    assert_eq!(wrong_shape, unparsable);
}

#[tokio::test]
async fn regression_wrong_shape_matches_unparsable_send_count_anthropic() {
    let wrong_shape = invalid_provider_json_preserves_charge_and_budget(true, "{}").await;
    let unparsable = invalid_provider_json_preserves_charge_and_budget(true, "invalid JSON").await;
    assert_eq!(wrong_shape, unparsable);
}

async fn invalid_provider_json_preserves_charge_and_budget(anthropic: bool, body: &str) -> usize {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut fixture =
            Fixture::with_http_response(200, body.into(), Duration::ZERO, "0", true, false).await;
        if anthropic {
            fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
                operator: "test".into(),
                thinking: None,
            };
        }
        configure_request_budget(&mut fixture, 3, None);
        let mut process = fixture.process().await;
        let validations = Arc::new(AtomicUsize::new(0));
        let mut failures = Vec::new();
        for call in 0..6 {
            // Parsing/accounting is under test; cooldown timing has dedicated cases.
            advance_clock(Duration::from_secs(2)).await;
            if call == 2 {
                drop(process);
                process = fixture.process().await;
            }
            let observed = validations.clone();
            let invocation = format!("invalid-json-{call}");
            let result =
                validated_request_budget_call(&fixture, &process, &invocation, move |_| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    false
                })
                .await;
            if call < 3 {
                assert_eq!(result.error, Some(EgressError::InvalidProviderJson));
                assert_eq!(result.receipt.spend_state, SpendState::Unknown);
                assert_eq!(result.receipt.status, DispatchStatus::ProviderFailed);
                assert!(result.receipt_persisted && result.output.is_none());
                assert!(result.diagnostics.is_empty());
                let (admission, _) = fixture.attempt(&invocation, 1, 1);
                let AttemptStatus::Failed { result: recovered } =
                    status(&process, &admission).await
                else {
                    panic!("missing failure");
                };
                assert_eq!(
                    serde_json::to_value(&recovered).unwrap(),
                    serde_json::to_value(&result).unwrap()
                );
                failures.push(result);
            } else {
                assert_request_budget_refused(&result);
            }
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
        assert_eq!(
            validations.load(Ordering::SeqCst),
            0,
            "no parsed answer to validate"
        );
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        let count: u32 = conn
            .query_row(
                "SELECT failed_sends FROM egress_request_failures",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            count, 3,
            "invalid provider answers consume exactly one failed-send debit"
        );
        drop(process);
        let process = fixture.process().await;
        for (call, result) in failures.iter().enumerate() {
            let (admission, _) = fixture.attempt(&format!("invalid-json-{call}"), 1, 1);
            let AttemptStatus::Failed { result: recovered } = status(&process, &admission).await
            else {
                panic!("missing failure after restart");
            };
            assert_eq!(
                serde_json::to_value(&recovered).unwrap(),
                serde_json::to_value(result).unwrap()
            );
            assert_eq!(
                serde_json::to_value(result.error).unwrap(),
                serde_json::json!("invalid_provider_json")
            );
            let wire = serde_json::to_string(&recovered).unwrap();
            assert!(!wire.contains("invalid JSON"));
            assert!(!wire.contains(SECRET));
        }
        fixture.calls.load(Ordering::SeqCst)
    })
    .await
    .expect("invalid provider answer fixtures hang guard: fixture did not finish within 60 seconds")
}

#[tokio::test]
async fn regression_egress_invalid_retry_hint_preserves_failure_and_diagnostic() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for (code, expected) in [
            (
                429,
                EgressError::RateLimited {
                    retry_after_seconds: None,
                },
            ),
            (504, EgressError::Timeout),
        ] {
            let fixture = Fixture::with_response_options(
                code,
                "private provider body".into(),
                Duration::ZERO,
                "0",
                true,
                false,
                (None, "invalid"),
            )
            .await;
            let process = fixture.process().await;
            let (admission, payload) = fixture.attempt("invalid-hint", 1, 1);
            let granted = permit(&process, &admission).await;
            let result = dispatched(
                exchange(&process, inject(admission.clone(), payload, granted))
                    .await
                    .unwrap(),
            );
            assert_eq!(result.error, Some(expected));
            assert_eq!(
                serde_json::to_value(&result.diagnostics).unwrap(),
                serde_json::json!(["invalid_retry_after"])
            );
            drop(process);
            let process = fixture.process().await;
            let AttemptStatus::Failed { result } = status(&process, &admission).await else {
                panic!("missing failure")
            };
            assert_eq!(result.error, Some(expected));
            assert_eq!(
                serde_json::to_value(result.diagnostics).unwrap(),
                serde_json::json!(["invalid_retry_after"])
            );
        }
    })
    .await
    .expect("invalid retry hint fixtures must finish within five seconds");
}
