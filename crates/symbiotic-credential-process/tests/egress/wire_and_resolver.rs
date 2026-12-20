use super::*;

#[tokio::test]
async fn anthropic_route_dispatches_only_through_the_credential_permit_and_recovers() {
    for thinking in [
        None,
        Some(symbiotic_ai_runtime::model::ThinkingMode::Enabled),
        Some(symbiotic_ai_runtime::model::ThinkingMode::Disabled),
    ] {
        for stop_reason in ["end_turn", "model_context_window_exceeded"] {
            let mut fixture = Fixture::with_http_response(200,
            serde_json::json!({"content":[{"type":"text","text":"answer"}],"stop_reason":stop_reason,
                "usage":{"input_tokens":7,"output_tokens":348,"output_tokens_details":{"thinking_tokens":312},"cost_usd":"0.000000125"}}).to_string(),
            Duration::ZERO, "0", true, false).await;
            fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
                operator: "anthropic".into(),
                thinking,
            };
            let process = fixture.process().await;
            let (admission, payload) = fixture.attempt("anthropic", 1, 1);
            let granted = permit(&process, &admission).await;
            let result = dispatched(
                exchange(&process, inject(admission.clone(), payload, granted))
                    .await
                    .unwrap(),
            );
            assert!(
                matches!(&result.output, Some(ProviderOutput::Chat {text, ..}) if text == "answer")
            );
            assert_eq!(result.receipt.usage.input_tokens, Some(7));
            assert_eq!(result.receipt.usage.output_tokens, Some(348));
            assert_eq!(result.receipt.usage.reasoning_tokens, Some(312));
            assert_eq!(
                result.receipt.usage.reported_cost_usd.as_deref(),
                Some("0.000000125")
            );
            assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
            assert_eq!(result.receipt.spend_state, SpendState::Settled);
            assert!(result.receipt_persisted);
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            drop(process);
            let process = fixture.process().await;
            let AttemptStatus::Completed { result: recovered } = status(&process, &admission).await
            else {
                panic!("missing recovered answer");
            };
            assert_eq!(
                recovered.receipt.usage.reported_cost_usd.as_deref(),
                Some("0.000000125")
            );
            assert_eq!(
                serde_json::to_value(&result).unwrap(),
                serde_json::to_value(recovered).unwrap()
            );
            assert!(
                matches!(exchange(&process, Operation::Receipt(signed_id(&admission))).await,
            Ok(Reply::Receipt(Some(receipt))) if receipt.usage.reasoning_tokens == Some(312) && receipt.usage.output_tokens == Some(348) && receipt.usage.reported_cost_usd.as_deref() == Some("0.000000125") && receipt.spend_state == SpendState::Settled)
            );
            let recovered = exchange(&process, Operation::IssuePermit(admission.into()))
                .await
                .unwrap();
            assert!(matches!(
                recovered,
                Reply::Permit(PermitGrant {
                    status: AttemptStatus::Completed { .. },
                    ..
                })
            ));
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn expanded_anthropic_wire_payload_is_refused_before_consumption() {
    expanded_wire_payload_is_refused(2).await;
}

#[tokio::test]
async fn anthropic_enabled_thinking_temperature_is_refused_before_consumption() {
    anthropic_invalid_conversation_is_refused(
        false,
        Some(0.0),
        Some(symbiotic_ai_runtime::model::ThinkingMode::Enabled),
    )
    .await;
}

#[tokio::test]
async fn anthropic_assistant_prefill_is_refused_before_consumption() {
    anthropic_invalid_conversation_is_refused(
        true,
        None,
        Some(symbiotic_ai_runtime::model::ThinkingMode::Enabled),
    )
    .await;
}

#[tokio::test]
async fn anthropic_invalid_temperatures_are_refused_before_consumption() {
    for thinking in [
        None,
        Some(symbiotic_ai_runtime::model::ThinkingMode::Disabled),
    ] {
        for temperature in [-0.1, 1.5, f32::NAN, f32::NEG_INFINITY, f32::INFINITY] {
            anthropic_invalid_conversation_is_refused(false, Some(temperature), thinking).await;
        }
    }
}

#[tokio::test]
async fn in_process_nonfinite_temperatures_cannot_alias_an_admitted_request() {
    let mut fixture = Fixture::with_http_response(
        200,
        serde_json::json!({
            "content": [{"type": "text", "text": "answer"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 7, "output_tokens": 1}
        })
        .to_string(),
        Duration::ZERO,
        "0",
        true,
        false,
    )
    .await;
    fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
        operator: "anthropic".into(),
        thinking: None,
    };
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process.clone());
    let (admission, payload) = fixture.attempt("nonfinite-temperature", 1, 1);
    let granted = permit(&process, &admission).await;
    for temperature in [f32::NAN, f32::NEG_INFINITY, f32::INFINITY] {
        let mut invalid_payload = payload.clone();
        let ProviderPayload::Chat(chat) = &mut invalid_payload else {
            panic!("chat expected")
        };
        chat.temperature = Some(temperature);
        // JSON maps nonfinite floats to null, so the digest alone cannot
        // distinguish these invalid inputs from the admitted absent temperature.
        assert_eq!(invalid_payload.digest().unwrap(), payload.digest().unwrap());
        assert!(matches!(
            exchange_client(
                &client,
                inject(admission.clone(), invalid_payload, granted.clone()),
            )
            .await,
            Err(EgressError::InvalidRequest)
        ));
        assert!(matches!(
            status(&process, &admission).await,
            AttemptStatus::Permitted
        ));
        assert!(matches!(
            exchange(&process, Operation::Receipt(signed_id(&admission))).await,
            Ok(Reply::Receipt(None))
        ));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        assert_eq!(ledger_totals(&fixture), (0, 0));
    }
    let result = dispatched(
        exchange_client(&client, inject(admission, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert!(matches!(result.output, Some(ProviderOutput::Chat { text, .. }) if text == "answer"));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

async fn anthropic_invalid_conversation_is_refused(
    prefill: bool,
    temperature: Option<f32>,
    thinking: Option<symbiotic_ai_runtime::model::ThinkingMode>,
) {
    let mut fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
        operator: "anthropic".into(),
        thinking,
    };
    fixture.config.routes[0].secret = SecretSource::OwnerOnlyFile {
        path: fixture.dir.path().join("missing-provider"),
    };
    let process = fixture.process().await;
    let (mut admission, mut payload) = fixture.attempt("invalid-anthropic", 1, 1);
    let ProviderPayload::Chat(request) = &mut payload else {
        panic!("chat expected")
    };
    if prefill {
        request.messages.push(ChatMessage {
            role: "assistant".into(),
            content: "Answer:".into(),
        });
    }
    request.temperature = temperature;
    admission.attempt.input_digest = payload.digest().unwrap();
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    let granted = permit(&process, &admission).await;
    assert!(matches!(
        exchange(&process, inject(admission.clone(), payload, granted)).await,
        Err(EgressError::InvalidRequest)
    ));
    assert!(matches!(
        exchange(&process, Operation::Receipt(signed_id(&admission))).await,
        Ok(Reply::Receipt(None))
    ));
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Permitted
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(ledger_totals(&fixture), (0, 0));
}

#[tokio::test]
async fn both_clients_refuse_deeply_nested_requests_before_permit_consumption() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let listener = server::bind(&process).unwrap();
    let task = tokio::spawn(server::serve(process.clone(), listener));
    let socket_client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(3),
    };
    let in_process_client = InProcessEgressClient::new(process.clone());
    let (admission, mut payload) = fixture.attempt("nested-metadata", 1, 1);
    let ProviderPayload::Chat(chat) = &mut payload else {
        panic!("wrong payload")
    };
    let mut metadata = serde_json::json!(0);
    for _ in 0..200 {
        metadata = serde_json::Value::Array(vec![metadata]);
    }
    chat.metadata = metadata;
    assert!(
        serde_json::to_vec(&payload).unwrap().len() <= fixture.config.routes[0].max_input_bytes
    );
    let mut attempt = admission.attempt;
    attempt.input_digest = payload.digest().unwrap();
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(attempt)
        .unwrap();
    let granted = permit(&process, &admission).await;
    let request = Request {
        version: PROTOCOL_VERSION,
        operation: inject(admission.clone(), payload, granted.clone()),
    };
    encode_frame(&request, fixture.config.max_frame_bytes).unwrap();
    let db = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    for client in [
        &socket_client as &dyn EgressClient,
        &in_process_client as &dyn EgressClient,
    ] {
        let response = client.exchange(request.clone()).await.unwrap();
        assert_eq!(response.version, PROTOCOL_VERSION);
        assert!(matches!(response.result, Err(EgressError::InvalidRequest)));
        assert!(matches!(
            status(&process, &admission).await,
            AttemptStatus::Permitted
        ));
        assert_eq!(
            db.query_row(
                "SELECT consumed, accepted_attempts FROM egress_permits WHERE token=?1",
                [&granted.token],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, u32>(1)?))
            )
            .unwrap(),
            (false, 0)
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        assert_eq!(ledger_totals(&fixture), (0, 0));
    }
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn in_process_oversized_requests_are_refused_before_handler_execution() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process.clone());
    let tenant = "t".repeat(fixture.config.max_frame_bytes as usize + 1);
    let key = AdmissionKey::new(KEY.to_vec()).unwrap();
    let oversized_grant = key
        .sign_grant_revision(GrantRevision {
            tenant: tenant.clone(),
            incarnation: "incarnation".into(),
            revision: 1,
        })
        .unwrap();
    assert!(matches!(
        exchange_client(&client, Operation::PublishGrantRevision(oversized_grant)).await,
        Err(EgressError::LimitExceeded)
    ));
    // A rejected publication must not have reached the canonical grant registry.
    let db = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    let published: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM egress_grant_revisions WHERE grant_key=?1)",
            [digest(&(tenant, "incarnation")).unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!published);
    let (admission, mut payload) = fixture.attempt("oversized-frame", 1, 1);
    let ProviderPayload::Chat(chat) = &mut payload else {
        panic!("wrong payload")
    };
    chat.messages[0].content = "x".repeat(fixture.config.max_frame_bytes as usize + 1);
    let mut attempt = admission.attempt;
    attempt.input_digest = payload.digest().unwrap();
    let admission = key.sign_attempt(attempt).unwrap();
    let granted = permit(&process, &admission).await;
    assert!(matches!(
        exchange_client(&client, inject(admission.clone(), payload, granted)).await,
        Err(EgressError::LimitExceeded)
    ));
    assert!(matches!(
        status(&process, &admission).await,
        AttemptStatus::Permitted
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(ledger_totals(&fixture), (0, 0));
}

#[tokio::test]
async fn in_process_oversized_recovered_response_is_refused_without_losing_the_answer() {
    let answer = "a".repeat(20 * 1024);
    let fixture = Fixture::new(200, answer.clone(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("large-recovery", 1, 1);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(&process, inject(admission.clone(), payload, granted))
            .await
            .unwrap(),
    );
    assert!(result.receipt_persisted);
    assert!(matches!(&result.output, Some(ProviderOutput::Chat { text, .. }) if text == &answer));
    drop(process);

    let mut smaller = fixture.config.clone();
    smaller.max_frame_bytes = 8192;
    smaller.routes[0].max_field_bytes = 64;
    smaller.routes[0].max_response_bytes = 256;
    smaller.routes[0].max_input_bytes = 4096;
    let client = InProcessEgressClient::new(CredentialProcess::open(smaller).unwrap());
    for operation in [
        Operation::AttemptStatus(signed_id(&admission)),
        Operation::IssuePermit(admission.clone().into()),
    ] {
        let response = client
            .exchange(Request {
                version: PROTOCOL_VERSION,
                operation,
            })
            .await
            .unwrap();
        assert_eq!(response.version, PROTOCOL_VERSION);
        assert!(matches!(response.result, Err(EgressError::LimitExceeded)));
    }
    drop(client);

    let client = InProcessEgressClient::new(fixture.process().await);
    let AttemptStatus::Completed { result: recovered } =
        client.attempt_status(signed_id(&admission)).await.unwrap()
    else {
        panic!("missing stored answer")
    };
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        serde_json::to_value(recovered).unwrap()
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn in_process_exchange_survives_a_dropped_caller_and_recovers_without_resending() {
    use std::{future::Future, task::Poll};
    use symbiotic_credential_process::InProcessEgressClient;

    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut fixture = Fixture::with_response_gate(
        200,
        "thread answer".into(),
        Duration::ZERO,
        "0",
        false,
        true,
        Some(gate.clone()),
    )
    .await;
    fixture.config.routes[0].secret = SecretSource::None;
    fixture.config.routes[0].secret_ref.clear();
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process.clone());
    let (admission, payload) = fixture.attempt("thread-cancel", 1, 1);
    let response = client
        .exchange(Request {
            version: PROTOCOL_VERSION,
            operation: Operation::IssuePermit(admission.clone().into()),
        })
        .await
        .unwrap();
    let Reply::Permit(grant) = response.result.unwrap() else {
        panic!("missing permit")
    };
    let mut caller = Box::pin(client.exchange(Request {
        version: PROTOCOL_VERSION,
        operation: inject(admission.clone(), payload, grant.permit),
    }));
    // Poll once on this single-thread runtime, then drop before the spawned
    // Foundation handler can run. The exchange must still reach acceptance.
    let polled = std::future::poll_fn(|cx| Poll::Ready(caller.as_mut().poll(cx))).await;
    assert!(polled.is_pending());
    // No runtime yield has occurred: acceptance must not have run in the caller.
    let consumed: bool = rusqlite::Connection::open_with_flags(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
    .query_row(
        "SELECT consumed FROM egress_permits WHERE attempt_digest=?1",
        [digest(&admission.attempt).unwrap()],
        |row| row.get(0),
    )
    .unwrap();
    assert!(
        !consumed,
        "acceptance ran on the caller instead of the Foundation task"
    );
    drop(caller);
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    gate.add_permits(1);
    let id = signed_id(&admission);
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match client.attempt_status(id.clone()).await.unwrap() {
                AttemptStatus::Completed { result } => break result,
                AttemptStatus::Dispatched { .. } => tokio::task::yield_now().await,
                _ => panic!("unexpected recovery status"),
            }
        }
    })
    .await
    .unwrap();
    assert!(
        matches!(&result.output, Some(ProviderOutput::Chat { text, .. }) if text == "thread answer")
    );
    assert!(result.receipt_persisted);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    drop(client);
    drop(process);
    let reopened = InProcessEgressClient::new(fixture.process().await);
    let AttemptStatus::Completed { result: recovered } = reopened.attempt_status(id).await.unwrap()
    else {
        panic!("missing recovered answer")
    };
    assert_eq!(result.receipt.reference, recovered.receipt.reference);
    assert!(
        matches!(recovered.output, Some(ProviderOutput::Chat { text, .. }) if text == "thread answer")
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resolver_is_lazy_and_provider_uses_its_key_in_thread_mode() {
    initialize_panic_reporting();
    let mut fixture = Fixture::new(200, "resolver answer".into(), Duration::ZERO).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    fixture.config.routes[0].secret = SecretSource::Resolver {
        name: "named-provider-key".into(),
        resolve: Arc::new(move |name| {
            assert_eq!(name, "named-provider-key");
            // The regression in secrets checks refusal before OS protection.
            count.fetch_add(1, Ordering::SeqCst);
            Ok(symbiotic_ai_runtime::model::SecretValue::new(
                SECRET.as_bytes().to_vec(),
            ))
        }),
    };
    let process = fixture.process().await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let (admission, payload) = fixture.attempt("resolver", 1, 1);
    let granted = permit(&process, &admission).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let result = dispatched(
        exchange(&process, inject(admission, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert!(
        matches!(result.output, Some(ProviderOutput::Chat { text, .. }) if text == "resolver answer")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn regression_slow_resolver_delays_dispatch_beyond_provider_timeout() {
    initialize_panic_reporting();
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut fixture = Fixture::new(200, "resolver released".into(), Duration::ZERO).await;
        fixture.config.routes[0].timeout_seconds = 1;
        fixture.config.routes[0].max_in_flight = 1;
        let entered = Arc::new(tokio::sync::Notify::new());
        let entered_resolver = entered.clone();
        let (release, receive) = std::sync::mpsc::channel();
        let receive = std::sync::Mutex::new(receive);
        fixture.config.routes[0].secret = SecretSource::Resolver {
            name: "provider-key".into(),
            resolve: Arc::new(move |_| {
                entered_resolver.notify_one();
                // Bound the blocking callback independently of async/runtime cleanup.
                // Dropping the test's sender also releases it on assertion failure.
                receive.lock().unwrap().recv_timeout(Duration::from_secs(60))?;
                Ok(symbiotic_ai_runtime::model::SecretValue::new(
                    SECRET.as_bytes().to_vec(),
                ))
            }),
        };
        let process = fixture.process().await;
        let (admission, payload) = fixture.attempt("slow-resolver", 1, 1);
        let granted = permit(&process, &admission).await;
        let mut dispatch = Box::pin(exchange(
            &process,
            inject(admission.clone(), payload, granted),
        ));
        tokio::select! {
            _ = entered.notified() => (),
            _ = &mut dispatch => panic!("dispatch completed before resolver entry"),
        }

        // Observe past the one-second provider timeout while keeping the callback held.
        advance_clock(Duration::from_millis(1_100)).await;
        assert!(
            tokio::time::timeout(Duration::ZERO, &mut dispatch)
                .await
                .is_err(),
            "provider timeout must not complete dispatch while its resolver is blocked"
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        assert!(matches!(
            status(&process, &admission).await,
            AttemptStatus::Dispatched { .. }
        ));

        release.send(()).unwrap();
        let result = dispatched(dispatch.await.unwrap());
        assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
        assert!(result.receipt_persisted);
        assert!(
            matches!(result.output, Some(ProviderOutput::Chat { text, .. }) if text == "resolver released")
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("controlled resolver dispatch must finish within the sixty-second hang guard");
}

#[test]
fn resolver_debug_redacts_captured_key_without_invoking_callback() {
    let key = symbiotic_ai_runtime::model::SecretValue::new(SECRET.as_bytes().to_vec());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let source = SecretSource::Resolver {
        name: "provider-key".into(),
        resolve: Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(key.clone())
        }),
    };
    let diagnostic = format!("{source:?}");
    assert!(diagnostic.contains("Resolver { .. }"));
    assert!(!diagnostic.contains("synthetic-WP14-credential"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn resolver_error_is_redacted_and_never_reaches_provider() {
    initialize_panic_reporting();
    let mut fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    fixture.config.routes[0].secret = SecretSource::Resolver {
        name: "provider-key".into(),
        resolve: Arc::new(|_| Err(std::io::Error::other(SECRET).into())),
    };
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("resolver-error", 1, 1);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(&process, inject(admission.clone(), payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.error, Some(EgressError::CredentialUnavailable));
    assert_eq!(result.receipt.status, DispatchStatus::CredentialUnavailable);
    assert!(
        !serde_json::to_string(&result)
            .unwrap()
            .contains("synthetic-WP14-credential")
    );
    assert!(!format!("{result:?}").contains("synthetic-WP14-credential"));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    let AttemptStatus::Failed { result: recovered } = status(&process, &admission).await else {
        panic!("expected retained redacted failure");
    };
    assert_eq!(recovered.error, Some(EgressError::CredentialUnavailable));
    assert!(
        !serde_json::to_string(&recovered)
            .unwrap()
            .contains("synthetic-WP14-credential")
    );
}

#[tokio::test]
async fn resolver_panic_child() {
    fn lookup() -> std::io::Result<symbiotic_ai_runtime::model::SecretValue<Vec<u8>>> {
        Err(std::io::Error::other(SECRET))
    }

    let Some(mode) = std::env::var_os("RESOLVER_PANIC_TEST") else {
        return;
    };
    // Use Rust's default reporter, rather than the test harness's hook.
    drop(std::panic::take_hook());
    initialize_resolver_panic_hook(std::panic::take_hook());
    let mut fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    let worker = mode == "worker";
    let source = SecretSource::Resolver {
        name: "provider-key".into(),
        resolve: Arc::new(move |_| {
            if worker {
                return std::thread::spawn(|| lookup().expect("worker lookup failed"))
                    .join()
                    .map_err(|_| std::io::Error::other("lookup worker panicked").into());
            }
            Ok(lookup().expect("lookup failed"))
        }),
    };
    if mode == "admission" {
        fixture.config.admission_key = source;
        assert!(matches!(
            CredentialProcess::open(fixture.config.clone()),
            Err(EgressError::CredentialUnavailable)
        ));
    } else {
        assert!(mode == "provider" || mode == "worker" || mode == "reporter");
        if mode == "reporter" {
            fixture.config.admission_key = SecretSource::Resolver {
                name: "admission-key".into(),
                resolve: Arc::new(|_| {
                    Ok(symbiotic_ai_runtime::model::SecretValue::new(KEY.to_vec()))
                }),
            };
        }
        fixture.config.routes[0].secret = source;
        let process = fixture.process().await;
        if mode == "reporter" {
            // App reporter initialization follows a successful admission-key lookup.
            initialize_resolver_panic_hook(|info| eprintln!("app reporter: {info}"));
        }
        let (admission, payload) = fixture.attempt("resolver-panic", 1, 1);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission.clone(), payload, granted))
                .await
                .unwrap(),
        );
        assert_eq!(result.error, Some(EgressError::CredentialUnavailable));
        assert_eq!(result.receipt.status, DispatchStatus::CredentialUnavailable);
        assert_eq!(result.receipt.spend_state, SpendState::Released);
        assert!(result.output.is_none());
        assert!(!serde_json::to_string(&result).unwrap().contains(SECRET));
        let AttemptStatus::Failed { result: recovered } = status(&process, &admission).await else {
            panic!("expected retained redacted failure");
        };
        assert_eq!(recovered.error, Some(EgressError::CredentialUnavailable));
        assert!(!serde_json::to_string(&recovered).unwrap().contains(SECRET));
    }
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    // Unrelated panics must retain ordinary reporting after resolution too.
    assert!(std::panic::catch_unwind(|| panic!("unrelated panic after resolution")).is_err());
}

fn assert_resolver_panic_is_redacted(mode: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "wire_and_resolver::resolver_panic_child",
            "--nocapture",
        ])
        .env("RESOLVER_PANIC_TEST", mode)
        .env("RUST_BACKTRACE", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.contains("synthetic-WP14-credential"));
    assert!(output.status.success(), "{stderr}");
    assert_eq!(stderr.matches("credential resolver panicked").count(), 1);
    assert!(stderr.contains("unrelated panic after resolution"));
    if mode == "reporter" {
        assert!(stderr.contains("app reporter:"));
    }
}

#[test]
fn resolver_panics_are_redacted_at_startup() {
    assert_resolver_panic_is_redacted("admission");
}

#[test]
fn resolver_panics_are_redacted_at_dispatch() {
    assert_resolver_panic_is_redacted("provider");
}

#[test]
fn resolver_panics_are_redacted_after_reporter_initialization() {
    assert_resolver_panic_is_redacted("reporter");
}

#[test]
fn resolver_worker_panics_are_redacted() {
    assert_resolver_panic_is_redacted("worker");
}

#[tokio::test]
async fn resolver_configuration_is_refused_in_child_mode_without_invoking_callback() {
    let fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    fixture.config.validate_child_process().unwrap();
    for admission in [true, false] {
        let mut config = fixture.config.clone();
        let source = SecretSource::Resolver {
            name: "provider-key".into(),
            resolve: Arc::new(|_| panic!("child configuration must never resolve a key")),
        };
        if admission {
            config.admission_key = source;
        } else {
            config.routes[0].secret = source;
        }
        assert_eq!(
            config.validate_child_process(),
            Err(EgressError::ResolverRequiresThreadMode)
        );
        assert!(serde_json::to_vec(&config).is_err());
    }
    let mut json = serde_json::to_value(&fixture.config).unwrap();
    json["routes"][0]["secret"] =
        serde_json::json!({"backend": "resolver", "name": "provider-key"});
    assert!(serde_json::from_value::<ProcessConfig>(json).is_err());
}
