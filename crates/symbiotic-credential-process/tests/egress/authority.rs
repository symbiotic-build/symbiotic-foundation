use super::*;

#[tokio::test]
async fn configuration_refuses_removed_secret_backend_before_startup() {
    let fixture = Fixture::new(200, "ok".into(), Duration::ZERO).await;
    for admission in [true, false] {
        let mut config = serde_json::to_value(&fixture.config).unwrap();
        let source = serde_json::json!({
            "backend": "macos_keychain",
            "service": "synthetic-service",
            "account": "synthetic-account"
        });
        if admission {
            config["admission_key"] = source;
        } else {
            config["routes"][0]["secret"] = source;
        }
        let error = serde_json::from_value::<ProcessConfig>(config.clone())
            .err()
            .expect("removed secret backend must be refused during deserialization");
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("unknown variant `macos_keychain`"));
        assert!(diagnostic.contains("`none`"));
        assert!(diagnostic.contains("`owner_only_file`"));
        assert!(!diagnostic.contains("`login_file`"));

        let path = fixture.dir.path().join("config.json");
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let output = std::process::Command::new(credential_process())
            .arg(&path)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim(),
            "invalid configuration: supported secret backends are `none`, `owner_only_file`, and `vault_socket`"
        );
        assert!(!fixture.config.state_dir.exists());
        assert!(!fixture.config.socket_path.exists());
    }
}

#[tokio::test]
async fn authority_deadline_passed_between_check_and_acceptance_allows_reauthorization() {
    for restart in [false, true] {
        let mut fixture = Fixture::new(200, "reauthorized answer".into(), Duration::ZERO).await;
        fixture.config.routes[0].max_attempts = 1;
        fixture.config.routes[0].provider_request_limit = Some(1);
        let mut process = fixture.process().await;
        let key = AdmissionKey::new(KEY.to_vec()).unwrap();
        let (first, payload) = fixture.attempt("authority-deadline", 1, 10);
        let mut first = first.attempt;
        first.recorded_at = fixture.now();
        first.expires_at = first.recorded_at + 2;
        let first = key.sign_attempt(first).unwrap();
        let granted = permit(&process, &first).await;
        assert!(fixture.now() < first.attempt.expires_at);
        // Serialized after the consumer's successful check, but delayed until
        // Foundation's clock has reached the exclusive authority deadline.
        let bytes = serde_json::to_vec(&Request {
            version: PROTOCOL_VERSION,
            operation: inject(first.clone(), payload.clone(), granted.clone()),
        })
        .unwrap();
        advance_clock(Duration::from_secs(2)).await;
        let response = InProcessEgressClient::new(process.clone())
            .exchange(serde_json::from_slice(&bytes).unwrap())
            .await
            .unwrap();
        let response: Response =
            serde_json::from_slice(&serde_json::to_vec(&response).unwrap()).unwrap();
        assert!(matches!(
            response.result,
            Err(EgressError::AuthorityExpired)
        ));
        assert!(matches!(
            status(&process, &first).await,
            AttemptStatus::Invalidated
        ));
        assert!(matches!(
            exchange(&process, Operation::Receipt(signed_id(&first))).await,
            Ok(Reply::Receipt(None))
        ));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        assert_eq!(ledger_totals(&fixture), (0, 0));
        let db = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        assert_eq!(
            db.query_row(
                "SELECT consumed, accepted_attempts FROM egress_permits",
                [],
                |r| Ok((r.get::<_, bool>(0)?, r.get::<_, u32>(1)?))
            )
            .unwrap(),
            (false, 0)
        );
        drop(db);
        if restart {
            drop(process);
            process = fixture.process().await;
        }
        let reattached = permit(&process, &first).await;
        assert_eq!(reattached.token, granted.token);
        assert!(matches!(
            exchange_wire(&process, inject(first.clone(), payload.clone(), reattached)).await,
            Err(EgressError::AuthorityExpired)
        ));
        let mut second = first.attempt.clone();
        second.recorded_at = fixture.now();
        second.expires_at = second.recorded_at + 3600;
        // A newly signed deadline cannot mutate an existing attempt identity.
        assert!(matches!(
            exchange_wire(
                &process,
                Operation::IssuePermit(key.sign_attempt(second.clone()).unwrap().into())
            )
            .await,
            Err(EgressError::InvalidRequest)
        ));
        second.attempt_ordinal += 1;
        second.record_sequence += 1;
        let second = key.sign_attempt(second).unwrap();
        let second_permit = permit(&process, &second).await;
        let result = dispatched(
            exchange_wire(&process, inject(second.clone(), payload, second_permit))
                .await
                .unwrap(),
        );
        assert_eq!(result.receipt.attempt_id, second.attempt.attempt_id());
        assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        assert_eq!(ledger_totals(&fixture), (1, 1));
    }
}

#[tokio::test]
async fn accepted_handoff_completes_and_recovers_after_authority_deadline() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut fixture = Fixture::with_response_gate(
        200,
        "accepted answer".into(),
        Duration::ZERO,
        "null",
        false,
        false,
        Some(gate.clone()),
    )
    .await;
    fixture.config.routes[0].timeout_seconds = 4;
    let process = fixture.process().await;
    let (mut admission, payload) = fixture.attempt("accepted-deadline", 1, 10);
    admission.attempt.recorded_at = fixture.now();
    admission.attempt.expires_at = admission.attempt.recorded_at + 2;
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    let granted = permit(&process, &admission).await;
    let owner = process.clone();
    let operation = inject(admission.clone(), payload.clone(), granted.clone());
    let call = tokio::spawn(async move { exchange_wire(&owner, operation).await });
    fixture.arrivals.acquire().await.unwrap().forget();
    advance_clock(Duration::from_secs(2)).await;
    gate.add_permits(1);
    let result = dispatched(call.await.unwrap().unwrap());
    assert!(fixture.now() >= admission.attempt.expires_at);
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert_eq!(result.receipt.spend_state, SpendState::Settled);
    drop(process);
    let process = fixture.process().await;
    let AttemptStatus::Completed { result: recovered } = status(&process, &admission).await else {
        panic!("accepted result was withdrawn after authority expiry");
    };
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        serde_json::to_value(recovered).unwrap()
    );
    assert!(matches!(
        exchange_wire(&process, inject(admission, payload, granted)).await,
        Err(EgressError::PermitRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
}

#[tokio::test]
async fn permit_replay_refused_concurrently_and_after_restart() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("replay", 1, 10);
    let permit = permit(&process, &admission).await;
    let request = inject(admission.clone(), payload, permit);
    let (first, second) = tokio::join!(
        exchange(&process, request.clone()),
        exchange(&process, request.clone())
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    assert!(
        matches!(first, Err(EgressError::PermitRefused))
            || matches!(second, Err(EgressError::PermitRefused))
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    drop(process);
    let process = fixture.process().await;
    assert!(matches!(
        exchange(&process, request).await,
        Err(EgressError::PermitRefused)
    ));
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(admission.into())).await,
        Ok(Reply::Permit(PermitGrant {
            status: AttemptStatus::Completed { .. },
            ..
        }))
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn grant_updates_refuse_old_admissions_and_cannot_roll_back_after_restart() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    revoke(&process, 11).await;
    let (old, _) = fixture.attempt("old", 1, 10);
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(old.into())).await,
        Err(EgressError::RouteRefused)
    ));
    assert!(matches!(
        exchange(&process, publish_revision(10)).await,
        Err(EgressError::RouteRefused)
    ));
    let (mut current, payload) = fixture.attempt("current", 1, 12);
    current.attempt.grant_revision = 11;
    current = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(current.attempt)
        .unwrap();
    let granted = permit(&process, &current).await;
    let result = dispatched(
        exchange(&process, inject(current, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    drop(process);
    let process = fixture.process().await;
    let (old, _) = fixture.attempt("old-restart", 1, 12);
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(old.into())).await,
        Err(EgressError::RouteRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn grant_revocation_between_admission_and_dispatch_refuses_all_pending_admissions() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let mut process = fixture.process().await;
    let (early, early_payload) = fixture.attempt("early", 1, 10);
    let early_permit = permit(&process, &early).await;
    let mut refused = Vec::new();
    for sequence in [12, 11] {
        let (admission, payload) = fixture.attempt(&format!("late-{sequence}"), 1, sequence);
        let granted = permit(&process, &admission).await;
        refused.push((admission, payload, granted));
    }
    revoke(&process, 11).await;
    for restart in [false, true] {
        if restart {
            drop(process);
            process = fixture.process().await;
        }
        for (admission, payload, granted) in &refused {
            assert!(matches!(
                exchange(
                    &process,
                    inject(admission.clone(), payload.clone(), granted.clone())
                )
                .await,
                Err(EgressError::RouteRefused)
            ));
            assert!(matches!(
                status(&process, admission).await,
                AttemptStatus::Invalidated
            ));
            assert!(matches!(
                exchange(&process, Operation::Receipt(signed_id(admission))).await,
                Ok(Reply::Receipt(None))
            ));
            let reattached = permit(&process, admission).await;
            assert_eq!(reattached.token, granted.token);
            assert_eq!(reattached.attempt_digest, granted.attempt_digest);
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    }
    assert!(matches!(
        exchange(&process, inject(early, early_payload, early_permit)).await,
        Err(EgressError::RouteRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn invalidated_permit_allows_reauthorized_handoff_at_max_attempts_one() {
    for restart in [false, true] {
        let mut fixture = Fixture::new(200, "reauthorized answer".into(), Duration::ZERO).await;
        fixture.config.routes[0].max_attempts = 1;
        let mut process = fixture.process().await;
        let (first, payload) = fixture.attempt("reauthorized", 1, 10);
        let first_permit = permit(&process, &first).await;
        revoke(&process, 2).await;
        assert!(matches!(
            status(&process, &first).await,
            AttemptStatus::Invalidated
        ));
        assert!(matches!(
            exchange(
                &process,
                inject(first.clone(), payload.clone(), first_permit.clone())
            )
            .await,
            Err(EgressError::RouteRefused)
        ));
        assert_eq!(ledger_totals(&fixture), (0, 0));
        if restart {
            drop(process);
            process = fixture.process().await;
        }
        let key = AdmissionKey::new(KEY.to_vec()).unwrap();
        let mut second = first.attempt.clone();
        second.grant_revision = 2;
        // Reauthorization cannot mutate an existing attempt identity.
        assert!(matches!(
            exchange(
                &process,
                Operation::IssuePermit(key.sign_attempt(second.clone()).unwrap().into())
            )
            .await,
            Err(EgressError::InvalidRequest)
        ));
        second.attempt_ordinal = 2;
        second.record_sequence = 11;
        let second = key.sign_attempt(second).unwrap();
        let second_permit = permit(&process, &second).await;
        assert_ne!(second_permit.token, first_permit.token);
        assert!(matches!(
            status(&process, &first).await,
            AttemptStatus::Invalidated
        ));
        assert!(matches!(
            exchange(&process, Operation::Receipt(signed_id(&first))).await,
            Ok(Reply::Receipt(None))
        ));
        let reattached = permit(&process, &first).await;
        assert_eq!(reattached.token, first_permit.token);
        assert!(matches!(
            exchange(&process, inject(first, payload.clone(), reattached)).await,
            Err(EgressError::RouteRefused)
        ));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        let result = dispatched(
            exchange(&process, inject(second.clone(), payload, second_permit))
                .await
                .unwrap(),
        );
        assert_eq!(result.receipt.attempt_id, second.attempt.attempt_id());
        assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        assert_eq!(ledger_totals(&fixture), (1, 1));
    }
}

#[tokio::test]
async fn invalidated_permits_preserve_accepted_attempt_allowance_after_restart() {
    let mut fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    fixture.config.routes[0].max_attempts = 2;
    fixture.config.routes[0].secret = SecretSource::OwnerOnlyFile {
        path: fixture.dir.path().join("missing-provider"),
    };
    let mut process = fixture.process().await;
    let key = AdmissionKey::new(KEY.to_vec()).unwrap();
    for (ordinal, revision, consume) in [(1, 1, true), (2, 1, false), (3, 2, false), (4, 3, true)] {
        let (mut admission, payload) = fixture.attempt("allowance", ordinal, u64::from(ordinal));
        admission.attempt.grant_revision = revision;
        let admission = key.sign_attempt(admission.attempt).unwrap();
        let granted = permit(&process, &admission).await;
        if consume {
            let result = dispatched(
                exchange(&process, inject(admission, payload, granted))
                    .await
                    .unwrap(),
            );
            assert_eq!(result.receipt.spend_state, SpendState::Released);
        } else {
            revoke(&process, revision + 1).await;
            assert!(matches!(
                exchange(&process, inject(admission, payload, granted)).await,
                Err(EgressError::RouteRefused)
            ));
        }
        drop(process);
        process = fixture.process().await;
    }
    let (mut excess, _) = fixture.attempt("allowance", 5, 5);
    excess.attempt.grant_revision = 3;
    let excess = key.sign_attempt(excess.attempt).unwrap();
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(excess.into())).await,
        Err(EgressError::BudgetRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(ledger_totals(&fixture), (0, 2));
}

#[tokio::test]
async fn wrong_input_or_attempt_cannot_spend_a_permit() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("binding", 1, 10);
    let granted = permit(&process, &admission).await;
    let mut changed = payload.clone();
    if let ProviderPayload::Chat(request) = &mut changed {
        request.messages[0].content = "changed".into();
    }
    assert!(matches!(
        exchange(
            &process,
            inject(admission.clone(), changed, granted.clone())
        )
        .await,
        Err(EgressError::InvalidRequest)
    ));
    let (other, other_payload) = fixture.attempt("other", 1, 10);
    assert!(matches!(
        exchange(&process, inject(other, other_payload, granted.clone())).await,
        Err(EgressError::PermitRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        dispatched(
            exchange(&process, inject(admission, payload, granted))
                .await
                .unwrap()
        )
        .receipt
        .status,
        DispatchStatus::Succeeded
    );
}

#[tokio::test]
async fn unsigned_or_expired_at_record_authority_never_gets_a_permit() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (mut admission, _) = fixture.attempt("tamper", 1, 10);
    admission.attempt.route = "forged".into();
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(admission.into())).await,
        Err(EgressError::Unauthorized)
    ));
    let (mut admission, _) = fixture.attempt("expired", 1, 10);
    admission.attempt.recorded_at = admission.attempt.expires_at;
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(admission.into())).await,
        Err(EgressError::InvalidRequest)
    ));
    let (admission, _) = fixture.attempt("deadline-bounds", 1, 10);
    for expires_at in [unix_seconds(), i64::MAX as u64 + 1] {
        let mut attempt = admission.attempt.clone();
        attempt.expires_at = expires_at;
        let signed = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(attempt)
            .unwrap();
        let expected = if expires_at > i64::MAX as u64 {
            EgressError::InvalidRequest
        } else {
            EgressError::AuthorityExpired
        };
        assert!(
            matches!(exchange(&process, Operation::IssuePermit(signed.into())).await, Err(error) if error == expected)
        );
    }
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn retry_is_a_new_attempt_same_invocation_without_response_cache() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let key_path = fixture.dir.path().join("provider");
    std::fs::remove_file(&key_path).unwrap();
    let (first, payload) = fixture.attempt("retry", 1, 1);
    let granted = permit(&process, &first).await;
    let failed = dispatched(
        exchange(&process, inject(first, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(failed.receipt.status, DispatchStatus::CredentialUnavailable);
    assert_eq!(failed.error, Some(EgressError::CredentialUnavailable));
    std::fs::write(&key_path, SECRET).unwrap();
    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    // The retry and a different invocation have byte-identical provider input.
    // Both must dispatch; no result cache may answer the second invocation.
    for (invocation, ordinal, sequence) in [("retry", 2, 2), ("other-invocation", 1, 3)] {
        let (admission, payload) = fixture.attempt(invocation, ordinal, sequence);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
        assert_eq!(result.receipt.usage.input_tokens, Some(7));
        assert_eq!(result.receipt.usage.output_tokens, Some(3));
        assert!(result.receipt_persisted);
    }
    let (completed, _) = fixture.attempt("retry", 3, 4);
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(completed.into())).await,
        Err(EgressError::InvocationComplete)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
    assert!(!fixture.config.state_dir.join("responses").exists());
    for entry in std::fs::read_dir(&fixture.config.state_dir).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        for canary in [SECRET.as_bytes(), b"private test input"] {
            assert!(!bytes.windows(canary.len()).any(|window| window == canary));
        }
    }
}

#[tokio::test]
async fn unknown_charge_stays_reserved_and_prevents_blind_retry_after_restart() {
    let fixture = Fixture::new(200, "late answer".into(), Duration::from_secs(2)).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("timeout", 1, 1);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange_after_provider_timeout(
            &fixture,
            &process,
            inject(admission.clone(), payload, granted),
        )
        .await
        .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::ProviderFailed);
    assert_eq!(result.error, Some(EgressError::Timeout));
    assert_eq!(result.receipt.spend_state, SpendState::Unknown);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_totals(&fixture), (1, 1));
    drop(process);
    let process = fixture.process().await;
    let receipt = exchange(&process, Operation::Receipt(signed_id(&admission)))
        .await
        .unwrap();
    assert!(matches!(
        receipt,
        Reply::Receipt(Some(DispatchReceipt {
            spend_state: SpendState::Unknown,
            ..
        }))
    ));
    let (retry, _) = fixture.attempt("timeout", 2, 2);
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(retry.into())).await,
        Err(EgressError::ReconciliationRequired)
    ));
}

#[tokio::test]
async fn caller_cancellation_does_not_cancel_started_dispatch() {
    let fixture = Fixture::new(200, "answer".into(), Duration::from_millis(80)).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("cancel", 1, 1);
    let granted = permit(&process, &admission).await;
    let cloned = process.clone();
    let operation = inject(admission.clone(), payload, granted);
    let task = tokio::spawn(async move { exchange(&cloned, operation).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(
                exchange(&process, Operation::Receipt(signed_id(&admission)))
                    .await
                    .unwrap(),
                Reply::Receipt(Some(DispatchReceipt {
                    status: DispatchStatus::Succeeded,
                    ..
                }))
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn credentials_and_declared_encodings_never_return_in_success_or_error() {
    let mut encodings = vec![
        SECRET.to_owned(),
        serde_json::to_string(SECRET)
            .unwrap()
            .trim_matches('"')
            .to_owned(),
    ];
    for upper in [false, true] {
        encodings.push(
            SECRET
                .bytes()
                .map(|b| {
                    if upper {
                        format!("%{b:02X}")
                    } else {
                        format!("%{b:02x}")
                    }
                })
                .collect(),
        );
    }
    for engine in [
        general_purpose::STANDARD,
        general_purpose::STANDARD_NO_PAD,
        general_purpose::URL_SAFE,
        general_purpose::URL_SAFE_NO_PAD,
    ] {
        encodings.push(engine.encode(SECRET));
    }
    for status in [200, 400] {
        for encoded in &encodings {
            let fixture = Fixture::new(status, format!("echo {encoded}"), Duration::ZERO).await;
            let process = fixture.process().await;
            let (admission, payload) = fixture.attempt("isolation", 1, 1);
            let granted = permit(&process, &admission).await;
            let result = dispatched(
                exchange(&process, inject(admission, payload, granted))
                    .await
                    .unwrap(),
            );
            let serialized = serde_json::to_string(&result).unwrap();
            assert_eq!(result.receipt.status, DispatchStatus::ProviderFailed);
            assert_eq!(
                result.error,
                Some(EgressError::Provider {
                    status: (status != 200).then_some(status)
                })
            );
            assert!(result.output.is_none());
            for encoding in &encodings {
                assert!(!serialized.contains(encoding));
            }
            assert!(!format!("{result:?}").contains("synthetic-WP14-credential"));
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn owner_only_socket_roundtrip_and_oversized_frame_refusal() {
    use symbiotic_egress::socket::UnixEgressClient;
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let listener = server::bind(&process).unwrap();
    assert_eq!(
        std::fs::metadata(&fixture.config.socket_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let task = tokio::spawn(server::serve(process, listener));
    let client = UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(3),
    };
    let (admission, payload) = fixture.attempt("socket", 1, 1);
    let response = client
        .exchange(Request {
            version: PROTOCOL_VERSION,
            operation: Operation::IssuePermit(admission.clone().into()),
        })
        .await
        .unwrap();
    let Reply::Permit(granted) = response.result.unwrap() else {
        panic!("wrong reply")
    };
    let response = client
        .exchange(Request {
            version: PROTOCOL_VERSION,
            operation: inject(admission, payload, granted.permit),
        })
        .await
        .unwrap();
    assert_eq!(
        dispatched(response.result.unwrap()).receipt.status,
        DispatchStatus::Succeeded
    );
    let mut stream = tokio::net::UnixStream::connect(&fixture.config.socket_path)
        .await
        .unwrap();
    stream
        .write_u32(fixture.config.max_frame_bytes + 1)
        .await
        .unwrap();
    let response: Response = socket::read_frame(&mut stream, fixture.config.max_frame_bytes)
        .await
        .unwrap();
    assert!(matches!(response.result, Err(EgressError::LimitExceeded)));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn missing_secret_releases_foundation_reservation() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    std::fs::remove_file(fixture.dir.path().join("provider")).unwrap();
    let (admission, payload) = fixture.attempt("missing", 1, 1);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(&process, inject(admission, payload, granted))
            .await
            .unwrap(),
    );
    assert_eq!(result.receipt.status, DispatchStatus::CredentialUnavailable);
    assert_eq!(result.receipt.spend_state, SpendState::Released);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn redirects_and_oversized_provider_responses_fail_without_a_second_call() {
    for (status, body) in [(302, "redirect".to_owned()), (200, "x".repeat(40000))] {
        let fixture = Fixture::new(status, body, Duration::ZERO).await;
        let process = fixture.process().await;
        let (admission, payload) = fixture.attempt("bounded", 1, 1);
        let granted = permit(&process, &admission).await;
        let result = dispatched(
            exchange(&process, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert_eq!(result.receipt.status, DispatchStatus::ProviderFailed);
        assert_eq!(
            result.error,
            Some(EgressError::Provider {
                status: (status != 200).then_some(status)
            })
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        assert!(result.output.is_none());
    }
}

#[tokio::test]
async fn immutable_invocation_inputs_and_destination_cannot_change_on_retry() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("immutable", 1, 1);
    let granted = permit(&process, &admission).await;
    exchange(&process, inject(admission, payload, granted))
        .await
        .unwrap();
    let (mut retry, _) = fixture.attempt("immutable", 2, 2);
    retry.attempt.input_manifest_digest = "b".repeat(64);
    let retry = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(retry.attempt)
        .unwrap();
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(retry.into())).await,
        Err(EgressError::InvalidRequest)
    ));
    let (mut changed, _) = fixture.attempt("destination", 1, 1);
    changed.attempt.destination = "https://unapproved.invalid".into();
    let changed = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(changed.attempt)
        .unwrap();
    assert!(matches!(
        exchange(&process, Operation::IssuePermit(changed.into())).await,
        Err(EgressError::RouteRefused)
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn provider_credential_errors_never_reach_runtime_logs() {
    let logs = CapturedLogs::default();
    tracing::subscriber::set_global_default(logs.clone()).unwrap();
    let fixture = Fixture::new(500, format!("backend failure: {SECRET}"), Duration::ZERO).await;
    let process = fixture.process().await;
    let (admission, payload) = fixture.attempt("logs", 1, 1);
    let granted = permit(&process, &admission).await;
    let result = dispatched(
        exchange(&process, inject(admission, payload, granted))
            .await
            .unwrap(),
    );
    tracing::info!(status = ?result.receipt.status, "safe completion evidence");
    let captured = logs.0.lock().unwrap();
    assert!(captured.contains("safe completion evidence"));
    assert!(!captured.contains("synthetic-WP14-credential"));
    assert!(!captured.contains(&general_purpose::STANDARD.encode(SECRET)));
}

#[tokio::test]
async fn executable_recovery_lost_permit_and_completion_replies() {
    executable_dispatch(None, None, None).await;
}

#[tokio::test]
async fn executable_preserves_numeric_provider_cost_after_restart() {
    // Run this package alone (also a separate CI step): workspace tests unify
    // serde_json dev features that the production executable does not inherit.
    executable_dispatch(None, Some("0.1234567890123456789"), None).await;
}

#[tokio::test]
async fn ambient_proxies_cannot_receive_credentials_or_private_inputs() {
    let proxy = Fixture::new(200, "process answer".into(), Duration::ZERO).await;
    executable_dispatch(Some(&proxy.config.routes[0].destination), None, None).await;
    assert_eq!(proxy.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn signed_attempt_time_ahead_beyond_tolerance_warns_and_accepts() {
    signed_attempt_time_warning(3600, 5, true).await;
}

#[tokio::test]
async fn signed_attempt_time_within_tolerance_accepts_without_warning() {
    signed_attempt_time_warning(5, 5, false).await;
}

#[tokio::test]
async fn signed_attempt_time_uses_configured_warning_tolerance() {
    signed_attempt_time_warning(3600, 7200, false).await;
}

async fn signed_attempt_time_warning(
    ahead_seconds: u64,
    tolerance_seconds: u64,
    should_warn: bool,
) {
    use tracing::instrument::WithSubscriber;

    let mut fixture = Fixture::new(200, "process answer".into(), Duration::ZERO).await;
    fixture.config.clock_rollback_warning_tolerance_seconds = tolerance_seconds;
    let process = fixture.process().await;
    let reentrant_process = process.clone();
    let logs = CapturedLogs(
        Arc::default(),
        Some(Arc::new(move || {
            // A subscriber can reenter the process. Delivery must hold no registry lock.
            let process = reentrant_process.clone();
            let (send, receive) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = send.send(process.purge_expired_results());
            });
            assert_eq!(
                receive.recv_timeout(Duration::from_secs(1)).unwrap(),
                Ok(())
            );
        })),
    );
    let (mut admission, payload) = fixture.attempt("clock-warning", 1, 1);
    admission.attempt.recorded_at = unix_seconds() + ahead_seconds;
    admission.attempt.expires_at = admission.attempt.recorded_at + 3600;
    admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    // These handler logging/reentrancy checks use a scoped subscriber, which
    // Tokio does not inherit in the in-process client's detached task.
    let handle = |operation| {
        let process = &process;
        async move {
            process
                .handle(Request {
                    version: PROTOCOL_VERSION,
                    operation,
                })
                .await
                .result
                .unwrap()
        }
    };
    async {
        let Reply::Permit(granted) = handle(Operation::IssuePermit(admission.clone().into())).await
        else {
            panic!("missing permit")
        };
        let Reply::Permit(replayed) =
            handle(Operation::IssuePermit(admission.clone().into())).await
        else {
            panic!("missing replayed permit")
        };
        assert!(replayed.permit.token == granted.permit.token);
        assert_eq!(
            replayed.permit.attempt_digest,
            granted.permit.attempt_digest
        );
        let result = dispatched(handle(inject(admission, payload, granted.permit)).await);
        assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
        assert!(result.receipt_persisted);
    }
    .with_subscriber(logs.clone())
    .await;
    let captured = logs.0.lock().unwrap();
    // Fresh issuance, replayed issuance, and accepted dispatch all report.
    assert_eq!(
        captured
            .matches("event=\"signed_attempt_time_ahead\"")
            .count(),
        if should_warn { 3 } else { 0 }
    );
    if should_warn {
        assert_eq!(captured.matches("recorded_at=").count(), 3);
        assert_eq!(captured.matches("foundation_now=").count(), 3);
        assert_eq!(captured.matches("ahead_seconds=").count(), 3);
        assert_eq!(
            captured
                .matches(&format!("tolerance_seconds={tolerance_seconds}\n"))
                .count(),
            3
        );
        let lines = captured.lines().collect::<Vec<_>>();
        let (warnings, remainder) = lines.as_chunks::<5>();
        assert!(remainder.is_empty());
        for warning in warnings {
            let value = |name: &str| {
                warning
                    .iter()
                    .find_map(|line| line.strip_prefix(&format!("{name}=")))
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            };
            assert_eq!(
                value("ahead_seconds"),
                value("recorded_at") - value("foundation_now")
            );
            assert!(value("ahead_seconds") > tolerance_seconds);
        }
    }
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn signed_attempt_time_open_log_sink_reports_executable_warnings() {
    let logs = executable_dispatch(None, None, Some((3600, 5, false))).await;
    // Fresh issuance, replayed issuance, and accepted dispatch each warn on stderr,
    // one JSON line each.
    let warnings: Vec<serde_json::Value> = logs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|line: &serde_json::Value| line["event"] == "signed_attempt_time_ahead")
        .collect();
    assert_eq!(warnings.len(), 3, "{logs}");
    for warning in &warnings {
        assert_eq!(warning["level"], "WARN");
        assert_eq!(warning["tolerance_seconds"], 5);
        for field in ["recorded_at", "foundation_now", "ahead_seconds"] {
            assert!(warning[field].is_u64(), "{warning}");
        }
    }
    assert!(!logs.contains(SECRET));
    assert!(!logs.contains(&general_purpose::STANDARD.encode(SECRET)));
}

#[tokio::test]
async fn signed_attempt_time_closed_log_sink_preserves_permit_and_dispatch() {
    executable_dispatch(None, None, Some((3600, 5, true))).await;
}

#[tokio::test]
async fn signed_attempt_time_warning_tolerance_defaults_to_five_seconds() {
    let fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    let mut value = serde_json::to_value(&fixture.config).unwrap();
    value
        .as_object_mut()
        .unwrap()
        .remove("clock_rollback_warning_tolerance_seconds");
    let config: ProcessConfig = serde_json::from_value(value).unwrap();
    assert_eq!(config.clock_rollback_warning_tolerance_seconds, 5);
}
