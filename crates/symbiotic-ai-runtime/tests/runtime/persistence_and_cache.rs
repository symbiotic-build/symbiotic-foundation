use super::*;

#[tokio::test]
async fn spend_dispatch_requires_an_explicit_state_directory() {
    for runtime in [
        Runtime::in_memory().unwrap(),
        Runtime::open(RuntimeConfig::default()).unwrap(),
    ] {
        let raw = Loopback::new(unique_identity());
        let provider = runtime
            .chat(binding(raw.clone()).with_policy(policy()))
            .unwrap();
        assert!(matches!(
            provider.chat(request("no state")).await,
            Err(ModelError::Queue(
                symbiotic_core::DiagnosticCode::SpendLedgerUnavailable
            ))
        ));
        assert_eq!(raw.calls.load(Ordering::SeqCst), 0);
        assert!(!runtime.is_persistent());
    }
}

#[tokio::test(start_paused = true)]
async fn spend_timeout_never_uses_the_unused_attempt_allowance() {
    let raw = Loopback::new(unique_identity()).slow(Duration::from_secs(2));
    let sink = Arc::new(InMemoryReceiptSink::default());
    let dir = private_tempdir();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(dir.path().into()),
        receipt_sink: Some(sink.clone()),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let chat = runtime
        .chat(binding(raw.clone()).with_policy(ModelQueueConfig {
            request_timeout_seconds: Some(1),
            logical_retry_attempts: 2,
            retry_attempts: 2,
            ..policy()
        }))
        .unwrap();
    assert!(chat.chat(request("timeout")).await.is_err());
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    let reference = sink
        .receipts()
        .into_iter()
        .find(|r| r.status == ReceiptStatus::Failed)
        .unwrap()
        .spend_receipt
        .unwrap();
    drop((chat, runtime));
    let receipt = persistent(dir.path())
        .spend_receipt(&reference)
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, symbiotic_ai_runtime::SpendState::Unknown);
    assert!(receipt.usage.is_none());
}

#[tokio::test]
async fn spend_explicit_lost_success_reply_recovers_without_response_cache_after_restart() {
    let dir = private_tempdir();
    let raw = Loopback::new(unique_identity());
    let install = |runtime: &Runtime| {
        runtime
            .chat(
                binding(raw.clone())
                    .with_policy(policy())
                    .with_invocation("lost-reply")
                    .with_response_cache(ResponseCacheMode::Off),
            )
            .unwrap()
    };
    let runtime = persistent(dir.path());
    let original = install(&runtime).chat(request("lost reply")).await.unwrap();
    drop(runtime);
    let recovered = install(&persistent(dir.path()))
        .chat(request("lost reply"))
        .await
        .unwrap();
    assert_eq!(recovered.text, original.text);
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bindings_of_one_model_share_its_cap() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let raw = Loopback::new(unique_identity());
    let answer = runtime
        .chat(binding(raw.clone()).with_policy(policy()))
        .unwrap();
    let judge = runtime
        .chat(binding(raw.clone()).with_policy(policy()))
        .unwrap();
    let calls: Vec<_> = (0..10)
        .map(|idx| {
            let provider = if idx % 2 == 0 {
                answer.clone()
            } else {
                judge.clone()
            };
            tokio::spawn(async move { provider.chat(request(&format!("q{idx}"))).await })
        })
        .collect();
    for call in calls {
        call.await.unwrap().unwrap();
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 10);
    assert!(raw.peak.load(Ordering::SeqCst) <= 2);
}

#[tokio::test]
async fn conflicting_limits_for_one_model_are_rejected_and_other_models_are_independent() {
    let runtime = Runtime::in_memory().unwrap();
    let identity = unique_identity();
    runtime
        .chat(binding(Loopback::new(identity.clone())).with_policy(policy()))
        .unwrap();
    let conflicting = ModelQueueConfig {
        requests_per_minute: Some(60),
        ..policy()
    };
    let err = runtime
        .chat(binding(Loopback::new(identity)).with_policy(conflicting.clone()))
        .err()
        .expect("a second policy for one model is rejected");
    assert!(matches!(err, ModelError::InvalidRequest(_)), "{err:?}");
    // Retry settings may differ per binding; only shared limits must agree.
    runtime
        .chat(
            binding(Loopback::new(unique_identity()))
                .with_policy(conflicting)
                .with_identity(symbiotic_ai_runtime::BindingIdentity::new(
                    "tenant",
                    "provider",
                    "1",
                    "other-account",
                )),
        )
        .unwrap();
}

#[tokio::test]
async fn host_provider_objects_can_be_bound() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let raw: Arc<dyn ChatProvider> = Arc::new(Loopback::new(unique_identity()));
    let chat = runtime.chat(binding(raw).with_policy(policy())).unwrap();
    assert!(
        chat.chat(request("hi"))
            .await
            .unwrap()
            .text
            .ends_with(":hi")
    );
}

#[tokio::test]
async fn a_persistent_runtime_keeps_state_owner_only() {
    let dir = private_tempdir();
    let state = dir.path().join("ai-runtime");
    let runtime = persistent(&state);
    assert!(runtime.is_persistent());
    assert!(state.join(symbiotic_ai_runtime::QUEUE_DATABASE).is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_mode = std::fs::metadata(&state).unwrap().permissions().mode();
        let db_mode = std::fs::metadata(state.join(symbiotic_ai_runtime::QUEUE_DATABASE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(dir_mode & 0o777, 0o700);
        assert_eq!(db_mode & 0o777, 0o600);
    }
}

#[tokio::test]
async fn cached_responses_survive_a_restart_and_stay_scoped_to_their_model() {
    let dir = private_tempdir();
    let first_model = Loopback::new(unique_identity());
    let second_model = Loopback::new(unique_identity());

    let runtime = persistent(dir.path());
    let chat = runtime
        .chat(binding(first_model.clone()).with_policy(policy()))
        .unwrap();
    let original = chat.chat(request("same question")).await.unwrap();
    drop((chat, runtime));

    let reopened = persistent(dir.path());
    let chat = reopened
        .chat(binding(first_model.clone()).with_policy(policy()))
        .unwrap();
    let replay = chat.chat(request("same question")).await.unwrap();
    assert_eq!(replay.text, original.text);
    assert_eq!(first_model.calls.load(Ordering::SeqCst), 1);

    // Another model asked the same question gets its own answer.
    let other = reopened
        .chat(binding(second_model.clone()).with_policy(policy()))
        .unwrap();
    let answer = other.chat(request("same question")).await.unwrap();
    assert_ne!(answer.text, original.text);
    assert_eq!(second_model.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn attempt_budgets_survive_a_restart_only_when_persistent() {
    let dir = private_tempdir();
    let down = Loopback::new(unique_identity()).unavailable();
    let binding = || {
        binding(down.clone())
            .with_policy(policy())
            .with_response_cache(ResponseCacheMode::Default)
    };

    let runtime = persistent(dir.path());
    runtime
        .chat(binding())
        .unwrap()
        .chat(request("doomed"))
        .await
        .unwrap_err();
    assert_eq!(down.calls.load(Ordering::SeqCst), 1);

    // Cache-enabled calls retain queue coordination across a restart.
    let reopened = persistent(dir.path());
    let err = reopened
        .chat(binding())
        .unwrap()
        .chat(request("doomed"))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(down.calls.load(Ordering::SeqCst), 1);

    // A separate state directory starts with a fresh budget.
    let fresh = private_tempdir();
    persistent(fresh.path())
        .chat(binding())
        .unwrap()
        .chat(request("doomed"))
        .await
        .unwrap_err();
    assert_eq!(down.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn spend_cache_off_recovers_the_same_attempt_and_binding_sinks_apply() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let raw = Loopback::new(unique_identity());
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let chat = runtime
        .chat(
            binding(raw.clone())
                .with_policy(policy())
                .with_invocation("same-attempt")
                .with_receipt_sink(receipts.clone())
                .with_response_cache(ResponseCacheMode::Off),
        )
        .unwrap();
    chat.chat(request("again")).await.unwrap();
    chat.chat(request("again")).await.unwrap();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        receipts
            .receipts()
            .iter()
            .filter(|receipt| receipt.status == ReceiptStatus::Succeeded)
            .count(),
        1
    );
}

#[tokio::test]
async fn a_queue_id_isolates_a_role_or_pools_models() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let mut raw = Loopback::new(unique_identity());
    raw.start_gate = Some(Arc::new(tokio::sync::Barrier::new(2)));
    let one_slot = ModelQueueConfig {
        max_in_flight: 1,
        ..policy()
    };
    // The same model on its own queue and on an isolated role queue: the two
    // queues do not share the one slot.
    let shared = runtime
        .chat(binding(raw.clone()).with_policy(one_slot.clone()))
        .unwrap();
    let isolated = runtime
        .chat(
            binding(raw.clone())
                .with_policy(one_slot.clone())
                .with_account_sharing(symbiotic_ai_runtime::AccountSharingKey::new(
                    "answer:isolated",
                )),
        )
        .unwrap();
    let (a, b) = tokio::join!(shared.chat(request("a")), isolated.chat(request("b")));
    a.unwrap();
    b.unwrap();
    assert_eq!(raw.peak.load(Ordering::SeqCst), 2);

    // Two models pooled on one queue share its slot: count their calls on
    // one gauge.
    let first = Loopback::new(unique_identity());
    let mut second = Loopback::new(unique_identity());
    second.active = first.active.clone();
    second.peak = first.peak.clone();
    let pool = symbiotic_ai_runtime::AccountSharingKey::new("chat:pool:shared");
    let first_chat = runtime
        .chat(
            binding(first.clone())
                .with_policy(one_slot.clone())
                .with_account_sharing(pool.clone()),
        )
        .unwrap();
    let second_chat = runtime
        .chat(
            binding(second.clone())
                .with_policy(one_slot)
                .with_account_sharing(pool),
        )
        .unwrap();
    let (a, b) = tokio::join!(
        first_chat.chat(request("x")),
        second_chat.chat(request("y"))
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        first.peak.load(Ordering::SeqCst),
        1,
        "pooled models share one slot"
    );
}

#[tokio::test]
async fn pooled_models_keep_separate_budgets_for_the_same_request() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let pool = symbiotic_ai_runtime::AccountSharingKey::new("chat:pool:budgets");
    let down = Loopback::new(unique_identity()).unavailable();
    let up = Loopback::new(unique_identity());
    let bind = |raw: Loopback| {
        runtime
            .chat(
                binding(raw)
                    .with_policy(policy())
                    .with_account_sharing(pool.clone()),
            )
            .unwrap()
    };
    bind(down.clone())
        .chat(request("identical"))
        .await
        .unwrap_err();
    // The other model's identical request is its own call, not the first
    // model's exhausted one.
    let answer = bind(up.clone()).chat(request("identical")).await.unwrap();
    assert!(answer.text.ends_with(":identical"));
    assert_eq!(up.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_exhausted_error_keeps_its_class_after_a_restart() {
    let dir = private_tempdir();
    let broken = Loopback::new(unique_identity()).failing(ModelError::Provider(
        symbiotic_core::DiagnosticCode::ProviderFailure,
    ));
    let binding = || {
        binding(broken.clone())
            .with_policy(ModelQueueConfig {
                retry_provider_errors: true,
                ..policy()
            })
            .with_response_cache(ResponseCacheMode::Default)
    };
    let first = persistent(dir.path())
        .chat(binding())
        .unwrap()
        .chat(request("unparsable"))
        .await
        .unwrap_err();
    assert!(matches!(first, ModelError::Provider(_)), "{first:?}");

    let again = persistent(dir.path())
        .chat(binding())
        .unwrap()
        .chat(request("unparsable"))
        .await
        .unwrap_err();
    assert!(matches!(again, ModelError::Provider(_)), "{again:?}");
    assert!(matches!(
        again,
        ModelError::Provider(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
    ));
    assert_eq!(broken.calls.load(Ordering::SeqCst), 1);
}

/// A 3 s lease, renewed every second.
fn leased() -> ModelQueueConfig {
    ModelQueueConfig {
        lease_seconds: 3,
        ..policy()
    }
}

/// The reported defect: a job timeout gives up on the first call while the
/// provider works, and the identical call behind it must still finish.
async fn an_abandoned_call_does_not_block_the_identical_request_behind_it(runtime: Runtime) {
    let mut raw = Loopback::new(unique_identity()).slow(Duration::from_millis(60));
    let entered = Arc::new(tokio::sync::Barrier::new(2));
    raw.start_gate = Some(entered.clone());
    let chat = runtime
        .chat(binding(raw.clone()).with_policy(leased()))
        .unwrap();

    let caller = chat.clone();
    let first = tokio::spawn(async move { caller.chat(request("same")).await });
    entered.wait().await;
    first.abort();
    assert!(
        first.await.unwrap_err().is_cancelled(),
        "the first caller stops waiting"
    );

    let second = tokio::time::timeout(Duration::from_secs(20), chat.chat(request("same")))
        .await
        .expect("the identical request finishes")
        .unwrap();
    assert!(second.text.ends_with(":same"), "{}", second.text);
}

/// An identical caller already waiting, and one arriving later, both get the
/// abandoned call's answer from one provider call.
async fn a_waiter_and_a_later_caller_share_the_answer_of_an_abandoned_call(
    runtime: Runtime,
    cache: ResponseCacheMode,
) {
    let mut raw = Loopback::new(unique_identity()).slow(Duration::from_millis(60));
    let entered = Arc::new(tokio::sync::Barrier::new(2));
    raw.start_gate = Some(entered.clone());
    let chat = runtime
        .chat(
            binding(raw.clone())
                .with_policy(leased())
                .with_response_cache(cache),
        )
        .unwrap();

    let caller = chat.clone();
    let first = tokio::spawn(async move { caller.chat(request("shared")).await });
    entered.wait().await;
    let caller = chat.clone();
    let waiter = tokio::spawn(async move { caller.chat(request("shared")).await });
    first.abort();
    assert!(
        first.await.unwrap_err().is_cancelled(),
        "the first caller stops waiting"
    );

    let waited = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the identical waiter finishes")
        .unwrap()
        .unwrap();
    let later = tokio::time::timeout(Duration::from_secs(5), chat.chat(request("shared")))
        .await
        .expect("the later identical request finishes")
        .unwrap();
    assert_eq!(waited.text, later.text);
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        1,
        "one provider call answered all three callers"
    );
}

/// Persistent dispatch with a custom response cache.
mod custom_cache {
    use super::*;

    #[tokio::test]
    async fn a_waiter_and_a_later_caller_share_the_answer_of_an_abandoned_call() {
        // A host cache answers later callers independently of the operational store.
        let state = private_tempdir();
        let cache = private_tempdir();
        super::a_waiter_and_a_later_caller_share_the_answer_of_an_abandoned_call(
            persistent(state.path()),
            ResponseCacheMode::Custom(Arc::new(DirResponseCache::new(cache.path()))),
        )
        .await;
    }
}

/// `SqliteQueue` in a state directory.
mod persistent {
    use super::*;

    #[tokio::test]
    async fn an_abandoned_call_does_not_block_the_identical_request_behind_it() {
        let dir = private_tempdir();
        super::an_abandoned_call_does_not_block_the_identical_request_behind_it(persistent(
            dir.path(),
        ))
        .await;
    }

    #[tokio::test]
    async fn a_waiter_and_a_later_caller_share_the_answer_of_an_abandoned_call() {
        let dir = private_tempdir();
        super::a_waiter_and_a_later_caller_share_the_answer_of_an_abandoned_call(
            persistent(dir.path()),
            ResponseCacheMode::Default,
        )
        .await;
    }
}

// ---------------------------------------------------------------------------
// Private state, credential rotation, the logical attempt cap, cache retention
// ---------------------------------------------------------------------------

/// Every directory and file under `root`, with its permission bits.
#[cfg(unix)]
fn modes(root: &std::path::Path) -> Vec<(std::path::PathBuf, u32)> {
    use std::os::unix::fs::PermissionsExt;
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let meta = std::fs::symlink_metadata(&path).unwrap();
        found.push((path.clone(), meta.permissions().mode() & 0o777));
        if meta.is_dir() {
            for entry in std::fs::read_dir(&path).unwrap() {
                pending.push(entry.unwrap().path());
            }
        }
    }
    found
}

#[cfg(unix)]
fn assert_owner_only(root: &std::path::Path) {
    for (path, mode) in modes(root) {
        let expected = if path.is_dir() { 0o700 } else { 0o600 };
        assert_eq!(mode, expected, "{} is {mode:o}", path.display());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn an_existing_state_dir_open_to_others_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let dir = private_tempdir();
    let state = dir.path().join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755)).unwrap();
    let err = Runtime::open(RuntimeConfig {
        state_dir: Some(state.clone()),
        ..RuntimeConfig::default()
    })
    .err()
    .expect("a 0755 state directory is refused");
    assert!(matches!(err, ModelError::Queue(_)));
}

#[cfg(unix)]
#[tokio::test]
async fn a_symlinked_state_dir_is_refused() {
    let dir = private_tempdir();
    let real = dir.path().join("real");
    persistent(&real);
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let err = Runtime::open(RuntimeConfig {
        state_dir: Some(link),
        ..RuntimeConfig::default()
    })
    .err()
    .expect("a symlinked state directory is refused");
    assert!(matches!(err, ModelError::Queue(_)));
}

#[cfg(unix)]
#[tokio::test]
async fn a_symlinked_cache_dir_is_refused() {
    let dir = private_tempdir();
    let state = dir.path().join("state");
    persistent(&state);
    let path = state.join(symbiotic_ai_runtime::QUEUE_DATABASE);
    let ledger = symbiotic_ai_runtime::spend::SqliteSpendLedger::open(&path)
        .unwrap()
        .with_retention(Duration::ZERO);
    let reservation = symbiotic_ai_runtime::SpendReservation {
        reference: symbiotic_ai_runtime::SpendReceiptRef::new("expired-at-open").unwrap(),
        account: "account".into(),
        invocation: "explicit".into(),
        binding: "input".into(),
        request_limit: None,
    };
    use symbiotic_ai_runtime::{SpendLedger, SpendState};
    ledger.reserve_explicit(&reservation, 1).unwrap();
    ledger
        .finish(
            &reservation.reference,
            SpendState::Unknown,
            None,
            Some(json!({"private":"answer"})),
            None,
        )
        .unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    let payloads = || {
        conn.query_row("SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL OR recovery_expires_at IS NOT NULL", [], |row| row.get::<_, usize>(0)).unwrap()
    };
    assert_eq!(payloads(), 1);
    let elsewhere = private_tempdir();
    let precious = elsewhere.path().join("precious");
    std::fs::write(&precious, "untouched").unwrap();
    let responses = state.join(symbiotic_ai_runtime::RESPONSES_DIR);
    let _ = std::fs::remove_dir_all(&responses);
    std::os::unix::fs::symlink(elsewhere.path(), &responses).unwrap();
    let err = Runtime::open(RuntimeConfig {
        state_dir: Some(state),
        ..RuntimeConfig::default()
    })
    .err()
    .expect("a symlinked response cache is refused");
    assert!(matches!(err, ModelError::Queue(_)));
    assert_eq!(
        payloads(),
        0,
        "unsafe cache must not block open-time expiry"
    );
    assert_eq!(std::fs::read_link(responses).unwrap(), elsewhere.path());
    assert_eq!(std::fs::read_to_string(precious).unwrap(), "untouched");
}

#[cfg(unix)]
#[tokio::test]
async fn runtime_state_and_cached_responses_are_owner_only() {
    let dir = private_tempdir();
    let state = dir.path().join("state");
    let runtime = persistent(&state);
    let raw = Loopback::new(unique_identity());
    runtime
        .chat(binding(raw).with_policy(policy()))
        .unwrap()
        .chat(request("private answer"))
        .await
        .unwrap();
    assert!(
        modes(&state)
            .iter()
            .any(|(path, _)| path.extension().is_some_and(|ext| ext == "json")),
        "the response was cached"
    );
    assert_owner_only(&state);
}

#[cfg(unix)]
#[tokio::test]
async fn state_written_by_an_earlier_version_is_tightened() {
    use std::os::unix::fs::PermissionsExt;
    let dir = private_tempdir();
    let state = dir.path().join("state");
    drop(persistent(&state));
    // An earlier version wrote the cache with default permissions.
    let entry_dir = state
        .join(symbiotic_ai_runtime::RESPONSES_DIR)
        .join("scope/chat");
    std::fs::create_dir_all(&entry_dir).unwrap();
    for dir in [
        state.join(symbiotic_ai_runtime::RESPONSES_DIR),
        state
            .join(symbiotic_ai_runtime::RESPONSES_DIR)
            .join("scope"),
        entry_dir.clone(),
    ] {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let entry = entry_dir.join("hash.json");
    std::fs::write(&entry, b"{}").unwrap();
    std::fs::set_permissions(&entry, std::fs::Permissions::from_mode(0o644)).unwrap();

    drop(persistent(&state));
    assert_owner_only(&state);
}

/// An OpenAI-compatible endpoint on loopback that answers only `good_key`
/// and counts the requests it gets.
fn chat_endpoint(good_key: &'static str) -> (String, Arc<AtomicUsize>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let seen = hits.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                return;
            };
            seen.fetch_add(1, Ordering::SeqCst);
            let mut bytes = Vec::new();
            let mut chunk = [0; 4096];
            let (head_end, length) = loop {
                let read = stream.read(&mut chunk).unwrap();
                bytes.extend_from_slice(&chunk[..read]);
                if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&bytes[..end]).to_string();
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (end + 4, length);
                }
            };
            while bytes.len() < head_end + length {
                let read = stream.read(&mut chunk).unwrap();
                bytes.extend_from_slice(&chunk[..read]);
            }
            let head = String::from_utf8_lossy(&bytes[..head_end]).to_ascii_lowercase();
            let authorized = head.contains(&format!("bearer {}", good_key.to_ascii_lowercase()));
            let (status, body) = if authorized {
                (
                    "200 OK",
                    json!({
                        "choices": [{"message": {"content": "OK"}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 3, "completion_tokens": 1}
                    }),
                )
            } else {
                (
                    "401 Unauthorized",
                    json!({"error": {"message": "invalid api key"}}),
                )
            };
            let body = body.to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, hits)
}

async fn a_rotated_credential_gets_a_fresh_budget(runtime: Runtime) {
    let (url, hits) = chat_endpoint(KEY_B);
    let model = unique_identity().model.0;
    let receipts = Arc::new(InMemoryReceiptSink::default());
    let traces = Arc::new(symbiotic_trace::InMemoryTraceSink::default());
    let bind = |key: &str| {
        runtime
            .chat(
                binding(
                    symbiotic_ai_runtime::model::OpenAiCompatibleChatProvider::new(
                        "loopback", &model, &url, key,
                    )
                    .with_request_limit(65536)
                    .with_response_limit(65536),
                )
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Off)
                .with_receipt_sink(receipts.clone())
                .with_trace_sink(traces.clone()),
            )
            .unwrap()
    };

    let err = bind(KEY_A).chat(request("rotate")).await.unwrap_err();
    assert!(matches!(err, ModelError::Auth(_)), "{err:?}");
    // Credential rotation does not erase the first attempt's uncertain charge.
    let err = bind(KEY_A).chat(request("rotate")).await.unwrap_err();
    assert!(
        matches!(
            err,
            ModelError::Queue(symbiotic_core::DiagnosticCode::SpendReconciliationRequired)
        ),
        "{err:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let reference = receipts
        .receipts()
        .into_iter()
        .find_map(|r| r.spend_receipt)
        .unwrap();
    let err = bind(KEY_B).chat(request("rotate")).await.unwrap_err();
    assert!(
        matches!(
            err,
            ModelError::Queue(symbiotic_core::DiagnosticCode::SpendReconciliationRequired)
        ),
        "rotating an unreconciled credential must refuse dispatch: {err:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    // This synthetic endpoint establishes that its rejected key incurred no charge.
    runtime
        .reconcile_spend(&reference, symbiotic_ai_runtime::SpendState::Released, None)
        .unwrap();

    // A reconciled zero-charge attempt permits the rotated key's new handoff.
    let answer = bind(KEY_B)
        .chat(request("rotate"))
        .await
        .unwrap_or_else(|err| panic!("the rotated key reaches the provider: {err}"));
    assert_eq!(answer.text, "OK");
    assert_eq!(hits.load(Ordering::SeqCst), 2);

    // Neither key is kept anywhere the runtime writes.
    let written = format!(
        "{} {}",
        serde_json::to_string(&receipts.receipts()).unwrap(),
        serde_json::to_string(&traces.records()).unwrap()
    );
    for key in [KEY_A, KEY_B] {
        assert!(!written.contains(key), "a key reached a receipt or trace");
        assert!(
            !written.contains(&key[3..15]),
            "part of a key reached a receipt or trace"
        );
    }
    if let Some(state) = runtime.state_dir() {
        for path in files_under(state) {
            let bytes = std::fs::read(&path).unwrap();
            for key in [KEY_A, KEY_B] {
                assert!(
                    !bytes.windows(key.len()).any(|part| part == key.as_bytes()),
                    "{} holds a key",
                    path.display()
                );
            }
        }
    }
}

async fn logical_attempts_cap_provider_calls(runtime: Runtime) {
    for (logical, per_item) in [(1, 3), (2, 3)] {
        let down = Loopback::new(unique_identity()).unavailable();
        let err = runtime
            .chat(
                binding(down.clone())
                    .with_policy(ModelQueueConfig {
                        logical_retry_attempts: logical,
                        retry_attempts: per_item,
                        ..policy()
                    })
                    .with_response_cache(ResponseCacheMode::Off),
            )
            .unwrap()
            .chat(request("capped"))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            ModelError::Unavailable(symbiotic_core::DiagnosticCode::AttemptBudgetExhausted)
        ));
        assert_eq!(
            down.calls.load(Ordering::SeqCst),
            logical as usize,
            "logical {logical}, per item {per_item}"
        );
    }
}

mod rotation_and_cap {
    use super::*;

    #[tokio::test]
    async fn separate_state_a_rotated_credential_gets_a_fresh_budget() {
        let state = private_tempdir();
        a_rotated_credential_gets_a_fresh_budget(persistent(state.path())).await;
    }

    #[tokio::test]
    async fn persistent_a_rotated_credential_gets_a_fresh_budget() {
        let dir = private_tempdir();
        a_rotated_credential_gets_a_fresh_budget(persistent(dir.path())).await;
    }

    #[tokio::test]
    async fn separate_state_logical_attempts_cap_provider_calls() {
        let state = private_tempdir();
        logical_attempts_cap_provider_calls(persistent(state.path())).await;
    }

    #[tokio::test]
    async fn persistent_logical_attempts_cap_provider_calls() {
        let dir = private_tempdir();
        logical_attempts_cap_provider_calls(persistent(dir.path())).await;
    }
}

/// Every file under `root`, without following symlinks.
fn files_under(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() {
                found.push(path);
            }
        }
    }
    found
}

/// The cached response files under `state`.
fn cached_files(state: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![state.join(symbiotic_ai_runtime::RESPONSES_DIR)];
    while let Some(path) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "json") {
                found.push(path);
            }
        }
    }
    found
}

fn age(path: &std::path::Path, by: Duration) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - by)
        .unwrap();
}

#[tokio::test]
async fn an_expired_cached_response_misses_and_the_sweep_removes_it() {
    let dir = private_tempdir();
    let mut raw = Loopback::new(unique_identity());
    raw.measured = true;
    let ask = |runtime: &Runtime| {
        let chat = runtime
            .chat(binding(raw.clone()).with_policy(policy()))
            .unwrap();
        async move { chat.chat(request("aging")).await.unwrap() }
    };
    let runtime = persistent(dir.path());
    ask(&runtime).await;
    ask(&runtime).await;
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1, "a fresh entry hits");

    // Past the default maximum age, the entry misses.
    let files = cached_files(dir.path());
    assert_eq!(files.len(), 1);
    age(&files[0], Duration::from_secs(31 * 24 * 60 * 60));
    ask(&runtime).await;
    assert_eq!(
        raw.calls.load(Ordering::SeqCst),
        2,
        "an implicit call cannot recover an expired cache entry from the ledger"
    );

    // The sweep at open removes expired entries.
    age(
        &cached_files(dir.path())[0],
        Duration::from_secs(31 * 24 * 60 * 60),
    );
    drop(runtime);
    drop(persistent(dir.path()));
    assert!(cached_files(dir.path()).is_empty(), "the sweep removed it");
}

#[tokio::test]
async fn the_sweep_keeps_the_newest_responses_within_the_size_limit() {
    let dir = private_tempdir();
    let raw = Loopback::new(unique_identity());
    let runtime = persistent(dir.path());
    let chat = runtime
        .chat(binding(raw.clone()).with_policy(policy()))
        .unwrap();
    for text in ["oldest", "middle", "newest"] {
        chat.chat(request(text)).await.unwrap();
    }
    drop((chat, runtime));
    // Distinct ages, oldest first.
    let mut files = cached_files(dir.path());
    files.sort();
    let mut by_age = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file).unwrap();
        let rank = ["newest", "middle", "oldest"]
            .iter()
            .position(|word| text.contains(word))
            .unwrap();
        age(file, Duration::from_secs(60 * (rank as u64 + 1)));
        by_age.push((rank, file.clone()));
    }
    let entry_size = std::fs::metadata(&files[0]).unwrap().len();

    drop(
        Runtime::open(RuntimeConfig {
            state_dir: Some(dir.path().to_path_buf()),
            response_max_bytes: Some(entry_size * 2 + entry_size / 2),
            ..RuntimeConfig::default()
        })
        .unwrap(),
    );
    let kept: Vec<_> = by_age
        .iter()
        .filter(|(_, file)| file.exists())
        .map(|(rank, _)| *rank)
        .collect();
    assert_eq!(kept.len(), 2, "{kept:?}");
    assert!(!kept.contains(&2), "the oldest was removed: {kept:?}");
}

#[tokio::test]
async fn purging_a_source_removes_only_its_responses() {
    let dir = private_tempdir();
    let mut raw = Loopback::new(unique_identity());
    raw.measured = true;
    let runtime = persistent(dir.path());
    let chat = runtime
        .chat(binding(raw.clone()).with_policy(policy()))
        .unwrap();
    let from = |source: &str, text: &str| ChatRequest {
        source: Some(source.to_string()),
        ..request(text)
    };
    chat.chat(from("tenant-a/doc-1", "one")).await.unwrap();
    chat.chat(from("tenant-b/doc-2", "two")).await.unwrap();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 2);

    let removed = runtime
        .purge_responses(|cached| {
            cached
                .source
                .as_deref()
                .is_some_and(|source| source.starts_with("tenant-a/"))
        })
        .unwrap();
    assert_eq!(removed, 1);
    // Erasure preserves accounting, while the erased implicit answer is fetched again.
    chat.chat(from("tenant-a/doc-1", "one")).await.unwrap();
    chat.chat(from("tenant-b/doc-2", "two")).await.unwrap();
    assert_eq!(raw.calls.load(Ordering::SeqCst), 3);
    let conn =
        rusqlite::Connection::open(dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
    assert_eq!(
        conn.query_row("SELECT used FROM spend_accounts", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        3
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM spend_receipts WHERE recovery IS NOT NULL",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        Runtime::in_memory()
            .unwrap()
            .purge_responses(|_| true)
            .unwrap(),
        0
    );
}
