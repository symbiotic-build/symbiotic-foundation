//! Public HTTP behaviour against real provider and core sockets.
use super::*;
use tokio::io::{AsyncBufReadExt, BufReader};

struct FakeCore {
    records: mpsc::Receiver<Value>,
    budgets: Arc<Mutex<Vec<Value>>>,
    gets: Arc<std::sync::atomic::AtomicU32>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for FakeCore {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl FakeCore {
    async fn start(path: &std::path::Path, conflict: bool) -> Self {
        let listener = UnixListener::bind(path).unwrap();
        let (send, records) = mpsc::channel(32);
        let budgets = Arc::new(Mutex::new(Vec::<Value>::new()));
        let shared = budgets.clone();
        let gets = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let counts = gets.clone();
        let task = tokio::spawn(async move {
            let mut handlers = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        let send = send.clone();
                        let budgets = shared.clone();
                        let gets = counts.clone();
                        handlers.spawn(async move {
                            let mut stream = BufReader::new(stream);
                            loop {
                                let mut line = String::new();
                                if stream.read_line(&mut line).await.unwrap() == 0 { break; }
                                let call: Value = serde_json::from_str(&line).unwrap();
                                let record = call["call"] == "request.record";
                                let reply = if record && conflict && call["args"]["request_id"] == "job-1" { json!({"error":{"reason":"request_id_conflict","message":"synthetic conflict"}}) }
                                else { json!({"ok":{"duplicate":false,"seq":1,"budgets":budgets.lock().unwrap().clone()}}) };
                                if !record { assert_eq!(call["call"], "budget.get"); gets.fetch_add(1, Ordering::SeqCst); }
                                if stream.get_mut().write_all(format!("{reply}\n").as_bytes()).await.is_err() { break; }
                                if record { send.send(call["args"].clone()).await.unwrap(); }
                            }
                        });
                    }
                    _ = handlers.join_next(), if !handlers.is_empty() => {}
                }
            }
        });
        Self {
            records,
            budgets,
            gets,
            task,
        }
    }
    async fn next(&mut self) -> Value {
        tokio::time::timeout(Duration::from_secs(3), self.records.recv())
            .await
            .unwrap()
            .unwrap()
    }
}
fn responses_reply(used: u32, resets_at: i64) -> Reply {
    let usage = json!({"input_tokens":41,"input_tokens_details":{"cached_tokens":30},"output_tokens":8,"output_tokens_details":{"reasoning_tokens":3},"future_tokens":7});
    Reply { status:200, headers: vec![
        ("content-type".into(), "text/event-stream".into()),
        ("x-codex-secondary-used-percent".into(), used.to_string()),
        ("x-codex-secondary-window-minutes".into(), "10080".into()),
        ("x-codex-secondary-reset-at".into(), resets_at.to_string()),
        ("x-codex-primary-used-percent".into(), "12".into()),
        ("x-codex-primary-window-minutes".into(), "300".into()),
        ("x-other-primary-used-percent".into(), "100".into()),
        ("x-other-primary-window-minutes".into(), "10080".into()),
        ("x-codex-credits-balance".into(), "9809.40".into()),
    ], body: format!("data: {}\n\n", json!({"type":"response.completed","response":{"id":"r","model":"served-model","output":[],"usage":usage}})).into_bytes() }
}
fn budget(allowed: bool, at: DateTime<Utc>, reset: DateTime<Utc>) -> Value {
    json!({"id":"account/codex.secondary","account":"tenant/account","name":"codex.secondary","unit":"percent","limit":100.0,"spent":100.0,"warn_at":0.9,"state":"exhausted","over_limit_allowed":allowed,"open_decision_ids":[],"reading":{"name":"codex.secondary","unit":"percent","used":100.0,"limit":100.0,"window_minutes":10080,"read_at":at,"resets_at":reset},"updated":at})
}

#[tokio::test]
async fn real_core_receipt_revokes_old_window_allowance_and_persists_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let core_state = dir.path().join("core-state");
    let at = (test_clock::clock())();
    let old_reset = DateTime::from_timestamp(at.timestamp() + 3600, 0).unwrap();
    let new_reset = old_reset + chrono::Duration::seconds(61);
    let mut store = symbiotic_core_service::Store::open(&core_state).unwrap();
    let seed = json!({
        "request_id":"seed","job_id":"job","account":"tenant/account",
        "route":"responses","model":"model","status":200,"time":at,
        "usage":{"normalized":{"input_tokens":1},"provider":{}},
        "meter":{"readings":[{"name":"codex.secondary","unit":"percent",
            "used":100.0,"limit":100.0,"window_minutes":10080,
            "read_at":at-chrono::Duration::seconds(1),"resets_at":old_reset}],"provider":{}}
    });
    let seeded: Value = serde_json::from_str(&symbiotic_core_service::dispatch(
        &mut store,
        &json!({"call":"request.record","args":seed}).to_string(),
    ))
    .unwrap();
    assert!(seeded.get("ok").is_some(), "{seeded}");
    let decision = seeded["ok"]["budgets"][0]["open_decision_ids"][1]
        .as_str()
        .unwrap();
    let answered: Value = serde_json::from_str(&symbiotic_core_service::dispatch(
        &mut store,
        &json!({"call":"decision.answer","args":{
            "decision_id":decision,"revision":1,
            "answer":{"kind":"option","optionId":"allow_over_limit"},
            "answered_by":{"id":"operator","kind":"human","displayName":"Operator"}
        }})
        .to_string(),
    ))
    .unwrap();
    assert!(answered.get("ok").is_some(), "{answered}");
    drop(store);

    let state = core_state.clone();
    let core_task = tokio::spawn(async move {
        symbiotic_core_service::server::serve(&state).await.unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while symbiotic_core_service::server::request(
            &core_state,
            "budget.get",
            json!({"account":"tenant/account"}),
        )
        .await
        .is_err()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.core_socket_path = Some(core_state.join("core.sock"))
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, new_reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    empty_outbox(&harness.process).await;
    let receipt = symbiotic_core_service::server::request(
        &core_state,
        "budget.get",
        json!({"account":"tenant/account"}),
    )
    .await
    .unwrap();
    assert_eq!(receipt["ok"]["budgets"][0]["over_limit_allowed"], false);
    assert_eq!(
        receipt["ok"]["budgets"][0]["open_decision_ids"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let caller = harness.connect("/v1/responses", b"{}", "").await;
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 402);
    assert!(String::from_utf8_lossy(&body).contains("quota_exhausted"));
    assert!(provider.incoming.try_recv().is_err());
    harness
        .process
        .inner
        .passthrough
        .records
        .outbox
        .flush()
        .await
        .unwrap();
    let restored =
        crate::records::Records::open(harness.process.config(), test_clock::clock()).unwrap();
    assert!(restored.is_closed("tenant/account").unwrap());
    assert!(restored.closed("tenant/account", None).await.unwrap());
    core_task.abort();
    let _ = core_task.await;
    let mut reopened_core = symbiotic_core_service::Store::open(&core_state).unwrap();
    let reopened: Value = serde_json::from_str(&symbiotic_core_service::dispatch(
        &mut reopened_core,
        &json!({"call":"budget.get","args":{"account":"tenant/account"}}).to_string(),
    ))
    .unwrap();
    assert_eq!(reopened["ok"]["budgets"][0]["over_limit_allowed"], false);
}

#[tokio::test]
async fn old_window_allowance_lapses_on_early_reset() {
    let (capture, _subscriber) = LogCapture::install("info");
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    std::fs::set_permissions(
        &cfg.state_dir,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let records = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();
    let now = (test_clock::clock())();
    let old_reset = now + chrono::Duration::hours(1);
    records
        .budgets(&json!([budget(true, now, old_reset)]))
        .unwrap();
    assert!(!records.is_closed("tenant/account").unwrap());
    let reading = |used, reset, seconds| crate::records::Reading {
        name: "codex.secondary".into(),
        unit: "percent".into(),
        used: Some(used),
        limit: Some(100.0),
        window_minutes: Some(10080),
        resets_at: Some(reset),
        read_at: Some(now + chrono::Duration::seconds(seconds)),
        ..Default::default()
    };
    records.observe(
        "tenant/account",
        &[reading(100.0, old_reset + chrono::Duration::seconds(60), 1)],
        now,
    );
    assert!(!records.is_closed("tenant/account").unwrap());
    records.observe("tenant/account", &[reading(20.0, old_reset, 2)], now);
    assert!(!records.is_closed("tenant/account").unwrap());
    records.observe(
        "tenant/account",
        &[reading(100.0, old_reset + chrono::Duration::seconds(60), 3)],
        now,
    );
    records
        .budgets(&json!([budget(true, now, old_reset)]))
        .unwrap();
    assert!(records.is_closed("tenant/account").unwrap());
    records.outbox.flush().await.unwrap();
    let restored = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();
    assert!(restored.is_closed("tenant/account").unwrap());
    records
        .budgets(&json!([budget(
            true,
            now + chrono::Duration::seconds(4),
            old_reset
        )]))
        .unwrap();
    assert!(!records.is_closed("tenant/account").unwrap());
    records.observe(
        "tenant/account",
        &[reading(100.0, old_reset + chrono::Duration::seconds(61), 5)],
        now,
    );
    assert!(records.is_closed("tenant/account").unwrap());
    assert!(capture.lines().iter().any(|line| {
        line["message"] == "quota gate changed"
            && line["reason"] == "quota_exhausted"
            && line["closed"] == true
    }));
}

async fn empty_outbox(process: &Gateway) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while process
            .inner
            .passthrough
            .records
            .outbox
            .first()
            .await
            .unwrap()
            .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn request_records_responses_stream_keeps_both_usage_parts_and_weekly_meter() {
    let dir = tempfile::tempdir().unwrap();
    let mut core = FakeCore::start(&dir.path().join("core.sock"), false).await;
    let mut provider = Fixture::start().await;
    let header_at = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let completed_at = header_at + chrono::Duration::seconds(5);
    let now = Arc::new(std::sync::atomic::AtomicI64::new(
        header_at.timestamp_millis(),
    ));
    let clock = {
        let now = now.clone();
        Arc::new(move || DateTime::from_timestamp_millis(now.load(Ordering::SeqCst)).unwrap())
    };
    let harness = Harness::with_clock(
        &provider,
        |c| c.core_socket_path = Some(dir.path().join("core.sock")),
        None,
        Some(clock),
    )
    .await;
    let caller = harness
        .connect(
            "/v1/responses",
            br#"{"model":"requested-model"}"#,
            "x-symbiotic-request-id: audit-day-7\r\n",
        )
        .await;
    let reset = header_at + chrono::Duration::days(1);
    let reply = responses_reply(91, reset.timestamp());
    let raw_headers: HashMap<_, _> = reply
        .headers
        .iter()
        .filter(|(k, _)| rate_header(k))
        .cloned()
        .collect();
    let release_body = provider.hold_next_body();
    provider.next().await.reply.send(reply).ok().unwrap();
    harness
        .health_where(|h| !h["routes"][0]["rate_limits_seen_at"].is_null())
        .await;
    now.store(completed_at.timestamp_millis(), Ordering::SeqCst);
    release_body.send(()).unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let record = core.next().await;
    assert_eq!(
        (
            &record["request_id"],
            &record["job_id"],
            &record["account"],
            &record["route"],
            &record["model"],
            &record["status"]
        ),
        (
            &json!("audit-day-7"),
            &json!("audit-day"),
            &json!("tenant/account"),
            &json!("responses"),
            &json!("served-model"),
            &json!(200)
        )
    );
    assert_eq!(
        record["usage"]["normalized"],
        json!({"input_tokens":41,"cached_input_tokens":30,"output_tokens":8,"reasoning_tokens":3})
    );
    assert_eq!(
        record["usage"]["provider"],
        json!({"input_tokens":41,"input_tokens_details":{"cached_tokens":30},"output_tokens":8,"output_tokens_details":{"reasoning_tokens":3},"future_tokens":7})
    );
    assert_eq!(
        record["meter"]["provider"],
        serde_json::to_value(raw_headers).unwrap()
    );
    assert_eq!(record["time"], json!(completed_at));
    assert!(header_at < completed_at);
    for reading in record["meter"]["readings"].as_array().unwrap() {
        assert_eq!(reading["read_at"], json!(header_at));
    }
    assert_eq!(
        record["meter"]["readings"],
        json!([
            {"name":"codex.primary","unit":"percent","used":12.0,"window_minutes":300,"read_at":header_at},
            {"name":"other.primary","unit":"percent","used":100.0,"window_minutes":10080,"read_at":header_at},
            {"name":"codex.secondary","unit":"percent","used":91.0,"window_minutes":10080,"limit":100.0,"resets_at":DateTime::from_timestamp(reset.timestamp(),0).unwrap(),"read_at":header_at},
            {"name":"codex.credits","unit":"credits","remaining":9809.4,"read_at":header_at}
        ])
    );
    assert!(record.get("refused").is_none());
    assert!(DateTime::parse_from_rfc3339(record["time"].as_str().unwrap()).is_ok());
    empty_outbox(&harness.process).await;
    assert!(core.records.try_recv().is_err());
}

#[tokio::test]
async fn request_records_chat_stream_and_json_keep_unknown_usage_and_absent_fields() {
    for stream in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut core = FakeCore::start(&dir.path().join("core.sock"), false).await;
        let mut provider = Fixture::start().await;
        let harness = Harness::start(&provider, |c| {
            chat_config(c);
            c.core_socket_path = Some(dir.path().join("core.sock"));
        })
        .await;
        let caller = harness
            .connect(
                "/v1/chat/completions",
                br#"{"model":"requested"}"#,
                "x-symbiotic-request-id: single\r\n",
            )
            .await;
        let raw = json!({"prompt_tokens":7,"completion_tokens":3,"prompt_cache_hit_tokens":2,"future_tokens":7});
        let body = json!({"model":"served-chat","choices":[],"usage":raw});
        provider
            .next()
            .await
            .reply
            .send(Reply {
                status: 200,
                headers: vec![(
                    "content-type".into(),
                    if stream {
                        "text/event-stream"
                    } else {
                        "application/json"
                    }
                    .into(),
                )],
                body: if stream {
                    format!("data: {body}\n\ndata: [DONE]\n\n").into_bytes()
                } else {
                    serde_json::to_vec(&body).unwrap()
                },
            })
            .ok()
            .unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
        let record = core.next().await;
        assert_eq!(
            record["usage"],
            json!({"normalized":{"input_tokens":7,"cached_input_tokens":2,"output_tokens":3},"provider":raw})
        );
        assert_eq!(record["model"], "served-chat");
        assert_eq!(record["job_id"], "single");
        empty_outbox(&harness.process).await;
        assert!(core.records.try_recv().is_err());
    }
}

#[tokio::test]
async fn request_records_responses_json_uses_request_model_and_preserves_missing_usage_fields() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |_| {}).await;
    let caller = harness
        .connect("/v1/responses", br#"{"model":"requested"}"#, "")
        .await;
    provider
        .next()
        .await
        .reply
        .send(Reply {
            body: br#"{"usage":{"input_tokens":4,"future_tokens":7}}"#.to_vec(),
            ..Reply::json()
        })
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["model"], "requested");
    assert_eq!(
        records[0]["usage"],
        json!({"normalized":{"input_tokens":4},"provider":{"input_tokens":4,"future_tokens":7}})
    );
    assert!(
        records[0]["request_id"]
            .as_str()
            .unwrap()
            .starts_with("local-")
    );
}

#[tokio::test]
async fn request_records_unreadable_responses_usage_keeps_the_call_and_records_no_usage() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |_| {}).await;
    let caller = harness
        .connect("/v1/responses", br#"{"model":"requested"}"#, "")
        .await;
    provider
        .next()
        .await
        .reply
        .send(Reply {
            body: br#"{"usage":{"input_tokens":"four"}}"#.to_vec(),
            ..Reply::json()
        })
        .ok()
        .unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 200);
    assert_eq!(body, br#"{"usage":{"input_tokens":"four"}}"#);
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["usage"], Value::Null);
}

#[tokio::test]
async fn request_records_weekly_exhaustion_refuses_without_upstream_until_core_allows_credits() {
    let dir = tempfile::tempdir().unwrap();
    let mut core = FakeCore::start(&dir.path().join("core.sock"), false).await;
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.core_socket_path = Some(dir.path().join("core.sock"))
    })
    .await;
    let caller = harness
        .connect("/v1/responses", b"{}", "x-symbiotic-request-id: job-1\r\n")
        .await;
    let reset = Utc::now() + chrono::Duration::days(1);
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    core.next().await;
    let caller = harness
        .connect("/v1/responses", b"{}", "x-symbiotic-request-id: job-2\r\n")
        .await;
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(
        (status, body),
        (402, br#"{"error":{"code":"quota_exhausted"}}"#.to_vec())
    );
    assert!(provider.incoming.try_recv().is_err());
    let refused = core.next().await;
    assert_eq!(
        (
            refused["status"].clone(),
            refused["refused"].clone(),
            refused["usage"].clone()
        ),
        (json!(402), json!("quota_exhausted"), Value::Null)
    );
    *core.budgets.lock().unwrap() = vec![budget(true, Utc::now(), reset)];
    let previous_gets = core.gets.load(Ordering::SeqCst);
    advance_clock(Duration::from_secs(11)).await;
    let caller = harness
        .connect("/v1/responses", b"{}", "x-symbiotic-request-id: job-3\r\n")
        .await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    assert_eq!(core.gets.load(Ordering::SeqCst), previous_gets + 1);
    assert_eq!(core.next().await["request_id"], "job-3");
}

/// A passed Codex weekly reset time reopens the quota gate without calling Core.
#[tokio::test]
async fn request_records_passed_weekly_reset_opens_the_gate_without_core() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |_| {}).await;
    let now = harness.process.inner.passthrough.now();
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(
            100,
            (now + chrono::Duration::seconds(5)).timestamp(),
        ))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    advance_clock(Duration::from_secs(6)).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(Reply::json())
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
}

#[tokio::test]
async fn request_records_conflict_is_retained_without_blocking_the_next_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut core = FakeCore::start(&dir.path().join("core.sock"), true).await;
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.core_socket_path = Some(dir.path().join("core.sock"))
    })
    .await;
    let state_dir = &harness.process.config().state_dir;
    let mut rejected = Vec::new();
    for (id, request_model, response_model, input_tokens) in [
        ("job-1", "first-request", "first-response", 1),
        ("job-2", "accepted-request", "accepted-response", 2),
        ("job-1", "second-request", "second-response", 3),
        ("job-3", "later-request", "later-response", 4),
    ] {
        let request = json!({"model": request_model}).to_string();
        let caller = harness
            .connect(
                "/v1/responses",
                request.as_bytes(),
                &format!("x-symbiotic-request-id: {id}\r\n"),
            )
            .await;
        let upstream = provider.next().await;
        assert_eq!(upstream.body.as_slice(), request.as_bytes());
        upstream
            .reply
            .send(Reply {
                body: json!({"model": response_model, "usage": {"input_tokens": input_tokens}})
                    .to_string()
                    .into_bytes(),
                ..Reply::json()
            })
            .ok()
            .unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
        let received = core.next().await;
        assert_eq!(received["request_id"], id);
        assert_eq!(received["model"], response_model);
        assert_eq!(
            received["usage"]["normalized"]["input_tokens"],
            input_tokens
        );
        if id == "job-1" {
            rejected.push(received);
        }
        empty_outbox(&harness.process).await;
        let conn = rusqlite::Connection::open(state_dir.join("outbox.sqlite")).unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM outbox WHERE delivery_status='conflicted'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, rejected.len() as i64);
    }
    let conn = rusqlite::Connection::open(state_dir.join("outbox.sqlite")).unwrap();
    let mut rows = conn
        .prepare("SELECT seq, request_id, record, delivery_status FROM outbox ORDER BY seq")
        .unwrap();
    let retained = rows
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .unwrap();
    let retained = retained.collect::<rusqlite::Result<Vec<_>>>().unwrap();
    drop(rows);
    assert_eq!(retained.len(), 2);
    assert_ne!(rejected[0], rejected[1]);
    assert!(retained[0].0 < retained[1].0);
    for ((_, request_id, body, status), received) in retained.iter().zip(&rejected) {
        assert_eq!(request_id, "job-1");
        assert_eq!(status, "conflicted");
        assert_eq!(&serde_json::from_str::<Value>(body).unwrap(), received);
    }
    drop(conn);
    let reopened = crate::outbox::Outbox::open(state_dir).unwrap();
    assert!(reopened.first().await.unwrap().is_none());
}

#[tokio::test]
async fn request_records_deepseek_successful_balance_keeps_allowance_and_poll_time() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        balance_config(c);
        c.passthrough.routes[0].balance.as_mut().unwrap().allowance = DecimalAmount::parse("20.50");
    })
    .await;
    provider
        .next()
        .await
        .reply
        .send(balance_reply("12.25", true))
        .ok()
        .unwrap();
    let health = harness
        .health_where(|h| h["routes"][0]["balance"]["total_nano_units"] == 12_250_000_000_u64)
        .await;
    let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(chat_reply(false, true))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0]["meter"]["readings"],
        json!([{"name":"deepseek.balance","unit":"USD","remaining":12.25,"limit":20.5,"read_at":DateTime::from_timestamp(health["routes"][0]["balance"]["read_at"].as_i64().unwrap(),0).unwrap()}])
    );
}

#[tokio::test]
async fn request_records_core_outage_survives_restart_and_drains_in_order() {
    let mut provider = Fixture::start().await;
    let mut harness = Harness::start(&provider, |_| {}).await;
    for id in ["job-1", "job-2"] {
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                &format!("x-symbiotic-request-id: {id}\r\n"),
            )
            .await;
        provider
            .next()
            .await
            .reply
            .send(Reply::json())
            .ok()
            .unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
    }
    assert_eq!(
        request_records(&harness)
            .await
            .iter()
            .map(|r| r["request_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["job-1", "job-2"]
    );
    let settings = harness.process.config().clone();
    harness.stop.take().unwrap().send(()).unwrap();
    (&mut harness.task).await.unwrap().unwrap();
    // Drop the old gateway while retaining its directory for a real reopen.
    let other = tempfile::tempdir().unwrap();
    let old = std::mem::replace(&mut harness.process, open(config(other.path())).unwrap());
    drop(old);
    let restarted = open(settings.clone()).unwrap();
    let listener = bind(&restarted).unwrap();
    let (stop, stopped) = oneshot::channel();
    let owner = restarted.clone();
    let task = tokio::spawn(serve_until(
        owner,
        listener,
        async {
            let _ = stopped.await;
            Ok(())
        },
        current_uid(),
    ));
    let mut core = FakeCore::start(settings.core_socket_path.as_deref().unwrap(), false).await;
    assert_eq!(core.next().await["request_id"], "job-1");
    assert_eq!(core.next().await["request_id"], "job-2");
    empty_outbox(&restarted).await;
    let conn = rusqlite::Connection::open(settings.state_dir.join("outbox.sqlite")).unwrap();
    assert_eq!(
        conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
            .unwrap(),
        3
    );
    assert_eq!(
        conn.pragma_query_value(None, "journal_mode", |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[test]
fn request_records_state_configuration_accepts_missing_core_path_and_checks_absolute() {
    let directory = tempfile::tempdir().unwrap();
    let settings = config(directory.path());
    let mut missing = serde_json::to_value(&settings).unwrap();
    missing.as_object_mut().unwrap().remove("core_socket_path");
    let parsed: GatewayConfig = serde_json::from_value(missing).unwrap();
    assert!(parsed.core_socket_path.is_none());
    parsed.validate_routes().unwrap();
    let mut null_core = serde_json::to_value(&settings).unwrap();
    null_core["core_socket_path"] = json!(null);
    let parsed_null: GatewayConfig = serde_json::from_value(null_core).unwrap();
    assert!(parsed_null.core_socket_path.is_none());
    parsed_null.validate_routes().unwrap();
    let mut relative = settings.clone();
    relative.core_socket_path = Some("relative.sock".into());
    assert_eq!(
        relative.validate_routes(),
        Err(GatewayError::InvalidRequest)
    );
    for retired in ["price", "spend_limit"] {
        let mut value = serde_json::to_value(&settings).unwrap();
        value["passthrough"]["routes"][0][retired] = json!({});
        assert!(serde_json::from_value::<GatewayConfig>(value).is_err());
    }
    let mut settings = settings;
    balance_config(&mut settings);
    let value = serde_json::to_value(&settings).unwrap();
    for amount in [
        json!("-1"),
        json!("1e-3"),
        json!("NaN"),
        json!("1.0000000001"),
        json!("1."),
        json!(".5"),
        json!("9223372037"),
        json!(0.6),
    ] {
        let mut invalid = value.clone();
        invalid["passthrough"]["routes"][0]["balance"]["allowance"] = amount.clone();
        assert!(
            serde_json::from_value::<GatewayConfig>(invalid).is_err(),
            "accepted {amount}"
        );
    }
    let mut valid = value;
    valid["passthrough"]["routes"][0]["balance"]["allowance"] = json!("20.50");
    let parsed: GatewayConfig = serde_json::from_value(valid).unwrap();
    assert_eq!(parsed.validate_routes(), Ok(()));
    assert_eq!(
        parsed.passthrough.routes[0]
            .balance
            .as_ref()
            .unwrap()
            .allowance
            .unwrap()
            .nano_units(),
        20_500_000_000
    );
}

#[tokio::test]
async fn request_records_weekly_gate_rechecks_retries_and_records_attempt_then_refusal() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |_| {}).await;
    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-request-id: retry-job-1\r\n",
        )
        .await;
    let mut reply = responses_reply(100, (Utc::now() + chrono::Duration::days(1)).timestamp());
    reply.status = 503;
    reply.body = b"{}".to_vec();
    provider.next().await.reply.send(reply).ok().unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(
        (status, body),
        (402, br#"{"error":{"code":"quota_exhausted"}}"#.to_vec())
    );
    assert!(provider.incoming.try_recv().is_err());
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["request_id"], "retry-job-1");
    assert_eq!(records[0]["status"], 503);
    assert_eq!(records[0]["usage"], Value::Null);
    assert!(records[0].get("refused").is_none());
    assert_eq!(records[1]["request_id"], "retry-job-1.2");
    assert_eq!(records[1]["job_id"], "retry-job");
    assert_eq!(records[1]["status"], 402);
    assert_eq!(records[1]["usage"], Value::Null);
    assert_eq!(records[1]["refused"], "quota_exhausted");
}

#[tokio::test]
async fn request_records_terminal_failure_usage_and_continuation_have_separate_attempt_records() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Throttle,
            RetryRule {
                action: RetryAction::RetrySame,
                max_attempts: Some(2),
                backoff: RetryBackoff {
                    base_delay_ms: Some(1),
                },
            },
        );
    })
    .await;
    let caller = harness
        .connect(
            "/v1/responses",
            br#"{"input":[]}"#,
            "x-symbiotic-request-id: job-ab12-7\r\n",
        )
        .await;
    let item = json!({"id":"reason","type":"reasoning","summary":[]});
    let events = [
        json!({"type":"response.created","response":{"id":"first"}}),
        json!({"type":"response.output_item.done","output_index":0,"item":item}),
        json!({"type":"response.failed","response":{"id":"first","error":{"code":"slow_down"},"usage":{"input_tokens":5,"output_tokens":2}}}),
    ];
    provider
        .next()
        .await
        .reply
        .send(Reply {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            body: events
                .iter()
                .flat_map(|v| format!("data: {v}\n\n").into_bytes())
                .collect(),
        })
        .ok()
        .unwrap();
    let continuation = provider.next().await;
    assert_eq!(
        serde_json::from_slice::<Value>(&continuation.body).unwrap(),
        json!({"input":[item]})
    );
    // Attempt one must be in the outbox before attempt two finishes.
    let first = request_records(&harness).await;
    assert_eq!(first.len(), 1);
    assert_eq!(
        first[0]["usage"],
        json!({"normalized":{"input_tokens":5,"output_tokens":2},"provider":{"input_tokens":5,"output_tokens":2}})
    );
    continuation.reply.send(Reply {status:200,headers:vec![("content-type".into(),"text/event-stream".into())],body:format!("data: {}\n\n",json!({"type":"response.completed","response":{"id":"second","output":[],"usage":{"input_tokens":7,"output_tokens":3}}})).into_bytes()}).ok().unwrap();
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 200);
    let events = ResponsesAdapter::default().feed(&body, 100_000).unwrap();
    let joined = &events.last().unwrap().record().value["response"]["usage"];
    let records = request_records(&harness).await;
    assert_eq!(
        records
            .iter()
            .map(|v| (&v["request_id"], &v["job_id"], &v["status"], &v["usage"]))
            .collect::<Vec<_>>(),
        vec![
            (
                &json!("job-ab12-7"),
                &json!("job-ab12"),
                &json!(200),
                &json!({"normalized":{"input_tokens":5,"output_tokens":2},"provider":{"input_tokens":5,"output_tokens":2}})
            ),
            (
                &json!("job-ab12-7.2"),
                &json!("job-ab12"),
                &json!(200),
                &json!({"normalized":{"input_tokens":7,"output_tokens":3},"provider":{"input_tokens":7,"output_tokens":3}})
            ),
        ]
    );
    assert_eq!(
        records
            .iter()
            .map(|v| v["usage"]["normalized"]["input_tokens"].as_u64().unwrap())
            .sum::<u64>(),
        joined["input_tokens"]
    );
}

#[tokio::test]
async fn request_records_fallback_records_each_routes_account_status_and_usage() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        let mut other = c.passthrough.routes[0].clone();
        other.name = "fallback".into();
        other.path = "/fallback".into();
        other.account = "other".into();
        c.passthrough.routes[0].fallback_routes = vec![other.name.clone()];
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Server,
            RetryRule {
                action: RetryAction::Switch,
                max_attempts: Some(2),
                backoff: Default::default(),
            },
        );
        c.passthrough.routes.push(other);
    })
    .await;
    let caller = harness
        .connect(
            "/v1/responses",
            b"{}",
            "x-symbiotic-request-id: fallback-job-1\r\n",
        )
        .await;
    provider
        .next()
        .await
        .reply
        .send(Reply {
            status: 503,
            body: br#"{"usage":{"input_tokens":2}}"#.to_vec(),
            ..Reply::json()
        })
        .ok()
        .unwrap();
    provider
        .next()
        .await
        .reply
        .send(Reply {
            body: br#"{"usage":{"input_tokens":3}}"#.to_vec(),
            ..Reply::json()
        })
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let records = request_records(&harness).await;
    assert_eq!(
        records
            .iter()
            .map(|r| (
                &r["request_id"],
                &r["account"],
                &r["route"],
                &r["status"],
                &r["usage"]
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                &json!("fallback-job-1"),
                &json!("tenant/account"),
                &json!("responses"),
                &json!(503),
                &json!({"normalized":{"input_tokens":2},"provider":{"input_tokens":2}})
            ),
            (
                &json!("fallback-job-1.2"),
                &json!("tenant/other"),
                &json!("fallback"),
                &json!(200),
                &json!({"normalized":{"input_tokens":3},"provider":{"input_tokens":3}})
            ),
        ]
    );
}

#[tokio::test]
async fn request_records_429_meter_preserves_retry_after() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.passthrough.routes[0].retry_policy.insert(
            ErrorClass::Throttle,
            RetryRule {
                action: RetryAction::Fail,
                max_attempts: None,
                backoff: Default::default(),
            },
        );
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(Reply::rate(60))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 429);
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], 429);
    assert_eq!(
        records[0]["meter"]["provider"],
        json!({"retry-after":"60","x-ratelimit-remaining":"0"})
    );
}

#[tokio::test]
async fn request_records_separator_identities_gate_separately() {
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.passthrough.routes[0].tenant = "org/team".into();
        c.passthrough.routes[0].account = "prod".into();
        let mut other = c.passthrough.routes[0].clone();
        other.name = "other".into();
        other.path = "/other".into();
        other.tenant = "org".into();
        other.account = "team/prod".into();
        c.passthrough.routes.push(other);
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(
            100,
            (Utc::now() + chrono::Duration::days(1)).timestamp(),
        ))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    // The other account is not exhausted, so its request still goes upstream.
    let caller = harness.connect("/other", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(Reply::json())
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    let records = request_records(&harness).await;
    assert_eq!(
        records
            .iter()
            .map(|r| r["account"].clone())
            .collect::<Vec<_>>(),
        vec![json!("org%2Fteam/prod"), json!("org/team%2Fprod")]
    );
}

#[tokio::test]
async fn request_records_tenant_accounts_gate_separately_and_sharing_keys_gate_together() {
    for shared in [false, true] {
        let mut provider = Fixture::start().await;
        let harness = Harness::start(&provider, |c| {
            if shared {
                c.passthrough.routes[0].account_sharing_key =
                    Some(symbiotic_ai_runtime::AccountSharingKey("pool".into()));
            }
            let mut other = c.passthrough.routes[0].clone();
            other.name = "other".into();
            other.path = "/other".into();
            other.tenant = "other-tenant".into();
            if shared {
                other.account = "other-label".into();
            }
            c.passthrough.routes.push(other);
        })
        .await;
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: scope-1\r\n",
            )
            .await;
        provider
            .next()
            .await
            .reply
            .send(responses_reply(
                100,
                (Utc::now() + chrono::Duration::days(1)).timestamp(),
            ))
            .ok()
            .unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
        let caller = harness
            .connect("/other", b"{}", "x-symbiotic-request-id: scope-2\r\n")
            .await;
        if shared {
            assert_eq!(decoded(&read(caller).await).0, 402);
            assert!(provider.incoming.try_recv().is_err());
        } else {
            provider
                .next()
                .await
                .reply
                .send(Reply::json())
                .ok()
                .unwrap();
            assert_eq!(decoded(&read(caller).await).0, 200);
        }
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: scope-3\r\n",
            )
            .await;
        assert_eq!(decoded(&read(caller).await).0, 402);
        assert!(provider.incoming.try_recv().is_err());
        let records = request_records(&harness).await;
        assert_eq!(
            records
                .iter()
                .map(|r| json!([r["account"], r["status"]]))
                .collect::<Vec<_>>(),
            if shared {
                vec![
                    json!(["shared:pool", 200]),
                    json!(["shared:pool", 402]),
                    json!(["shared:pool", 402]),
                ]
            } else {
                vec![
                    json!(["tenant/account", 200]),
                    json!(["other-tenant/account", 200]),
                    json!(["tenant/account", 402]),
                ]
            }
        );
    }
}

#[tokio::test]
async fn request_records_exhausted_deepseek_budget_still_dispatches() {
    let dir = tempfile::tempdir().unwrap();
    let core = FakeCore::start(&dir.path().join("core.sock"), false).await;
    let now = Utc::now();
    *core.budgets.lock().unwrap() = vec![
        json!({"account":"tenant/account","name":"deepseek.balance","limit":50.0,"spent":50.0,"state":"exhausted","over_limit_allowed":false,"reading":{"name":"deepseek.balance","unit":"CNY","remaining":0.0,"limit":50.0,"read_at":now},"updated":now}),
    ];
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        chat_config(c);
        c.core_socket_path = Some(dir.path().join("core.sock"));
    })
    .await;
    let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(chat_reply(false, true))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
}

#[tokio::test]
async fn newer_deepseek_poll_does_not_store_lapsed_allowance() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    std::fs::set_permissions(&cfg.state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let records = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();
    let now = Utc::now();
    records.budgets(&json!([{"account":"tenant/account","name":"deepseek.balance","limit":50.0,"spent":51.0,"state":"exhausted","over_limit_allowed":true,"reading":{"name":"deepseek.balance","unit":"CNY","remaining":0.0,"read_at":now},"updated":now}])).unwrap();
    records.observe(
        "tenant/account",
        &[crate::records::Reading {
            name: "deepseek.balance".into(),
            unit: "CNY".into(),
            remaining: Some(1.0),
            read_at: Some(now + chrono::Duration::seconds(1)),
            ..Default::default()
        }],
        now,
    );
    records.outbox.flush().await.unwrap();
    let gate: Value = serde_json::from_str(&records.outbox.load_gates().unwrap()[0].1).unwrap();
    assert!(gate["deepseek.balance"].get("lapsed_allowance").is_none());
}

#[tokio::test]
async fn request_records_allowance_lapses_and_new_window_exhaustion_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let mut core = FakeCore::start(&dir.path().join("core.sock"), false).await;
    let now = Utc::now();
    let reset = now + chrono::Duration::seconds(5);
    *core.budgets.lock().unwrap() = vec![budget(true, now, reset)];
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.core_socket_path = Some(dir.path().join("core.sock"));
    })
    .await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    core.next().await;
    empty_outbox(&harness.process).await;
    advance_clock(Duration::from_secs(6)).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(
            100,
            (now + chrono::Duration::days(6)).timestamp(),
        ))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    core.next().await;
    empty_outbox(&harness.process).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    assert_eq!(decoded(&read(caller).await).0, 402);
    assert!(provider.incoming.try_recv().is_err());
}

#[tokio::test]
async fn request_records_newest_core_reading_then_permission_and_reset_control_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let mut core = FakeCore::start(&dir.path().join("core.sock"), false).await;
    let mut provider = Fixture::start().await;
    let harness = Harness::start(&provider, |c| {
        c.core_socket_path = Some(dir.path().join("core.sock"));
    })
    .await;
    let now = harness.process.inner.passthrough.now();
    // Close enough that the test never jumps the clock by a day: a day-long jump
    // makes the 10 s health heartbeat fire every missed tick before new connections.
    let reset = now + chrono::Duration::seconds(40);
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    core.next().await;
    empty_outbox(&harness.process).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    assert_eq!(decoded(&read(caller).await).0, 402);
    assert!(provider.incoming.try_recv().is_err());
    core.next().await;
    empty_outbox(&harness.process).await;
    let mut reading = budget(false, now + chrono::Duration::seconds(1), reset);
    reading["spent"] = json!(50.0);
    reading["state"] = json!("ok");
    reading["reading"]["used"] = json!(50.0);
    *core.budgets.lock().unwrap() = vec![reading];
    advance_clock(Duration::from_secs(11)).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    // The older core reading must not erase the newer local exhaustion.
    core.next().await;
    empty_outbox(&harness.process).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    assert_eq!(decoded(&read(caller).await).0, 402);
    assert!(provider.incoming.try_recv().is_err());
    core.next().await;
    empty_outbox(&harness.process).await;
    *core.budgets.lock().unwrap() = vec![budget(true, now + chrono::Duration::seconds(12), reset)];
    advance_clock(Duration::from_secs(11)).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    core.next().await;
    empty_outbox(&harness.process).await;
    // A newer answer revokes permission even with the same reading timestamp.
    let mut revoked = budget(false, now + chrono::Duration::seconds(12), reset);
    revoked["updated"] = json!(now + chrono::Duration::seconds(13));
    *core.budgets.lock().unwrap() = vec![revoked];
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(Reply::json())
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    core.next().await;
    empty_outbox(&harness.process).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    assert_eq!(decoded(&read(caller).await).0, 402);
    assert!(provider.incoming.try_recv().is_err());
    advance_clock(Duration::from_secs(20)).await;
    let caller = harness.connect("/v1/responses", b"{}", "").await;
    provider
        .next()
        .await
        .reply
        .send(Reply::json())
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
}

#[tokio::test]
async fn request_records_restart_offline_restores_exhaustion_and_core_permission_until_reset() {
    // Both sources survive a drained outbox. A core allowance also survives the outage.
    for allowance in [None, Some(false), Some(true)] {
        let dir = tempfile::tempdir().unwrap();
        let mut core = FakeCore::start(&dir.path().join("core.sock"), false).await;
        let mut provider = Fixture::start().await;
        let mut harness = Harness::start(&provider, |c| {
            c.core_socket_path = Some(dir.path().join("core.sock"));
        })
        .await;
        let now = harness.process.inner.passthrough.now();
        let reset = now + chrono::Duration::seconds(30);
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: before-restart-1\r\n",
            )
            .await;
        let upstream = provider.next().await;
        if let Some(allowed) = allowance {
            *core.budgets.lock().unwrap() = vec![budget(allowed, now, reset)];
        }
        upstream
            .reply
            .send(responses_reply(100, reset.timestamp()))
            .ok()
            .unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
        core.next().await;
        empty_outbox(&harness.process).await;
        drop(core);
        let settings = harness.process.config().clone();
        let clock = harness.process.inner.passthrough.clock.clone();
        let client = harness.process.inner.passthrough.routes[0].client.clone();
        harness.stop.take().unwrap().send(()).unwrap();
        (&mut harness.task).await.unwrap().unwrap();
        let other = tempfile::tempdir().unwrap();
        let old = std::mem::replace(&mut harness.process, open(config(other.path())).unwrap());
        drop(old);
        let mut restarted = open_with_clock(settings, clock).unwrap();
        let pass = &mut Arc::get_mut(&mut restarted.inner).unwrap().passthrough;
        pass.wire_base = Some(provider.base.clone());
        pass.routes[0].client = client;
        let listener = bind(&restarted).unwrap();
        let (stop, stopped) = oneshot::channel();
        harness.task = tokio::spawn(serve_until(
            restarted.clone(),
            listener,
            async {
                let _ = stopped.await;
                Ok(())
            },
            current_uid(),
        ));
        harness.stop = Some(stop);
        harness.process = restarted;
        harness.health_where(|v| v["state"] == "running").await;
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: after-restart-1\r\n",
            )
            .await;
        if allowance == Some(true) {
            provider
                .next()
                .await
                .reply
                .send(Reply::json())
                .ok()
                .unwrap();
            assert_eq!(decoded(&read(caller).await).0, 200);
        } else {
            assert_eq!(decoded(&read(caller).await).0, 402);
            assert!(provider.incoming.try_recv().is_err());
        }
        advance_clock(Duration::from_secs(31)).await;
        let caller = harness
            .connect(
                "/v1/responses",
                b"{}",
                "x-symbiotic-request-id: after-reset-1\r\n",
            )
            .await;
        provider
            .next()
            .await
            .reply
            .send(Reply::json())
            .ok()
            .unwrap();
        assert_eq!(decoded(&read(caller).await).0, 200);
    }
}

#[tokio::test]
async fn request_records_chat_usage_received_before_disconnect_is_retained() {
    let (provider, progress) = chat_stream_fixture().await;
    let harness = Harness::start(&provider, chat_config).await;
    let caller = harness.connect("/v1/chat/completions", b"{}", "").await;
    progress
        .send(
            b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3}}\n\n"
                .to_vec(),
        )
        .await
        .unwrap();
    drop(progress);
    let (status, _, body) = decoded(&read(caller).await);
    assert_eq!(status, 200);
    assert!(body.ends_with(
        b"event: error\ndata: {\"type\":\"error\",\"code\":\"upstream_disconnect\"}\n\n"
    ));
    let records = request_records(&harness).await;
    assert_eq!(records.len(), 1);
    // The provider sent 200 before the stream was cut; the record keeps that status.
    assert_eq!(records[0]["status"], 200);
    assert_eq!(
        records[0]["usage"],
        json!({"normalized":{"input_tokens":7,"output_tokens":3},"provider":{"prompt_tokens":7,"completion_tokens":3}})
    );
}

#[tokio::test]
async fn request_records_failed_json_keeps_reported_usage_for_both_dialects() {
    for chat in [false, true] {
        for status in [401, 503] {
            let mut provider = Fixture::start().await;
            let harness = Harness::start(&provider, |c| {
                if chat {
                    chat_config(c);
                }
                c.passthrough.routes[0].retry_policy.insert(
                    ErrorClass::Server,
                    RetryRule {
                        action: RetryAction::Fail,
                        max_attempts: None,
                        backoff: Default::default(),
                    },
                );
            })
            .await;
            let path = if chat {
                "/v1/chat/completions"
            } else {
                "/v1/responses"
            };
            let caller = harness.connect(path, b"{}", "").await;
            let raw = if chat {
                json!({"prompt_tokens":5,"completion_tokens":2})
            } else {
                json!({"input_tokens":5,"output_tokens":2})
            };
            provider
                .next()
                .await
                .reply
                .send(Reply {
                    status,
                    body: serde_json::to_vec(
                        &json!({"error":{"code":"synthetic_failure"},"usage":raw}),
                    )
                    .unwrap(),
                    ..Reply::json()
                })
                .ok()
                .unwrap();
            assert_eq!(decoded(&read(caller).await).0, status);
            let records = request_records(&harness).await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0]["status"], status);
            assert_eq!(
                records[0]["usage"],
                json!({"normalized":{"input_tokens":5,"output_tokens":2},"provider":raw})
            );
        }
    }
}

#[tokio::test]
async fn identical_budget_observation_skips_sqlite_upsert_and_persists_allowance_change() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    std::fs::set_permissions(
        &cfg.state_dir,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let outbox_path = cfg.state_dir.join("outbox.sqlite");
    let records = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();
    let conn = rusqlite::Connection::open(&outbox_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE gate_writes (n INTEGER PRIMARY KEY AUTOINCREMENT);
         CREATE TRIGGER count_gate_insert AFTER INSERT ON gate BEGIN INSERT INTO gate_writes VALUES (NULL); END;
         CREATE TRIGGER count_gate_update AFTER UPDATE ON gate BEGIN INSERT INTO gate_writes VALUES (NULL); END;",
    )
    .unwrap();
    let write_count = || -> i64 {
        conn.query_row("SELECT COUNT(*) FROM gate_writes", [], |r| r.get(0))
            .unwrap()
    };

    let at = chrono::Utc::now();
    let reset = at + chrono::Duration::hours(2);
    let open = json!([{
        "id": "tenant/account/codex.secondary",
        "account": "tenant/account",
        "name": "codex.secondary",
        "unit": "percent",
        "limit": 100.0,
        "spent": 10.0,
        "warn_at": 0.9,
        "state": "open",
        "over_limit_allowed": false,
        "open_decision_ids": [],
        "reading": {
            "name": "codex.secondary",
            "unit": "percent",
            "used": 10.0,
            "limit": 100.0,
            "window_minutes": 10080,
            "read_at": at,
            "resets_at": reset
        },
        "updated": at
    }]);

    records.budgets(&open).unwrap();
    records.outbox.flush().await.unwrap();
    assert_eq!(write_count(), 1);

    records.budgets(&open).unwrap();
    records.outbox.flush().await.unwrap();
    assert_eq!(
        write_count(),
        1,
        "identical budget observation must not re-upsert outbox gate table"
    );

    let allowed = json!([{
        "id": "tenant/account/codex.secondary",
        "account": "tenant/account",
        "name": "codex.secondary",
        "unit": "percent",
        "limit": 100.0,
        "spent": 10.0,
        "warn_at": 0.9,
        "state": "open",
        "over_limit_allowed": true,
        "open_decision_ids": [],
        "reading": {
            "name": "codex.secondary",
            "unit": "percent",
            "used": 10.0,
            "limit": 100.0,
            "window_minutes": 10080,
            "read_at": at,
            "resets_at": reset
        },
        "updated": at
    }]);
    records.budgets(&allowed).unwrap();
    records.outbox.flush().await.unwrap();
    assert_eq!(write_count(), 2);
}

#[tokio::test]
async fn open_http_gate_returns_without_waiting_on_native_refresh_lock() {
    use tokio::io::AsyncBufReadExt;

    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    std::fs::set_permissions(
        &cfg.state_dir,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let listener = UnixListener::bind(cfg.core_socket_path.as_deref().unwrap()).unwrap();
    let (second_entered_tx, second_entered_rx) = oneshot::channel::<()>();
    let (second_release_tx, second_release_rx) = oneshot::channel::<()>();
    let entered_slot = Arc::new(Mutex::new(Some(second_entered_tx)));
    let release_slot = Arc::new(Mutex::new(Some(second_release_rx)));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls_task = Arc::clone(&calls);

    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let calls = Arc::clone(&calls_task);
            let entered = Arc::clone(&entered_slot);
            let release = Arc::clone(&release_slot);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n >= 1 {
                    let entered_tx = entered.lock().unwrap().take();
                    if let Some(tx) = entered_tx {
                        let _ = tx.send(());
                    }
                    let release_rx = release.lock().unwrap().take();
                    if let Some(rx) = release_rx {
                        let _ = rx.await;
                    }
                }
                let reply = json!({ "ok": { "budgets": [] } });
                let _ = reader
                    .get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .await;
            });
        }
    });

    let records = Arc::new(crate::records::Records::open(&cfg, test_clock::clock()).unwrap());
    // Startup HTTP check initializes `last_refresh` with an open gate.
    assert!(!records.closed("tenant/account", None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Native path holds `account.refresh` while Core lookup stalls.
    let native_task = tokio::spawn({
        let records = Arc::clone(&records);
        async move { records.closed_native("tenant/account").await }
    });
    second_entered_rx.await.unwrap();

    let http_res = tokio::time::timeout(
        Duration::from_millis(200),
        records.closed("tenant/account", None),
    )
    .await
    .expect("open HTTP route must not block behind native refresh lock")
    .unwrap();
    assert!(!http_res);

    let _ = second_release_tx.send(());
    assert!(!native_task.await.unwrap().unwrap());
    core_task.abort();
}

#[tokio::test]
async fn http_gate_waits_for_in_flight_initial_core_lookup_before_admitting() {
    use tokio::io::AsyncBufReadExt;

    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    std::fs::set_permissions(
        &cfg.state_dir,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let listener = UnixListener::bind(cfg.core_socket_path.as_deref().unwrap()).unwrap();
    let (entered_tx, entered_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let entered_slot = Arc::new(Mutex::new(Some(entered_tx)));
    let release_slot = Arc::new(Mutex::new(Some(release_rx)));
    let now = (test_clock::clock())();
    let reset = now + chrono::Duration::hours(2);

    let core_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let entered = Arc::clone(&entered_slot);
            let release = Arc::clone(&release_slot);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let entered_tx = entered.lock().unwrap().take();
                if let Some(tx) = entered_tx {
                    let _ = tx.send(());
                }
                let release_rx = release.lock().unwrap().take();
                if let Some(rx) = release_rx {
                    let _ = rx.await;
                }
                let reply = json!({ "ok": { "budgets": [budget(false, now, reset)] } });
                let _ = reader
                    .get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .await;
            });
        }
    });

    let records = Arc::new(crate::records::Records::open(&cfg, test_clock::clock()).unwrap());
    let startup_task = tokio::spawn({
        let records = Arc::clone(&records);
        async move { records.closed("tenant/account", None).await }
    });
    entered_rx.await.unwrap();

    let mut concurrent_http = tokio::spawn({
        let records = Arc::clone(&records);
        async move { records.closed("tenant/account", None).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut concurrent_http)
            .await
            .is_err(),
        "concurrent HTTP call must wait for in-flight initial Core lookup before admitting"
    );

    let _ = release_tx.send(());
    assert!(startup_task.await.unwrap().unwrap());
    assert!(concurrent_http.await.unwrap().unwrap());
    core_task.abort();
}

#[tokio::test]
async fn failed_gate_write_recovers_on_identical_core_reading_and_survives_offline_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    std::fs::set_permissions(
        &cfg.state_dir,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let outbox_path = cfg.state_dir.join("outbox.sqlite");
    let records = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();

    let at = chrono::Utc::now();
    let reset = at + chrono::Duration::hours(2);
    let open = json!([{
        "id": "tenant/account/codex.secondary",
        "account": "tenant/account",
        "name": "codex.secondary",
        "unit": "percent",
        "limit": 100.0,
        "spent": 10.0,
        "warn_at": 0.9,
        "state": "open",
        "over_limit_allowed": false,
        "open_decision_ids": [],
        "reading": {
            "name": "codex.secondary",
            "unit": "percent",
            "used": 10.0,
            "limit": 100.0,
            "window_minutes": 10080,
            "read_at": at,
            "resets_at": reset
        },
        "updated": at
    }]);
    records.budgets(&open).unwrap();
    records.outbox.flush().await.unwrap();

    let conn = rusqlite::Connection::open(&outbox_path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_gate_insert BEFORE INSERT ON gate BEGIN SELECT RAISE(ABORT, 'synthetic disk full'); END;
         CREATE TRIGGER fail_gate_update BEFORE UPDATE ON gate BEGIN SELECT RAISE(ABORT, 'synthetic disk full'); END;",
    )
    .unwrap();

    let exhausted_at = at + chrono::Duration::seconds(5);
    let exhausted = json!([{
        "id": "tenant/account/codex.secondary",
        "account": "tenant/account",
        "name": "codex.secondary",
        "unit": "percent",
        "limit": 100.0,
        "spent": 100.0,
        "warn_at": 0.9,
        "state": "exhausted",
        "over_limit_allowed": false,
        "open_decision_ids": [],
        "reading": {
            "name": "codex.secondary",
            "unit": "percent",
            "used": 100.0,
            "limit": 100.0,
            "window_minutes": 10080,
            "read_at": exhausted_at,
            "resets_at": reset
        },
        "updated": exhausted_at
    }]);

    records.budgets(&exhausted).unwrap();
    records.outbox.flush().await.unwrap();
    assert!(records.is_closed("tenant/account").unwrap());

    // Recover storage and send the exact same exhausted Core reading again.
    conn.execute_batch("DROP TRIGGER fail_gate_insert; DROP TRIGGER fail_gate_update;")
        .unwrap();
    drop(conn);

    records.budgets(&exhausted).unwrap();
    records.outbox.flush().await.unwrap();
    drop(records);

    let reopened = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();
    assert!(
        reopened.is_closed("tenant/account").unwrap(),
        "identical Core reading after storage recovery must persist exhaustion across offline restart"
    );
    assert!(reopened.closed_native("tenant/account").await.unwrap());
}

#[tokio::test]
async fn request_records_run_without_core_socket_persists_local_gate_and_skips_drain() {
    let mut provider = Fixture::start().await;
    let mut harness = Harness::start(&provider, |c| c.core_socket_path = None).await;
    let cfg = harness.process.config().clone();
    assert!(cfg.core_socket_path.is_none());

    let caller = harness
        .connect(
            "/v1/responses",
            br#"{"model":"requested-model"}"#,
            "x-symbiotic-request-id: standalone-1\r\n",
        )
        .await;
    let reset = Utc::now() + chrono::Duration::days(1);
    provider
        .next()
        .await
        .reply
        .send(responses_reply(100, reset.timestamp()))
        .ok()
        .unwrap();
    assert_eq!(decoded(&read(caller).await).0, 200);
    harness.stop.take().unwrap().send(()).unwrap();
    (&mut harness.task).await.unwrap().unwrap();

    let outbox = crate::outbox::Outbox::open(&cfg.state_dir).unwrap();
    assert!(outbox.first().await.unwrap().is_none());
    drop(outbox);

    let reopened = crate::records::Records::open(&cfg, test_clock::clock()).unwrap();
    assert!(!reopened.has_core());
    reopened.run().await.unwrap();
    assert!(reopened.is_closed("tenant/account").unwrap());
}

#[path = "quota_usage_tests.rs"]
mod quota_usage_tests;
