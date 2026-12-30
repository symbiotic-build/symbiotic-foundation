mod common;
use common::*;
use serde_json::json;
#[test]
fn request_retry_uses_original_sequence_and_rejects_changed_body() {
    let (_dir, mut store) = store();
    let args = record("request", None);
    let first = ok(&mut store, "request.record", args.clone());
    let duplicate = ok(&mut store, "request.record", args.clone());
    assert_eq!(
        duplicate,
        json!({"duplicate":true,"seq":first["seq"],"budgets":[]})
    );
    let mut changed = args;
    changed["status"] = json!(500);
    assert_eq!(
        call(&mut store, "request.record", changed)["error"]["reason"],
        "request_id_conflict"
    );
    let all = events(&mut store);
    assert_eq!(all.len(), 1);
    assert_eq!(all[0]["kind"], "model.request");
}
#[test]
fn job_cost_sums_each_present_usage_field_and_counts_missing_usage() {
    let (_dir, mut store) = store();
    create(&mut store, "job");
    ok(&mut store, "request.record", record("one", None));
    let mut two = record("two", None);
    two["usage"]["normalized"] = json!({"input_tokens":20,"cached_input_tokens":9,"cache_write_tokens":2,"output_tokens":5,"reasoning_tokens":1});
    ok(&mut store, "request.record", two);
    let mut three = record("three", None);
    three["usage"] = json!(null);
    ok(&mut store, "request.record", three);
    assert_eq!(
        create(&mut store, "job")["job"]["cost"],
        json!({"input_tokens":30,"cached_input_tokens":9,"cache_write_tokens":2,"output_tokens":8,"reasoning_tokens":1,"requests":3,"requests_without_usage":1})
    );
}
#[test]
fn invalid_normalized_usage_and_readings_fail_without_writes() {
    let (_dir, mut store) = store();
    for normalized in [
        json!({"input_tokens":-1}),
        json!({"output_tokens":1.5}),
        json!({"unknown":3}),
    ] {
        let mut request = record("bad", None);
        request["usage"]["normalized"] = normalized;
        assert_eq!(
            call(&mut store, "request.record", request)["error"]["reason"],
            "args_invalid"
        );
    }
    let mut bad = record("bad", Some(10.0));
    bad["meter"]["readings"][0]["read_at"] = json!("invalid");
    assert_eq!(
        call(&mut store, "request.record", bad)["error"]["reason"],
        "args_invalid"
    );
    // A zero limit would make every reading exhaust the budget.
    let mut zero = record("bad", Some(0.0));
    zero["meter"]["readings"][0]["limit"] = json!(0.0);
    assert_eq!(
        call(&mut store, "request.record", zero)["error"]["reason"],
        "args_invalid"
    );
    assert!(events(&mut store).is_empty());
}

#[test]
fn invalid_reading_names_its_containing_list() {
    let (_dir, mut store) = store();
    let mut response = record("bad-response", Some(10.0));
    response["meter"]["readings"][0]["limit"] = json!(0);
    assert_eq!(
        call(&mut store, "request.record", response)["error"]["message"],
        "field meter.readings.limit is missing or invalid"
    );

    let mut admission = record("bad-admission", None);
    let admitted_at = admission["time"].clone();
    admission["meter"]["admission"] = json!({"time":admitted_at,"readings":[{
        "name":"weekly","unit":"percent","used":10,"limit":0,"read_at":admitted_at
    }]});
    assert_eq!(
        call(&mut store, "request.record", admission)["error"]["message"],
        "field meter.admission.readings.limit is missing or invalid"
    );

    let mut missing_read_at = record("missing-admission-read-at", None);
    let admitted_at = missing_read_at["time"].clone();
    missing_read_at["meter"]["admission"] = json!({"time":admitted_at,"readings":[{
        "name":"weekly","unit":"percent","used":10,"limit":100
    }]});
    assert_eq!(
        call(&mut store, "request.record", missing_read_at)["error"]["message"],
        "field meter.admission.readings.read_at is missing or invalid"
    );
    assert!(events(&mut store).is_empty());
}

#[test]
fn empty_meter_object_is_recorded_without_a_budget() {
    let (_dir, mut store) = store();
    let mut args = record("no-meter", None);
    args["meter"] = json!({});
    let result = ok(&mut store, "request.record", args.clone());
    assert_eq!(result["budgets"], json!([]));
    assert_eq!(events(&mut store)[0]["payload"], args);
}

#[test]
fn event_reads_page_by_sequence_and_reject_limits_above_the_contract_maximum() {
    let (_dir, mut store) = store();
    let first = ok(&mut store, "request.record", record("first", None));
    let second = ok(&mut store, "request.record", record("second", None));
    let page = ok(
        &mut store,
        "events.since",
        json!({"after":first["seq"],"limit":1}),
    );
    assert_eq!(
        page["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["subject_id"].clone())
            .collect::<Vec<_>>(),
        vec![json!("second")]
    );
    assert_eq!(page["last_seq"], second["seq"]);
    assert_eq!(
        ok(&mut store, "events.since", json!({"limit":0})),
        json!({"events":[],"last_seq":0})
    );
    assert_eq!(
        call(&mut store, "events.since", json!({"limit":10001}))["error"]["reason"],
        "args_invalid"
    );
}

#[test]
fn invalid_derived_reading_rolls_back_request_and_prior_readings() {
    let (_dir, mut store) = store();
    create(&mut store, "job");
    let mut args = record("invalid", Some(91.0));
    args["meter"]["readings"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"overflow","unit":"credits","limit":1e308,"remaining":-1e308}));
    assert_eq!(
        call(&mut store, "request.record", args)["error"]["reason"],
        "args_invalid"
    );
    assert_eq!(
        ok(&mut store, "budget.get", json!({"account":"account"})),
        json!({"budgets":[]})
    );
    assert_eq!(
        events(&mut store)
            .iter()
            .map(|e| e["kind"].clone())
            .collect::<Vec<_>>(),
        vec![json!("job.created")]
    );
    assert_eq!(
        create(&mut store, "job")["job"]["cost"],
        json!({"requests":0,"requests_without_usage":0})
    );
}

#[test]
fn request_time_is_stored_as_utc_milliseconds_while_event_preserves_original_args() {
    let (dir, mut store) = store();
    let conn = rusqlite::Connection::open(dir.path().join("core.sqlite")).unwrap();
    for (id, time, expected) in [
        (
            "offset",
            "2026-11-03T00:59:59.123456+01:00",
            "2026-11-02T23:59:59.123Z",
        ),
        (
            "seconds",
            "2026-11-02T00:00:00Z",
            "2026-11-02T00:00:00.000Z",
        ),
    ] {
        let mut args = record(id, None);
        args["time"] = json!(time);
        ok(&mut store, "request.record", args.clone());
        let stored: String = conn
            .query_row(
                "SELECT time FROM requests WHERE request_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored, expected);
        assert_eq!(events(&mut store).last().unwrap()["payload"], args);
        assert_eq!(ok(&mut store, "request.record", args)["duplicate"], true);
    }
}

#[test]
fn request_list_returns_newest_first_with_tokens_counts_and_validation() {
    let (_dir, mut store) = store();
    let mut old = record("r1", None);
    old["time"] = json!("2026-11-02T10:00:00.000Z");
    old["usage"]["normalized"] = json!({"input_tokens": 100, "cached_input_tokens": 40, "cache_write_tokens": 10, "output_tokens": 20, "reasoning_tokens": 5});
    ok(&mut store, "request.record", old);

    let mut refused = record("r2", None);
    refused["time"] = json!("2026-11-02T11:00:00.000Z");
    refused["status"] = json!(402);
    refused["refused"] = json!("quota_exhausted");
    refused["usage"] = json!(null);
    ok(&mut store, "request.record", refused);

    let mut newest = record("r3", None);
    newest["time"] = json!("2026-11-02T12:00:00.500Z");
    newest["usage"]["normalized"] = json!({"input_tokens": 50, "output_tokens": 12});
    ok(&mut store, "request.record", newest);

    let all = ok(&mut store, "request.list", json!({"limit": 2}));
    assert_eq!(all["total"], 3);
    assert_eq!(all["truncated"], true);
    let rows = all["requests"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["request_id"], "r3");
    assert_eq!(rows[0]["time"], "2026-11-02T12:00:00.500Z");
    assert_eq!(rows[0]["time_ms"], 1793620800500_i64);
    assert_eq!(rows[0]["input_tokens"], 50);
    assert_eq!(rows[0]["cached_input_tokens"], json!(null));
    assert_eq!(rows[0]["output_tokens"], 12);
    assert_eq!(rows[1]["request_id"], "r2");
    assert_eq!(rows[1]["status"], 402);
    assert_eq!(rows[1]["refused"], "quota_exhausted");
    assert_eq!(rows[1]["input_tokens"], json!(null));

    let since = ok(
        &mut store,
        "request.list",
        json!({"since_ms": 1793617200000_i64, "limit": 10}),
    );
    assert_eq!(since["total"], 2);
    assert_eq!(since["truncated"], false);
    assert_eq!(
        ok(&mut store, "request.list", json!({"limit": 0})),
        json!({"requests": [], "total": 3, "truncated": true})
    );
    for bad in [
        json!({"limit": -1}),
        json!({"limit": 501}),
        json!({"since_ms": -1}),
        json!({"since_ms": "not-an-int"}),
        json!({"exclude_job_id_prefixes": "ev-"}),
        json!({"exclude_job_id_prefixes": [""]}),
        json!({"exclude_job_id_prefixes": [1]}),
        json!({"exclude_job_id_prefixes": (0..17).map(|i| format!("p{i}-")).collect::<Vec<_>>()}),
        json!({"extra": 1}),
    ] {
        assert_eq!(
            call(&mut store, "request.list", bad)["error"]["reason"],
            "args_invalid"
        );
    }
}

#[test]
fn request_list_excludes_job_id_prefixes_and_reports_began_ms() {
    let (_dir, mut store) = store();
    let cases = [
        (
            "r1",
            "worker-1",
            "2026-11-02T10:00:00.500Z",
            Some("2026-11-02T09:59:58.123456Z"),
        ),
        ("r2", "EV-upper", "2026-11-02T10:01:00.000Z", None),
        ("r3", "tmpAX_ok", "2026-11-02T10:02:00.000Z", None),
        ("r4", "not-ev-1", "2026-11-02T10:03:00.000Z", None),
        ("r5", "tmp%_hidden", "2026-11-02T10:04:00.000Z", None),
        ("r6", "ev-1", "2026-11-02T10:05:00.000Z", None),
        ("r7", "ev-2", "2026-11-02T10:06:00.000Z", None),
    ];
    for (id, job_id, time, admitted) in cases {
        let mut req = record(id, None);
        req["job_id"] = json!(job_id);
        req["time"] = json!(time);
        if let Some(adm_time) = admitted {
            req["meter"]["admission"] = json!({"time": adm_time, "readings": []});
        }
        ok(&mut store, "request.record", req);
    }

    // Newer excluded rows must neither displace visible rows under limit nor inflate total.
    let page = ok(
        &mut store,
        "request.list",
        json!({"limit": 2, "exclude_job_id_prefixes": ["ev-", "tmp%_", "ev-"]}),
    );
    assert_eq!(page["total"], 4);
    assert_eq!(page["truncated"], true);
    let ids: Vec<&str> = page["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["request_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["r4", "r3"]);

    let all_visible = ok(
        &mut store,
        "request.list",
        json!({"limit": 10, "exclude_job_id_prefixes": ["ev-", "tmp%_"]}),
    );
    assert_eq!(all_visible["total"], 4);
    assert_eq!(all_visible["truncated"], false);
    let rows = all_visible["requests"].as_array().unwrap();
    let visible_ids: Vec<&str> = rows
        .iter()
        .map(|r| r["request_id"].as_str().unwrap())
        .collect();
    assert_eq!(visible_ids, vec!["r4", "r3", "r2", "r1"]);
    assert_eq!(rows[0]["began_ms"], json!(null));
    assert_eq!(rows[3]["began_ms"], json!(1793613598123_i64));

    // Combining since_ms with exclude_job_id_prefixes filters both bounds before counting.
    let combined = ok(
        &mut store,
        "request.list",
        json!({"since_ms": 1793613720000_i64, "limit": 10, "exclude_job_id_prefixes": ["ev-", "tmp%_"]}),
    );
    assert_eq!(combined["total"], 2);
    assert_eq!(combined["truncated"], false);
    assert_eq!(
        ok(
            &mut store,
            "request.list",
            json!({"limit": 1, "exclude_job_id_prefixes": []})
        )["total"],
        7
    );
}

#[test]
fn request_buckets_aggregates_attempts_errors_measured_and_tokens_by_window() {
    let (_dir, mut store) = store();
    let mut a = record("b1", None);
    a["time"] = json!("2026-11-02T10:15:00.000Z");
    a["usage"]["normalized"] = json!({"input_tokens": 100, "cached_input_tokens": 60, "cache_write_tokens": 15, "output_tokens": 25, "reasoning_tokens": 5});
    ok(&mut store, "request.record", a);

    let mut b = record("b2", None);
    b["time"] = json!("2026-11-02T10:45:00.000Z");
    b["status"] = json!(502);
    b["usage"] = json!(null);
    ok(&mut store, "request.record", b);

    let mut c = record("b3", None);
    c["time"] = json!("2026-11-02T11:05:00.000Z");
    c["model"] = json!("other-model");
    c["usage"]["normalized"] = json!({"input_tokens": 40, "output_tokens": 10});
    ok(&mut store, "request.record", c);

    let hourly = ok(
        &mut store,
        "request.buckets",
        json!({"since_ms": 0, "bucket_secs": 3600}),
    );
    assert_eq!(
        hourly,
        json!({"buckets": [
            {
                "bucket_unix": 1793613600_i64,
                "account": "account",
                "route": "route",
                "model": "model",
                "job_id": "job",
                "attempts": 2,
                "errors": 1,
                "measured": 1,
                "input_tokens": 100,
                "cached_input_tokens": 60,
                "cache_write_tokens": 15,
                "output_tokens": 25,
                "reasoning_tokens": 5
            },
            {
                "bucket_unix": 1793617200_i64,
                "account": "account",
                "route": "route",
                "model": "other-model",
                "job_id": "job",
                "attempts": 1,
                "errors": 0,
                "measured": 1,
                "input_tokens": 40,
                "cached_input_tokens": 0,
                "cache_write_tokens": 0,
                "output_tokens": 10,
                "reasoning_tokens": 0
            }
        ]})
    );

    let filtered = ok(
        &mut store,
        "request.buckets",
        json!({"since_ms": 1793617200000_i64}),
    );
    assert_eq!(filtered["buckets"].as_array().unwrap().len(), 1);
    assert_eq!(filtered["buckets"][0]["model"], "other-model");

    for bad in [
        json!({}),
        json!({"since_ms": 0, "bucket_secs": 59}),
        json!({"since_ms": 0, "bucket_secs": 86401}),
        json!({"since_ms": -1}),
        json!({"since_ms": 0, "extra": true}),
    ] {
        assert_eq!(
            call(&mut store, "request.buckets", bad)["error"]["reason"],
            "args_invalid"
        );
    }
}
