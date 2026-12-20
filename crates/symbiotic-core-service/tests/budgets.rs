mod common;
use common::*;
use serde_json::json;

fn exhausted_reading(
    id: &str,
    at: chrono::DateTime<chrono::Utc>,
    reset: chrono::DateTime<chrono::Utc>,
) -> serde_json::Value {
    let mut request = record(id, Some(100.0));
    request["time"] = json!(at);
    request["meter"]["readings"][0]["read_at"] = json!(at);
    request["meter"]["readings"][0]["resets_at"] = json!(reset);
    request["meter"]["readings"][0]["window_minutes"] = json!(10080);
    request
}

#[test]
fn exhausted_new_window_clears_allowance_and_reopens_decisions() {
    for scheduled in [true, false] {
        let (dir, mut store) = store();
        let at = chrono::Utc::now();
        let old_at = at - chrono::Duration::minutes(2);
        let old_reset = if scheduled {
            at - chrono::Duration::minutes(1)
        } else {
            at + chrono::Duration::hours(1)
        };
        ok(
            &mut store,
            "request.record",
            exhausted_reading("old", old_at, old_reset),
        );
        let old_decisions = budget(&mut store)["open_decision_ids"].clone();
        answer(
            &mut store,
            old_decisions[1].as_str().unwrap(),
            "allow_over_limit",
        );

        if !scheduled {
            ok(
                &mut store,
                "request.record",
                exhausted_reading(
                    "jitter",
                    at - chrono::Duration::seconds(1),
                    old_reset + chrono::Duration::seconds(60),
                ),
            );
            let unchanged = budget(&mut store);
            assert_eq!(unchanged["over_limit_allowed"], true);
            assert_eq!(unchanged["open_decision_ids"], json!([old_decisions[0]]));
        }

        let new_reset = if scheduled {
            old_reset
        } else {
            old_reset + chrono::Duration::seconds(121)
        };
        ok(
            &mut store,
            "request.record",
            exhausted_reading("new", at, new_reset),
        );
        let fresh = budget(&mut store);
        assert_eq!(fresh["state"], "exhausted");
        assert_eq!(fresh["over_limit_allowed"], false);
        assert_eq!(fresh["open_decision_ids"].as_array().unwrap().len(), 2);
        assert_ne!(fresh["open_decision_ids"][0], old_decisions[0]);
        assert_ne!(fresh["open_decision_ids"][1], old_decisions[1]);
        let kinds = events(&mut store)
            .into_iter()
            .map(|e| e["kind"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(
            &kinds[kinds.len() - 6..],
            [
                "budget.reading",
                "decision.withdrawn",
                "budget.warning",
                "decision.opened",
                "budget.exhausted",
                "decision.opened",
            ]
        );
        drop(store);
        let mut reopened = symbiotic_core_service::Store::open(dir.path()).unwrap();
        assert_eq!(budget(&mut reopened)["over_limit_allowed"], false);
        assert_eq!(
            budget(&mut reopened)["open_decision_ids"],
            fresh["open_decision_ids"]
        );
    }
}

fn exhausted_decision(store: &mut symbiotic_core_service::Store) -> String {
    budget(store)["open_decision_ids"][1]
        .as_str()
        .unwrap()
        .into()
}
fn db_open(dir: &tempfile::TempDir) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.path().join("core.sqlite")).unwrap()
}
fn sql_text(dir: &tempfile::TempDir, sql: &str, id: &str) -> String {
    db_open(dir).query_row(sql, [id], |r| r.get(0)).unwrap()
}

#[test]
fn opening_repairs_only_allowances_from_prior_windows() {
    let (dir, mut store) = store();
    let (at, min, day) = (
        chrono::Utc::now(),
        chrono::Duration::minutes(1),
        chrono::Duration::days(7),
    );
    ok(
        &mut store,
        "request.record",
        exhausted_reading("old", at - min * 2, at - min),
    );
    let old = exhausted_decision(&mut store);
    answer(&mut store, &old, "allow_over_limit");
    ok(
        &mut store,
        "request.record",
        exhausted_reading("reset", at, at + day),
    );
    let mut current = exhausted_reading("current", at, at + day);
    current["account"] = json!("current");
    ok(&mut store, "request.record", current);
    let current_decision = ok(&mut store, "budget.get", json!({"account":"current"}))["budgets"][0]
        ["open_decision_ids"][1]
        .as_str()
        .unwrap()
        .to_owned();
    answer(&mut store, &current_decision, "allow_over_limit");
    let event_count = events(&mut store).len();
    drop(store);
    db_open(&dir)
        .execute(
            "UPDATE budgets SET over_limit_allowed=1 WHERE id='account/weekly'",
            [],
        )
        .unwrap();
    let mut reopened = symbiotic_core_service::Store::open(dir.path()).unwrap();
    assert_eq!(budget(&mut reopened)["over_limit_allowed"], false);
    assert_eq!(
        ok(&mut reopened, "budget.get", json!({"account":"current"}))["budgets"][0]["over_limit_allowed"],
        true
    );
    assert_eq!(events(&mut reopened).len(), event_count);
}

#[test]
fn opening_repairs_missing_thresholds_and_rejects_old_answers() {
    let (at, min) = (chrono::Utc::now(), chrono::Duration::minutes(1));
    for case in ["missing", "late", "warning"] {
        let (dir, mut store) = store();
        ok(
            &mut store,
            "request.record",
            exhausted_reading("old", at - min * 2, at - min),
        );
        let old = exhausted_decision(&mut store);
        if case == "missing" {
            answer(&mut store, &old, "allow_over_limit");
        }
        let mut next = exhausted_reading("new", at, at - min);
        if case == "warning" {
            next["meter"]["readings"][0]["used"] = json!(95.0);
        }
        ok(&mut store, "request.record", next);
        if case != "missing" {
            db_open(&dir).execute("UPDATE decisions SET state='open', envelope=json_set(envelope,'$.state','open') WHERE id=?1", [&old]).unwrap();
            answer(&mut store, &old, "allow_over_limit");
            if case == "warning" {
                ok(
                    &mut store,
                    "request.record",
                    exhausted_reading("full", at + chrono::Duration::seconds(1), at - min),
                );
            }
        }
        let conn = db_open(&dir);
        if case == "missing" {
            conn.execute_batch("DROP TRIGGER events_no_delete;
                DELETE FROM events WHERE seq > (SELECT seq FROM events WHERE kind='decision.answered' ORDER BY seq LIMIT 1)
                  AND kind IN ('budget.warning','budget.exhausted','decision.opened','decision.withdrawn');
                DELETE FROM decisions WHERE state='open';").unwrap();
        }
        conn.execute(
            "UPDATE budgets SET over_limit_allowed=1 WHERE id='account/weekly'",
            [],
        )
        .unwrap();
        let mut reopened = symbiotic_core_service::Store::open(dir.path()).unwrap();
        let repaired = budget(&mut reopened);
        assert_eq!(repaired["over_limit_allowed"], false, "{case}");
        if case == "missing" {
            assert_eq!(repaired["open_decision_ids"].as_array().unwrap().len(), 2);
            let fresh = repaired["open_decision_ids"][1].as_str().unwrap();
            assert_ne!(fresh, old);
            answer(&mut reopened, fresh, "allow_over_limit");
            assert_eq!(budget(&mut reopened)["over_limit_allowed"], true);
            assert_eq!(
                budget(&mut symbiotic_core_service::Store::open(dir.path()).unwrap())["over_limit_allowed"],
                true
            );
        }
    }
}
fn seed_prior_window(
    dir: &tempfile::TempDir,
    s: &mut symbiotic_core_service::Store,
    warn_only: bool,
) -> String {
    let at = chrono::Utc::now();
    ok(
        s,
        "request.record",
        exhausted_reading(
            "old",
            at - chrono::Duration::minutes(2),
            at - chrono::Duration::minutes(1),
        ),
    );
    let old = exhausted_decision(s);
    let mut r = exhausted_reading("new", at, at + chrono::Duration::days(7));
    if warn_only {
        answer(s, &old, "allow_over_limit");
        r["meter"]["readings"][0]["used"] = json!(95.0);
    }
    ok(s, "request.record", r);
    let db = db_open(dir);
    db.execute("UPDATE decisions SET state='open',envelope=json_set(envelope,'$.state','open') WHERE id=?1", [&old]).unwrap();
    if warn_only {
        db.execute(
            "UPDATE budgets SET over_limit_allowed=1 WHERE id='account/weekly'",
            [],
        )
        .unwrap();
    } else {
        db.execute(
            "DELETE FROM decisions WHERE id!=?1 AND raised_by='budget.exhausted'",
            [&old],
        )
        .unwrap();
    }
    old
}

#[test]
fn opening_reuses_retained_exhaustion_event_for_missing_current_decision() {
    let (dir, mut s) = store();
    let old = seed_prior_window(&dir, &mut s, false);
    answer(&mut s, &old, "allow_over_limit");
    let exh = events(&mut s)
        .into_iter()
        .rev()
        .find(|e| e["kind"] == "budget.exhausted")
        .unwrap();
    drop(s);
    let q_exh = "SELECT CAST(count(*) AS TEXT) FROM events WHERE kind=?1";
    let count = sql_text(&dir, q_exh, "budget.exhausted");
    let mut reopened = symbiotic_core_service::Store::open(dir.path()).unwrap();
    assert_eq!(budget(&mut reopened)["over_limit_allowed"], false);
    let fresh = exhausted_decision(&mut reopened);
    assert_ne!(fresh, old);
    let q_src = "SELECT json_extract(envelope,'$.sourceEvents[0]') FROM decisions WHERE id=?1";
    assert_eq!(sql_text(&dir, q_src, &fresh), exh["id"]);
    assert_eq!(sql_text(&dir, q_exh, "budget.exhausted"), count);
    answer(&mut reopened, &fresh, "allow_over_limit");
    assert_eq!(budget(&mut reopened)["over_limit_allowed"], true);
    let mut again = symbiotic_core_service::Store::open(dir.path()).unwrap();
    assert_eq!(budget(&mut again)["over_limit_allowed"], true);
}

#[test]
fn opening_withdraws_prior_window_exhaustion_at_warning() {
    let (dir, mut s) = store();
    let old = seed_prior_window(&dir, &mut s, true);
    drop(s);
    let mut reopened = symbiotic_core_service::Store::open(dir.path()).unwrap();
    assert_eq!(budget(&mut reopened)["over_limit_allowed"], false);
    assert_eq!(
        sql_text(&dir, "SELECT state FROM decisions WHERE id=?1", &old),
        "withdrawn"
    );
    let at = chrono::Utc::now();
    let next = exhausted_reading(
        "next",
        at + chrono::Duration::seconds(1),
        at + chrono::Duration::days(7),
    );
    ok(&mut reopened, "request.record", next);
    assert_ne!(exhausted_decision(&mut reopened), old);
}

#[test]
fn thresholds_open_one_decision_each_and_reset_withdraws_open_decisions() {
    let (_dir, mut store) = store();
    for (id, used, state, count) in [
        ("one", 85.0, "open", 0),
        ("two", 91.0, "warning", 1),
        ("three", 95.0, "warning", 1),
        ("four", 100.0, "exhausted", 2),
    ] {
        let b = ok(&mut store, "request.record", record(id, Some(used)))["budgets"][0].clone();
        assert_eq!(b["state"], state);
        assert_eq!(b["open_decision_ids"].as_array().unwrap().len(), count);
    }
    let b = budget(&mut store);
    let warning = b["open_decision_ids"][0].as_str().unwrap();
    let exhausted = b["open_decision_ids"][1].as_str().unwrap();
    answer(&mut store, exhausted, "allow_over_limit");
    assert_eq!(budget(&mut store)["over_limit_allowed"], true);
    ok(&mut store, "request.record", record("reset", Some(10.0)));
    let reset = budget(&mut store);
    assert_eq!(reset["state"], "open");
    assert_eq!(reset["over_limit_allowed"], false);
    assert_eq!(reset["open_decision_ids"], json!([]));
    let all = events(&mut store);
    let withdrawn = all
        .iter()
        .filter(|e| e["kind"] == "decision.withdrawn")
        .collect::<Vec<_>>();
    // The contract withdraws open decisions. An answered decision retains its answer.
    assert_eq!(withdrawn.len(), 1);
    assert_eq!(withdrawn[0]["subject_id"], warning);
    assert_eq!(
        call(
            &mut store,
            "decision.answer",
            json!({"decision_id":warning,"revision":1,"answer":{"kind":"option","optionId":"continue_to_limit"},"answered_by":{"id":"operator","kind":"human","displayName":"Operator"}})
        )["error"]["reason"],
        "decision_not_open"
    );
}
#[test]
fn old_reading_changes_nothing_and_reading_without_limit_is_not_a_budget() {
    let (_dir, mut store) = store();
    let mut newer = record("new", Some(91.0));
    newer["meter"]["readings"][0]["read_at"] = json!("2026-11-02T10:00:00Z");
    ok(&mut store, "request.record", newer);
    let before = budget(&mut store);
    let mut older = record("old", Some(10.0));
    older["meter"]["readings"][0]["read_at"] = json!("2026-11-02T09:00:00.999Z");
    ok(&mut store, "request.record", older);
    assert_eq!(budget(&mut store), before);
    let mut no_limit = record("no-limit", Some(10.0));
    no_limit["account"] = json!("other");
    no_limit["meter"]["readings"][0]
        .as_object_mut()
        .unwrap()
        .remove("limit");
    assert_eq!(
        ok(&mut store, "request.record", no_limit)["budgets"],
        json!([])
    );
}
#[test]
fn jump_to_limit_opens_warning_before_exhaustion_and_reset_withdraws_both_open_decisions() {
    let (_dir, mut store) = store();
    ok(&mut store, "request.record", record("half", Some(50.0)));
    ok(&mut store, "request.record", record("full", Some(100.0)));
    let relevant = events(&mut store)
        .into_iter()
        .filter(|e| {
            ["budget.warning", "budget.exhausted", "decision.opened"]
                .contains(&e["kind"].as_str().unwrap())
        })
        .map(|e| e["kind"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        relevant,
        json!([
            "budget.warning",
            "decision.opened",
            "budget.exhausted",
            "decision.opened"
        ])
        .as_array()
        .unwrap()
        .clone()
    );
    let b = budget(&mut store);
    for id in b["open_decision_ids"].as_array().unwrap() {
        let opened = events(&mut store)
            .into_iter()
            .find(|e| e["kind"] == "decision.opened" && e["subject_id"] == *id)
            .unwrap();
        let envelope: symbiotic_core::decision::DecisionEnvelope =
            serde_json::from_value(opened["payload"]["envelope"].clone()).unwrap();
        assert_eq!(envelope.revision, 1);
        assert_eq!(envelope.audience[0].id, "operator");
        assert_eq!(envelope.source_events.len(), 1);
    }
    ok(&mut store, "request.record", record("reset", Some(10.0)));
    assert_eq!(
        events(&mut store)
            .iter()
            .filter(|e| e["kind"] == "decision.withdrawn")
            .count(),
        2
    );
}
#[test]
fn more_context_keeps_decision_open_and_invalid_answers_fail() {
    let (_dir, mut store) = store();
    ok(&mut store, "request.record", record("warn", Some(91.0)));
    let id = budget(&mut store)["open_decision_ids"][0].clone();
    let args = json!({"decision_id":id,"revision":1,"answer":{"kind":"more_context","missing":["evidence"]},"answered_by":{"id":"operator","kind":"human","displayName":"Operator"}});
    let result = ok(&mut store, "decision.answer", args.clone());
    assert_eq!(result["decision"]["state"], "open");
    assert_eq!(
        result["decision"]["envelope"]["questions"][0]["answer"]["answer"],
        args["answer"]
    );
    for (field, value, reason) in [
        ("revision", json!(2), "decision_revision_stale"),
        (
            "answer",
            json!({"kind":"option","optionId":"nope"}),
            "answer_option_unknown",
        ),
        ("answer", json!({"kind":"text","text":"no"}), "args_invalid"),
    ] {
        let mut bad = args.clone();
        bad[field] = value;
        assert_eq!(
            call(&mut store, "decision.answer", bad)["error"]["reason"],
            reason
        );
    }
}
#[test]
fn remaining_reading_computes_spent_and_exhausted_to_warning_opens_no_new_decision() {
    let (_dir, mut store) = store();
    let mut request = record("full", Some(100.0));
    let reading = &mut request["meter"]["readings"][0];
    reading.as_object_mut().unwrap().remove("used");
    reading["remaining"] = json!(0.0);
    ok(&mut store, "request.record", request);
    assert_eq!(budget(&mut store)["spent"], 100.0);
    ok(&mut store, "request.record", record("warn", Some(95.0)));
    assert_eq!(budget(&mut store)["state"], "warning");
    assert_eq!(
        events(&mut store)
            .iter()
            .filter(|e| e["kind"] == "decision.opened")
            .count(),
        2
    );
}

#[test]
fn negative_remaining_is_preserved_and_marks_budget_exhausted() {
    let (_dir, mut store) = store();
    let mut request = record("overdrawn", None);
    request["meter"]["readings"] =
        json!([{"name":"weekly","unit":"credits","limit":100.0,"remaining":-5.0}]);
    let b = ok(&mut store, "request.record", request)["budgets"][0].clone();
    assert_eq!(b["spent"], 105.0);
    assert_eq!(b["state"], "exhausted");
    assert_eq!(b["reading"]["remaining"], -5.0);
}

#[test]
fn exhaustion_after_warning_reuses_unanswered_exhaustion_decision() {
    let (_dir, mut store) = store();
    ok(&mut store, "request.record", record("full", Some(100.0)));
    let original = budget(&mut store)["open_decision_ids"].clone();
    ok(&mut store, "request.record", record("warning", Some(95.0)));
    ok(
        &mut store,
        "request.record",
        record("full-again", Some(100.0)),
    );
    assert_eq!(budget(&mut store)["open_decision_ids"], original);
}
