use crate::*;

fn job(conn: &Connection, id: &str) -> Result<Value> {
    let mut job = one(conn, "jobs", id)?
        .ok_or_else(|| Error::new("job_not_found", format!("job {id} does not exist")))?;
    let requests = rows(conn, "SELECT usage FROM requests WHERE job_id=?1", [id])?;
    let mut cost = serde_json::Map::new();
    let mut without = 0u64;
    for request in &requests {
        if request["usage"].is_null() {
            without += 1;
        } else if let Some(normalized) = request["usage"]["normalized"].as_object() {
            for (key, value) in normalized {
                let count = value
                    .as_u64()
                    .ok_or_else(|| Error::new("store_error", "invalid stored usage"))?;
                let sum = cost
                    .get(key)
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    .checked_add(count)
                    .ok_or_else(|| {
                        Error::new("cost_overflow", format!("job cost {key} exceeds u64"))
                    })?;
                cost.insert(key.clone(), json!(sum));
            }
        }
    }
    cost.insert("requests".into(), json!(requests.len()));
    cost.insert("requests_without_usage".into(), json!(without));
    job["cost"] = Value::Object(cost);
    Ok(job)
}
fn job_event(conn: &Connection, id: &str, kind: &str, job: &Value) -> Result<i64> {
    // Derived cost and liveness are outside the canonical job record.
    let mut payload = job.clone();
    let record = payload
        .as_object_mut()
        .ok_or_else(|| Error::new("store_error", "invalid job record"))?;
    record.remove("cost");
    record.remove("heartbeat_at");
    Ok(append(conn, "job", id, kind, &payload)?.0)
}

fn waiting(conn: &Connection, ids: &[String]) -> Result<bool> {
    let mut pending = false;
    for id in ids {
        let decision = one(conn, "decisions", id)?.ok_or_else(|| {
            Error::new(
                "decision_not_found",
                format!("decision {id} does not exist"),
            )
        })?;
        pending |= decision["state"] != "answered";
    }
    Ok(pending)
}
pub(crate) fn job_create(conn: &Connection, args: &Value) -> Result<Value> {
    fields(
        args,
        &[
            "id",
            "kind",
            "product",
            "inputs",
            "rule_revision",
            "model_route",
            "budget_id",
            "waiting_for",
        ],
    )?;
    let id = string(args, "id")?;
    let kind = string(args, "kind")?;
    let product = string(args, "product")?;
    let inputs = strings(args, "inputs")?;
    let decisions = strings(args, "waiting_for")?;
    for key in ["rule_revision", "model_route", "budget_id"] {
        optional_string(args, key)?;
    }
    // Compare create inputs to the immutable creation record, even after transitions.
    let canonical = json!({"id":id,"kind":kind,"product":product,"inputs":inputs,
        "rule_revision":args["rule_revision"],"model_route":args["model_route"],"budget_id":args["budget_id"],"waiting_for":decisions});
    if let Some((seq, original)) = event_for(conn, "job", "job.created", id)? {
        if canonical
            .as_object()
            .is_some_and(|map| map.iter().all(|(k, v)| original.get(k) == Some(v)))
        {
            return Ok(json!({"duplicate":true,"seq":seq,"job":job(conn,id)?}));
        }
        return Err(Error::new(
            "job_id_conflict",
            format!("job {id} already has different create args"),
        ));
    }
    let state = if waiting(conn, &decisions)? {
        "waiting"
    } else {
        "ready"
    };
    let time = now();
    conn.execute(
        "INSERT INTO jobs (id,kind,product,inputs,rule_revision,model_route,budget_id,state,waiting_for,result_ref,created,updated) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,NULL,?10,?10)",
        params![
            id,
            kind,
            product,
            json!(inputs).to_string(),
            args["rule_revision"].as_str(),
            args["model_route"].as_str(),
            args["budget_id"].as_str(),
            state,
            json!(decisions).to_string(),
            time.0
        ],
    )?;
    for decision in decisions {
        conn.execute(
            "INSERT OR IGNORE INTO job_decisions VALUES (?1,?2)",
            params![id, decision],
        )?;
    }
    let value = job(conn, id)?;
    let seq = job_event(conn, id, "job.created", &value)?;
    Ok(json!({"duplicate":false,"seq":seq,"job":value}))
}
pub(crate) fn job_transition(conn: &Connection, args: &Value) -> Result<Value> {
    fields(args, &["id", "to", "result_ref"])?;
    let id = string(args, "id")?;
    let to = string(args, "to")?;
    optional_string(args, "result_ref")?;
    if !["ready", "running", "done", "failed", "cancelled"].contains(&to) {
        return Err(invalid("to"));
    }
    let old = job(conn, id)?;
    let from = string(&old, "state")?;
    if ["done", "failed", "cancelled"].contains(&from) {
        return Err(Error::new(
            "job_state_terminal",
            format!("job {id} is {from}"),
        ));
    }
    if from == to {
        return Ok(json!({"duplicate":true,"seq":null,"job":old}));
    }
    if (to == "ready" && from != "waiting")
        || (["done", "failed"].contains(&to) && from != "running")
        || (to == "running" && !["waiting", "ready"].contains(&from))
    {
        return Err(Error::new(
            "job_transition_invalid",
            format!("job {id} cannot move from {from} to {to}"),
        ));
    }
    if ["ready", "running"].contains(&to) && waiting(conn, &strings(&old, "waiting_for")?)? {
        return Err(Error::new(
            "job_waiting_for_decision",
            format!("job {id} has an unanswered decision"),
        ));
    }
    conn.execute(
        "UPDATE jobs SET state=?1,result_ref=COALESCE(?2,result_ref),updated=?3 WHERE id=?4",
        params![to, args["result_ref"].as_str(), now().0, id],
    )?;
    let kind = match to {
        "ready" => "job.ready",
        "running" => "job.started",
        "done" => "job.finished",
        "failed" => "job.failed",
        _ => "job.cancelled",
    };
    let value = job(conn, id)?;
    let seq = job_event(conn, id, kind, &value)?;
    Ok(json!({"duplicate":false,"seq":seq,"job":value}))
}
pub(crate) fn job_heartbeat(conn: &Connection, args: &Value) -> Result<Value> {
    fields(args, &["id"])?;
    let id = string(args, "id")?;
    let state: String = conn
        .query_row("SELECT state FROM jobs WHERE id=?1", [id], |row| row.get(0))
        .optional()?
        .ok_or_else(|| Error::new("job_not_found", format!("job {id} does not exist")))?;
    if ["done", "failed", "cancelled"].contains(&state.as_str()) {
        return Err(Error::new(
            "job_state_terminal",
            format!("job {id} is {state}"),
        ));
    }
    if state != "running" {
        return Err(Error::new(
            "job_not_running",
            format!("job {id} is {state}"),
        ));
    }
    let time = now();
    conn.execute(
        "UPDATE jobs SET heartbeat_at=?1 WHERE id=?2",
        params![time.0, id],
    )?;
    Ok(json!({"id":id,"heartbeat_at":time.0}))
}
pub(crate) fn job_list(conn: &Connection, args: &Value) -> Result<Value> {
    fields(args, &["product", "state", "after", "limit"])?;
    for field in ["product", "state", "after"] {
        optional_string(args, field)?;
    }
    if args.get("state").is_some()
        && !["waiting", "ready", "running", "done", "failed", "cancelled"]
            .contains(&string(args, "state")?)
    {
        return Err(invalid("state"));
    }
    let limit = page_limit(args)?;
    let (sql, parameters) = job_list_query(
        args["product"].as_str(),
        args["state"].as_str(),
        args["after"].as_str(),
        limit + 1,
    );
    let mut jobs = rows(conn, &sql, rusqlite::params_from_iter(parameters))?;
    let next_after = if jobs.len() > limit as usize {
        jobs.pop();
        jobs.last()
            .map(|job| job["id"].clone())
            .unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    Ok(json!({"jobs":jobs,"next_after":next_after}))
}
/// Build the listing statement and its bound parameters for validated filters.
/// `row_limit` includes the extra row used to detect continuation.
fn job_list_query(
    product: Option<&str>,
    state: Option<&str>,
    after: Option<&str>,
    row_limit: i64,
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value as SqlValue;
    let mut sql = String::from("SELECT * FROM jobs");
    let mut parameters = Vec::new();
    for (column, operator, value) in [
        ("product", "=", product),
        ("state", "=", state),
        ("id", ">", after),
    ] {
        if let Some(value) = value {
            sql.push_str(if parameters.is_empty() {
                " WHERE "
            } else {
                " AND "
            });
            sql.push_str(column);
            sql.push_str(operator);
            sql.push('?');
            parameters.push(SqlValue::Text(value.into()));
        }
    }
    sql.push_str(" ORDER BY id LIMIT ?");
    parameters.push(SqlValue::Integer(row_limit));
    (sql, parameters)
}

fn page_limit(args: &Value) -> Result<i64> {
    match args.get("limit") {
        None => Ok(1000),
        Some(v) => v
            .as_i64()
            .filter(|x| (0..=10000).contains(x))
            .ok_or_else(|| invalid("limit")),
    }
}
fn readings(meter: &Value) -> Result<&[Value]> {
    match meter.get("readings") {
        None => Ok(&[]),
        Some(value) => value
            .as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| invalid("meter.readings")),
    }
}
fn validate_request(args: &Value) -> Result<()> {
    fields(
        args,
        &[
            "request_id",
            "job_id",
            "account",
            "route",
            "model",
            "status",
            "time",
            "usage",
            "meter",
            "refused",
        ],
    )?;
    for key in ["request_id", "job_id", "account", "route", "model", "time"] {
        string(args, key)?;
    }
    date(string(args, "time")?, "time")?;
    args["status"].as_i64().ok_or_else(|| invalid("status"))?;
    optional_string(args, "refused")?;
    let usage = args.get("usage").ok_or_else(|| invalid("usage"))?;
    if !usage.is_null() {
        fields(usage, &["normalized", "provider"])?;
        let normalized = usage["normalized"]
            .as_object()
            .ok_or_else(|| invalid("usage.normalized"))?;
        if !usage["provider"].is_object() {
            return Err(invalid("usage.provider"));
        }
        for (k, v) in normalized {
            if ![
                "input_tokens",
                "cached_input_tokens",
                "cache_write_tokens",
                "output_tokens",
                "reasoning_tokens",
            ]
            .contains(&k.as_str())
                || v.as_u64().is_none()
            {
                return Err(invalid(&format!("usage.normalized.{k}")));
            }
        }
    }
    let meter = args.get("meter").ok_or_else(|| invalid("meter"))?;
    fields(meter, &["readings", "provider", "admission"])?;
    let readings = readings(meter)?;
    let (admitted_at, admission_readings) = if let Some(admission) = meter.get("admission") {
        fields(admission, &["time", "readings"])?;
        let admitted_at = date(string(admission, "time")?, "meter.admission.time")?;
        if admitted_at > date(string(args, "time")?, "time")? {
            return Err(invalid("meter.admission.time"));
        }
        let readings = admission["readings"]
            .as_array()
            .ok_or_else(|| invalid("meter.admission.readings"))?;
        (Some(admitted_at), readings.as_slice())
    } else {
        (None, &[][..])
    };
    if let Some(provider) = meter.get("provider")
        && !provider
            .as_object()
            .is_some_and(|p| p.values().all(Value::is_string))
    {
        return Err(invalid("meter.provider"));
    }
    for (index, reading) in readings.iter().chain(admission_readings).enumerate() {
        let path = if index < readings.len() {
            "meter.readings"
        } else {
            "meter.admission.readings"
        };
        let object = reading.as_object().ok_or_else(|| invalid(path))?;
        for key in object.keys() {
            if ![
                "name",
                "unit",
                "used",
                "remaining",
                "limit",
                "window_minutes",
                "resets_at",
                "read_at",
            ]
            .contains(&key.as_str())
            {
                return Err(invalid(&format!("{path}.{key}")));
            }
        }
        for key in ["name", "unit"] {
            string(reading, key).map_err(|_| invalid(&format!("{path}.{key}")))?;
        }
        for key in ["used", "remaining", "limit"] {
            if let Some(v) = reading.get(key)
                && v.as_f64().is_none_or(|n| !n.is_finite())
            {
                return Err(invalid(&format!("{path}.{key}")));
            }
        }
        if reading
            .get("limit")
            .is_some_and(|v| v.as_f64().is_none_or(|n| n <= 0.0))
        {
            return Err(invalid(&format!("{path}.limit")));
        }
        if let Some(v) = reading.get("window_minutes")
            && v.as_u64().is_none()
        {
            return Err(invalid(&format!("{path}.window_minutes")));
        }
        for key in ["read_at", "resets_at"] {
            if reading.get(key).is_some() {
                date(
                    string(reading, key).map_err(|_| invalid(&format!("{path}.{key}")))?,
                    &format!("{path}.{key}"),
                )?;
            }
        }
        if index >= readings.len() {
            if reading["limit"].as_f64().is_none()
                || (reading["used"].as_f64().is_none() && reading["remaining"].as_f64().is_none())
            {
                return Err(invalid("meter.admission.readings"));
            }
            if date(
                string(reading, "read_at")
                    .map_err(|_| invalid("meter.admission.readings.read_at"))?,
                "meter.admission.readings.read_at",
            )? > admitted_at.ok_or_else(|| invalid("meter.admission.time"))?
            {
                return Err(invalid("meter.admission.readings.read_at"));
            }
        }
    }
    Ok(())
}
pub(crate) fn request_record(conn: &Connection, args: &Value) -> Result<Value> {
    validate_request(args)?;
    let id = string(args, "request_id")?;
    let account = string(args, "account")?;
    if let Some((seq, original)) = event_for(conn, "request", "model.request", id)? {
        if original != *args {
            return Err(Error::new(
                "request_id_conflict",
                format!("request {id} is already recorded with a different body"),
            ));
        }
        return Ok(json!({"duplicate":true,"seq":seq,"budgets":budgets::get(conn,account)?}));
    }
    conn.execute(
        "INSERT INTO requests VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![
            id,
            string(args, "job_id")?,
            account,
            string(args, "route")?,
            string(args, "model")?,
            args["status"].as_i64(),
            args["refused"].as_str(),
            if args["usage"].is_null() {
                None
            } else {
                Some(args["usage"].to_string())
            },
            args["meter"].to_string(),
            date(string(args, "time")?, "time")?.to_rfc3339_opts(SecondsFormat::Millis, true)
        ],
    )?;
    let (seq, _) = append(conn, "request", id, "model.request", args)?;
    for reading in readings(&args["meter"])? {
        budgets::apply(conn, account, reading, string(args, "time")?)?;
    }
    Ok(json!({"duplicate":false,"seq":seq,"budgets":budgets::get(conn,account)?}))
}
pub(crate) fn events_since(conn: &Connection, args: &Value) -> Result<Value> {
    fields(args, &["after", "limit"])?;
    let after = match args.get("after") {
        None => 0,
        Some(v) => v
            .as_i64()
            .filter(|x| *x >= 0)
            .ok_or_else(|| invalid("after"))?,
    };
    let limit = page_limit(args)?;
    let events = rows(
        conn,
        "SELECT * FROM events WHERE seq>?1 ORDER BY seq LIMIT ?2",
        params![after, limit],
    )?;
    let last = events
        .last()
        .and_then(|v| v["seq"].as_i64())
        .unwrap_or(after);
    Ok(json!({"events":events,"last_seq":last}))
}

const MAX_TIMESTAMP_MS: i64 = 253_402_300_799_999; // 9999-12-31T23:59:59.999Z
const REQUEST_LIST_DEFAULT_LIMIT: i64 = 100;
const REQUEST_LIST_MAX_LIMIT: i64 = 500;
const REQUEST_LIST_MAX_EXCLUDE_PREFIXES: usize = 16;
const BUCKET_DEFAULT_SECS: i64 = 3600;
const BUCKET_MIN_SECS: i64 = 60;
const BUCKET_MAX_SECS: i64 = 86400;
const REQUEST_BUCKETS_MAX_GROUPS: usize = 10_000;

#[derive(serde::Deserialize)]
struct StoredUsage {
    #[serde(default)]
    normalized: NormalizedUsage,
}

#[derive(Default, serde::Deserialize)]
struct NormalizedUsage {
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
    output_tokens: Option<u64>,
    reasoning_tokens: Option<u64>,
}

#[derive(serde::Deserialize)]
struct StoredMeter {
    admission: Option<StoredAdmission>,
}

#[derive(serde::Deserialize)]
struct StoredAdmission {
    time: String,
}

fn parse_stored_usage(raw: Option<&str>) -> Result<Option<NormalizedUsage>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let parsed: StoredUsage =
        serde_json::from_str(raw).map_err(|e| Error::new("store_error", e.to_string()))?;
    Ok(Some(parsed.normalized))
}

fn parse_stored_began_ms(raw: &str) -> Result<Option<i64>> {
    let parsed: StoredMeter =
        serde_json::from_str(raw).map_err(|e| Error::new("store_error", e.to_string()))?;
    let Some(admission) = parsed.admission else {
        return Ok(None);
    };
    let dt = DateTime::parse_from_rfc3339(&admission.time)
        .map_err(|e| Error::new("store_error", format!("invalid stored admission time: {e}")))?;
    Ok(Some(dt.timestamp_millis()))
}

fn exclude_job_id_prefixes(args: &Value) -> Result<Vec<&str>> {
    let Some(value) = args.get("exclude_job_id_prefixes") else {
        return Ok(Vec::new());
    };
    let items = value
        .as_array()
        .filter(|arr| arr.len() <= REQUEST_LIST_MAX_EXCLUDE_PREFIXES)
        .ok_or_else(|| invalid("exclude_job_id_prefixes"))?;
    let mut prefixes = Vec::with_capacity(items.len());
    for item in items {
        let prefix = item
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("exclude_job_id_prefixes"))?;
        if !prefixes.contains(&prefix) {
            prefixes.push(prefix);
        }
    }
    Ok(prefixes)
}

fn request_list_where(
    since: Option<&str>,
    exclude_prefixes: &[&str],
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value as SqlValue;
    let mut clause = String::new();
    let mut params = Vec::new();
    let mut push_cond = |cond: &str| {
        clause.push_str(if clause.is_empty() {
            " WHERE "
        } else {
            " AND "
        });
        clause.push_str(cond);
    };
    if let Some(bound) = since {
        push_cond("time >= ?");
        params.push(SqlValue::Text(bound.to_owned()));
    }
    for prefix in exclude_prefixes {
        push_cond("substr(job_id, 1, ?) != ?");
        params.push(SqlValue::Integer(prefix.chars().count() as i64));
        params.push(SqlValue::Text((*prefix).to_owned()));
    }
    (clause, params)
}

fn since_ms_bound(args: &Value) -> Result<Option<String>> {
    let Some(value) = args.get("since_ms") else {
        return Ok(None);
    };
    let ms = value
        .as_i64()
        .filter(|ms| (0..=MAX_TIMESTAMP_MS).contains(ms))
        .ok_or_else(|| invalid("since_ms"))?;
    let dt = DateTime::<Utc>::from_timestamp_millis(ms).ok_or_else(|| invalid("since_ms"))?;
    Ok(Some(dt.to_rfc3339_opts(SecondsFormat::Millis, true)))
}

fn checked_sum(total: &mut u64, addend: Option<u64>, field: &str) -> Result<()> {
    if let Some(value) = addend {
        *total = total
            .checked_add(value)
            .ok_or_else(|| Error::new("cost_overflow", format!("bucket {field} exceeds u64")))?;
    }
    Ok(())
}

pub(crate) fn request_list(conn: &Connection, args: &Value) -> Result<Value> {
    fields(args, &["since_ms", "limit", "exclude_job_id_prefixes"])?;
    let since = since_ms_bound(args)?;
    let exclude_prefixes = exclude_job_id_prefixes(args)?;
    let limit = match args.get("limit") {
        None => REQUEST_LIST_DEFAULT_LIMIT,
        Some(v) => v
            .as_i64()
            .filter(|x| (0..=REQUEST_LIST_MAX_LIMIT).contains(x))
            .ok_or_else(|| invalid("limit"))?,
    };
    let (where_sql, mut query_params) = request_list_where(since.as_deref(), &exclude_prefixes);
    let count_sql = format!("SELECT COUNT(*) FROM requests{where_sql}");
    let total_raw: i64 = conn.query_row(
        &count_sql,
        rusqlite::params_from_iter(query_params.iter()),
        |row| row.get(0),
    )?;
    let total = u64::try_from(total_raw)
        .map_err(|_| Error::new("store_error", "negative request count"))?;
    let mut requests = Vec::new();
    if limit > 0 {
        let select_sql = format!(
            "SELECT request_id, job_id, account, route, model, status, refused, usage, meter, time \
             FROM requests{where_sql} ORDER BY time DESC, request_id DESC LIMIT ?"
        );
        query_params.push(rusqlite::types::Value::Integer(limit));
        let mut stmt = conn.prepare(&select_sql)?;
        let mut cursor = stmt.query(rusqlite::params_from_iter(query_params))?;
        while let Some(row) = cursor.next()? {
            let request_id: String = row.get(0)?;
            let job_id: String = row.get(1)?;
            let account: String = row.get(2)?;
            let route: String = row.get(3)?;
            let model: String = row.get(4)?;
            let status: i64 = row.get(5)?;
            let refused: Option<String> = row.get(6)?;
            let usage_raw: Option<String> = row.get(7)?;
            let meter_raw: String = row.get(8)?;
            let time: String = row.get(9)?;
            let dt = DateTime::parse_from_rfc3339(&time)
                .map_err(|e| Error::new("store_error", format!("invalid stored time: {e}")))?;
            let norm = parse_stored_usage(usage_raw.as_deref())?;
            let began_ms = parse_stored_began_ms(&meter_raw)?;
            requests.push(json!({
                "request_id": request_id,
                "job_id": job_id,
                "account": account,
                "route": route,
                "model": model,
                "status": status,
                "refused": refused,
                "time": time,
                "time_ms": dt.timestamp_millis(),
                "began_ms": began_ms,
                "input_tokens": norm.as_ref().and_then(|u| u.input_tokens),
                "cached_input_tokens": norm.as_ref().and_then(|u| u.cached_input_tokens),
                "cache_write_tokens": norm.as_ref().and_then(|u| u.cache_write_tokens),
                "output_tokens": norm.as_ref().and_then(|u| u.output_tokens),
                "reasoning_tokens": norm.as_ref().and_then(|u| u.reasoning_tokens),
            }));
        }
    }
    let truncated = total > requests.len() as u64;
    Ok(json!({
        "requests": requests,
        "total": total,
        "truncated": truncated,
    }))
}

#[derive(Default)]
struct RequestBucket {
    attempts: u64,
    errors: u64,
    measured: u64,
    input_tokens: u64,
    cached_input_tokens: u64,
    cache_write_tokens: u64,
    output_tokens: u64,
    reasoning_tokens: u64,
}

pub(crate) fn request_buckets(conn: &Connection, args: &Value) -> Result<Value> {
    fields(args, &["since_ms", "bucket_secs"])?;
    let bound = since_ms_bound(args)?.ok_or_else(|| invalid("since_ms"))?;
    let bucket_secs = match args.get("bucket_secs") {
        None => BUCKET_DEFAULT_SECS,
        Some(v) => v
            .as_i64()
            .filter(|x| (BUCKET_MIN_SECS..=BUCKET_MAX_SECS).contains(x))
            .ok_or_else(|| invalid("bucket_secs"))?,
    };
    let mut map: std::collections::BTreeMap<(i64, String, String, String, String), RequestBucket> =
        std::collections::BTreeMap::new();
    let mut stmt = conn.prepare(
        "SELECT time, account, route, model, job_id, status, refused, usage \
         FROM requests WHERE time >= ?1",
    )?;
    let mut cursor = stmt.query([bound.as_str()])?;
    while let Some(row) = cursor.next()? {
        let time: String = row.get(0)?;
        let account: String = row.get(1)?;
        let route: String = row.get(2)?;
        let model: String = row.get(3)?;
        let job_id: String = row.get(4)?;
        let status: i64 = row.get(5)?;
        let refused: Option<String> = row.get(6)?;
        let usage_raw: Option<String> = row.get(7)?;
        let dt = DateTime::parse_from_rfc3339(&time)
            .map_err(|e| Error::new("store_error", format!("invalid stored time: {e}")))?;
        let bucket_unix = dt.timestamp().div_euclid(bucket_secs) * bucket_secs;
        let norm = parse_stored_usage(usage_raw.as_deref())?;
        let key = (bucket_unix, account, route, model, job_id);
        let group_count = map.len();
        let entry = match map.entry(key) {
            std::collections::btree_map::Entry::Occupied(occ) => occ.into_mut(),
            std::collections::btree_map::Entry::Vacant(vac) => {
                if group_count >= REQUEST_BUCKETS_MAX_GROUPS {
                    return Err(Error::new(
                        "bucket_limit_exceeded",
                        format!(
                            "request.buckets exceeded maximum of {REQUEST_BUCKETS_MAX_GROUPS} groups; narrow since_ms or increase bucket_secs"
                        ),
                    ));
                }
                vac.insert(RequestBucket::default())
            }
        };
        entry.attempts += 1;
        if !(200..400).contains(&status) || refused.is_some() {
            entry.errors += 1;
        }
        if let Some(usage) = norm {
            entry.measured += 1;
            checked_sum(&mut entry.input_tokens, usage.input_tokens, "input_tokens")?;
            checked_sum(
                &mut entry.cached_input_tokens,
                usage.cached_input_tokens,
                "cached_input_tokens",
            )?;
            checked_sum(
                &mut entry.cache_write_tokens,
                usage.cache_write_tokens,
                "cache_write_tokens",
            )?;
            checked_sum(
                &mut entry.output_tokens,
                usage.output_tokens,
                "output_tokens",
            )?;
            checked_sum(
                &mut entry.reasoning_tokens,
                usage.reasoning_tokens,
                "reasoning_tokens",
            )?;
        }
    }
    let buckets = map
        .into_iter()
        .map(|((bucket_unix, account, route, model, job_id), acc)| {
            json!({
                "bucket_unix": bucket_unix,
                "account": account,
                "route": route,
                "model": model,
                "job_id": job_id,
                "attempts": acc.attempts,
                "errors": acc.errors,
                "measured": acc.measured,
                "input_tokens": acc.input_tokens,
                "cached_input_tokens": acc.cached_input_tokens,
                "cache_write_tokens": acc.cache_write_tokens,
                "output_tokens": acc.output_tokens,
                "reasoning_tokens": acc.reasoning_tokens,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({"buckets": buckets}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn job_list_seeks_to_the_cursor_instead_of_scanning_earlier_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let mut jobs = Vec::new();
        for index in 0..1000 {
            let line = json!({"call":"job.create","args":{"id":format!("job-{index:04}"),"kind":"review","product":"test"}}).to_string();
            let response: Value = serde_json::from_str(&dispatch(&mut store, &line)).unwrap();
            let mut job = response["ok"]["job"].clone();
            job.as_object_mut().unwrap().remove("cost");
            jobs.push(job);
        }
        let mut measurements = Vec::new();
        for (product, state) in [
            (None, None),
            (Some("test"), None),
            (None, Some("ready")),
            (Some("test"), Some("ready")),
        ] {
            let mut page_steps = Vec::new();
            for (after, start) in [(None, 0), (Some("job-0900"), 901)] {
                let limit = 10;
                let mut args = json!({"limit":limit});
                for (field, value) in [("product", product), ("state", state), ("after", after)] {
                    if let Some(value) = value {
                        args[field] = json!(value);
                    }
                }
                let line = json!({"call":"job.list","args":args}).to_string();
                let steps = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&steps);
                store
                    .conn
                    .progress_handler(
                        1,
                        Some(move || {
                            counter.fetch_add(1, Ordering::Relaxed);
                            false
                        }),
                    )
                    .unwrap();
                let response = dispatch(&mut store, &line);
                store
                    .conn
                    .progress_handler(0, None::<fn() -> bool>)
                    .unwrap();
                let steps = steps.load(Ordering::Relaxed);
                let response: Value = serde_json::from_str(&response).unwrap();
                assert_eq!(
                    response,
                    json!({"ok":{"jobs":jobs[start..start + limit],"next_after":jobs[start + limit - 1]["id"]}}),
                    "product={product:?} state={state:?} after={after:?}"
                );
                page_steps.push(steps);
            }
            measurements.push((product, state, page_steps));
        }
        for (product, state, page_steps) in measurements {
            // Equal-sized matching pages allow at most 2x the first page's work.
            // Scanning the 901 earlier jobs must exceed this cursor-seek bound.
            assert!(
                page_steps[1] <= 2 * page_steps[0],
                "product={product:?} state={state:?}: late page used {} SQLite VM steps, first page used {} (bound: 2x)",
                page_steps[1],
                page_steps[0]
            );
        }
    }

    #[test]
    fn request_buckets_enforces_group_limit() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        {
            let tx = store.conn.transaction().unwrap();
            let mut stmt = tx
                .prepare(
                    "INSERT INTO requests VALUES (?1,?2,'a','r','m',200,NULL,NULL,'{}','2026-11-02T10:00:00.000Z')",
                )
                .unwrap();
            for i in 0..10_000 {
                let id = format!("r{i}");
                stmt.execute(params![id, id]).unwrap();
            }
            drop(stmt);
            tx.commit().unwrap();
        }
        let query = json!({"call":"request.buckets","args":{"since_ms":0}}).to_string();
        let ok: Value = serde_json::from_str(&dispatch(&mut store, &query)).unwrap();
        assert_eq!(ok["ok"]["buckets"].as_array().unwrap().len(), 10_000);
        store
            .conn
            .execute(
                "INSERT INTO requests VALUES ('extra','extra','a','r','m',200,NULL,NULL,'{}','2026-11-02T10:00:00.000Z')",
                [],
            )
            .unwrap();
        let err: Value = serde_json::from_str(&dispatch(&mut store, &query)).unwrap();
        assert_eq!(err["error"]["reason"], "bucket_limit_exceeded");
    }
}
