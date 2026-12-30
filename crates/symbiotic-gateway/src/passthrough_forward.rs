//! One retry engine for HTTP failures, connection failures and interrupted items.
use super::*;
use model::CredentialScrubber;
use std::sync::atomic::Ordering;
use symbiotic_ai_runtime::model::item_stream::ChatCompletionsAdapter;

struct AttemptLog<'a> {
    route: &'a str,
    attempt: u32,
    new_session: bool,
    observed: Option<u16>,
}
impl AttemptLog<'_> {
    fn warn(
        &self,
        code: &str,
        class: ErrorClass,
        bytes_reached_caller: bool,
        action: &str,
        delay_ms: Option<u128>,
        provider_message: Option<&str>,
    ) {
        tracing::warn!(
            route = self.route,
            status = self.observed,
            code,
            ?class,
            attempt = self.attempt,
            new_session = self.new_session,
            bytes_reached_caller,
            action,
            delay_ms,
            provider_message,
            "upstream failure"
        );
    }
}

struct Failure {
    status: u16,
    code: String,
    class: ErrorClass,
    headers: HeaderMap,
    event: Option<Vec<u8>>,
    message: Option<String>,
    new_session: bool,
}
struct RetryFlags {
    started: bool,
    fallback_available: bool,
    proxy_connect_failure: bool,
}
impl Failure {
    fn proxy(response: Option<crate::cli::egress_bridge::ConnectFailure>) -> Self {
        let (class, retry_after) = match response {
            Some(response) if response.status == 429 => {
                (ErrorClass::Throttle, response.retry_after)
            }
            Some(response) if response.status == 503 => (ErrorClass::Server, response.retry_after),
            _ => (ErrorClass::Final, None),
        };
        let mut headers = HeaderMap::new();
        if let Some(retry_after) = retry_after {
            headers.insert("retry-after", retry_after);
        }
        Self {
            status: 502,
            code: "egress_proxy_unavailable".into(),
            class,
            headers,
            event: None,
            message: None,
            new_session: false,
        }
    }
    fn network(code: &str, headers: Option<&HeaderMap>) -> Self {
        Self {
            status: 502,
            code: code.into(),
            class: ResponsesAdapter::classify(None, code),
            headers: headers.cloned().unwrap_or_default(),
            event: None,
            message: None,
            new_session: false,
        }
    }
}

fn proxy_retry_rule(attempt: u32) -> RetryRule {
    RetryRule {
        action: if attempt >= 3 {
            RetryAction::Fail
        } else {
            RetryAction::RetrySame
        },
        max_attempts: Some(3),
        backoff: Default::default(),
    }
}

fn bounded_proxy_delay(delay: Duration) -> Duration {
    delay.min(Duration::from_secs(5))
}
enum AnswerOutcome {
    Complete,
    Terminated(&'static str),
    Failure(Failure),
}
// Request-scoped telemetry only; admission and health keep their existing state.
pub(super) struct RequestLog {
    total: Duration,
    cooldown: Duration,
    pub(super) route: Option<String>,
    pub(super) span: tracing::Span,
    started_at: Instant,
    pub(super) outcome: String,
    pub(super) status: Option<u16>,
    attempts: u32,
    pub(super) request_id: String,
    pub(super) account: String,
    pub(super) record_route: String,
    pub(super) model: String,
    pub(super) records: Option<Arc<crate::records::Records>>,
    pub(super) trace: Option<crate::trace_archive::HttpTraceCollector>,
    usage: Option<crate::records::Usage>,
    meter: crate::records::Meter,
    admission: Option<crate::records::Admission>,
    refused: Option<&'static str>,
    record_pending: bool,
    record_status: Option<u16>,
    record_attempt: u32,
    // Start of the wait in progress, so cancellation still counts it.
    waiting_since: Option<Instant>,
}
impl RequestLog {
    pub(super) fn new() -> Self {
        let log_id = format!("local-{}", uuid::Uuid::new_v4());
        Self {
            total: Duration::ZERO,
            cooldown: Duration::ZERO,
            route: None,
            // ERROR keeps correlation on warnings under a warn-only filter.
            span: tracing::error_span!("model_request", request_id = %log_id),
            request_id: log_id,
            record_route: String::new(),
            account: String::new(),
            model: String::new(),
            records: None,
            trace: None,
            usage: None,
            meter: Default::default(),
            admission: None,
            refused: None,
            record_pending: true,
            record_status: None,
            record_attempt: 1,
            started_at: Instant::now(),
            outcome: "cancelled".into(),
            status: None,
            attempts: 0,
            waiting_since: None,
        }
    }
    fn report_model(&mut self, value: &serde_json::Value, chat: bool) {
        let model = if chat {
            value.get("model")
        } else {
            value
                .pointer("/response/model")
                .or_else(|| value.get("model"))
        };
        if let Some(model) = model.and_then(serde_json::Value::as_str) {
            self.model = model.to_owned();
        }
    }
    fn json_usage(&mut self, value: &serde_json::Value, chat: bool) {
        let trace = if chat {
            ChatCompletionsAdapter::json_usage(value)
        } else {
            ResponsesAdapter::json_usage(value)
        };
        if let Some(usage) = trace
            .ok()
            .and_then(|trace| crate::records::Usage::new(&value["usage"], &trace))
        {
            self.usage = Some(usage);
        }
    }
    fn report_anthropic(&mut self, value: &serde_json::Value) {
        let (model, usage) = crate::stream::anthropic_json_observation(value);
        if let Some(model) = model {
            self.model = model;
        }
        if let Some(usage) = usage {
            self.usage = Some(usage);
        }
    }
    fn wait_started(&mut self) {
        self.waiting_since = Some(Instant::now());
    }
    fn waited(&mut self, route: &Route, reason: &'static str) {
        let elapsed = self
            .waiting_since
            .take()
            .map_or(Duration::ZERO, |since| since.elapsed());
        self.total += elapsed;
        if reason != "slot" {
            self.cooldown += elapsed;
        }
        let waited_ms = elapsed.as_millis() as u64;
        if waited_ms == 0 {
            tracing::debug!(route = route.config.name, reason, waited_ms, "queue wait");
        } else {
            tracing::info!(route = route.config.name, reason, waited_ms, "queue wait");
        }
    }
}
impl RequestLog {
    fn capture_response(&mut self, bytes: &[u8]) {
        if let Some(trace) = &mut self.trace {
            trace.push_response(bytes);
        }
    }
    fn capture_error(&mut self, bytes: &[u8]) {
        if let Some(trace) = &mut self.trace {
            trace.push_error(bytes);
        }
    }
    fn has_trace(&self) -> bool {
        self.trace.is_some()
    }
    fn has_trace_error(&self) -> bool {
        self.trace.as_ref().is_some_and(|t| t.has_error())
    }
    fn reset_trace_attempt(&mut self, began_ms: i64) {
        if let Some(trace) = &mut self.trace {
            trace.reset_for_attempt(began_ms);
        }
    }
    fn prepare_trace_attempt(&mut self, route: &Route, began_ms: i64, effective_body: &[u8]) {
        if let Some(trace) = &mut self.trace {
            trace.prepare_attempt(
                route.config.stream,
                route.config.method,
                began_ms,
                effective_body,
            );
        }
    }
    fn finish_record(&mut self) {
        if !std::mem::replace(&mut self.record_pending, false) {
            return;
        }
        let time = self
            .records
            .as_ref()
            .map_or_else(Utc::now, |records| (records.clock)());
        let request_id = if self.record_attempt == 1 {
            self.request_id.clone()
        } else {
            format!("{}.{}", self.request_id, self.record_attempt)
        };
        let job_id = self
            .request_id
            .rsplit_once('-')
            .map_or(self.request_id.as_str(), |(job, _)| job)
            .to_owned();
        let status = self
            .record_status
            .or_else(|| (self.attempts == 0).then_some(self.status).flatten())
            .unwrap_or(502);
        if let Some(trace) = &mut self.trace {
            trace.emit_attempt(
                request_id.clone(),
                job_id.clone(),
                self.record_route.clone(),
                self.account.clone(),
                self.model.clone(),
                status,
                self.outcome.clone(),
                time.timestamp_millis(),
            );
        }
        if let Some(records) = &self.records {
            let mut meter = std::mem::take(&mut self.meter);
            meter.admission = self.admission.take();
            if let Some(reading) = records.balance(&self.account) {
                meter.readings.push(reading);
            }
            let record = crate::records::RequestRecord {
                request_id: request_id.clone(),
                job_id,
                account: self.account.clone(),
                route: self.record_route.clone(),
                model: self.model.clone(),
                status,
                time,
                refused: self.refused,
                usage: self.usage.take(),
                meter,
            };
            if records.has_core() {
                match serde_json::to_string(&record) {
                    Ok(body) => records.outbox.insert(request_id, body),
                    Err(_) => tracing::error!(
                        code = "outbox_write_failed",
                        request_id = self.request_id,
                        "request record encoding failed"
                    ),
                }
            }
        }
    }
    fn prepare_record(&mut self, route: &Route, model: &str) {
        self.admission = None;
        if !self.record_pending {
            self.record_pending = true;
            self.record_status = None;
            self.refused = None;
            self.usage = None;
            self.meter = Default::default();
            self.outcome = "cancelled".into();
            self.record_attempt = self.attempts.saturating_add(1);
            let now_ms = self
                .records
                .as_ref()
                .map_or_else(Utc::now, |records| (records.clock)())
                .timestamp_millis();
            self.reset_trace_attempt(now_ms);
        }
        self.account = route.config.record_account();
        self.record_route = route.config.name.clone();
        self.model = model.to_owned();
    }
}
impl Drop for RequestLog {
    fn drop(&mut self) {
        self.finish_record();
        // Cancellation can drop the future outside Instrument's polling scope.
        self.span.in_scope(|| {
            tracing::info!(
                route = self.route,
                outcome = self.outcome,
                status = self.status,
                attempts = self.attempts,
                queue_waited_ms = (self.total
                    + self
                        .waiting_since
                        .map_or(Duration::ZERO, |since| since.elapsed()))
                .as_millis() as u64,
                elapsed_ms = self.started_at.elapsed().as_millis() as u64,
                "request completed"
            )
        });
    }
}
impl Passthrough {
    async fn pause(
        &self,
        route: &Route,
        id: Option<&str>,
        reason: &'static str,
        duration: Duration,
        wait: &mut RequestLog,
    ) -> Result<()> {
        let _entry = self.waiting(route, id, reason)?;
        wait.wait_started();
        tokio::time::sleep(duration).await;
        wait.waited(route, reason);
        Ok(())
    }
    async fn session_permit(
        &self,
        route: &Route,
        key: &Option<Vec<Option<Vec<u8>>>>,
        id: Option<&str>,
        wait: &mut RequestLog,
        release: &mut (dyn FnMut() + Send),
    ) -> Result<std::result::Result<Option<tokio::sync::OwnedSemaphorePermit>, DateTime<Utc>>> {
        let mut changes = route.retries.sessions.changes.subscribe();
        loop {
            if !route.is_new(key)? {
                return Ok(Ok(None));
            }
            let (until, probing) = {
                let s = route
                    .retries
                    .sessions
                    .state
                    .lock()
                    .map_err(|_| GatewayError::StateUnavailable)?;
                (s.until, s.probing)
            };
            let now = self.now();
            if let Some(until) = until.filter(|t| *t > now) {
                let remaining = (until - now)
                    .to_std()
                    .map_err(|_| GatewayError::StateUnavailable)?;
                let budget = route
                    .config
                    .max_queue_wait_seconds
                    .map(|s| Duration::from_secs(s).saturating_sub(wait.cooldown));
                if budget == Some(Duration::ZERO) {
                    return Ok(Err(until));
                }
                release();
                self.pause(
                    route,
                    id,
                    "new_session",
                    budget.map_or(remaining, |b| b.min(remaining)),
                    wait,
                )
                .await?;
                route.usable().await?;
                continue;
            }
            if !probing {
                return Ok(Ok(None));
            }
            release();
            let _entry = self.waiting(route, id, "new_session")?;
            wait.wait_started();
            let permit = tokio::select! {
                p=route.retries.sessions.probe.clone().acquire_owned()=>Some(p.map_err(|_|GatewayError::StateUnavailable)?),
                r=changes.changed()=>{r.map_err(|_|GatewayError::StateUnavailable)?;None},
            };
            wait.waited(route, "new_session");
            route.usable().await?;
            if let Some(permit) = permit {
                let s = route
                    .retries
                    .sessions
                    .state
                    .lock()
                    .map_err(|_| GatewayError::StateUnavailable)?;
                if s.until.is_none_or(|t| t <= self.now()) {
                    return Ok(Ok(Some(permit)));
                }
            }
        }
    }
    async fn cooldown(
        &self,
        route: &Route,
        id: Option<&str>,
        wait: &mut RequestLog,
    ) -> Result<Option<DateTime<Utc>>> {
        loop {
            let until = route
                .account
                .cooldown_until()
                .await
                .map_err(|_| GatewayError::StateUnavailable)?;
            let now = self.now();
            let Some(until) = until.filter(|t| *t > now) else {
                return Ok(None);
            };
            let remaining = (until - now)
                .to_std()
                .map_err(|_| GatewayError::StateUnavailable)?;
            let budget = route
                .config
                .max_queue_wait_seconds
                .map(|s| Duration::from_secs(s).saturating_sub(wait.cooldown));
            if budget == Some(Duration::ZERO) {
                return Ok(Some(until));
            }
            self.pause(
                route,
                id,
                "cooldown",
                budget.map_or(remaining, |b| b.min(remaining)),
                wait,
            )
            .await?;
            route.usable().await?;
        }
    }
    async fn local_error(
        &self,
        write: &mut (impl tokio::io::AsyncWrite + Unpin),
        started: bool,
        status: u16,
        code: &'static str,
        wait: &mut RequestLog,
        until: Option<DateTime<Utc>>,
    ) -> Result<()> {
        wait.outcome = code.into();
        if !wait.has_trace_error() {
            wait.capture_error(code.as_bytes());
        }
        if wait.record_pending && wait.attempts < wait.record_attempt {
            wait.record_status = Some(status);
        }
        if !started {
            wait.status = Some(status);
        }
        if started {
            chunk(
                write,
                format!("event: error\ndata: {{\"type\":\"error\",\"code\":\"{code}\"}}\n\n")
                    .as_bytes(),
            )
            .await?;
            return finish(write).await;
        }
        let mut headers = vec![(
            "x-symbiotic-queue-waited-ms".into(),
            wait.total.as_millis().to_string(),
        )];
        if let Some(until) = until {
            headers.push((
                "retry-after".into(),
                (until - self.now())
                    .to_std()
                    .unwrap_or_default()
                    .as_nanos()
                    .div_ceil(1_000_000_000)
                    .to_string(),
            ));
        }
        fixed(write, status, code, &headers).await
    }
    async fn retry_decision(
        &self,
        route: &Route,
        failure: &Failure,
        log: &AttemptLog<'_>,
        policy: &RetryPolicy,
        flags: RetryFlags,
    ) -> Result<RetryDecision> {
        let RetryFlags {
            started,
            fallback_available,
            proxy_connect_failure,
        } = flags;
        if contains_secret(failure.code.as_bytes(), &route.secrets().await) {
            return Err(GatewayError::InvalidProviderJson);
        }
        let class = if proxy_connect_failure {
            failure.class
        } else {
            route
                .config
                .error_classes
                .get(&failure.code)
                .copied()
                .unwrap_or(failure.class)
        };
        if class == ErrorClass::Throttle {
            route.retries.concurrency.outcome(true, &route.config)?;
        }
        let context = RetryContext {
            class,
            code: failure.code.clone(),
            attempt: log.attempt,
            bytes_reached_caller: started,
            route_name: route.config.name.clone(),
        };
        let proxy_retry = proxy_connect_failure;
        let mut rule = if proxy_retry {
            proxy_retry_rule(log.attempt)
        } else {
            retry_policy::decision(policy, self.retry_hook.as_ref(), &context)
        };
        // Chat Completions and Anthropic Messages have no replayable item identity. Even policy
        // hooks cannot resend or switch once any downstream bytes (including headers) escaped.
        if (started
            && matches!(
                route.config.stream,
                StreamDialect::OpenaiChatCompletions | StreamDialect::AnthropicMessages
            ))
            || (rule.action == RetryAction::Switch && !fallback_available)
        {
            rule.action = RetryAction::Fail;
        }
        let mut cur = route.retries.failures.load(Ordering::Acquire);
        while let Err(next) = route.retries.failures.compare_exchange_weak(
            cur,
            cur.saturating_add(1),
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            cur = next;
        }
        if rule.action != RetryAction::Fail {
            let mut health = route
                .health
                .lock()
                .map_err(|_| GatewayError::StateUnavailable)?;
            let n = health
                .retried_events
                .entry(failure.code.clone())
                .or_default();
            *n = n.checked_add(1).ok_or(GatewayError::StateUnavailable)?;
            self.changed.notify_one();
        }
        let delay = if rule.action == RetryAction::RetrySame {
            let count = route.retries.failures.load(Ordering::Acquire);
            let retry_after = (failure.headers.get_all("retry-after").iter().count() == 1)
                .then(|| failure.headers.get("retry-after"))
                .flatten()
                .and_then(|v| v.to_str().ok())
                .and_then(|v| retry::parse_retry_after(v, self.now().timestamp()).ok());
            let delay = match retry_after {
                Some(s) => Duration::from_secs(s),
                None => Duration::from_millis(
                    retry::delay_ms(
                        count,
                        rule.backoff
                            .base_delay_ms
                            .unwrap_or(route.account.retry_base_delay_ms()),
                        0,
                        0,
                    )
                    .map_err(|_| GatewayError::StateUnavailable)?,
                ),
            };
            Some(if proxy_retry {
                bounded_proxy_delay(delay)
            } else {
                delay
            })
        } else {
            None
        };
        // One journal line per retry decision, before the hold or cooldown is recorded.
        log.warn(
            &failure.code,
            class,
            started,
            match rule.action {
                RetryAction::RetrySame => "retry_same",
                RetryAction::Switch => "switch",
                RetryAction::Fail => "fail",
            },
            delay.map(|d| d.as_millis()),
            failure.message.as_deref(),
        );
        if let Some(delay) = delay {
            let until = self
                .now()
                .checked_add_signed(
                    chrono::Duration::from_std(delay)
                        .map_err(|_| GatewayError::StateUnavailable)?,
                )
                .ok_or(GatewayError::StateUnavailable)?;
            if failure.new_session {
                let _gate = route
                    .account
                    .send_gate()
                    .await
                    .map_err(|_| GatewayError::StateUnavailable)?;
                let mut hold = route
                    .retries
                    .sessions
                    .state
                    .lock()
                    .map_err(|_| GatewayError::StateUnavailable)?;
                hold.until = Some(hold.until.map_or(until, |t| t.max(until)));
                hold.probing = true;
                route.retries.sessions.changes.send_replace(());
                self.changed.notify_one();
            } else {
                route
                    .account
                    .note_cooldown(until)
                    .await
                    .map_err(|_| GatewayError::StateUnavailable)?;
            }
        }
        Ok(rule)
    }
    pub(super) async fn forward(
        &self,
        initial: &Route,
        request: &Request,
        original: Vec<u8>,
        write: &mut (impl tokio::io::AsyncWrite + Unpin),
        id: Option<&str>,
        wait: &mut RequestLog,
    ) -> Result<()> {
        let policy_name = request
            .headers
            .iter()
            .find(|(n, _)| n == "x-symbiotic-retry-policy")
            .map(|(_, v)| std::str::from_utf8(v));
        let named = match policy_name {
            Some(Ok(n)) => self.retry_policies.get(n),
            _ => None,
        };
        if policy_name.is_some() && named.is_none() {
            wait.outcome = "retry_policy_unknown".into();
            wait.status = Some(400);
            return fixed(write, 400, "retry_policy_unknown", &[]).await;
        }
        tracing::info!(route = initial.config.name, "request admitted");
        if let Some(ref archive) = self.trace_archive {
            wait.trace = Some(crate::trace_archive::HttpTraceCollector::new(
                Arc::clone(archive),
                initial.config.stream,
                initial.config.method,
                request.path.clone(),
                self.now().timestamp_millis(),
                &original,
            ));
        }
        let request_model = wait.model.clone();
        let mut route = initial;
        let mut fallback = initial.config.fallback_routes.iter();
        let mut started = false;
        let mut join = ItemJoin::new(route.config.max_held_event_bytes);
        let mut body = bytes::Bytes::from(original.clone());
        let mut slot = None;
        let mut concurrency = None;
        let mut authentication: Option<(HeaderMap, Option<LoginRequest>)> = None;
        loop {
            wait.prepare_record(route, &request_model);
            if route.config.has_body_policy() && body.len() > route.config.max_request_bytes {
                wait.refused = Some("request_too_large");
                return self
                    .local_error(write, started, 413, "request_too_large", wait, None)
                    .await;
            }
            if route.account.is_cooldown_write_failed() {
                wait.refused = Some("cooldown_persist_failed");
                return self
                    .local_error(write, started, 503, "cooldown_persist_failed", wait, None)
                    .await;
            }
            if self
                .records
                .closed(&wait.account, self.usage_reader(route))
                .await?
            {
                wait.refused = Some("quota_exhausted");
                return self
                    .local_error(write, started, 402, "quota_exhausted", wait, None)
                    .await;
            }
            if route.usable().await.is_err() {
                return self
                    .local_error(write, started, 503, "credential_unavailable", wait, None)
                    .await;
            }
            let key = route.session_key(request);
            // A new session gives back its runtime slot and adaptive permit together, and
            // only when it actually waits for a hold or the probe. Sessions already admitted
            // keep moving during the hold, a probe holder never waits for permits held by a
            // request that waits for that probe, and pacing or ordinary retries keep both.
            let mut release = || {
                slot = None;
                concurrency = None;
            };
            let mut session = match self
                .session_permit(route, &key, id, wait, &mut release)
                .await
            {
                Ok(Ok(p)) => p,
                Ok(Err(until)) => {
                    return self
                        .local_error(write, started, 429, "rate_limited", wait, Some(until))
                        .await;
                }
                Err(GatewayError::CredentialUnavailable) => {
                    return self
                        .local_error(write, started, 503, "credential_unavailable", wait, None)
                        .await;
                }
                Err(error) => return Err(error),
            };
            if concurrency.is_none() {
                let _entry = self.waiting(route, id, "slot")?;
                wait.wait_started();
                concurrency = Some(route.retries.concurrency.acquire().await?);
                wait.waited(route, "slot");
            }
            if slot.is_none() {
                let _entry = self.waiting(route, id, "slot")?;
                wait.wait_started();
                slot = Some(
                    route
                        .account
                        .acquire()
                        .await
                        .map_err(|_| GatewayError::StateUnavailable)?,
                );
                wait.waited(route, "slot");
            }
            let cooldown = match self.cooldown(route, id, wait).await {
                Ok(c) => c,
                Err(GatewayError::CredentialUnavailable) => {
                    return self
                        .local_error(write, started, 503, "credential_unavailable", wait, None)
                        .await;
                }
                Err(GatewayError::StateUnavailable) if route.account.is_cooldown_write_failed() => {
                    wait.refused = Some("cooldown_persist_failed");
                    return self
                        .local_error(write, started, 503, "cooldown_persist_failed", wait, None)
                        .await;
                }
                Err(error) => return Err(error),
            };
            if route.usable().await.is_err() {
                return self
                    .local_error(write, started, 503, "credential_unavailable", wait, None)
                    .await;
            }
            if route.account.is_cooldown_write_failed() {
                wait.refused = Some("cooldown_persist_failed");
                return self
                    .local_error(write, started, 503, "cooldown_persist_failed", wait, None)
                    .await;
            }
            if let Some(until) = cooldown {
                return self
                    .local_error(write, started, 429, "rate_limited", wait, Some(until))
                    .await;
            }
            if authentication.is_none() {
                authentication = match route.headers().await {
                    Ok(a) => Some(a),
                    Err(_) => {
                        return self
                            .local_error(write, started, 503, "credential_unavailable", wait, None)
                            .await;
                    }
                };
            }
            if let (Credential::Login(login), Some((injected, Some(login_request)))) =
                (&route.credential, authentication.as_mut())
            {
                if login.refresh_request(login_request).await.is_err() {
                    return self
                        .local_error(write, started, 503, "credential_unavailable", wait, None)
                        .await;
                }
                *injected = login_request.headers().clone();
            }
            let mut headers = authentication
                .as_ref()
                .ok_or(GatewayError::StateUnavailable)?
                .0
                .clone();
            let connection_headers: HashSet<_> = request
                .headers
                .iter()
                .filter(|(n, _)| n == "connection")
                .flat_map(|(_, v)| v.split(|b| *b == b','))
                .filter_map(|v| {
                    std::str::from_utf8(trim_ows(v))
                        .ok()
                        .map(str::to_ascii_lowercase)
                })
                .collect();
            for (name, value) in &request.headers {
                if !forbidden_header(name)
                    && !connection_headers.contains(name)
                    && super::forward_header_allowed(&route.config.forward_headers, name)
                    && printable(value, 8192)
                {
                    headers.insert(
                        HeaderName::from_bytes(name.as_bytes())
                            .map_err(|_| GatewayError::InvalidRequest)?,
                        HeaderValue::from_bytes(value).map_err(|_| GatewayError::InvalidRequest)?,
                    );
                }
            }
            headers.insert("accept-encoding", HeaderValue::from_static("identity"));
            let query = super::split_request_target(&request.path).and_then(|(_, q)| q);
            let destination_with_query =
                query.map(|query| format!("{}?{query}", route.config.destination));
            let destination = destination_with_query
                .as_deref()
                .unwrap_or(&route.config.destination);
            #[cfg(test)]
            let wire_url = self.wire_base.as_ref().map(|base| {
                let parsed = reqwest::Url::parse(destination).expect("validated URL");
                match parsed.query() {
                    Some(q) => format!("{base}{}?{q}", parsed.path()),
                    None => format!("{base}{}", parsed.path()),
                }
            });
            #[cfg(test)]
            let destination = wire_url.as_deref().unwrap_or(destination);
            let grant = match route.account.request_admission().await {
                Ok(model::ModelRequestAdmission::Cooldown) => continue,
                Ok(model::ModelRequestAdmission::Wait(d)) => {
                    self.pause(route, id, "slot", d, wait).await?;
                    continue;
                }
                Ok(model::ModelRequestAdmission::Ready(g)) => g,
                Err(_) if route.account.is_cooldown_write_failed() => {
                    wait.refused = Some("cooldown_persist_failed");
                    return self
                        .local_error(write, started, 503, "cooldown_persist_failed", wait, None)
                        .await;
                }
                Err(_) => return Err(GatewayError::StateUnavailable),
            };
            if route.usable().await.is_err() {
                drop(grant);
                return self
                    .local_error(write, started, 503, "credential_unavailable", wait, None)
                    .await;
            }
            let transport = async {
                let request = route
                    .client
                    .request(
                        match route.config.method {
                            PassthroughMethod::Get => reqwest::Method::GET,
                            PassthroughMethod::Post => reqwest::Method::POST,
                        },
                        destination,
                    )
                    .headers(headers)
                    .body(body.clone())
                    .build()
                    .map_err(|_| GatewayError::InvalidRequest)?;
                Ok::<_, GatewayError>(route.client.execute(request).await)
            };
            let mut was_new = false;
            let mut quota_refused = false;
            wait.model = request_model.clone();
            wait.prepare_trace_attempt(route, self.now().timestamp_millis(), &body);
            let queue_waited_ms = wait.total.as_millis() as u64;
            let next_attempt = wait.attempts.saturating_add(1);
            let sent = grant
                .start_checked(
                    || {
                        wait.admission = self.records.admission(&wait.account).map_err(|_| {
                            model::ModelError::Queue(model::DiagnosticCode::QueueFailure)
                        })?;
                        if wait.admission.is_none() {
                            quota_refused = true;
                            return Ok(None);
                        }
                        let hold = route.retries.sessions.state.lock().map_err(|_| {
                            model::ModelError::Queue(model::DiagnosticCode::QueueFailure)
                        })?;
                        let new = route.is_new(&key).map_err(|_| {
                            model::ModelError::Queue(model::DiagnosticCode::QueueFailure)
                        })?;
                        if new
                            && (hold.until.is_some_and(|t| t > self.now())
                                || (hold.probing && session.is_none()))
                        {
                            Ok(None)
                        } else {
                            was_new = new;
                            // Counted and logged inside the check, which runs just before the
                            // transport starts, so a cancelled send still counts.
                            wait.attempts = next_attempt;
                            tracing::info!(
                                route = route.config.name,
                                attempt = next_attempt,
                                new_session = new,
                                queue_waited_ms,
                                "request sent"
                            );
                            Ok(Some(hold))
                        }
                    },
                    transport,
                )
                .await;
            let sent = match sent {
                Ok(sent) => sent,
                Err(_) => return Err(GatewayError::StateUnavailable),
            };
            let Some(sent) = sent else {
                if quota_refused
                    && self
                        .records
                        .closed(&wait.account, self.usage_reader(route))
                        .await?
                {
                    wait.refused = Some("quota_exhausted");
                    return self
                        .local_error(write, started, 402, "quota_exhausted", wait, None)
                        .await;
                }
                slot = None;
                continue;
            };
            let sent = sent?;
            let attempt = next_attempt;
            let proxy_connect_failure = sent
                .as_ref()
                .err()
                .and_then(UnixConnectError::proxy_failure)
                .is_some();
            let transport_code = sent.as_ref().err().map(|_| {
                if proxy_connect_failure {
                    "egress_proxy_unavailable"
                } else {
                    "network"
                }
            });
            tracing::info!(
                route = route.config.name,
                attempt,
                status = sent.as_ref().ok().map(|r| r.status().as_u16()),
                code = transport_code,
                "upstream status"
            );
            let log = AttemptLog {
                route: &route.config.name,
                attempt,
                new_session: was_new,
                observed: sent.as_ref().ok().map(|r| r.status().as_u16()),
            };
            let failure = match sent {
                Err(error) if proxy_connect_failure => {
                    Failure::proxy(error.proxy_failure().flatten().cloned())
                }
                Err(_) => Failure::network("network", None),
                Ok(mut response) => {
                    wait.record_status = Some(response.status().as_u16());
                    let observed_at = self.now();
                    wait.meter = crate::records::Meter::headers(response.headers(), observed_at);
                    self.observed_headers(route, response.headers()).await?;
                    self.records
                        .observe(&wait.account, &wait.meter.readings, observed_at);
                    let status = response.status().as_u16();
                    if status == 402 {
                        route.balance_refresh.notify_one();
                    }
                    let response_headers = response.headers().clone();
                    if (200..300).contains(&status) {
                        if let Some(key) = &key {
                            route
                                .seen
                                .lock()
                                .map_err(|_| GatewayError::StateUnavailable)?
                                .insert(key.clone());
                        }
                        if was_new {
                            let mut hold = route
                                .retries
                                .sessions
                                .state
                                .lock()
                                .map_err(|_| GatewayError::StateUnavailable)?;
                            if session.is_some() && hold.until.is_none_or(|t| t <= self.now()) {
                                hold.until = None;
                                hold.probing = false;
                                route.retries.sessions.changes.send_replace(());
                                self.changed.notify_one();
                            }
                        }
                        drop(session.take());
                        match self
                            .answer(route, &mut response, write, &mut started, &mut join, wait)
                            .await?
                        {
                            AnswerOutcome::Complete => {
                                wait.outcome = "complete".into();
                                wait.finish_record();
                                finish(write).await?;
                                route.retries.failures.store(0, Ordering::Release);
                                route.retries.concurrency.outcome(false, &route.config)?;
                                return Ok(());
                            }
                            AnswerOutcome::Terminated(code) => {
                                log.warn(code, ErrorClass::Final, started, "fail", None, None);
                                return self
                                    .local_error(write, started, 502, code, wait, None)
                                    .await;
                            }
                            AnswerOutcome::Failure(f) => f,
                        }
                    } else {
                        let secrets = route.secrets().await;
                        let body = error_body(
                            &mut response,
                            route.config.max_response_bytes,
                            wait,
                            wait.has_trace().then_some(secrets.as_slice()),
                        )
                        .await;
                        let value = body
                            .as_ref()
                            .ok()
                            .and_then(|bytes| {
                                serde_json::from_slice::<serde_json::Value>(bytes).ok()
                            })
                            .unwrap_or(serde_json::Value::Null);
                        let chat = route.config.stream == StreamDialect::OpenaiChatCompletions;
                        if route.config.stream == StreamDialect::AnthropicMessages {
                            wait.report_anthropic(&value);
                        } else {
                            wait.report_model(&value, chat);
                            wait.json_usage(&value, chat);
                        }
                        if status == 401 && matches!(route.credential, Credential::Static(_)) {
                            log.warn(
                                "upstream_status",
                                ErrorClass::Final,
                                started,
                                "fail",
                                None,
                                None,
                            );
                            return self
                                .local_error(write, false, 401, "upstream_status", wait, None)
                                .await;
                        }
                        if status == 401
                            && let (Credential::Login(login), Some((injected, Some(login_request)))) =
                                (&route.credential, authentication.as_mut())
                        {
                            let renewed = login_request.retried();
                            if login.after_unauthorized(login_request).await.is_ok() {
                                log.warn(
                                    "upstream_status",
                                    ErrorClass::Final,
                                    started,
                                    "renew",
                                    None,
                                    None,
                                );
                                *injected = login_request.headers().clone();
                                wait.outcome = "upstream_status".into();
                                wait.finish_record();
                                continue;
                            }
                            if !renewed {
                                log.warn(
                                    "credential_unavailable",
                                    ErrorClass::Final,
                                    started,
                                    "fail",
                                    None,
                                    None,
                                );
                                return self
                                    .local_error(
                                        write,
                                        started,
                                        503,
                                        "credential_unavailable",
                                        wait,
                                        None,
                                    )
                                    .await;
                            }
                        }
                        match body {
                            Ok(bytes) => {
                                let message = failure_message(&value, &secrets)?;
                                let (mut code, mut class) =
                                    ResponsesAdapter::http_failure(status, &bytes);
                                if let Some(extended) = route.error_code(&value, false) {
                                    code = extended.to_owned();
                                    class = ResponsesAdapter::classify(Some(status), &code);
                                }
                                if status == 402
                                    && message.as_deref().is_some_and(|m| {
                                        m.to_ascii_lowercase().contains("insufficient balance")
                                    })
                                {
                                    code = model::DiagnosticCode::ProviderBalanceExhausted
                                        .code()
                                        .into();
                                    class = ErrorClass::Final;
                                }
                                wait.outcome = code.clone();
                                Failure {
                                    status,
                                    class,
                                    code,
                                    headers: response_headers,
                                    event: None,
                                    message,
                                    new_session: status == 429 && was_new,
                                }
                            }
                            Err(GatewayError::LimitExceeded) => {
                                log.warn(
                                    "response_too_large",
                                    ErrorClass::Final,
                                    started,
                                    "fail",
                                    None,
                                    None,
                                );
                                return self
                                    .local_error(
                                        write,
                                        started,
                                        502,
                                        "response_too_large",
                                        wait,
                                        None,
                                    )
                                    .await;
                            }
                            Err(_) => Failure::network("network", Some(&response_headers)),
                        }
                    }
                }
            };
            wait.outcome = failure.code.clone();
            if wait.has_trace()
                && let Some(ref event_bytes) = failure.event
                && !wait.has_trace_error()
                && let Ok(scrubbed) = scrub_failure(event_bytes, &route.secrets().await)
            {
                wait.capture_error(&scrubbed);
            }
            wait.finish_record();
            if proxy_connect_failure && failure.class == ErrorClass::Final {
                log.warn(
                    &failure.code,
                    ErrorClass::Final,
                    started,
                    "fail",
                    None,
                    None,
                );
                drop(session);
                return self
                    .local_error(
                        write,
                        started,
                        failure.status,
                        "egress_proxy_unavailable",
                        wait,
                        None,
                    )
                    .await;
            }
            let mut policy = route.config.retry_policy.clone();
            if let Some(named) = named {
                policy.extend(named.clone());
            }
            let decision = if failure.code == model::DiagnosticCode::ProviderBalanceExhausted.code()
            {
                log.warn(
                    &failure.code,
                    ErrorClass::Final,
                    started,
                    "fail",
                    None,
                    failure.message.as_deref(),
                );
                RetryDecision {
                    action: RetryAction::Fail,
                    max_attempts: None,
                    backoff: Default::default(),
                }
            } else {
                self.retry_decision(
                    route,
                    &failure,
                    &log,
                    &policy,
                    RetryFlags {
                        started,
                        fallback_available: fallback.len() != 0,
                        proxy_connect_failure,
                    },
                )
                .await?
            };
            // Keep the single probe until its outcome has recorded the shared hold.
            drop(session);
            if proxy_connect_failure && decision.action == RetryAction::Fail {
                return self
                    .local_error(
                        write,
                        started,
                        failure.status,
                        "egress_proxy_unavailable",
                        wait,
                        None,
                    )
                    .await;
            }
            let complete = join
                .discard_partial()
                .map_err(|_| GatewayError::InvalidProviderJson)?;
            if !complete.is_empty() {
                if !started {
                    let mut headers =
                        returned(&route.config, &failure.headers, &route.secrets().await, 200);
                    headers.push((
                        "x-symbiotic-queue-waited-ms".into(),
                        wait.total.as_millis().to_string(),
                    ));
                    wait.status = Some(200);
                    head(write, 200, "text/event-stream", &headers).await?;
                    started = true;
                }
                chunk(write, &complete).await?;
            }
            match decision.action {
                RetryAction::Fail => {
                    if let Some(bytes) = failure.event {
                        let secrets = route.secrets().await;
                        if !started {
                            let mut headers =
                                returned(&route.config, &failure.headers, &secrets, 200);
                            headers.push((
                                "x-symbiotic-queue-waited-ms".into(),
                                wait.total.as_millis().to_string(),
                            ));
                            wait.status = Some(200);
                            head(write, 200, "text/event-stream", &headers).await?;
                        }
                        wait.outcome = failure.code.clone();
                        chunk(write, &scrub_failure(&bytes, &secrets)?).await?;
                        return finish(write).await;
                    }
                    if !started {
                        let secrets = route.secrets().await;
                        let mut h =
                            returned(&route.config, &failure.headers, &secrets, failure.status);
                        h.push((
                            "x-symbiotic-queue-waited-ms".into(),
                            wait.total.as_millis().to_string(),
                        ));
                        let code = if failure.code
                            == model::DiagnosticCode::ProviderBalanceExhausted.code()
                        {
                            failure.code.as_str()
                        } else {
                            "upstream_status"
                        };
                        wait.outcome = code.into();
                        wait.status = Some(failure.status);
                        return fixed(write, failure.status, code, &h).await;
                    }
                    return self
                        .local_error(
                            write,
                            started,
                            failure.status,
                            "upstream_disconnect",
                            wait,
                            None,
                        )
                        .await;
                }
                RetryAction::Switch => {
                    let Some(name) = fallback.next() else {
                        return self
                            .local_error(
                                write,
                                started,
                                failure.status,
                                "upstream_status",
                                wait,
                                None,
                            )
                            .await;
                    };
                    route = self
                        .routes
                        .iter()
                        .find(|r| &r.config.name == name)
                        .ok_or(GatewayError::InvalidRequest)?;
                    wait.route = Some(route.config.name.clone());
                    slot = None;
                    authentication = None;
                    concurrency = None;
                }
                RetryAction::RetrySame => {}
            }
            if failure.new_session {
                slot = None;
            }
            if join.has_completed_items() {
                body = join
                    .continuation(&original)
                    .map_err(|_| GatewayError::InvalidProviderJson)?
                    .into();
            }
            join.next_attempt();
        }
    }
    async fn answer(
        &self,
        route: &Route,
        response: &mut RouteResponse,
        write: &mut (impl tokio::io::AsyncWrite + Unpin),
        started: &mut bool,
        join: &mut ItemJoin,
        wait: &mut RequestLog,
    ) -> Result<AnswerOutcome> {
        let encoding = response.headers().get("content-encoding");
        let raw = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let kind = raw.split(';').next().unwrap_or("").trim();
        let kind = if response.headers().get("content-type").is_none()
            && matches!(
                &route.config.secret,
                SecretSource::LoginFile {
                    family: LoginFamily::ChatgptCodex,
                    ..
                }
            ) {
            "text/event-stream"
        } else {
            kind
        };
        if encoding.is_some_and(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
            || response.headers().get_all("content-type").iter().count() > 1
            || response
                .headers()
                .get_all("content-encoding")
                .iter()
                .count()
                > 1
            || !matches!(kind, "text/event-stream" | "application/json")
            || (*started && kind != "text/event-stream")
        {
            return Ok(AnswerOutcome::Terminated("invalid_provider_response"));
        }
        let kind = kind.to_owned();
        let chat = route.config.stream == StreamDialect::OpenaiChatCompletions;
        let anthropic = route.config.stream == StreamDialect::AnthropicMessages;
        if route.config.method == PassthroughMethod::Get && kind != "application/json" {
            return Ok(AnswerOutcome::Terminated("invalid_provider_response"));
        }
        let mut scrubber = if chat || anthropic || route.config.method == PassthroughMethod::Get {
            Some(
                CredentialScrubber::new(&route.secrets().await)
                    .map_err(|_| GatewayError::InvalidProviderJson)?,
            )
        } else {
            None
        };
        // Dedicated read-only scrubber for trace capture: tees every received provider chunk
        // immediately on arrival before JSON buffering or ItemJoin holding can discard/defer bytes.
        let mut trace_scrubber = if wait.trace.is_some() {
            Some(
                CredentialScrubber::new(&route.secrets().await)
                    .map_err(|_| GatewayError::InvalidProviderJson)?,
            )
        } else {
            None
        };
        let mut adapter = ResponsesAdapter::default();
        let mut chat_adapter = ChatCompletionsAdapter::default();
        let mut anthropic_observer =
            crate::stream::AnthropicObserver::new(route.config.max_held_event_bytes);
        let mut received = 0usize;
        let mut json = Vec::new();
        let mut failure: Option<Failure> = None;
        loop {
            let next = match response.chunk().await {
                Ok(c) => c,
                Err(_) => {
                    return Ok(AnswerOutcome::Failure(failure.unwrap_or_else(|| {
                        Failure::network("upstream_disconnect", Some(response.headers()))
                    })));
                }
            };
            let Some(bytes) = next else {
                if let Some(ts) = &mut trace_scrubber {
                    let tail = ts.finish();
                    if !tail.is_empty() {
                        wait.capture_response(&tail);
                    }
                }
                if kind == "application/json" {
                    if anthropic && route.config.method == PassthroughMethod::Post {
                        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&json) {
                            wait.report_anthropic(&value);
                        }
                    } else if chat && route.config.method == PassthroughMethod::Post {
                        let event = match ChatCompletionsAdapter::json(&json) {
                            Ok(event) => event,
                            Err(_) => {
                                return Ok(AnswerOutcome::Terminated("invalid_provider_json"));
                            }
                        };
                        wait.report_model(&event.record().value, true);
                        match event {
                            ItemEvent::Usage {
                                record,
                                usage: reported,
                                ..
                            } => {
                                wait.usage =
                                    crate::records::Usage::new(&record.value["usage"], &reported);
                            }
                            ItemEvent::Error {
                                record, code, kind, ..
                            } => {
                                wait.json_usage(&record.value, true);
                                let secrets = route.secrets().await;
                                if let Ok(scrubbed) = scrub_failure(&json, &secrets) {
                                    wait.capture_error(&scrubbed);
                                }
                                return Ok(AnswerOutcome::Failure(Failure {
                                    status: 502,
                                    code,
                                    class: kind,
                                    headers: response.headers().clone(),
                                    event: None,
                                    message: failure_message(
                                        &serde_json::from_slice(&json)
                                            .map_err(|_| GatewayError::InvalidProviderJson)?,
                                        &secrets,
                                    )?,
                                    new_session: false,
                                }));
                            }
                            _ => return Ok(AnswerOutcome::Terminated("invalid_provider_json")),
                        }
                    } else {
                        let value: serde_json::Value = match serde_json::from_slice(&json) {
                            Ok(value) => value,
                            Err(_) => {
                                return Ok(AnswerOutcome::Terminated("invalid_provider_json"));
                            }
                        };
                        wait.report_model(&value, false);
                        // Recording never fails a call: unreadable usage is recorded as absent.
                        if route.config.method == PassthroughMethod::Post {
                            wait.usage =
                                ResponsesAdapter::json_usage(&value).ok().and_then(|trace| {
                                    crate::records::Usage::new(&value["usage"], &trace)
                                });
                        }
                    }
                    if let Some(scrubber) = &mut scrubber {
                        let mut clean = scrubber.feed(&json);
                        clean.extend(scrubber.finish());
                        json = clean;
                    }
                    if !*started {
                        self.answer_head(route, response, write, &kind, wait)
                            .await?;
                        *started = true;
                    }
                    chunk(write, &json).await?;
                    return Ok(AnswerOutcome::Complete);
                }
                if anthropic && received > 0 {
                    anthropic_observer.finish();
                    if let Some(model) = anthropic_observer.model() {
                        wait.model = model.to_owned();
                    }
                    if let Some(usage) = anthropic_observer.usage() {
                        wait.usage = Some(usage);
                    }
                    if let Some(scrubber) = &mut scrubber {
                        let tail = scrubber.finish();
                        if !tail.is_empty() {
                            if !*started {
                                self.answer_head(route, response, write, &kind, wait)
                                    .await?;
                                *started = true;
                            }
                            chunk(write, &tail).await?;
                        }
                    }
                    if !*started {
                        self.answer_head(route, response, write, &kind, wait)
                            .await?;
                        *started = true;
                    }
                    return Ok(AnswerOutcome::Complete);
                }
                return Ok(AnswerOutcome::Failure(failure.unwrap_or_else(|| {
                    Failure::network("upstream_disconnect", Some(response.headers()))
                })));
            };
            received = received.saturating_add(bytes.len());
            if received > route.config.max_response_bytes {
                return Ok(AnswerOutcome::Terminated("response_too_large"));
            }
            if let Some(ts) = &mut trace_scrubber {
                let clean = ts.feed(&bytes);
                if !clean.is_empty() {
                    wait.capture_response(&clean);
                }
            }
            if kind == "application/json" {
                json.extend_from_slice(&bytes);
                continue;
            }
            if anthropic {
                anthropic_observer.feed(&bytes);
                if let Some(model) = anthropic_observer.model() {
                    wait.model = model.to_owned();
                }
                if let Some(usage) = anthropic_observer.usage() {
                    wait.usage = Some(usage);
                }
                let clean = if let Some(scrubber) = &mut scrubber {
                    scrubber.feed(&bytes)
                } else {
                    bytes.to_vec()
                };
                if !clean.is_empty() {
                    if !*started {
                        self.answer_head(route, response, write, &kind, wait)
                            .await?;
                        *started = true;
                    }
                    chunk(write, &clean).await?;
                }
                continue;
            }
            let decoded = if chat {
                chat_adapter.feed(&bytes, route.config.max_held_event_bytes)
            } else {
                adapter.feed(&bytes, route.config.max_held_event_bytes)
            };
            let events = match decoded {
                Ok(e) => e,
                Err(error) => {
                    let error = crate::stream::StreamError::from(error);
                    return Ok(AnswerOutcome::Terminated(error.0));
                }
            };
            for event in events {
                wait.report_model(&event.record().value, chat);
                if let ItemEvent::Usage {
                    record,
                    usage: trace,
                    ..
                } = &event
                {
                    let raw = if chat {
                        &record.value["usage"]
                    } else {
                        &record.value["response"]["usage"]
                    };
                    if let Some(reported) = crate::records::Usage::new(raw, trace) {
                        wait.usage = Some(reported);
                    }
                }
                if let ItemEvent::Error { code, kind, .. } = &event {
                    if chat {
                        wait.json_usage(&event.record().value, true);
                    } else {
                        let trace = ResponsesAdapter::event_usage(&event)
                            .map_err(|_| GatewayError::InvalidProviderJson)?;
                        if let Some(usage) = crate::records::Usage::new(
                            &event.record().value["response"]["usage"],
                            &trace,
                        ) {
                            wait.usage = Some(usage);
                        }
                        join.add_usage(&trace)
                            .map_err(|_| GatewayError::InvalidProviderJson)?;
                    }
                    let terminal = chat
                        || matches!(
                            event.record().value["type"].as_str(),
                            Some("response.failed" | "response.incomplete")
                        );
                    let previous = failure.take();
                    let message = failure_message(&event.record().value, &route.secrets().await)?
                        .or_else(|| previous.as_ref().and_then(|f| f.message.clone()));
                    let mut wire = previous.and_then(|f| f.event).unwrap_or_default();
                    if let Some(scrubber) = &mut scrubber {
                        wire.extend(scrubber.finish());
                    }
                    wire.extend_from_slice(event.record().wire());
                    if wire.len() > route.config.max_held_event_bytes {
                        return Ok(AnswerOutcome::Terminated("max_held_event_bytes"));
                    }
                    let extended = route.error_code(&event.record().value, true);
                    let next_failure = Failure {
                        status: 502,
                        code: extended.unwrap_or(code).to_owned(),
                        class: extended
                            .map_or(*kind, |code| ResponsesAdapter::classify(None, code)),
                        headers: response.headers().clone(),
                        event: Some(wire),
                        message,
                        new_session: false,
                    };
                    if terminal {
                        if wait.trace.is_some()
                            && let Ok(scrubbed) = scrub_failure(
                                next_failure.event.as_deref().unwrap_or(&[]),
                                &route.secrets().await,
                            )
                        {
                            wait.capture_error(&scrubbed);
                        }
                        wait.outcome = next_failure.code.clone();
                        return Ok(AnswerOutcome::Failure(next_failure));
                    }
                    failure = Some(next_failure);
                    continue;
                }
                if let Some(failure) = &mut failure {
                    let wire = failure
                        .event
                        .as_mut()
                        .ok_or(GatewayError::StateUnavailable)?;
                    wire.extend_from_slice(event.record().wire());
                    if wire.len() > route.config.max_held_event_bytes {
                        return Ok(AnswerOutcome::Terminated("max_held_event_bytes"));
                    }
                    continue;
                }
                let completed = matches!(
                    event,
                    ItemEvent::Usage {
                        completed: true,
                        ..
                    }
                );
                let mut clean = if chat {
                    event.record().wire().to_vec()
                } else {
                    match join.accept(event) {
                        Ok(c) => c,
                        Err(e) => return Ok(AnswerOutcome::Terminated(e.0)),
                    }
                };
                if let Some(scrubber) = &mut scrubber {
                    clean = scrubber.feed(&clean);
                    if completed {
                        clean.extend(scrubber.finish());
                    }
                }
                if !clean.is_empty() {
                    if !*started {
                        self.answer_head(route, response, write, &kind, wait)
                            .await?;
                        *started = true;
                    }
                    chunk(write, &clean).await?;
                }
                if completed {
                    if let Some(ts) = &mut trace_scrubber {
                        let tail = ts.finish();
                        if !tail.is_empty() {
                            wait.capture_response(&tail);
                        }
                    }
                    return Ok(AnswerOutcome::Complete);
                }
            }
        }
    }
    async fn answer_head(
        &self,
        route: &Route,
        response: &RouteResponse,
        write: &mut (impl tokio::io::AsyncWrite + Unpin),
        kind: &str,
        wait: &mut RequestLog,
    ) -> Result<()> {
        let mut headers = returned(
            &route.config,
            response.headers(),
            &route.secrets().await,
            response.status().as_u16(),
        );
        headers.push((
            "x-symbiotic-queue-waited-ms".into(),
            wait.total.as_millis().to_string(),
        ));
        wait.status = Some(response.status().as_u16());
        head(write, response.status().as_u16(), kind, &headers).await
    }
}

fn scrub_failure(bytes: &[u8], secrets: &[String]) -> Result<Vec<u8>> {
    let mut scrubber =
        CredentialScrubber::new(secrets).map_err(|_| GatewayError::InvalidProviderJson)?;
    let mut clean = scrubber.feed(bytes);
    clean.extend(scrubber.finish());
    Ok(clean)
}

fn failure_message(value: &serde_json::Value, secrets: &[String]) -> Result<Option<String>> {
    ["/response/error/message", "/error/message", "/message"]
        .iter()
        .find_map(|path| value.pointer(path).and_then(serde_json::Value::as_str))
        .map(|message| {
            String::from_utf8(scrub_failure(message.as_bytes(), secrets)?)
                .map_err(|_| GatewayError::InvalidProviderJson)
        })
        .transpose()
}

async fn error_body(
    response: &mut RouteResponse,
    limit: usize,
    wait: &mut RequestLog,
    secrets: Option<&[String]>,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut scrubber = secrets.and_then(|s| CredentialScrubber::new(s).ok());
    while let Some(chunk) = response.chunk().await.map_err(route_http_error)? {
        if let Some(sc) = scrubber.as_mut() {
            let clean = sc.feed(&chunk);
            if !clean.is_empty() {
                wait.capture_error(&clean);
            }
        }
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(GatewayError::LimitExceeded);
        }
        bytes.extend_from_slice(&chunk);
    }
    if let Some(mut sc) = scrubber {
        let tail = sc.finish();
        if !tail.is_empty() {
            wait.capture_error(&tail);
        }
    }
    Ok(bytes)
}

impl Route {
    /// Select the provider `error.code`, then the first configured message match, then `error.type`.
    /// Stream terminal errors nest under `response`; flat stream codes retain priority.
    fn error_code<'a>(&'a self, value: &'a serde_json::Value, stream: bool) -> Option<&'a str> {
        let error = if stream {
            value
                .pointer("/response/error")
                .or_else(|| value.get("error"))
        } else {
            value.get("error")
        };
        let code = error
            .and_then(|e| e.get("code"))
            .and_then(serde_json::Value::as_str)
            .or_else(|| {
                stream
                    .then(|| value.get("code").and_then(serde_json::Value::as_str))
                    .flatten()
            });
        // Message rules come before `error.type`: Kimi sends its quota and risk-control
        // 429s with the generic type `rate_limit_error`, so only the message tells them apart.
        code.or_else(|| {
            let message = error?.get("message")?.as_str()?.to_lowercase();
            self.config
                .error_messages
                .iter()
                .find(|rule| message.contains(&rule.contains.to_lowercase()))
                .map(|rule| rule.code.as_str())
        })
        .or_else(|| {
            error
                .and_then(|e| e.get("type"))
                .and_then(serde_json::Value::as_str)
        })
    }
}

#[cfg(test)]
mod proxy_tests {
    use super::*;
    use crate::cli::egress_bridge::ConnectFailure;

    #[test]
    fn connect_statuses_classify_only_saturation_as_retryable() {
        for (status, class) in [
            (429, ErrorClass::Throttle),
            (503, ErrorClass::Server),
            (403, ErrorClass::Final),
            (407, ErrorClass::Final),
            (502, ErrorClass::Final),
        ] {
            let failure = Failure::proxy(Some(ConnectFailure {
                status,
                retry_after: None,
            }));
            assert_eq!(failure.class, class, "CONNECT {status}");
            assert_eq!(failure.status, 502);
            assert_eq!(failure.code, "egress_proxy_unavailable");
        }
        assert_eq!(Failure::proxy(None).class, ErrorClass::Final);
    }
}
