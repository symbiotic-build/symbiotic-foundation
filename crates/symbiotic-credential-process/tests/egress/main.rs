#![cfg(unix)]
mod authority;
mod consumer_profile;
mod dispatch_and_validation;
mod jobs;
mod recovery_and_spend;
mod request_budget;
mod supervision_and_protection;
mod wire_and_resolver;

#[path = "../../../test-support/clock.rs"]
mod test_clock;
use base64::{Engine, engine::general_purpose};
use std::{
    os::unix::fs::PermissionsExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use symbiotic_ai_runtime::model::{DEFAULT_MAX_REQUEST_BYTES, DEFAULT_MAX_RESPONSE_BYTES};
use symbiotic_credential_process::{
    CredentialProcess, InProcessEgressClient, ProcessConfig, RouteConfig, RouteProvider,
    secrets::{SecretSource, initialize_resolver_panic_hook},
    server,
};
use symbiotic_egress::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const SECRET: &str = "synthetic-WP14-credential-\"/+?=é-canary";
const KEY: &[u8] = b"synthetic-admission-key-at-least-32-bytes";

fn initialize_panic_reporting() {
    static INITIALIZE: std::sync::Once = std::sync::Once::new();
    INITIALIZE.call_once(|| initialize_resolver_panic_hook(std::panic::take_hook()));
}

// Paths are read when the tests run, not compiled in: a compiled-in path makes this test build
// specific to one checkout, so no other worktree can reuse it from the build cache.
fn credential_process() -> std::path::PathBuf {
    std::env::var_os("CARGO_BIN_EXE_symbiotic-credential-process")
        .expect("cargo test sets CARGO_BIN_EXE_symbiotic-credential-process")
        .into()
}

#[cfg(target_os = "macos")]
fn manifest_dir() -> std::path::PathBuf {
    std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("cargo test sets CARGO_MANIFEST_DIR")
        .into()
}

struct Child(std::process::Child);
impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const OBSERVATION_HANG_GUARD: Duration = Duration::from_secs(60);

async fn wait_for_startup<T, F>(mut check_alive: impl FnMut(), mut probe: impl FnMut() -> F) -> T
where
    F: std::future::Future<Output = Result<T, EgressError>>,
{
    // The socket path can appear before the server accepts requests.
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        loop {
            check_alive();
            match probe().await {
                Ok(reply) => break reply,
                Err(EgressError::Transport) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(error) => panic!("child startup failed: {error:?}"),
            }
        }
    })
    .await
    .expect("child did not accept requests within the startup hang guard")
}

async fn wait_for_child_startup<T, F>(child: &mut Child, probe: impl FnMut() -> F) -> T
where
    F: std::future::Future<Output = Result<T, EgressError>>,
{
    wait_for_startup(
        || {
            if let Some(status) = child.0.try_wait().unwrap() {
                let mut stderr = Vec::new();
                if let Some(mut pipe) = child.0.stderr.take() {
                    std::io::Read::read_to_end(&mut pipe, &mut stderr).unwrap();
                }
                panic!(
                    "child exited before accepting requests: {status:?} stderr={}",
                    String::from_utf8_lossy(&stderr)
                );
            }
        },
        probe,
    )
    .await
}

async fn wait_for_engine_startup(pid: u32, ready_path: &std::path::Path) {
    wait_for_startup(
        || {
            // SAFETY: signal 0 only checks the first child, which the supervisor reaps.
            assert_eq!(
                unsafe { libc::kill(pid as i32, 0) },
                0,
                "engine exited before readiness: {}",
                std::io::Error::last_os_error()
            );
        },
        || async {
            if ready_path.exists() {
                Ok(())
            } else {
                Err(EgressError::Transport)
            }
        },
    )
    .await;
}

fn process_config(dir: &std::path::Path) -> ProcessConfig {
    ProcessConfig {
        log: None,
        version: PROTOCOL_VERSION,
        state_dir: dir.join("state"),
        socket_path: dir.join("egress.sock"),
        admission_key: SecretSource::OwnerOnlyFile {
            path: dir.join("admission"),
        },
        max_secret_bytes: 4096,
        max_frame_bytes: 262144,
        max_connections: 8,
        io_timeout_seconds: 2,
        clock_rollback_warning_tolerance_seconds: 5,
        jobs: Default::default(),
        job_runner: Default::default(),
        routes: Vec::new(),
    }
}

struct Fixture {
    clock: symbiotic_queue::jobs::JobClock,
    dir: tempfile::TempDir,
    config: ProcessConfig,
    calls: Arc<AtomicUsize>,
    arrivals: Arc<tokio::sync::Semaphore>,
    requests: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
}
impl Fixture {
    async fn new(status: u16, output: String, delay: Duration) -> Self {
        Self::with_cost(status, output, delay, r#""0.00001234567890123456789""#).await
    }
    async fn with_cost(
        status: u16,
        output: String,
        delay: Duration,
        cost_json: &'static str,
    ) -> Self {
        Self::with_http_response(status, output, delay, cost_json, false, false).await
    }
    async fn with_http_response(
        status: u16,
        output: String,
        delay: Duration,
        cost_json: &'static str,
        raw_response: bool,
        keyless: bool,
    ) -> Self {
        Self::with_response_gate(
            status,
            output,
            delay,
            cost_json,
            raw_response,
            keyless,
            None,
        )
        .await
    }
    async fn with_response_gate(
        status: u16,
        output: String,
        delay: Duration,
        cost_json: &'static str,
        raw_response: bool,
        keyless: bool,
        response_gate: Option<Arc<tokio::sync::Semaphore>>,
    ) -> Self {
        Self::with_response_options(
            status,
            output,
            delay,
            cost_json,
            raw_response,
            keyless,
            (response_gate, "7"),
        )
        .await
    }
    async fn with_response_options(
        status: u16,
        output: String,
        delay: Duration,
        cost_json: &'static str,
        raw_response: bool,
        keyless: bool,
        response_options: (Option<Arc<tokio::sync::Semaphore>>, &'static str),
    ) -> Self {
        let (response_gate, retry_hint) = response_options;
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        for (name, value) in [("provider", SECRET.as_bytes()), ("admission", KEY)] {
            let path = dir.path().join(name);
            std::fs::write(&path, value).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let arrivals = Arc::new(tokio::sync::Semaphore::new(0));
        let arrived = arrivals.clone();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = requests.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let output = output.clone();
                let count = count.clone();
                let arrived = arrived.clone();
                let captured = captured.clone();
                let response_gate = response_gate.clone();
                tokio::spawn(async move {
                    let mut data = Vec::new();
                    loop {
                        let mut chunk = [0u8; 4096];
                        let read = stream.read(&mut chunk).await.unwrap();
                        if read == 0 {
                            return;
                        }
                        data.extend_from_slice(&chunk[..read]);
                        if let Some(header_end) =
                            data.windows(4).position(|window| window == b"\r\n\r\n")
                        {
                            let headers = String::from_utf8_lossy(&data[..header_end]);
                            let len = headers
                                .lines()
                                .find_map(|line| {
                                    line.to_ascii_lowercase()
                                        .strip_prefix("content-length: ")
                                        .and_then(|len| len.parse::<usize>().ok())
                                })
                                .unwrap();
                            if data.len() >= header_end + 4 + len {
                                // Credential injection occurs solely in the HTTP header.
                                if keyless {
                                    assert!(
                                        !headers.to_ascii_lowercase().contains("authorization:")
                                    );
                                } else if headers.starts_with("POST /v1/messages ") {
                                    assert!(headers.contains(&format!("x-api-key: {SECRET}")));
                                    assert!(headers.contains("anthropic-version: 2023-06-01"));
                                } else {
                                    assert!(headers.contains(&format!("Bearer {SECRET}")));
                                }
                                assert!(
                                    !String::from_utf8_lossy(&data[header_end + 4..])
                                        .contains("synthetic-WP14-credential")
                                );
                                captured.lock().unwrap().push((
                                    headers.lines().next().unwrap().to_owned(),
                                    serde_json::from_slice(
                                        &data[header_end + 4..header_end + 4 + len],
                                    )
                                    .unwrap(),
                                ));
                                break;
                            }
                        }
                    }
                    count.fetch_add(1, Ordering::SeqCst);
                    arrived.add_permits(1);
                    if let Some(gate) = response_gate {
                        gate.acquire().await.unwrap().forget();
                    }
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let body = if status == 200 && !raw_response {
                        // Insert the raw JSON literal so the test's own serde_json
                        // feature set cannot round a numeric cost before transmission.
                        format!(
                            r#"{{"choices":[{{"message":{{"content":{}}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":7,"completion_tokens":3,"cost":{cost_json}}}}}"#,
                            serde_json::to_string(&output).unwrap()
                        )
                    } else {
                        output
                    };
                    let response = format!(
                        "HTTP/1.1 {status} test\r\nContent-Type: application/json\r\nLocation: /not-approved\r\nRetry-After: {retry_hint}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        let mut config = process_config(dir.path());
        config.routes = vec![RouteConfig {
            answer_recovery: Default::default(),
            tenant: "tenant".into(),
            account: "account".into(),
            account_sharing_key: None,
            provider_request_limit: None,
            max_attempts: 3,
            request_budget: None,
            route: "chat".into(),
            secret_ref: "provider-key".into(),
            secret: SecretSource::OwnerOnlyFile {
                path: dir.path().join("provider"),
            },
            destination: format!("http://{address}/v1"),
            model: "test-model".into(),
            provider: RouteProvider::OpenAiChat {
                operator: "test".into(),
                thinking: None,
                reasoning_effort: None,
            },
            allow_loopback_http: true,
            max_input_bytes: 32768,
            max_response_bytes: 32768,
            max_field_bytes: 1024,
            max_output_tokens: 100,
            max_in_flight: 4,
            requests_per_minute: None,
            input_units_per_minute: None,
            timeout_seconds: 1,
        }];
        Self {
            clock: test_clock::clock(),
            dir,
            config,
            calls,
            arrivals,
            requests,
        }
    }
    fn now(&self) -> u64 {
        u64::try_from((self.clock)().timestamp()).unwrap()
    }
    async fn process(&self) -> CredentialProcess {
        let process =
            CredentialProcess::open_with_clock(self.config.clone(), self.clock.clone()).unwrap();
        // Initial publication is explicit; restart cannot roll back a newer revision.
        match exchange(&process, publish_revision(1)).await {
            Ok(Reply::GrantRevisionPublished) | Err(EgressError::RouteRefused) => (),
            _ => panic!("initial revision publication failed"),
        }
        process
    }
    fn attempt(
        &self,
        invocation: &str,
        ordinal: u32,
        sequence: u64,
    ) -> (SignedAttempt, ProviderPayload) {
        let payload = ProviderPayload::Chat(ChatRequest {
            messages: vec![ChatMessage {
                role: "user".into(),
                content: "private test input".into(),
            }],
            max_output_tokens: Some(10),
            temperature: None,
            response_format: None,
            role_binding: None,
            source: None,
            metadata: serde_json::Value::Null,
        });
        let attempt = DurableAttempt {
            tenant: "tenant".into(),
            incarnation: "incarnation".into(),
            invocation_id: invocation.into(),
            job_queue: None,
            attempt_ordinal: ordinal,
            record_sequence: sequence,
            recorded_at: 100,
            expires_at: unix_seconds() + 3600,
            recovery_expires_at: 4_000_000_000,
            caller_binding: "caller".into(),
            route: "chat".into(),
            destination: self.config.routes[0].destination.clone(),
            model: "test-model".into(),
            method: "POST".into(),
            secret_ref: self.config.routes[0].secret_ref.clone(),
            manifest_ref: "manifest".into(),
            input_manifest_digest: "a".repeat(64),
            input_digest: payload.digest().unwrap(),
            grant_revision: 1,
        };
        (
            AdmissionKey::new(KEY.to_vec())
                .unwrap()
                .sign_attempt(attempt)
                .unwrap(),
            payload,
        )
    }
    fn job_attempt(
        &self,
        invocation: &str,
        ordinal: u32,
        sequence: u64,
    ) -> (SignedAttempt, ProviderPayload) {
        let (signed, payload) = self.attempt(invocation, ordinal, sequence);
        let mut attempt = signed.attempt;
        attempt.job_queue = Some(jobs_scope().queue);
        (
            AdmissionKey::new(KEY.to_vec())
                .unwrap()
                .sign_attempt(attempt)
                .unwrap(),
            payload,
        )
    }
}
async fn advance_clock(duration: Duration) {
    tokio::time::pause();
    tokio::time::advance(duration).await;
    tokio::time::resume();
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

async fn exchange_wire(
    process: &CredentialProcess,
    operation: Operation,
) -> Result<Reply, EgressError> {
    let bytes = serde_json::to_vec(&Request {
        version: PROTOCOL_VERSION,
        operation,
    })
    .unwrap();
    let response = InProcessEgressClient::new(process.clone())
        .exchange(serde_json::from_slice(&bytes).unwrap())
        .await?;
    serde_json::from_slice::<Response>(&serde_json::to_vec(&response).unwrap())
        .unwrap()
        .result
}

async fn exchange_after_provider_timeout(
    fixture: &Fixture,
    process: &CredentialProcess,
    operation: Operation,
) -> Result<Reply, EgressError> {
    let owner = process.clone();
    let call = tokio::spawn(async move { exchange(&owner, operation).await });
    fixture.arrivals.acquire().await.unwrap().forget();
    advance_clock(Duration::from_millis(1_100)).await;
    call.await.expect("timed-out dispatch task")
}

async fn exchange(process: &CredentialProcess, operation: Operation) -> Result<Reply, EgressError> {
    exchange_client(&InProcessEgressClient::new(process.clone()), operation).await
}

async fn exchange_client(
    client: &dyn EgressClient,
    operation: Operation,
) -> Result<Reply, EgressError> {
    client
        .exchange(Request {
            version: PROTOCOL_VERSION,
            operation,
        })
        .await?
        .result
}
async fn permit(process: &CredentialProcess, admission: &SignedAttempt) -> DispatchPermit {
    match exchange(process, Operation::IssuePermit(admission.clone().into()))
        .await
        .unwrap()
    {
        Reply::Permit(grant) => grant.permit,
        _ => panic!("wrong reply"),
    }
}
fn inject(admission: SignedAttempt, payload: ProviderPayload, permit: DispatchPermit) -> Operation {
    Operation::InjectProviderCredential(Box::new(InjectProviderCredential {
        operation_version: PROTOCOL_VERSION,
        admission,
        permit,
        payload,
    }))
}
fn dispatched(reply: Reply) -> DispatchResult {
    match reply {
        Reply::Dispatched(result) => result,
        _ => panic!("wrong reply"),
    }
}
fn signed_id(admission: &SignedAttempt) -> SignedAttemptId {
    AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt_id(admission.attempt.attempt_id())
        .unwrap()
}
fn publish_revision(revision: u64) -> Operation {
    Operation::PublishGrantRevision(
        AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_grant_revision(GrantRevision {
                tenant: "tenant".into(),
                incarnation: "incarnation".into(),
                revision,
            })
            .unwrap(),
    )
}
async fn revoke(process: &CredentialProcess, revision: u64) {
    assert!(matches!(
        exchange(process, publish_revision(revision)).await.unwrap(),
        Reply::GrantRevisionPublished
    ));
}

#[derive(Clone, Default)]
struct CapturedLogs(
    Arc<std::sync::Mutex<String>>,
    Option<Arc<dyn Fn() + Send + Sync>>,
);
impl tracing::field::Visit for CapturedLogs {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = writeln!(self.0.lock().unwrap(), "{}={value:?}", field.name());
    }
}
impl tracing::Subscriber for CapturedLogs {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        attrs.record(&mut self.clone());
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        values.record(&mut self.clone());
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
        if event.metadata().fields().field("ahead_seconds").is_some()
            && let Some(on_warning) = &self.1
        {
            assert_eq!(*event.metadata().level(), tracing::Level::WARN);
            on_warning();
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

async fn expanded_wire_payload_is_refused(adapter: u8) {
    let mut fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    fixture.config.routes[0].max_input_bytes = 1024;
    let payload = if adapter == 0 {
        fixture.config.routes[0].provider = RouteProvider::GeminiEmbedding { dimensions: 8 };
        fixture.config.routes[0].destination =
            "https://generativelanguage.googleapis.com/v1beta".into();
        fixture.config.routes[0].model = "gemini-embedding-001".into();
        ProviderPayload::Embedding(EmbeddingRequest {
            inputs: vec!["x".into(); 128],
            dimensions: Some(8),
            task: None,
            role_binding: None,
            source: None,
            metadata: serde_json::Value::Null,
        })
    } else {
        if adapter == 2 {
            fixture.config.routes[0].provider = RouteProvider::AnthropicChat {
                operator: "anthropic".into(),
                thinking: Some(symbiotic_ai_runtime::model::ThinkingMode::Enabled),
            };
        }
        // The configured model is absent from the typed payload but present on the wire.
        fixture.config.routes[0].model = "m".repeat(1024);
        fixture.attempt("wire-limit", 1, 1).1
    };
    assert!(serde_json::to_vec(&payload).unwrap().len() < 1024);
    let process = fixture.process().await;
    // A regression must stop before loading this missing secret, and cannot reach Google.
    std::fs::remove_file(fixture.dir.path().join("provider")).unwrap();
    let (mut admission, _) = fixture.attempt("wire-limit", 1, 1);
    admission.attempt.model = fixture.config.routes[0].model.clone();
    admission.attempt.input_digest = payload.digest().unwrap();
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(admission.attempt)
        .unwrap();
    let granted = permit(&process, &admission).await;
    let result = exchange(&process, inject(admission.clone(), payload, granted)).await;
    assert!(
        matches!(result, Err(EgressError::LimitExceeded)),
        "oversized wire body accepted (adapter={adapter})"
    );
    assert!(matches!(
        exchange(&process, Operation::Receipt(signed_id(&admission))).await,
        Ok(Reply::Receipt(None))
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

async fn send_without_reading(
    client: &socket::UnixEgressClient,
    operation: Operation,
) -> tokio::net::UnixStream {
    let mut stream = tokio::net::UnixStream::connect(&client.path).await.unwrap();
    socket::write_frame(
        &mut stream,
        &Request {
            version: PROTOCOL_VERSION,
            operation,
        },
        client.max_frame_bytes,
    )
    .await
    .unwrap();
    stream
}

async fn status(process: &CredentialProcess, admission: &SignedAttempt) -> AttemptStatus {
    let id = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt_id(admission.attempt.attempt_id())
        .unwrap();
    match exchange(process, Operation::AttemptStatus(id))
        .await
        .unwrap()
    {
        Reply::AttemptStatus(status) => status,
        _ => panic!("wrong reply"),
    }
}

fn ledger_totals(fixture: &Fixture) -> (u64, u64) {
    let conn = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    (
        conn.query_row(
            "SELECT coalesce(sum(used), 0) FROM spend_accounts",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
        .try_into()
        .unwrap(),
        conn.query_row("SELECT count(*) FROM spend_receipts", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
        .try_into()
        .unwrap(),
    )
}

fn jobs_scope() -> JobScope {
    JobScope {
        tenant: "tenant".into(),
        incarnation: "incarnation".into(),
        queue: "derivation".into(),
    }
}
async fn job_call(
    client: &impl EgressClient,
    command: JobsCommand,
) -> Result<JobsReply, JobsClientError> {
    struct BorrowedClient<'a, C>(&'a C);
    #[async_trait::async_trait]
    impl<C: EgressClient> EgressClient for BorrowedClient<'_, C> {
        async fn exchange(&self, request: Request) -> Result<Response, EgressError> {
            self.0.exchange(request).await
        }
    }
    JobsClient::new(
        BorrowedClient(client),
        jobs_scope(),
        AdmissionKey::new(KEY.to_vec()).unwrap(),
    )
    .request(command)
    .await
}
fn queued(fixture: &Fixture, key: &str) -> EnqueueJob {
    let (admission, payload) = fixture.job_attempt(key, 1, 1);
    EnqueueJob {
        group: Some("task".into()),
        owners: vec!["input-owner".into()],
        admission,
        payload,
    }
}
async fn enqueue_id(client: &impl EgressClient, input: EnqueueJob) -> JobId {
    let JobsReply::Enqueued(items) = job_call(client, JobsCommand::EnqueueJobs(vec![input]))
        .await
        .unwrap()
    else {
        panic!("enqueue reply")
    };
    match &items[0] {
        Enqueued::Inserted(id) | Enqueued::Joined(id) => id.clone(),
        _ => panic!("already done"),
    }
}
async fn wait_job(client: &impl EgressClient, job: &JobId, state: JobState) -> Box<JobRecord> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let JobsReply::Status(row) = job_call(client, JobsCommand::JobStatus(job.clone()))
                .await
                .unwrap()
            else {
                panic!("status")
            };
            assert!(row.payload.is_none() && row.admission.is_none() && row.output.is_none());
            if row.state == state {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn reopen_jobs(fixture: &Fixture) -> CredentialProcess {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match CredentialProcess::open(fixture.config.clone()) {
                Ok(process) => return process,
                Err(EgressError::StateUnavailable) => tokio::task::yield_now().await,
                Err(error) => panic!("reopen failed: {error:?}"),
            }
        }
    })
    .await
    .unwrap()
}

async fn consumer_profile_jev_fixture(gate: Option<Arc<tokio::sync::Semaphore>>) -> Fixture {
    let body = serde_json::json!({"model":"test-model", "id":"classification-fixture", "created":1789603200, "answers":{
        "continue":{"type":"noul","noul":0.1200},
        "parent":{"type":"choice","choice":"none","probabilities":{"previous":0.25,"none":0.75}},
        "strength":{"type":"score","score":0.75,"probabilities":{"0":0.25,"1":0.75}}
    }, "usage":{"input_tokens":612,"output_tokens":20,"cache_hit_tokens":600,"cache_miss_tokens":12,"cost":"0.001"}, "debug":"private-provider-debug"});
    let mut fixture = Fixture::with_response_gate(
        200,
        body.to_string(),
        Duration::ZERO,
        "0",
        true,
        false,
        gate,
    )
    .await;
    fixture.config.routes[0].provider =
        serde_json::from_value(serde_json::json!({"kind":"jev_classifier","operator":"test"}))
            .unwrap();
    fixture.config.routes[0].provider_request_limit = Some(1);
    fixture.config.routes[0].timeout_seconds = 5;
    fixture
}

fn consumer_profile_classify_attempt(fixture: &Fixture) -> (SignedAttempt, ProviderPayload) {
    let request = ClassifyRequest::new(
        serde_json::from_value(serde_json::json!({"lines":{"m000":{"text":"hello","seconds_since_previous":12,"weight":0.25}}})).unwrap(),
        vec![
            ClassifierQuestion::noul("continue", "Does m000 continue an exchange?", None, None),
            ClassifierQuestion::choice(
                "parent",
                "Which line?",
                [("previous", "Earlier line"), ("none", "No line")],
            ),
            ClassifierQuestion::score("strength", "How strong?", ["Weak", "Strong"]),
        ],
    );
    let payload: ProviderPayload =
        serde_json::from_value(serde_json::json!({"kind":"classify","request":request})).unwrap();
    let (signed, _) = fixture.attempt("classification", 1, 1);
    let mut attempt = signed.attempt;
    attempt.input_digest = payload.digest().unwrap();
    (
        AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(attempt)
            .unwrap(),
        payload,
    )
}

fn configure_request_budget(fixture: &mut Fixture, attempts: u32, renewal: Option<u64>) {
    let mut config = serde_json::to_value(&fixture.config).unwrap();
    config["routes"][0]["request_budget"] =
        serde_json::json!({"attempts": attempts, "renewal_seconds": renewal});
    fixture.config = serde_json::from_value(config).unwrap();
}

async fn request_budget_call(
    fixture: &Fixture,
    process: &CredentialProcess,
    invocation: &str,
    classify: bool,
    different_input: bool,
) -> DispatchResult {
    let (signed, mut payload) = if classify {
        consumer_profile_classify_attempt(fixture)
    } else {
        fixture.attempt(invocation, 1, 1)
    };
    if different_input {
        match &mut payload {
            ProviderPayload::Chat(request) => request.messages[0].content.push_str(" different"),
            ProviderPayload::Classify(request) => {
                request
                    .state
                    .insert("different".into(), serde_json::json!(true));
            }
            _ => panic!("unsupported test payload"),
        }
    }
    let mut attempt = signed.attempt;
    attempt.invocation_id = invocation.into();
    attempt.input_digest = payload.digest().unwrap();
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(attempt)
        .unwrap();
    let granted = permit(process, &admission).await;
    dispatched(
        exchange_wire(process, inject(admission, payload, granted))
            .await
            .unwrap(),
    )
}

async fn validated_request_budget_call<F>(
    fixture: &Fixture,
    process: &CredentialProcess,
    invocation: &str,
    validate: F,
) -> DispatchResult
where
    F: Fn(&ProviderOutput) -> bool + Send + Sync + 'static,
{
    let (admission, payload) = fixture.attempt(invocation, 1, 1);
    let granted = permit(process, &admission).await;
    let client = InProcessEgressClient::new(process.clone()).with_answer_validation(validate);
    dispatched(
        client
            .exchange(Request {
                version: PROTOCOL_VERSION,
                operation: inject(admission, payload, granted),
            })
            .await
            .unwrap()
            .result
            .unwrap(),
    )
}

fn assert_request_budget_refused(result: &DispatchResult) {
    assert_eq!(
        serde_json::to_value(result.error).unwrap(),
        "request_budget_exhausted"
    );
    assert_eq!(result.receipt.spend_state, SpendState::Released);
    assert!(result.output.is_none());
    assert!(result.receipt_persisted);
}

fn assert_reconciliation_required(result: &DispatchResult) {
    assert_eq!(result.error, Some(EgressError::ReconciliationRequired));
    assert_eq!(result.receipt.spend_state, SpendState::Released);
    assert!(result.output.is_none() && result.receipt_persisted);
}

async fn executable_dispatch(
    proxy: Option<&str>,
    numeric_cost: Option<&'static str>,
    clock_case: Option<(u64, u64, bool)>,
) -> String {
    async fn ready_status(
        child: &mut Child,
        client: &socket::UnixEgressClient,
        signed_id: &SignedAttemptId,
    ) -> AttemptStatus {
        wait_for_child_startup(child, || client.attempt_status(signed_id.clone())).await
    }
    let mut fixture = Fixture::with_cost(
        200,
        "process answer".into(),
        Duration::ZERO,
        numeric_cost.unwrap_or(r#""0.00001234567890123456789""#),
    )
    .await;
    if let Some((_, tolerance_seconds, _)) = clock_case {
        fixture.config.clock_rollback_warning_tolerance_seconds = tolerance_seconds;
    }
    let config_path = fixture.dir.path().join("config.json");
    std::fs::write(&config_path, serde_json::to_vec(&fixture.config).unwrap()).unwrap();
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut command = std::process::Command::new(credential_process());
    // Isolate environment changes in the child; parallel tests retain their environment.
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
    ] {
        command.env_remove(name);
    }
    if let Some(proxy) = proxy {
        for name in [
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
        ] {
            command.env(name, proxy);
        }
        command.env("NO_PROXY", "").env("no_proxy", "");
    }
    let mut child = Child(
        command
            .arg(&config_path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap(),
    );
    if matches!(clock_case, Some((_, _, true))) {
        // Closing the reader makes stderr writes fail with BrokenPipe.
        drop(child.0.stderr.take());
    }
    let client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(3),
    };
    let (mut admission, payload) = fixture.attempt("executable", 1, 1);
    if let Some((ahead_seconds, _, _)) = clock_case {
        admission.attempt.recorded_at = unix_seconds() + ahead_seconds;
        admission.attempt.expires_at = admission.attempt.recorded_at + 3600;
        admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(admission.attempt)
            .unwrap();
    }
    let signed_id = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt_id(admission.attempt.attempt_id())
        .unwrap();
    assert!(matches!(
        ready_status(&mut child, &client, &signed_id).await,
        AttemptStatus::NotIssued
    ));
    assert!(matches!(
        client
            .exchange(Request {
                version: PROTOCOL_VERSION,
                operation: publish_revision(1),
            })
            .await
            .unwrap()
            .result
            .unwrap(),
        Reply::GrantRevisionPublished
    ));
    // Never read the permit reply. Observe its commit via a separate connection
    // before dropping it, so this proves loss after commit rather than before accept.
    let lost_permit_reply =
        send_without_reading(&client, Operation::IssuePermit(admission.clone().into())).await;
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        loop {
            if matches!(
                client.attempt_status(signed_id.clone()).await.unwrap(),
                AttemptStatus::Permitted
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(lost_permit_reply);
    let Reply::Permit(granted) = client
        .exchange(Request {
            version: PROTOCOL_VERSION,
            operation: Operation::IssuePermit(admission.clone().into()),
        })
        .await
        .unwrap()
        .result
        .unwrap()
    else {
        panic!("wrong reply")
    };
    assert!(matches!(granted.status, AttemptStatus::Permitted));
    // Lose the completion reply as well. No second injection is needed to settle.
    let lost_completion_reply =
        send_without_reading(&client, inject(admission, payload, granted.permit)).await;
    let result = tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        loop {
            if let AttemptStatus::Completed { result } =
                client.attempt_status(signed_id.clone()).await.unwrap()
            {
                break result;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(lost_completion_reply);
    assert!(result.receipt_persisted);
    assert_eq!(result.receipt.usage.input_tokens, Some(7));
    assert_eq!(result.receipt.usage.output_tokens, Some(3));
    assert_eq!(
        result.receipt.usage.reported_cost_usd.as_deref(),
        Some(numeric_cost.unwrap_or("0.00001234567890123456789"))
    );
    assert_eq!(result.receipt.status, DispatchStatus::Succeeded);
    assert!(
        matches!(&result.output, Some(ProviderOutput::Chat { text, .. }) if text == "process answer")
    );
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let mut logs = String::new();
    if let Some(mut stderr) = child.0.stderr.take() {
        use std::io::Read;
        stderr.read_to_string(&mut logs).unwrap();
    }
    drop(child);
    // SIGKILL leaves the socket behind: restart must remove it under the state lock.
    assert!(fixture.config.socket_path.exists());
    let mut child = Child(command.spawn().unwrap());
    let recovered = ready_status(&mut child, &client, &signed_id).await;
    let AttemptStatus::Completed { result: recovered } = recovered else {
        panic!("missing result after executable restart");
    };
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        serde_json::to_value(recovered).unwrap()
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    logs
}
