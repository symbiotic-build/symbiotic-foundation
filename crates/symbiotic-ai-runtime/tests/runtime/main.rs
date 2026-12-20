//! The runtime facade: shared limits across bindings, persistence with a
//! state directory, and cache scoping. Loopback providers only.

mod execution_and_recovery;
mod persistence_and_cache;
mod registry_and_limits;

#[path = "../../../test-support/clock.rs"]
mod test_clock;
use async_trait::async_trait;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use symbiotic_ai_runtime::model::{ChatMessage, ModelCapability, ProviderAuthMode, ProviderClass};
use symbiotic_ai_runtime::{
    ChatProvider, ChatRequest, ChatResponse, DirResponseCache, InMemoryReceiptSink, ModelBinding,
    ModelError, ModelProvider, ModelQueueConfig, ProviderDescriptor, ReceiptStatus,
    ResponseCacheMode, Runtime, RuntimeConfig,
};
use symbiotic_core::{ModelIdentity, TraceId};
use symbiotic_trace::{InvocationOutcome, ModelInvocationTrace};

fn binding<P>(provider: P) -> ModelBinding<P> {
    ModelBinding::new(provider).with_identity(symbiotic_ai_runtime::BindingIdentity::new(
        "tenant", "provider", "1", "account",
    ))
}

static MODEL_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn unique_identity() -> ModelIdentity {
    ModelIdentity::new(
        "chat",
        "loopback",
        format!("runtime-{}", MODEL_COUNTER.fetch_add(1, Ordering::SeqCst)),
    )
}

fn policy() -> ModelQueueConfig {
    ModelQueueConfig {
        max_in_flight: 2,
        lease_seconds: 60,
        logical_retry_attempts: 1,
        retry_attempts: 1,
        retry_jitter_seconds: 0,
        request_timeout_seconds: Some(10),
        retry_base_delay_ms: 10,
        ..ModelQueueConfig::default()
    }
}

fn request(text: &str) -> ChatRequest {
    ChatRequest {
        messages: vec![ChatMessage {
            role: "user".to_string(),
            content: text.to_string(),
        }],
        max_output_tokens: Some(32),
        temperature: Some(0.0),
        response_format: None,
        role_binding: None,
        source: None,
        metadata: json!({}),
    }
}

#[derive(Clone)]
struct Loopback {
    descriptor: ProviderDescriptor,
    calls: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    fail: Option<Arc<ModelError>>,
    delay: Duration,
    credential: Option<Arc<symbiotic_ai_runtime::model::OpenAiCompatibleChatProvider>>,
    measured: bool,
    start_gate: Option<Arc<tokio::sync::Barrier>>,
}

impl Loopback {
    fn new(identity: ModelIdentity) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity,
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: json!({}),
            },
            calls: Arc::new(AtomicUsize::new(0)),
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
            fail: None,
            delay: Duration::from_millis(15),
            credential: None,
            measured: false,
            start_gate: None,
        }
    }

    fn slow(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn unavailable(self) -> Self {
        self.failing(ModelError::Unavailable(
            symbiotic_core::DiagnosticCode::HttpUnavailable,
        ))
    }

    fn failing(mut self, err: ModelError) -> Self {
        self.fail = Some(Arc::new(err));
        self
    }
}

impl ModelProvider for Loopback {
    fn credential_fingerprint(&self) -> Option<String> {
        self.credential
            .as_ref()
            .and_then(|p| p.credential_fingerprint())
    }
    fn credential_boundary(&self) -> Option<&symbiotic_ai_runtime::model::CredentialBoundary> {
        self.credential
            .as_ref()
            .and_then(|p| p.credential_boundary())
    }
    fn failure_charge(&self, error: &ModelError) -> symbiotic_ai_runtime::model::FailureCharge {
        if matches!(error, ModelError::Timeout(_)) {
            symbiotic_ai_runtime::model::FailureCharge::Unknown
        } else {
            symbiotic_ai_runtime::model::FailureCharge::KnownZero
        }
    }
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[async_trait]
impl ChatProvider for Loopback {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        if let Some(gate) = &self.start_gate {
            gate.wait().await;
        }
        tokio::time::sleep(self.delay).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        if let Some(err) = &self.fail {
            return Err(err.as_ref().clone());
        }
        Ok(ChatResponse {
            text: format!(
                "{}:{}",
                self.descriptor.identity.model.0, request.messages[0].content
            ),
            finish_reason: Some("stop".to_string()),
            trace: ModelInvocationTrace {
                trace_id: TraceId::new(),
                queue_item_id: None,
                model: self.descriptor.identity.clone(),
                role_binding: request.role_binding.clone(),
                source: request.source.clone(),
                request_hash: String::new(),
                response_hash: None,
                cache: Default::default(),
                usage: symbiotic_trace::UsageTrace {
                    input_tokens: self.measured.then_some(7),
                    ..Default::default()
                },
                timing: Default::default(),
                outcome: InvocationOutcome::Succeeded,
                error_class: None,
                audit_refs: Vec::new(),
                metadata: json!({}),
                timestamp: chrono::Utc::now(),
            },
            raw_provider_response: None,
        })
    }
}

/// A temporary directory closed to others, as a state directory must be.
fn private_tempdir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    dir
}

fn persistent(dir: &std::path::Path) -> Runtime {
    Runtime::open(RuntimeConfig {
        state_dir: Some(dir.to_path_buf()),
        ..RuntimeConfig::default()
    })
    .unwrap()
}

const KEY_A: &str = "sk-rotated-out-aaaaaaaaaaaaaaaaaaaa";
const KEY_B: &str = "sk-rotated-in-bbbbbbbbbbbbbbbbbbbbbb";
