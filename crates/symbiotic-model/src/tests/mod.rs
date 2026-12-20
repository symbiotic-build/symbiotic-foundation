mod queued_chat;
mod rate_and_retry;

use super::*;
#[cfg(feature = "queue")]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "queue")]
use std::time::Duration;
#[cfg(feature = "queue")]
use symbiotic_queue_sqlite::SqliteQueue;

#[cfg(feature = "queue")]
static TEST_QUEUE_COUNTER: AtomicUsize = AtomicUsize::new(0);
#[cfg(feature = "queue")]
use symbiotic_trace::InMemoryTraceSink;

#[cfg(feature = "queue")]
#[test]
fn model_budget_units_are_token_estimates() {
    let request = EmbeddingRequest {
        inputs: vec!["abcd".to_string(), "abcde".to_string()],
        dimensions: None,
        task: None,
        role_binding: None,
        source: None,
        metadata: Value::Null,
    };

    assert_eq!(request.input_budget_units().unwrap(), 3);
    assert_eq!(estimate_token_budget_units([""]), 1);
}

#[cfg(feature = "queue")]
#[derive(Clone)]
struct SlowCountingChat {
    descriptor: ProviderDescriptor,
    active: Arc<AtomicUsize>,
    max_seen: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    start_barrier: Option<Arc<tokio::sync::Barrier>>,
    delay: Duration,
}

#[cfg(feature = "queue")]
impl SlowCountingChat {
    fn new(active: Arc<AtomicUsize>, max_seen: Arc<AtomicUsize>, calls: Arc<AtomicUsize>) -> Self {
        Self::new_with_identity(
            active,
            max_seen,
            calls,
            ModelIdentity::new("chat", "deepseek", "deepseek-v4-pro"),
        )
    }

    fn new_with_identity(
        active: Arc<AtomicUsize>,
        max_seen: Arc<AtomicUsize>,
        calls: Arc<AtomicUsize>,
        identity: ModelIdentity,
    ) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity,
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
            active,
            max_seen,
            calls,
            start_barrier: None,
            delay: Duration::from_millis(20),
        }
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ModelProvider for SlowCountingChat {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ChatProvider for SlowCountingChat {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_seen.fetch_max(active, Ordering::SeqCst);
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(barrier) = &self.start_barrier {
            barrier.wait().await;
        }
        tokio::time::sleep(self.delay).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        Ok(ChatResponse {
            text: request
                .messages
                .last()
                .map(|msg| msg.content.clone())
                .unwrap_or_default(),
            finish_reason: Some("stop".to_string()),
            trace: success_trace(
                &self.descriptor,
                request.role_binding.clone(),
                request.source.clone(),
                hash_json(&request)?,
                Some("ok"),
            ),
            raw_provider_response: None,
        })
    }
}

#[cfg(feature = "queue")]
#[derive(Clone)]
struct DeadThenSuccessChat {
    descriptor: ProviderDescriptor,
    calls: Arc<AtomicUsize>,
}

#[cfg(feature = "queue")]
impl DeadThenSuccessChat {
    fn new(calls: Arc<AtomicUsize>) -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("chat", "deepseek", "deepseek-v4-flash"),
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
            calls,
        }
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ModelProvider for DeadThenSuccessChat {
    fn failure_charge(&self, _: &ModelError) -> crate::FailureCharge {
        crate::FailureCharge::KnownZero
    }
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ChatProvider for DeadThenSuccessChat {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            return Err(ModelError::Unavailable(
                symbiotic_core::DiagnosticCode::HttpUnavailable,
            ));
        }
        Ok(ChatResponse {
            text: request
                .messages
                .last()
                .map(|msg| msg.content.clone())
                .unwrap_or_default(),
            finish_reason: Some("stop".to_string()),
            trace: success_trace(
                &self.descriptor,
                request.role_binding.clone(),
                request.source.clone(),
                hash_json(&request)?,
                Some("ok"),
            ),
            raw_provider_response: None,
        })
    }
}

#[cfg(feature = "queue")]
#[derive(Clone)]
struct SlowUnavailableChat {
    descriptor: ProviderDescriptor,
    calls: Arc<AtomicUsize>,
}

#[cfg(feature = "queue")]
impl SlowUnavailableChat {
    fn new(calls: Arc<AtomicUsize>) -> Self {
        // Independent fixtures must not inherit another test's model cooldown.
        let model = format!(
            "unavailable-fixture-{}",
            TEST_QUEUE_COUNTER.fetch_add(1, Ordering::SeqCst)
        );
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("chat", "fixture", model),
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
            calls,
        }
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ModelProvider for SlowUnavailableChat {
    fn failure_charge(&self, _: &ModelError) -> crate::FailureCharge {
        crate::FailureCharge::KnownZero
    }
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ChatProvider for SlowUnavailableChat {
    async fn chat(&self, _request: ChatRequest) -> Result<ChatResponse, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(100)).await;
        Err(ModelError::Unavailable(
            symbiotic_core::DiagnosticCode::HttpUnavailable,
        ))
    }
}

#[cfg(feature = "queue")]
#[derive(Clone)]
struct LeaseCrossingChat {
    descriptor: ProviderDescriptor,
}

#[cfg(feature = "queue")]
impl LeaseCrossingChat {
    fn new() -> Self {
        Self {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("chat", "deepseek", "deepseek-v4-pro"),
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
        }
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ModelProvider for LeaseCrossingChat {
    fn descriptor(&self) -> &ProviderDescriptor {
        &self.descriptor
    }
}

#[cfg(feature = "queue")]
#[async_trait]
impl ChatProvider for LeaseCrossingChat {
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
        tokio::time::sleep(Duration::from_secs(3)).await;
        Ok(ChatResponse {
            text: request
                .messages
                .last()
                .map(|msg| msg.content.clone())
                .unwrap_or_default(),
            finish_reason: Some("stop".to_string()),
            trace: success_trace(
                &self.descriptor,
                request.role_binding.clone(),
                request.source.clone(),
                hash_json(&request)?,
                Some("ok"),
            ),
            raw_provider_response: None,
        })
    }
}

#[cfg(feature = "queue")]
fn chat_request(text: &str) -> ChatRequest {
    ChatRequest {
        messages: vec![ChatMessage {
            role: "user".to_string(),
            content: text.to_string(),
        }],
        max_output_tokens: Some(32),
        temperature: Some(0.0),
        response_format: None,
        role_binding: Some("memory.answer".to_string()),
        source: Some("test".to_string()),
        metadata: serde_json::json!({}),
    }
}
