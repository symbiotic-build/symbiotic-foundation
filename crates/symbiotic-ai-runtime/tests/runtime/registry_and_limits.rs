use super::*;

#[tokio::test]
async fn binding_identity_partitions_results_and_purge_by_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(RuntimeConfig {
        state_dir: Some(dir.path().join("state")),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let raw = Loopback::new(unique_identity());
    for (tenant, principal, revision, account) in [
        ("a", "p", "1", "acct"),
        ("b", "p", "1", "acct"),
        ("a", "other", "1", "acct"),
        ("a", "p", "2", "acct"),
        ("a", "p", "1", "other"),
    ] {
        let provider = runtime
            .chat(binding(raw.clone()).with_policy(policy()).with_identity(
                symbiotic_ai_runtime::BindingIdentity::new(tenant, principal, revision, account),
            ))
            .unwrap();
        provider.chat(request("same")).await.unwrap();
        provider.chat(request("same")).await.unwrap();
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 5);
    assert_eq!(
        runtime
            .purge_responses(|entry| entry.binding.as_ref().is_some_and(|b| b.tenant.0 == "b"))
            .unwrap(),
        1
    );
}

#[test]
fn effective_transport_settings_change_result_identity() {
    use symbiotic_ai_runtime::model::{OpenAiCompatibleChatProvider, ThinkingMode};
    let provider = || {
        OpenAiCompatibleChatProvider::new(
            "operator",
            "model",
            "https://one.example",
            "synthetic-key",
        )
        .with_request_limit(65536)
        .with_response_limit(65536)
    };
    let descriptor =
        |p: OpenAiCompatibleChatProvider| serde_json::to_value(p.descriptor()).unwrap();
    let base = descriptor(provider());
    assert_ne!(
        base,
        descriptor(
            OpenAiCompatibleChatProvider::new(
                "operator",
                "model",
                "https://two.example",
                "synthetic-key"
            )
            .with_request_limit(65536)
            .with_response_limit(65536)
        )
    );
    assert_ne!(
        base,
        descriptor(provider().with_thinking(Some(ThinkingMode::Enabled)))
    );
    assert_ne!(base, descriptor(provider().with_reasoning_effort("high")));
}

#[test]
fn runtime_refuses_missing_binding_identity() {
    let raw = Loopback::new(unique_identity());
    assert!(
        Runtime::in_memory()
            .unwrap()
            .chat(ModelBinding::new(raw).with_policy(policy()))
            .is_err()
    );
}

#[tokio::test]
async fn effective_configuration_partitions_cache_even_when_custom_cache_ignores_scope() {
    struct OneEntry(std::sync::Mutex<Option<serde_json::Value>>);
    impl symbiotic_ai_runtime::ResponseCache for OneEntry {
        fn load(
            &self,
            _: &symbiotic_ai_runtime::CacheEntry<'_>,
        ) -> Result<Option<serde_json::Value>, ModelError> {
            Ok(self.0.lock().unwrap().clone())
        }
        fn store(
            &self,
            _: &symbiotic_ai_runtime::CacheEntry<'_>,
            value: &serde_json::Value,
        ) -> Result<(), ModelError> {
            *self.0.lock().unwrap() = Some(value.clone());
            Ok(())
        }
    }
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let raw = Loopback::new(unique_identity());
    let cache = Arc::new(OneEntry(std::sync::Mutex::new(None)));
    for settings in [
        json!({"endpoint": "one"}),
        json!({"endpoint": "two"}),
        json!({"endpoint": "two", "thinking": "enabled"}),
        json!({"endpoint": "two", "effort": "high"}),
    ] {
        let mut configured = raw.clone();
        configured.descriptor.metadata = settings;
        let provider = runtime
            .chat(
                binding(configured)
                    .with_policy(policy())
                    .with_response_cache(ResponseCacheMode::Custom(cache.clone())),
            )
            .unwrap();
        let mut variants = vec![request("same"), request("different")];
        let mut limited = request("same");
        limited.max_output_tokens = Some(16);
        variants.push(limited);
        let mut warmer = request("same");
        warmer.temperature = Some(0.5);
        variants.push(warmer);
        for request in variants {
            let first = provider.chat(request.clone()).await.unwrap();
            let hit = provider.chat(request).await.unwrap();
            assert_eq!(first.trace.request_hash, hit.trace.request_hash);
            assert_eq!(
                hit.trace.cache.response_cache,
                symbiotic_trace::CacheStatus::Hit
            );
        }
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 16);
}

#[tokio::test]
async fn independent_accounts_and_runtimes_do_not_share_rate_budget() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let other_state = private_tempdir();
    let other_runtime = persistent(other_state.path());
    let raw = Loopback::new(unique_identity());
    let policy = ModelQueueConfig {
        requests_per_minute: Some(1),
        ..policy()
    };
    let first = runtime
        .chat(binding(raw.clone()).with_policy(policy.clone()))
        .unwrap();
    first.chat(request("first")).await.unwrap();
    for (owner, tenant, account) in [
        (&runtime, "tenant", "other-account"),
        (&runtime, "other-tenant", "account"),
        (&other_runtime, "tenant", "account"),
    ] {
        let provider = owner
            .chat(
                binding(raw.clone())
                    .with_policy(policy.clone())
                    .with_identity(symbiotic_ai_runtime::BindingIdentity::new(
                        tenant, "provider", "1", account,
                    )),
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), provider.chat(request("next")))
            .await
            .expect("independent account has its own initial budget")
            .unwrap();
    }
    assert_eq!(raw.calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn explicit_account_sharing_enforces_one_rate_budget_across_tenants() {
    let state = private_tempdir();
    let runtime = persistent(state.path());
    let raw = Loopback::new(unique_identity());
    let policy = ModelQueueConfig {
        requests_per_minute: Some(1),
        ..policy()
    };
    let shared = symbiotic_ai_runtime::AccountSharingKey::new("shared-account");
    let first = runtime
        .chat(
            binding(raw.clone())
                .with_policy(policy.clone())
                .with_account_sharing(shared.clone()),
        )
        .unwrap();
    let second = runtime
        .chat(
            binding(raw.clone())
                .with_policy(policy)
                .with_account_sharing(shared)
                .with_identity(symbiotic_ai_runtime::BindingIdentity::new(
                    "other-tenant",
                    "provider",
                    "1",
                    "account",
                )),
        )
        .unwrap();
    first.chat(request("first")).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(150), second.chat(request("second")))
            .await
            .is_err()
    );
    assert_eq!(raw.calls.load(Ordering::SeqCst), 1);
}

fn registry_config() -> serde_json::Value {
    let mut config: serde_json::Value =
        serde_json::from_str(include_str!("../../../../examples/model-registry.json")).unwrap();
    config["accounts"] = json!([{ "id": "policy", "policy": policy() }]);
    config["bindings"] = json!([{
        "identity": {"tenant": "tenant", "provider": "provider", "revision": "1", "account": "account"},
        "model": "example-chat-alias", "endpoint": "http://127.0.0.1:9/v1", "secret_ref": null,
        "account_policy": "policy", "account_sharing_key": null,
        "limits": {"max_request_bytes": 65536, "max_response_bytes": 65536, "max_output_tokens": 1024},
        "settings": {"thinking": null, "reasoning_effort": null, "dimensions": null, "served_model": null}
    }]);
    config
}
fn registry_runtime() -> Runtime {
    let config = registry_config();
    let registry = symbiotic_ai_runtime::model::ModelRegistry::from_json(
        &serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    Runtime::open(RuntimeConfig {
        registry: Some(Arc::new(registry)),
        ..RuntimeConfig::default()
    })
    .unwrap()
}
struct NoCredentials;
#[async_trait]
impl symbiotic_ai_runtime::model::CredentialResolver for NoCredentials {
    async fn resolve_auth(
        &self,
        _: &ProviderAuthMode,
    ) -> Result<symbiotic_ai_runtime::model::ResolvedAuth, ModelError> {
        panic!("keyless binding must not resolve a secret")
    }
}
#[tokio::test]
async fn configured_embedding_and_classifier_apply_finite_transport_limits() {
    use symbiotic_ai_runtime::{ConfiguredProvider, model::ModelRegistry};
    use symbiotic_core::{ProviderPrincipalId, TenantId};
    for (adapter, operation, endpoint) in [
        (
            "gemini_embedding",
            "embedding",
            "https://generativelanguage.googleapis.com/v1beta",
        ),
        ("jev_classifier", "classify", "http://127.0.0.1:9"),
    ] {
        let mut config = registry_config();
        config["models"][0]["adapter"] = json!(adapter);
        config["models"][0]["operations"] = json!([operation]);
        config["models"][0]["identity"]["operation"] = json!(operation);
        if adapter == "gemini_embedding" {
            config["models"][0]["identity"]["operator"] = json!("google");
            config["bindings"][0]["settings"]["dimensions"] = json!(3);
        }
        config["bindings"][0]["endpoint"] = json!(endpoint);
        assert!(
            ModelRegistry::from_json(&serde_json::to_vec(&config).unwrap()).is_err(),
            "unsupported non-chat output option is refused"
        );
        config["bindings"][0]["limits"]["max_output_tokens"] = serde_json::Value::Null;
        let registry = ModelRegistry::from_json(&serde_json::to_vec(&config).unwrap()).unwrap();
        let runtime = Runtime::open(RuntimeConfig {
            registry: Some(Arc::new(registry)),
            ..RuntimeConfig::default()
        })
        .unwrap();
        let installed = runtime
            .configured_provider(
                &TenantId("tenant".into()),
                &ProviderPrincipalId("provider".into()),
                &NoCredentials,
            )
            .await
            .unwrap();
        let descriptor = match &installed {
            ConfiguredProvider::Embedding(provider) => provider.descriptor(),
            ConfiguredProvider::Classifier(provider) => provider.descriptor(),
            ConfiguredProvider::Chat(_) | ConfiguredProvider::Rerank(_) => {
                panic!("wrong installed adapter")
            }
        };
        assert_eq!(descriptor.metadata["max_request_bytes"], 65536);
        assert_eq!(descriptor.metadata["max_response_bytes"], 65536);
    }
}
#[tokio::test]
async fn configured_registry_builds_keyless_adapter_and_refuses_unknown_tenants() {
    use symbiotic_core::{ProviderPrincipalId, TenantId};
    let runtime = registry_runtime();
    let provider = runtime
        .configured_provider(
            &TenantId("tenant".into()),
            &ProviderPrincipalId("provider".into()),
            &NoCredentials,
        )
        .await
        .unwrap();
    let symbiotic_ai_runtime::ConfiguredProvider::Chat(provider) = provider else {
        panic!("chat configured");
    };
    assert_eq!(provider.descriptor().identity.model.0, "example-model");
    assert!(
        runtime
            .configured_provider(
                &TenantId("other".into()),
                &ProviderPrincipalId("provider".into()),
                &NoCredentials
            )
            .await
            .is_err()
    );
}
#[test]
fn registry_refuses_transport_or_policy_overrides_and_unconfigured_policy() {
    use symbiotic_ai_runtime::model::OpenAiCompatibleChatProvider;
    use symbiotic_core::{ProviderPrincipalId, TenantId};
    let runtime = registry_runtime();
    let tenant = TenantId("tenant".into());
    let principal = ProviderPrincipalId("provider".into());
    let raw = |endpoint| {
        OpenAiCompatibleChatProvider::new("example", "example-model", endpoint, "")
            .with_request_limit(65536)
            .with_response_limit(65536)
            .with_output_limit(1024)
    };
    let binding = runtime
        .registry_binding(&tenant, &principal, raw("http://127.0.0.1:10/v1"))
        .unwrap();
    assert!(matches!(
        runtime.chat(binding),
        Err(ModelError::InvalidRequest(
            symbiotic_core::DiagnosticCode::EffectiveTransportDiffersFromConfiguredBinding
        ))
    ));
    let binding = runtime
        .registry_binding(&tenant, &principal, raw("http://127.0.0.1:9/v1"))
        .unwrap()
        .with_policy(ModelQueueConfig {
            max_in_flight: 7,
            ..policy()
        });
    assert!(runtime.chat(binding).is_err());
    assert!(
        Runtime::in_memory()
            .unwrap()
            .chat(binding_without_policy(Loopback::new(unique_identity())))
            .is_err()
    );
}
fn binding_without_policy<P>(provider: P) -> ModelBinding<P> {
    binding(provider)
}

#[test]
fn supported_http_bindings_default_byte_limits_preserve_overrides_and_refuse_zero() {
    use symbiotic_ai_runtime::model::{
        DEFAULT_MAX_REQUEST_BYTES, DEFAULT_MAX_RESPONSE_BYTES, GeminiEmbeddingProvider,
        JevClassifierProvider, OpenAiCompatibleChatProvider,
    };
    let runtime = Runtime::in_memory().unwrap();
    for request_limit in [None, Some(0), Some(1024)] {
        for response_limit in [None, Some(0), Some(1024)] {
            let valid = request_limit != Some(0) && response_limit != Some(0);
            let mut chat = OpenAiCompatibleChatProvider::new(
                "synthetic",
                "synthetic",
                "http://127.0.0.1:9",
                "",
            );
            let mut embedding = GeminiEmbeddingProvider::new("gemini", "synthetic", "", 3);
            let mut classifier =
                JevClassifierProvider::new("synthetic", "synthetic", "http://127.0.0.1:9", "");
            if let Some(limit) = request_limit {
                chat = chat.with_request_limit(limit);
                embedding = embedding.with_request_limit(limit);
                classifier = classifier.with_request_limit(limit);
            }
            if let Some(limit) = response_limit {
                chat = chat.with_response_limit(limit);
                embedding = embedding.with_response_limit(limit);
                classifier = classifier.with_response_limit(limit);
            }
            for result in [
                runtime
                    .chat(binding(chat).with_policy(policy()))
                    .map(|provider| provider.descriptor().metadata.clone()),
                runtime
                    .embedding(binding(embedding).with_policy(policy()))
                    .map(|provider| provider.descriptor().metadata.clone()),
                runtime
                    .classifier(binding(classifier).with_policy(policy()))
                    .map(|provider| provider.descriptor().metadata.clone()),
            ] {
                assert_eq!(result.is_ok(), valid);
                if let Ok(metadata) = result {
                    assert_eq!(
                        metadata["max_request_bytes"],
                        request_limit.unwrap_or(DEFAULT_MAX_REQUEST_BYTES)
                    );
                    assert_eq!(
                        metadata["max_response_bytes"],
                        response_limit.unwrap_or(DEFAULT_MAX_RESPONSE_BYTES)
                    );
                }
            }
        }
    }
    let zero_output =
        OpenAiCompatibleChatProvider::new("synthetic", "synthetic", "http://127.0.0.1:9", "")
            .with_request_limit(1024)
            .with_response_limit(1024)
            .with_output_limit(0);
    assert!(
        runtime
            .chat(binding(zero_output).with_policy(policy()))
            .is_err()
    );
}
#[cfg(not(debug_assertions))]
#[test]
fn production_request_debug_dir_is_refused_at_bind_time() {
    let dir = tempfile::tempdir().unwrap();
    let dumps = dir.path().join("request-dumps");
    let raw = Loopback::new(unique_identity());
    let result = Runtime::in_memory()
        .unwrap()
        .chat(binding(raw).with_policy(ModelQueueConfig {
            request_debug_dir: Some(dumps.clone()),
            ..policy()
        }));
    assert!(matches!(result, Err(ModelError::InvalidRequest(_))));
    assert!(!dumps.exists());
}

#[test]
fn raw_and_registry_bindings_refuse_the_same_invalid_chat_settings() {
    use symbiotic_ai_runtime::model::{ModelRegistry, OpenAiCompatibleChatProvider, ThinkingMode};
    for (thinking, effort) in [(Some(ThinkingMode::Disabled), "low"), (None, "")] {
        let mut config = registry_config();
        config["bindings"][0]["settings"]["thinking"] = json!(thinking);
        config["bindings"][0]["settings"]["reasoning_effort"] = json!(effort);
        let configured_error =
            ModelRegistry::from_json(&serde_json::to_vec(&config).unwrap()).unwrap_err();
        let raw = OpenAiCompatibleChatProvider::new(
            "example",
            "example-model",
            "http://127.0.0.1:9/v1",
            "",
        )
        .with_request_limit(65536)
        .with_response_limit(65536)
        .with_output_limit(1024)
        .with_thinking(thinking)
        .with_reasoning_effort(effort);
        let raw_error = match Runtime::in_memory()
            .unwrap()
            .chat(binding(raw).with_policy(policy()))
        {
            Err(error) => error,
            Ok(_) => panic!("invalid raw binding was accepted"),
        };
        assert!(matches!(raw_error, ModelError::InvalidRequest(_)));
        assert!(matches!(raw_error, ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::UnsupportedChatSettingsReasoningEffortRequiresThinkingAndMustBeNonempty)));
        assert!(matches!(configured_error, ModelError::InvalidRequest(symbiotic_core::DiagnosticCode::UnsupportedChatSettingsReasoningEffortRequiresThinkingAndMustBeNonempty)));
    }
}

#[tokio::test]
async fn injected_credential_results_without_a_boundary_are_refused_before_bookkeeping() {
    const KEY: &str = "synthetic-unprotected-credential-741";
    #[derive(Clone)]
    struct Unprotected {
        inner: Loopback,
        fail: bool,
    }
    impl ModelProvider for Unprotected {
        fn descriptor(&self) -> &ProviderDescriptor {
            self.inner.descriptor()
        }
    }
    #[async_trait]
    impl ChatProvider for Unprotected {
        async fn chat(&self, request: ChatRequest) -> Result<ChatResponse, ModelError> {
            if self.fail {
                return Err(ModelError::Auth(
                    symbiotic_core::DiagnosticCode::AuthenticationRejected,
                ));
            }
            let mut response = self.inner.chat(request).await?;
            response.text = KEY.into();
            response.raw_provider_response = Some(json!({"ignored": KEY}));
            Ok(response)
        }
    }
    for registry_path in [false, true] {
        for fail in [false, true] {
            let state = tempfile::tempdir().unwrap();
            let receipts = Arc::new(InMemoryReceiptSink::default());
            let traces = Arc::new(symbiotic_trace::InMemoryTraceSink::default());
            let runtime = Runtime::open(RuntimeConfig {
                state_dir: Some(state.path().join("state")),
                registry: Some(Arc::new(
                    symbiotic_ai_runtime::model::ModelRegistry::from_json(
                        &serde_json::to_vec(&registry_config()).unwrap(),
                    )
                    .unwrap(),
                )),
                receipt_sink: Some(receipts.clone()),
                trace_sink: Some(traces.clone()),
                ..RuntimeConfig::default()
            })
            .unwrap();
            let descriptor = symbiotic_ai_runtime::model::OpenAiCompatibleChatProvider::new(
                "example",
                "example-model",
                "http://127.0.0.1:9/v1",
                KEY,
            )
            .with_request_limit(65536)
            .with_response_limit(65536)
            .with_output_limit(1024)
            .descriptor()
            .clone();
            let mut inner = Loopback::new(descriptor.identity.clone());
            inner.descriptor = descriptor;
            let raw = Unprotected { inner, fail };
            let binding = if registry_path {
                runtime
                    .registry_binding(
                        &symbiotic_core::TenantId("tenant".into()),
                        &symbiotic_core::ProviderPrincipalId("provider".into()),
                        raw,
                    )
                    .unwrap()
            } else {
                binding(raw).with_policy(policy())
            };
            let provider = runtime.chat(binding).unwrap();
            let error = provider.chat(request("ordinary prompt")).await.unwrap_err();
            assert!(matches!(error, ModelError::Provider(_)));
            for text in [
                error.to_string(),
                serde_json::to_string(&receipts.receipts()).unwrap(),
                serde_json::to_string(&traces.records()).unwrap(),
            ] {
                assert!(!text.contains(KEY));
            }
            let mut dirs = vec![state.path().to_path_buf()];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(dir).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        dirs.push(path);
                    } else {
                        let bytes = std::fs::read(path).unwrap();
                        assert!(!bytes.windows(KEY.len()).any(|part| part == KEY.as_bytes()));
                    }
                }
            }
        }
    }
}

#[test]
fn credential_adapter_validation_errors_have_no_text_payload() {
    use symbiotic_ai_runtime::model::{CredentialBoundary, OpenAiCompatibleChatProvider};
    use symbiotic_core::DiagnosticCode;
    const KEY: &str = "synthetic-validation-key-741";
    #[derive(Clone)]
    struct InvalidAdapter(OpenAiCompatibleChatProvider);
    impl ModelProvider for InvalidAdapter {
        fn descriptor(&self) -> &ProviderDescriptor {
            self.0.descriptor()
        }
        fn credential_fingerprint(&self) -> Option<String> {
            self.0.credential_fingerprint()
        }
        fn credential_boundary(&self) -> Option<&CredentialBoundary> {
            self.0.credential_boundary()
        }
        fn validate_configuration(&self) -> Result<(), ModelError> {
            // The associated compile-fail test proves this cannot contain KEY.
            Err(ModelError::Auth(DiagnosticCode::AuthenticationRejected))
        }
    }
    #[async_trait]
    impl ChatProvider for InvalidAdapter {
        async fn chat(&self, _: ChatRequest) -> Result<ChatResponse, ModelError> {
            panic!("invalid configuration must refuse before dispatch")
        }
    }
    let adapter = InvalidAdapter(OpenAiCompatibleChatProvider::new(
        "fixture",
        "fixture",
        "http://localhost",
        KEY,
    ));
    let result = Runtime::in_memory()
        .unwrap()
        .chat(binding(adapter).with_policy(policy()));
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("invalid configuration was accepted"),
    };
    assert!(matches!(
        error,
        ModelError::Auth(DiagnosticCode::AuthenticationRejected)
    ));
    assert!(!format!("{error:?} {error}").contains(KEY));
}

#[tokio::test]
async fn restored_stopped_and_exhausted_dead_items_cannot_surface_stored_text() {
    const KEY: &str = "synthetic-stored-provider-key-741";
    for stopped in [true, false] {
        let dir = private_tempdir();
        let failure = if stopped {
            ModelError::Auth(symbiotic_core::DiagnosticCode::AuthenticationRejected)
        } else {
            ModelError::Unavailable(symbiotic_core::DiagnosticCode::HttpUnavailable)
        };
        let broken = Loopback::new(unique_identity()).failing(failure.clone());
        let bind = || {
            binding(broken.clone())
                .with_policy(policy())
                .with_response_cache(ResponseCacheMode::Default)
        };
        let runtime = persistent(dir.path());
        let provider = runtime.chat(bind()).unwrap();
        let first = provider.chat(request("restored")).await.unwrap_err();
        assert_eq!(
            std::mem::discriminant(&first),
            std::mem::discriminant(&failure)
        );
        drop(provider);
        drop(runtime);
        let database = dir.path().join(symbiotic_ai_runtime::QUEUE_DATABASE);
        let conn = rusqlite::Connection::open(database).unwrap();
        let status: String = conn
            .query_row("select status from queue_items", [], |row| row.get(0))
            .unwrap();
        assert_eq!(status, if stopped { "stopped" } else { "dead" });
        let restored = persistent(dir.path())
            .chat(bind())
            .unwrap()
            .chat(request("restored"))
            .await
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&restored),
            std::mem::discriminant(&failure)
        );
        assert!(!format!("{restored:?} {restored}").contains(KEY));
        if !stopped {
            assert_eq!(
                restored.code(),
                symbiotic_core::DiagnosticCode::AttemptBudgetExhausted
            );
        }
        // Corrupt current state: decoding must reject unknown codes without repeating the bytes.
        conn.execute("update queue_items set last_error = ?1", [KEY])
            .unwrap();
        drop(conn);
        let provider = persistent(dir.path()).chat(bind()).unwrap();
        let restored = provider.chat(request("restored")).await.unwrap_err();
        assert!(matches!(restored, ModelError::Queue(_)), "{restored:?}");
        assert!(!format!("{restored:?} {restored}").contains(KEY));
        assert_eq!(broken.calls.load(Ordering::SeqCst), 1);
    }
}
