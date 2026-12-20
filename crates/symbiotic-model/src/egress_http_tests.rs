use super::*;

#[tokio::test]
async fn regression_http_connect_failure_has_per_call_zero_charge_evidence() {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let provider = JevClassifierProvider::new("op", "model", &endpoint, "")
            .with_timeout(1)
            .unwrap();
        let request = ClassifyRequest::new(
            serde_json::Map::new(),
            vec![ClassifierQuestion::noul("answer", "yes?", None, None)],
        );
        for scoped in [false, true] {
            let call = provider.classify(request.clone());
            let error = if scoped {
                with_egress_http_observations(call).await
            } else {
                call.await
            }
            .unwrap_err();
            assert!(matches!(error.primary(), ModelError::Unavailable(_)));
            assert_eq!(provider.failure_charge(&error), FailureCharge::KnownZero);
            let decorated = error.with_diagnostics([DiagnosticCode::StorageFailure]);
            assert_eq!(
                provider.failure_charge(&decorated),
                FailureCharge::KnownZero
            );
            assert_eq!(
                provider.failure_charge(&ModelError::Unavailable(DiagnosticCode::HttpUnavailable)),
                FailureCharge::Unknown
            );
        }
    })
    .await
    .expect("refused connections must finish within three seconds");
}

#[tokio::test]
async fn regression_http_tls_setup_failure_is_zero_but_connect_timeout_is_unknown() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        for stall in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("https://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut byte = [0; 1];
                stream.read_exact(&mut byte).await.unwrap();
                if stall {
                    std::future::pending::<()>().await;
                } else {
                    stream.write_all(b"invalid TLS handshake").await.unwrap();
                }
            });
            // The rejection is driven by invalid TLS bytes, not a deadline.
            // Only the stalled handshake needs a connect timeout.
            let client = http_client_builder();
            let client = if stall {
                client.connect_timeout(std::time::Duration::from_millis(100))
            } else {
                client
            }
            .build()
            .unwrap();
            let transport_error = client.get(endpoint).send().await.unwrap_err();
            assert!(transport_error.is_connect());
            assert_eq!(transport_error.is_timeout(), stall);
            let error =
                with_egress_http_observations(async { http_send_error(transport_error) }).await;
            server.abort();
            assert_eq!(
                StaticChatProvider::new("unused").failure_charge(&error),
                if stall {
                    FailureCharge::Unknown
                } else {
                    FailureCharge::KnownZero
                }
            );
            if stall {
                assert!(matches!(error.primary(), ModelError::Timeout(_)));
            }
        }
    })
    .await
    .expect("TLS setup fixtures must finish within three seconds");
}

#[tokio::test]
async fn regression_http_status_failure_has_unknown_charge() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut byte = [0; 1];
            stream.read_exact(&mut byte).await.unwrap();
            stream
                .write_all(b"HTTP/1.1 500 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });
        let error = with_egress_http_observations(provider_response_json(
            http_client(Some(1)).unwrap().get(endpoint),
            Some(1024),
            ModelError::Unavailable,
        ))
        .await
        .unwrap_err();
        server.await.unwrap();
        assert_eq!(error.http_details(), Some((500, None)));
        assert_eq!(
            StaticChatProvider::new("unused").failure_charge(&error),
            FailureCharge::Unknown
        );
    })
    .await
    .expect("HTTP status fixture must finish within three seconds");
}

#[tokio::test]
async fn regression_openai_reasoning_echoes_are_not_usage_identities() {
    assert_reasoning_echoes_are_not_usage_identities(&[
        serde_json::json!({"choices":[{"message":{
            "content":"OK", "reasoning_content":"PRIVATE_REASONING"
        }}]}),
        serde_json::json!({"choices":[{"message":{
            "content":"OK", "reasoning":"PRIVATE_REASONING"
        }}]}),
        serde_json::json!({"choices":[{"message":{
            "content":"OK", "reasoning_details":[{"text":"PRIVATE_REASONING"}]
        }}]}),
        serde_json::json!({"choices":[{"message":{
            "content":"OK", "thinking":"PRIVATE_REASONING"
        }}]}),
    ])
    .await;
}

#[tokio::test]
async fn regression_anthropic_reasoning_echoes_are_not_usage_identities() {
    assert_reasoning_echoes_are_not_usage_identities(&[
        serde_json::json!({"content":[
            {"type":"text","text":"OK"},
            {"type":"thinking","thinking":"PRIVATE_REASONING","signature":"sig"}
        ]}),
        serde_json::json!({"content":[
            {"type":"text","text":"OK"},
            {"type":"thinking","thinking":"private","signature":"PRIVATE_REASONING"}
        ]}),
        serde_json::json!({"content":[
            {"type":"text","text":"OK"},
            {"type":"redacted_thinking","data":"PRIVATE_REASONING"}
        ]}),
    ])
    .await;
}

async fn assert_reasoning_echoes_are_not_usage_identities(responses: &[Value]) {
    with_egress_http_observations(async {
        for mut raw in responses.iter().cloned() {
            for identity_field in ["id", "model"] {
                for echo in [false, true] {
                    raw["id"] = serde_json::json!("fixture-id");
                    raw["model"] = serde_json::json!("served-model");
                    if echo {
                        raw[identity_field] = serde_json::json!("PRIVATE_REASONING");
                    }
                    let mut trace = success_trace(
                        &StaticChatProvider::new("OK").descriptor,
                        None,
                        None,
                        String::new(),
                        Some("OK"),
                    );
                    trace.metadata = serde_json::json!({"provider": {
                        "response_id": raw["id"], "served_model": raw["model"]
                    }});
                    provider_usage_identity(&mut trace, &raw, |_| false);
                    let identity = if identity_field == "id" {
                        &trace.usage.response_id
                    } else {
                        &trace.usage.served_model
                    };
                    assert_eq!(identity.is_none(), echo, "{identity_field}: {raw}");
                    if !echo {
                        assert_eq!(
                            identity.as_deref(),
                            Some(if identity_field == "id" {
                                "fixture-id"
                            } else {
                                "served-model"
                            })
                        );
                    }
                    assert_eq!(trace.metadata.get(RUNTIME_DIAGNOSTICS).is_some(), echo);
                    assert!(!trace.metadata.to_string().contains("PRIVATE_REASONING"));
                }
            }
        }
    })
    .await;
}

#[test]
fn regression_payload_boundary_screens_unscoped_reasoning_and_metadata() {
    assert!(!egress_observations_enabled());
    for raw in [
        serde_json::json!({"id":"PRIVATE_REASONING", "model":"PRIVATE_REASONING",
            "choices":[{"message":{"content":"OK","reasoning":"PRIVATE_REASONING"}}]}),
        serde_json::json!({"id":"PRIVATE_REASONING", "model":"PRIVATE_REASONING",
            "content":[{"type":"thinking","thinking":"PRIVATE_REASONING"}]}),
    ] {
        let mut trace = success_trace(
            &StaticChatProvider::new("OK").descriptor,
            None,
            None,
            String::new(),
            Some("OK"),
        );
        trace.metadata = serde_json::json!({"provider": {
            "response_id": raw["id"], "served_model": raw["model"]
        }});
        provider_usage_identity(&mut trace, &raw, |_| false);
        assert!(trace.usage.response_id.is_none());
        assert!(trace.usage.served_model.is_none());
        assert!(!trace.metadata.to_string().contains("PRIVATE_REASONING"));
        assert_eq!(
            trace.metadata[RUNTIME_DIAGNOSTICS][0]["kind"],
            "invalid_usage_identity"
        );
    }
}

#[tokio::test]
async fn regression_payload_boundary_screens_identity_occurrences_in_reasoning() {
    with_egress_http_observations(async {
        for identity in ["chatcmpl-PRIVATE_REASONING", "PRIVATE_REASONING-suffix", "REASONING"] {
            for payload in [
                serde_json::json!({"choices":[{"message":{"content":"OK","reasoning_content":format!("prefix {identity} suffix")}}]}),
                serde_json::json!({"content":[{"type":"thinking","thinking":format!("prefix {identity} suffix")}]}),
            ] {
                let mut raw = payload;
                raw["id"] = serde_json::json!(identity);
                raw["model"] = serde_json::json!(identity);
                let mut trace = success_trace(
                    &StaticChatProvider::new("OK").descriptor, None, None, String::new(), Some("OK"),
                );
                provider_usage_identity(&mut trace, &raw, |_| false);
                assert!(trace.usage.response_id.is_none(), "{identity}");
                assert!(trace.usage.served_model.is_none(), "{identity}");
            }
        }
    }).await;
}

#[tokio::test]
async fn regression_payload_boundary_preserves_protocol_label_identities() {
    with_egress_http_observations(async {
        for label in [
            "assistant",
            "stop",
            "text",
            "thinking",
            "reasoning.text",
            "end_turn",
        ] {
            let raw = serde_json::json!({"id":label,"model":label,
                "choices":[{"message":{"role":"assistant","content":"OK","reasoning_content":"",
                    "reasoning_details":[{"type":"reasoning.text","text":"PRIVATE_REASONING"}]},
                    "finish_reason":"stop"}],
                "stop_reason":"end_turn",
                "content":[{"type":"text","text":"OK"},
                    {"type":"thinking","thinking":"PRIVATE_REASONING","signature":"sig"}]
            });
            let mut trace = success_trace(
                &StaticChatProvider::new("OK").descriptor,
                None,
                None,
                String::new(),
                Some("OK"),
            );
            provider_usage_identity(&mut trace, &raw, |_| false);
            assert_eq!(trace.usage.response_id.as_deref(), Some(label));
            assert_eq!(trace.usage.served_model.as_deref(), Some(label));
            assert!(trace.metadata.get(RUNTIME_DIAGNOSTICS).is_none());
        }
    })
    .await;
}

#[test]
fn regression_identity_screen_preserves_known_finish_labels() {
    for label in [
        "stop",
        "end_turn",
        "stop_sequence",
        "length",
        "max_tokens",
        "model_context_window_exceeded",
        "content_filter",
        "tool_calls",
        "function_call",
        "other",
    ] {
        let raw = serde_json::json!({"id":label,"model":label,
            "choices":[{"message":{"content":"OK"},"finish_reason":label}],
            "content":[{"type":"text","text":"OK"}],"stop_reason":label
        });
        let mut trace = success_trace(
            &StaticChatProvider::new("OK").descriptor,
            None,
            None,
            String::new(),
            Some("OK"),
        );
        provider_usage_identity(&mut trace, &raw, |_| false);
        assert_eq!(trace.usage.response_id.as_deref(), Some(label));
        assert_eq!(trace.usage.served_model.as_deref(), Some(label));
        assert!(trace.metadata.get(RUNTIME_DIAGNOSTICS).is_none());
    }
}

#[test]
fn regression_payload_boundary_preserves_short_payload_identities() {
    for payload in [
        serde_json::json!({"choices":[{"message":{"content":"OK","reasoning_content":"4"}}]}),
        serde_json::json!({"choices":[{"message":{"content":"OK","reasoning":"4"}}]}),
        serde_json::json!({"choices":[{"message":{"content":"OK","reasoning_details":[{"text":"4"}]}}]}),
        serde_json::json!({"choices":[{"message":{"content":"OK","thinking":"4"}}]}),
        serde_json::json!({"content":[{"type":"text","text":"OK"},{"type":"thinking","thinking":"4"}]}),
        serde_json::json!({"content":[{"type":"text","text":"OK"},{"type":"thinking","signature":"4"}]}),
        serde_json::json!({"content":[{"type":"text","text":"OK"},{"type":"redacted_thinking","data":"4"}]}),
        serde_json::json!({"choices":[{"message":{"content":"4",
            "reasoning_content":"PRIVATE_REASONING"}}]}),
        serde_json::json!({"choices":[{"message":{"content":[{"text":"4"}],
            "reasoning_details":[{"text":"PRIVATE_REASONING"}]}}]}),
        serde_json::json!({"choices":[{"message":{"refusal":"4",
            "reasoning":"PRIVATE_REASONING"}}]}),
        serde_json::json!({"content":[{"type":"text","text":"4"},
            {"type":"thinking","thinking":"PRIVATE_REASONING","signature":"sig"},
            {"type":"redacted_thinking","data":"REDACTED_REASONING"}]}),
    ] {
        let mut raw = payload;
        raw["id"] = serde_json::json!("chatcmpl-4abc");
        raw["model"] = serde_json::json!("gpt-4.1");
        let mut trace = success_trace(
            &StaticChatProvider::new("4").descriptor,
            None,
            None,
            String::new(),
            Some("4"),
        );
        trace.metadata = serde_json::json!({"provider": {
            "response_id": raw["id"], "served_model": raw["model"]
        }});
        provider_usage_identity(&mut trace, &raw, |_| false);
        assert_eq!(trace.usage.response_id.as_deref(), Some("chatcmpl-4abc"));
        assert_eq!(trace.usage.served_model.as_deref(), Some("gpt-4.1"));
        assert_eq!(trace.metadata["provider"]["response_id"], "chatcmpl-4abc");
        assert_eq!(trace.metadata["provider"]["served_model"], "gpt-4.1");
        assert!(trace.metadata.get(RUNTIME_DIAGNOSTICS).is_none());

        // The identity-in-payload comparison still rejects exact echoes.
        raw["id"] = serde_json::json!("4");
        raw["model"] = serde_json::json!("4");
        provider_usage_identity(&mut trace, &raw, |_| false);
        assert!(trace.usage.response_id.is_none());
        assert!(trace.usage.served_model.is_none());
        assert!(trace.metadata["provider"].get("response_id").is_none());
        assert!(trace.metadata["provider"].get("served_model").is_none());
        assert_eq!(
            trace.metadata[RUNTIME_DIAGNOSTICS][0]["kind"],
            "invalid_usage_identity"
        );
    }
}

#[tokio::test]
async fn usage_identity_drops_invalid_fields_and_preserves_valid_fields() {
    let new_trace = || {
        success_trace(
            &StaticChatProvider::new("OK").descriptor,
            None,
            None,
            String::new(),
            None,
        )
    };
    with_egress_http_observations(async {
        for raw in [
            serde_json::json!({"id":null}),
            serde_json::json!({"id":123}),
            serde_json::json!({"id":""}),
            serde_json::json!({"id":"private\nanswer"}),
            serde_json::json!({"model":false}),
            serde_json::json!({"model":"private answer"}),
            serde_json::json!({"id":"a".repeat(129)}),
            serde_json::json!({"model":"a".repeat(129)}),
            serde_json::json!({"id":"é"}),
            serde_json::json!({"created":-1}),
            serde_json::json!({"created":null}),
            serde_json::json!({"created":1.5}),
            serde_json::json!({"created":u64::MAX}),
        ] {
            let mut trace = new_trace();
            provider_usage_identity(&mut trace, &raw, |_| false);
            assert!(trace.usage.response_id.is_none());
            assert!(trace.usage.served_model.is_none());
            assert!(trace.usage.created.is_none());
            assert_eq!(
                trace.metadata[RUNTIME_DIAGNOSTICS][0]["error"],
                "invalid_response"
            );
        }
        for (id, model) in [
            ("msg_0123456789abcdef", "claude-sonnet-4-20250514"),
            ("7c971547-8bcc-4a91-8e10-00466eef5216", "deepseek-chat"),
            ("namespace/response:123", "namespace/model:version"),
            (&"a".repeat(128), &"m".repeat(128)),
        ] {
            let mut trace = new_trace();
            provider_usage_identity(
                &mut trace,
                &serde_json::json!({"id":id,"model":model,"created":0}),
                |_| false,
            );
            assert_eq!(trace.usage.response_id.as_deref(), Some(id));
            assert_eq!(trace.usage.served_model.as_deref(), Some(model));
            assert_eq!(trace.usage.created, Some(0));
            assert!(trace.metadata.get(RUNTIME_DIAGNOSTICS).is_none());
        }
        let mut trace = new_trace();
        provider_usage_identity(&mut trace, &serde_json::json!({}), |_| false);
        assert!(trace.metadata.get(RUNTIME_DIAGNOSTICS).is_none());
    })
    .await;
}

#[test]
fn consumer_profile_retry_after_is_typed_and_survives_diagnostics() {
    let now = chrono::DateTime::parse_from_rfc2822("Wed, 21 Oct 2015 07:27:00 GMT")
        .unwrap()
        .with_timezone(&Utc);
    for (value, seconds) in [
        ("7", 7),
        ("Wed, 21 Oct 2015 07:28:00 GMT", 60),
        ("Wednesday, 21-Oct-15 07:28:00 GMT", 60),
        ("Wed Oct 21 07:28:00 2015", 60),
        ("Wed, 21 Oct 2015 07:26:00 GMT", 0),
    ] {
        assert_eq!(
            parse_retry_after(&reqwest::header::HeaderValue::from_str(value).unwrap(), now)
                .unwrap(),
            seconds
        );
    }
    for invalid in ["", "later", "-1", "18446744073709551616"] {
        assert!(
            parse_retry_after(
                &reqwest::header::HeaderValue::from_str(invalid).unwrap(),
                now
            )
            .is_err()
        );
    }
    let error = ModelError::Http {
        primary: Box::new(ModelError::RateLimited(DiagnosticCode::HttpRateLimited)),
        status: 429,
        retry_after_seconds: Some(7),
    };
    assert!(matches!(error.primary(), ModelError::RateLimited(_)));
    assert_eq!(error.http_details(), Some((429, Some(7))));
    #[cfg(feature = "queue")]
    {
        assert!(is_transient(&error));
        assert_eq!(error_class(&error), FailureClass::RateLimited);
        let decorated = error.with_diagnostics([DiagnosticCode::StorageFailure]);
        assert_eq!(decorated.http_details(), Some((429, Some(7))));
    }
}

#[tokio::test]
async fn consumer_profile_retry_after_absence_and_invalid_hints_remain_visible() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        for hint in ["", "Retry-After: 7\r\n", "Retry-After: invalid\r\n"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = [0; 1];
                stream.read_exact(&mut buffer).await.unwrap();
                stream.write_all(format!("HTTP/1.1 429 Limited\r\n{hint}Content-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            });
            let error = with_egress_http_observations(provider_response_json(http_client(Some(1)).unwrap().get(url), Some(1024), ModelError::Unavailable)).await.unwrap_err();
            server.await.unwrap();
            if hint.contains("invalid") {
                assert!(matches!(error.primary(), ModelError::RateLimited(_)));
                assert_eq!(error.diagnostics(), &[DiagnosticCode::InvalidResponse]);
                assert_eq!(error.http_details(), Some((429, None)));
            } else {
                assert!(matches!(error.primary(), ModelError::RateLimited(_)));
                assert_eq!(error.http_details(), Some((429, if hint.is_empty() {None} else {Some(7)})));
            }
        }
    }).await.expect("retry hint fixtures must finish within three seconds");
}

#[tokio::test]
async fn regression_direct_and_egress_transport_errors_keep_their_contracts() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        for scoped in [false, true] {
            for phase in ["send", "closed", "read", "truncated"] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut buffer = [0; 1];
                    stream.read_exact(&mut buffer).await.unwrap();
                    if phase != "send" && phase != "closed" {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n")
                            .await
                            .unwrap();
                    }
                    if phase != "truncated" && phase != "closed" {
                        std::future::pending::<()>().await;
                    }
                });
                let client = http_client_builder()
                    .timeout(std::time::Duration::from_millis(100))
                    .build()
                    .unwrap();
                let call =
                    provider_response_json(client.get(url), Some(1024), ModelError::Unavailable);
                let error = if scoped {
                    with_egress_http_observations(call).await
                } else {
                    call.await
                }
                .unwrap_err();
                server.abort();
                assert_eq!(
                    StaticChatProvider::new("unused").failure_charge(&error),
                    FailureCharge::Unknown
                );
                let expected = if scoped && matches!(phase, "send" | "read") {
                    ModelError::Timeout(DiagnosticCode::HttpTimeout)
                } else if !scoped && matches!(phase, "read" | "truncated") {
                    ModelError::Unavailable(DiagnosticCode::ProviderResponseReadFailed)
                } else {
                    ModelError::Unavailable(DiagnosticCode::HttpUnavailable)
                };
                assert_eq!(
                    std::mem::discriminant(&error),
                    std::mem::discriminant(&expected),
                    "scoped={scoped}, phase={phase}: {error:?}"
                );
                assert_eq!(error.code(), expected.code());
            }
        }
    })
    .await
    .expect("transport fixtures must finish within three seconds");
}

#[tokio::test]
async fn consumer_profile_send_and_body_read_timeouts_keep_their_class() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(std::time::Duration::from_secs(4), async {
        for headers_first in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = [0; 1];
                stream.read_exact(&mut buffer).await.unwrap();
                if headers_first {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n")
                        .await
                        .unwrap();
                }
                std::future::pending::<()>().await;
            });
            let client = http_client_builder()
                .timeout(std::time::Duration::from_millis(100))
                .build()
                .unwrap();
            let result = with_egress_http_observations(provider_response_json(
                client.get(url),
                Some(1024),
                ModelError::Unavailable,
            ))
            .await;
            server.abort();
            assert!(
                matches!(result, Err(ModelError::Timeout(_))),
                "headers_first={headers_first}: {result:?}"
            );
        }
    })
    .await
    .expect("two short transport timeouts must finish within four seconds");
}
