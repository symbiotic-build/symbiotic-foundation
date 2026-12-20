use super::*;

#[tokio::test]
async fn jobs_authenticated_owner_purge_removes_only_owners_copies() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new(200, "saved answer".into(), Duration::ZERO).await;
        let mut foreign_route = fixture.config.routes[0].clone();
        foreign_route.tenant = "foreign-tenant".into();
        fixture.config.routes.push(foreign_route);
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process.clone());
        let runtime = symbiotic_ai_runtime::Runtime::open(symbiotic_ai_runtime::RuntimeConfig {
            state_dir: Some(fixture.config.state_dir.clone()),
            ..Default::default()
        })
        .unwrap();
        let jobs = runtime
            .model_jobs(jobs_scope(), fixture.config.jobs.clone())
            .unwrap();
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        let receipt = |reference: &str| -> (String, Option<String>, Option<String>) {
            conn.query_row(
                "SELECT state,usage,recovery FROM spend_receipts WHERE reference=?1",
                [reference],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
        };
        let mut ids = Vec::new();
        for owner in ["input-owner", "other-owner"] {
            for waiting in [false, true] {
                let mut input = queued(&fixture, &format!("{owner}-{waiting}"));
                input.owners = vec![owner.into()];
                if waiting {
                    input.admission.attempt.expires_at = unix_seconds();
                    input.admission = AdmissionKey::new(KEY.to_vec())
                        .unwrap()
                        .sign_attempt(input.admission.attempt)
                        .unwrap();
                }
                let id = enqueue_id(&client, input).await;
                let row = wait_job(
                    &client,
                    &id,
                    if waiting {
                        JobState::AwaitingAdmission
                    } else {
                        JobState::Succeeded
                    },
                )
                .await;
                let accounting = row.receipt.as_deref().map(receipt);
                if let Some((state, usage, recovery)) = &accounting {
                    assert_eq!(state, "settled");
                    assert!(usage.is_some() && recovery.is_some());
                }
                ids.push((owner, waiting, id, row.receipt, accounting));
            }
        }
        // The same owner in another authenticated queue must remain untouched.
        let mut foreign_scope = jobs_scope();
        foreign_scope.queue = "other-queue".into();
        let foreign_client = JobsClient::new(
            client.clone(),
            foreign_scope.clone(),
            AdmissionKey::new(KEY.to_vec()).unwrap(),
        );
        let mut foreign_input = queued(&fixture, "foreign-owner-copy");
        foreign_input.admission.attempt.job_queue = Some(foreign_scope.queue.clone());
        foreign_input.admission.attempt.expires_at = unix_seconds();
        foreign_input.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(foreign_input.admission.attempt)
            .unwrap();
        let foreign_ids = foreign_client.enqueue(vec![foreign_input]).await.unwrap();
        let Enqueued::Inserted(foreign_id) = &foreign_ids[0] else {
            panic!("foreign queue enqueue")
        };
        let foreign_jobs = runtime
            .model_jobs(foreign_scope, fixture.config.jobs.clone())
            .unwrap();

        // Leave another tenant's answer expired between independent maintenance sweeps.
        let key = AdmissionKey::new(KEY.to_vec()).unwrap();
        exchange(
            &process,
            Operation::PublishGrantRevision(
                key.sign_grant_revision(GrantRevision {
                    tenant: "foreign-tenant".into(),
                    incarnation: "incarnation".into(),
                    revision: 1,
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
        let (admission, payload) = fixture.attempt("foreign-expired-answer", 1, 1);
        let mut attempt = admission.attempt;
        attempt.tenant = "foreign-tenant".into();
        let admission = key.sign_attempt(attempt).unwrap();
        let granted = permit(&process, &admission).await;
        let foreign_digest = granted.attempt_digest.clone();
        dispatched(
            exchange(&process, inject(admission, payload, granted))
                .await
                .unwrap(),
        );
        assert_eq!(
            conn.execute(
                "UPDATE egress_permits SET recovery_expires_at=0 WHERE attempt_digest=?1",
                [&foreign_digest],
            )
            .unwrap(),
            1
        );
        let foreign_result = || -> String {
            conn.query_row(
                "SELECT result FROM egress_permits WHERE attempt_digest=?1",
                [&foreign_digest],
                |row| row.get(0),
            )
            .expect("owner purge must retain the expired foreign answer")
        };
        let before = foreign_result();

        // Decode the new public wire command so this regression also runs on the base.
        let command = serde_json::from_value(
            serde_json::json!({"operation": "purge_owner", "body": "input-owner"}),
        )
        .expect("owner purge must be a public job command");
        let reply = job_call(&client, command).await.unwrap();
        assert_eq!(
            serde_json::to_value(reply).unwrap(),
            serde_json::json!({"reply": "purged", "body": 2})
        );
        assert_eq!(foreign_result(), before);
        let symbiotic_queue::jobs::JobResponse::Job(Some(foreign)) = foreign_jobs
            .request(symbiotic_queue::jobs::JobRequest::Get(foreign_id.clone()))
            .await
            .unwrap()
        else {
            panic!("foreign queue copy")
        };
        assert!(!foreign.purged);
        assert_eq!(foreign.owners, ["input-owner"]);
        assert!(foreign.payload.is_some() && foreign.admission.is_some());
        assert_eq!(
            JobsClient::new(
                client,
                jobs_scope(),
                AdmissionKey::new(KEY.to_vec()).unwrap()
            )
            .purge_owner("input-owner".into())
            .await
            .unwrap(),
            0
        );
        assert_eq!(foreign_result(), before);
        for (owner, waiting, id, reference, accounting) in ids {
            let symbiotic_queue::jobs::JobResponse::Job(Some(row)) = jobs
                .request(symbiotic_queue::jobs::JobRequest::Get(id))
                .await
                .unwrap()
            else {
                panic!("job")
            };
            if owner == "input-owner" {
                assert_eq!(row.state, JobState::Purged);
                assert!(row.purged && row.owners.is_empty());
                assert!(row.payload.is_none() && row.admission.is_none() && row.output.is_none());
                if let Some(reference) = reference {
                    let (state, usage, recovery) = receipt(&reference);
                    let before = accounting.unwrap();
                    assert_eq!((state, usage), (before.0, before.1));
                    assert!(recovery.is_none());
                }
            } else {
                assert!(!row.purged);
                assert_eq!(row.owners, ["other-owner"]);
                assert_eq!(
                    row.state,
                    if waiting {
                        JobState::AwaitingAdmission
                    } else {
                        JobState::Succeeded
                    }
                );
                if waiting {
                    assert!(row.payload.is_some() && row.admission.is_some());
                }
                if let Some(reference) = reference {
                    assert_eq!(Some(receipt(&reference)), accounting);
                }
            }
        }
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
    })
    .await
    .expect("bounded authenticated owner purge");
}

#[tokio::test]
async fn jobs_owner_purge_refuses_unsigned_and_wrong_scope_before_mutation() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process);
        let mut input = queued(&fixture, "purge-refused");
        input.admission.attempt.expires_at = unix_seconds();
        input.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(input.admission.attempt)
            .unwrap();
        let id = enqueue_id(&client, input).await;
        wait_job(&client, &id, JobState::AwaitingAdmission).await;
        let saved = enqueue_id(&client, queued(&fixture, "purge-refused-saved")).await;
        wait_job(&client, &saved, JobState::Succeeded).await;
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        // A refused purge must not even perform generic expiry maintenance.
        assert_eq!(
            conn.execute(
                "UPDATE egress_permits SET recovery_expires_at=0,result='synthetic expired result'",
                []
            )
            .unwrap(),
            1
        );
        let key = AdmissionKey::new(KEY.to_vec()).unwrap();
        let command: JobsCommand = serde_json::from_value(
            serde_json::json!({"operation": "purge_owner", "body": "input-owner"}),
        )
        .expect("owner purge must be a public job command");
        for tamper in ["unsigned", "tenant", "incarnation", "queue", "owner"] {
            let mut signed = key
                .sign_jobs(JobsRequest {
                    scope: jobs_scope(),
                    command: command.clone(),
                })
                .unwrap();
            match tamper {
                "unsigned" => signed.authentication.clear(),
                "tenant" => signed.request.scope.tenant = "other".into(),
                "incarnation" => signed.request.scope.incarnation = "other".into(),
                "queue" => signed.request.scope.queue = "other".into(),
                _ => {
                    signed.request.command = serde_json::from_value(
                        serde_json::json!({"operation": "purge_owner", "body": "other-owner"}),
                    )
                    .unwrap()
                }
            }
            assert!(
                matches!(
                    client
                        .exchange(Request {
                            version: PROTOCOL_VERSION,
                            operation: signed.operation()
                        })
                        .await
                        .unwrap()
                        .result,
                    Err(EgressError::Unauthorized)
                ),
                "{tamper}"
            );
        }
        let mut foreign = jobs_scope();
        foreign.tenant = "other".into();
        let empty_queue = JobScope {
            queue: String::new(),
            ..jobs_scope()
        };
        for scope in [foreign, empty_queue] {
            let signed = key
                .sign_jobs(JobsRequest {
                    scope,
                    command: command.clone(),
                })
                .unwrap();
            assert!(matches!(
                client
                    .exchange(Request {
                        version: PROTOCOL_VERSION,
                        operation: signed.operation()
                    })
                    .await
                    .unwrap()
                    .result,
                Err(EgressError::Unauthorized)
            ));
        }
        let mismatched = key
            .sign_jobs(JobsRequest {
                scope: jobs_scope(),
                command: JobsCommand::JobStatus(id.clone()),
            })
            .unwrap();
        assert!(matches!(
            client
                .exchange(Request {
                    version: PROTOCOL_VERSION,
                    operation: Operation::PurgeOwner(Box::new(mismatched))
                })
                .await
                .unwrap()
                .result,
            Err(EgressError::InvalidRequest)
        ));
        let mut mismatched = key
            .sign_jobs(JobsRequest {
                scope: jobs_scope(),
                command,
            })
            .unwrap();
        mismatched.authentication.clear();
        assert!(matches!(
            client
                .exchange(Request {
                    version: PROTOCOL_VERSION,
                    operation: Operation::CancelJobs(Box::new(mismatched))
                })
                .await
                .unwrap()
                .result,
            Err(EgressError::InvalidRequest)
        ));
        assert_eq!(
            conn.query_row("SELECT result FROM egress_permits", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "synthetic expired result"
        );
        let row = wait_job(&client, &id, JobState::AwaitingAdmission).await;
        assert!(!row.purged);
        assert_eq!(row.owners, ["input-owner"]);
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("bounded owner purge authentication rejection");
}

#[tokio::test]
async fn jobs_seven_operations_round_trip_on_both_transports_and_join_by_key() {
    for socket_mode in [false, true] {
        let fixture = Fixture::new(200, "job answer".into(), Duration::ZERO).await;
        let process = fixture.process().await;
        let server_task;
        let client: Box<dyn EgressClient> = if socket_mode {
            let listener = server::bind(&process).unwrap();
            server_task = Some(tokio::spawn(server::serve(process.clone(), listener)));
            Box::new(socket::UnixEgressClient {
                path: fixture.config.socket_path.clone(),
                max_frame_bytes: fixture.config.max_frame_bytes,
                timeout: Duration::from_secs(3),
            })
        } else {
            server_task = None;
            Box::new(InProcessEgressClient::new(process.clone()))
        };
        // Trait objects are wrapped by a concrete forwarding adapter for shared helpers.
        struct Client(Box<dyn EgressClient>);
        #[async_trait::async_trait]
        impl EgressClient for Client {
            async fn exchange(&self, request: Request) -> Result<Response, EgressError> {
                self.0.exchange(request).await
            }
        }
        let client = Client(client);
        let mut input = queued(&fixture, "six");
        if let ProviderPayload::Chat(request) = &mut input.payload {
            request.source = Some("private-source".into());
            request.role_binding = Some("private-role".into());
            request.metadata = serde_json::json!({"private": "private-payload-metadata"});
        }
        input.admission.attempt.input_digest = input.payload.digest().unwrap();
        input.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(input.admission.attempt)
            .unwrap();
        let id = enqueue_id(&client, input.clone()).await;
        assert_eq!(enqueue_id(&client, input.clone()).await, id);
        let mut conflicting = input;
        conflicting.admission.attempt.manifest_ref = "changed-manifest".into();
        conflicting.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(conflicting.admission.attempt)
            .unwrap();
        assert!(matches!(
            job_call(&client, JobsCommand::EnqueueJobs(vec![conflicting])).await,
            Err(JobsClientError::Job(JobError::KeyConflict))
        ));
        wait_job(&client, &id, JobState::Succeeded).await;
        assert!(matches!(
            job_call(
                &client,
                JobsCommand::Completions {
                    after: None,
                    limit: 1,
                    max_bytes: 40,
                    wait_seconds: 0
                }
            )
            .await,
            Err(JobsClientError::Job(JobError::CompletionTooLarge { .. }))
        ));
        assert_eq!(
            wait_job(&client, &id, JobState::Succeeded)
                .await
                .delivery_generation,
            0
        );
        let JobsReply::Completions(page) = job_call(
            &client,
            JobsCommand::Completions {
                after: None,
                limit: 8,
                max_bytes: 65536,
                wait_seconds: 0,
            },
        )
        .await
        .unwrap() else {
            panic!("completions")
        };
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].output.as_ref().unwrap()["text"], "job answer");
        let encoded = serde_json::to_string(&page.items[0].output).unwrap();
        for private in ["private-source", "private-role", "private-payload-metadata"] {
            assert!(!encoded.contains(private));
        }
        let token = page.items[0].delivery.token.clone();
        assert!(
            matches!(job_call(&client, JobsCommand::AckJobs(vec![(token.clone(), Disposition::Accepted)])).await.unwrap(), JobsReply::Acked(ref results) if results == &[AckResult::Acked(Disposition::Accepted)])
        );
        assert!(
            matches!(job_call(&client, JobsCommand::AckJobs(vec![(token, Disposition::Discarded)])).await.unwrap(), JobsReply::Acked(ref results) if results == &[AckResult::AlreadyAcked(Disposition::Accepted)])
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        // Expired authority is stored and noticed, never silently dropped.
        let mut waiting = queued(&fixture, "cancel-awaiting");
        waiting.admission.attempt.expires_at = unix_seconds();
        waiting.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(waiting.admission.attempt)
            .unwrap();
        let mut successor = waiting.admission.attempt.clone();
        successor.attempt_ordinal = 2;
        successor.record_sequence = 2;
        let successor = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(successor)
            .unwrap();
        let waiting = enqueue_id(&client, waiting).await;
        wait_job(&client, &waiting, JobState::AwaitingAdmission).await;
        assert!(matches!(
            job_call(
                &client,
                JobsCommand::AdmitJob {
                    job: waiting.clone(),
                    admission: Box::new(successor)
                }
            )
            .await
            .unwrap(),
            JobsReply::Admitted
        ));
        wait_job(&client, &waiting, JobState::AwaitingAdmission).await;
        assert!(matches!(
            job_call(
                &client,
                JobsCommand::CancelJobs(Selector::Group("task".into()))
            )
            .await
            .unwrap(),
            JobsReply::Cancelled(1)
        ));
        wait_job(&client, &waiting, JobState::Cancelled).await;
        // The confirmed job already has no owner metadata or copies.
        assert!(matches!(
            job_call(&client, JobsCommand::PurgeOwner("input-owner".into()))
                .await
                .unwrap(),
            JobsReply::Purged(1)
        ));
        wait_job(&client, &waiting, JobState::Purged).await;
        assert!(matches!(
            job_call(&client, JobsCommand::PurgeOwner("input-owner".into()))
                .await
                .unwrap(),
            JobsReply::Purged(0)
        ));
        if let Some(task) = server_task {
            task.abort();
        }
    }
}

#[tokio::test]
async fn jobs_notice_polls_without_cursor_preserve_wire_and_byte_budget() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process);
        let mut input = queued(&fixture, "notice-without-cursor");
        input.admission.attempt.expires_at = unix_seconds();
        input.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(input.admission.attempt)
            .unwrap();
        let id = enqueue_id(&client, input).await;
        wait_job(&client, &id, JobState::AwaitingAdmission).await;
        let poll = |max_bytes| {
            job_call(
                &client,
                serde_json::from_value(serde_json::json!({
                    "operation": "completions",
                    "body": { "limit": 1, "max_bytes": max_bytes, "wait_seconds": 0 }
                }))
                .unwrap(),
            )
        };
        let JobsReply::Completions(page) = poll(65536).await.unwrap() else {
            panic!("notice page")
        };
        assert_eq!(page.notices.len(), 1);
        assert_eq!(page.notices[0].id, id);
        let old_body = serde_json::json!({ "items": page.items, "notices": page.notices });
        let max_bytes = serde_json::to_vec(&old_body).unwrap().len();
        let JobsReply::Completions(exact) = poll(max_bytes).await.unwrap() else {
            panic!("exact notice page")
        };
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PreviousCompletions {
            items: Vec<JobDelivery>,
            notices: Vec<symbiotic_queue::jobs::JobDiagnostic>,
        }
        let bytes = serde_json::to_vec(&exact).unwrap();
        assert_eq!(bytes.len(), max_bytes);
        let previous: PreviousCompletions = serde_json::from_slice(&bytes).unwrap();
        assert!(previous.items.is_empty());
        assert_eq!(previous.notices[0].id, id);
        assert!(exact.after.is_none());
        assert!(matches!(
            poll(max_bytes - 1).await,
            Err(JobsClientError::Job(JobError::CompletionTooLarge { job, bytes }))
                if job == id && bytes == max_bytes
        ));
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
    })
    .await
    .expect("bounded no-cursor completion compatibility");
}

#[tokio::test]
async fn jobs_notice_cursor_reaches_unresolved_notices_within_page_bounds() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process);
        let mut expected = Vec::new();
        for i in 0..5 {
            let mut input = queued(&fixture, &format!("notice-{i}"));
            input.admission.attempt.expires_at = unix_seconds();
            input.admission = AdmissionKey::new(KEY.to_vec())
                .unwrap()
                .sign_attempt(input.admission.attempt)
                .unwrap();
            let id = enqueue_id(&client, input).await;
            wait_job(&client, &id, JobState::AwaitingAdmission).await;
            expected.push(id);
        }
        expected.sort_by(|a, b| a.id.cmp(&b.id));
        // Exercise the optional cursor through the public wire encoding.
        let poll = |after: Option<String>, limit, max_bytes| {
            let client = &client;
            async move {
                let command = serde_json::from_value(serde_json::json!({
                    "operation": "completions",
                    "body": { "after": after, "limit": limit,
                        "max_bytes": max_bytes, "wait_seconds": 0 }
                }))
                .unwrap();
                let JobsReply::Completions(page) = job_call(client, command).await.unwrap() else {
                    panic!("notice page")
                };
                let wire = serde_json::to_value(&page).unwrap();
                let next = wire
                    .get("after")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                (page, next)
            }
        };
        let (first, next) = poll(Some(String::new()), 2, 65536).await;
        assert_eq!(
            first
                .notices
                .iter()
                .map(|n| n.id.clone())
                .collect::<Vec<_>>(),
            expected[..2]
        );
        assert_eq!(next.as_deref(), Some(expected[1].id.as_str()));
        let (repeated, repeated_next) = poll(None, 2, 65536).await;
        assert_eq!(repeated.notices[0].id, expected[0]);
        assert!(repeated_next.is_none());
        let mut seen = first
            .notices
            .iter()
            .map(|n| n.id.clone())
            .collect::<Vec<_>>();
        let mut after = next;
        for count in [2, 1, 0] {
            let (page, next) = poll(after.clone(), 2, 65536).await;
            assert!(page.items.is_empty());
            assert_eq!(page.notices.len(), count);
            seen.extend(page.notices.iter().map(|n| n.id.clone()));
            if let Some(last) = page.notices.last() {
                assert_eq!(next.as_deref(), Some(last.id.id.as_str()));
            } else {
                assert_eq!(next, after);
            }
            after = next;
        }
        assert_eq!(seen, expected);
        // Use an exact one-notice byte budget while the count allows two.
        let (one, _) = poll(Some(String::new()), 1, 65536).await;
        let max_bytes = serde_json::to_vec(&one).unwrap().len();
        assert!(matches!(
            job_call(&client, JobsCommand::Completions {
                after: Some(String::new()), limit: 2, max_bytes: max_bytes - 1, wait_seconds: 0,
            }).await,
            Err(JobsClientError::Job(JobError::CompletionTooLarge { job, bytes }))
                if job == expected[0] && bytes == max_bytes
        ));
        let mut after = Some(String::new());
        let mut seen = Vec::new();
        for id in &expected {
            let (page, next) = poll(after, 2, max_bytes).await;
            assert!(page.items.is_empty());
            assert_eq!(page.notices.len(), 1);
            assert_eq!(&page.notices[0].id, id);
            assert_eq!(serde_json::to_vec(&page).unwrap().len(), max_bytes);
            seen.push(page.notices[0].id.clone());
            after = next;
        }
        assert_eq!(seen, expected);
        let final_id = enqueue_id(&client, queued(&fixture, "notice-final")).await;
        wait_job(&client, &final_id, JobState::Succeeded).await;
        let after = Some(expected[0].id.clone());
        let (final_page, next) = poll(after.clone(), 1, 65536).await;
        assert_eq!(final_page.items[0].delivery.completion.id, final_id);
        assert!(final_page.notices.is_empty());
        assert_eq!(next, after);
        let (page, _) = poll(next, 2, 65536).await;
        assert_eq!(
            page.notices
                .iter()
                .map(|n| n.id.clone())
                .collect::<Vec<_>>(),
            expected[1..3]
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("bounded admission-notice pagination");
}

#[tokio::test]
async fn jobs_recheck_grants_after_account_wait_and_readmit_without_renewing_ceiling() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut fixture = Fixture::with_response_gate(
        200,
        "answer".into(),
        Duration::ZERO,
        "null",
        false,
        false,
        Some(gate.clone()),
    )
    .await;
    fixture.config.routes[0].max_in_flight = 1;
    fixture.config.routes[0].max_attempts = 1;
    fixture.config.routes[0].timeout_seconds = 5;
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process.clone());
    let first = enqueue_id(&client, queued(&fixture, "first")).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture.calls.load(Ordering::SeqCst) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let waiting = queued(&fixture, "waiting");
    let second = enqueue_id(&client, waiting.clone()).await;
    revoke(&process, 2).await;
    gate.add_permits(1);
    wait_job(&client, &first, JobState::Succeeded).await;
    let row = wait_job(&client, &second, JobState::AwaitingAdmission).await;
    assert_eq!(row.generation, 0);
    assert!(row.receipt.is_none());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    // A final and a notice coexist: finals are delivered first and notices cannot be acked.
    let JobsReply::Completions(page) = job_call(
        &client,
        JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        },
    )
    .await
    .unwrap() else {
        panic!("page")
    };
    assert_eq!(page.items.len(), 1);
    assert!(page.notices.is_empty());
    let JobsReply::Completions(page) = job_call(
        &client,
        JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        },
    )
    .await
    .unwrap() else {
        panic!("notice")
    };
    assert_eq!(page.notices[0].id, second);
    assert!(matches!(
        job_call(
            &client,
            JobsCommand::AckJobs(vec![(
                DeliveryToken {
                    job: second.clone(),
                    generation: 1
                },
                Disposition::Accepted
            )])
        )
        .await,
        Err(JobsClientError::Job(JobError::NotFinal))
    ));
    let mut successor = waiting.admission.attempt;
    successor.grant_revision = 2;
    successor.attempt_ordinal = 2;
    successor.record_sequence = 2;
    successor.recorded_at = unix_seconds();
    successor.expires_at = successor.recorded_at + 3600;
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(successor)
        .unwrap();
    assert!(matches!(
        job_call(
            &client,
            JobsCommand::AdmitJob {
                job: second.clone(),
                admission: Box::new(admission)
            }
        )
        .await
        .unwrap(),
        JobsReply::Admitted
    ));
    gate.add_permits(1);
    let row = wait_job(&client, &second, JobState::Succeeded).await;
    assert_eq!(row.generation, 1);
    assert_eq!(row.max_attempts, 1);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn jobs_expired_recovery_keeps_waiting_input_and_settles_without_output() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process);
    let mut input = queued(&fixture, "expired-recovery");
    input.admission.attempt.recovery_expires_at = unix_seconds() - 1;
    input.admission.attempt.expires_at = unix_seconds();
    input.admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(input.admission.attempt)
        .unwrap();
    let id = enqueue_id(&client, input.clone()).await;
    wait_job(&client, &id, JobState::AwaitingAdmission).await;
    let mut successor = input.admission.attempt;
    successor.attempt_ordinal = 2;
    successor.record_sequence = 2;
    // Renew authority after recovery expiry; recovery never controls execution.
    successor.recorded_at = unix_seconds();
    successor.expires_at = unix_seconds() + 3600;
    let admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(successor)
        .unwrap();
    job_call(
        &client,
        JobsCommand::AdmitJob {
            job: id.clone(),
            admission: Box::new(admission),
        },
    )
    .await
    .unwrap();
    let row = wait_job(&client, &id, JobState::Succeeded).await;
    assert!(row.result_expired && row.receipt.is_some());
    let JobsReply::Completions(page) = job_call(
        &client,
        JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        },
    )
    .await
    .unwrap() else {
        panic!("completion")
    };
    assert!(page.items[0].output.is_none());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn jobs_scope_and_mac_are_checked_before_any_control_operation() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process);
    let mut input = queued(&fixture, "foreign");
    input.admission.attempt.expires_at = unix_seconds();
    input.admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(input.admission.attempt)
        .unwrap();
    let id = enqueue_id(&client, input.clone()).await;
    wait_job(&client, &id, JobState::AwaitingAdmission).await;
    for field in ["tenant", "incarnation", "queue"] {
        let mut foreign = id.clone();
        match field {
            "tenant" => foreign.scope.tenant = "other".into(),
            "incarnation" => foreign.scope.incarnation = "other".into(),
            _ => foreign.scope.queue = "other".into(),
        }
        for command in [
            JobsCommand::JobStatus(foreign.clone()),
            JobsCommand::CancelJobs(Selector::Ids(vec![foreign.clone()])),
            JobsCommand::AckJobs(vec![(
                DeliveryToken {
                    job: foreign.clone(),
                    generation: 1,
                },
                Disposition::Accepted,
            )]),
            JobsCommand::AdmitJob {
                job: foreign,
                admission: Box::new(input.admission.clone()),
            },
        ] {
            assert!(matches!(
                job_call(&client, command).await,
                Err(JobsClientError::Egress(EgressError::Unauthorized))
            ));
        }
    }
    let mut signed = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_jobs(JobsRequest {
            scope: jobs_scope(),
            command: JobsCommand::JobStatus(id.clone()),
        })
        .unwrap();
    signed.request.scope.incarnation = "tampered".into();
    assert!(matches!(
        client
            .exchange(Request {
                version: PROTOCOL_VERSION,
                operation: signed.operation()
            })
            .await
            .unwrap()
            .result,
        Err(EgressError::Unauthorized)
    ));
    wait_job(&client, &id, JobState::AwaitingAdmission).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn jobs_kill_after_dispatch_recovers_uncertain_without_resending() {
    let mut fixture = Fixture::new(200, "late answer".into(), Duration::from_secs(10)).await;
    fixture.config.jobs.claim_lease_seconds = 1;
    fixture.config.routes[0].timeout_seconds = 30;
    let config = fixture.dir.path().join("jobs-config.json");
    std::fs::write(&config, serde_json::to_vec(&fixture.config).unwrap()).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut command = std::process::Command::new(credential_process());
    command
        .arg(&config)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        command.env_remove(name);
    }
    let mut child = Child(command.spawn().unwrap());
    let client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(3),
    };
    async fn ready(child: &mut Child, client: &socket::UnixEgressClient) {
        assert!(matches!(
            wait_for_child_startup(child, || exchange_client(client, publish_revision(1))).await,
            Reply::GrantRevisionPublished
        ));
    }
    ready(&mut child, &client).await;
    let input = queued(&fixture, "crashed");
    let id = enqueue_id(&client, input.clone()).await;
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        while fixture.calls.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    drop(child);
    // Restore an expired claim after the killed process; expiry itself has conformance coverage.
    rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap()
    .execute(
        "UPDATE jobs SET lease_until=0 WHERE state='\"Running\"'",
        [],
    )
    .unwrap();
    let mut child = Child(command.spawn().unwrap());
    ready(&mut child, &client).await;
    assert_eq!(enqueue_id(&client, input).await, id);
    let row = wait_job(&client, &id, JobState::Uncertain).await;
    assert_eq!(row.generation, 1);
    assert!(row.receipt.is_some());
    // A successor cannot turn uncertain accounting into another paid dispatch.
    let (admission, _) = fixture.job_attempt("crashed", 2, 2);
    assert!(matches!(
        job_call(
            &client,
            JobsCommand::AdmitJob {
                job: id.clone(),
                admission: Box::new(admission)
            }
        )
        .await,
        Err(JobsClientError::Job(JobError::InvalidRequest))
    ));
    wait_job(&client, &id, JobState::Uncertain).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn jobs_cancel_sent_call_keeps_answer_and_ack_discards_only_recovery() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let fixture = Fixture::with_response_gate(
        200,
        "sent answer".into(),
        Duration::ZERO,
        "null",
        false,
        false,
        Some(gate.clone()),
    )
    .await;
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process);
    let id = enqueue_id(&client, queued(&fixture, "sent-cancel")).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture.calls.load(Ordering::SeqCst) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    job_call(
        &client,
        JobsCommand::CancelJobs(Selector::Ids(vec![id.clone()])),
    )
    .await
    .unwrap();
    gate.add_permits(1);
    let row = wait_job(&client, &id, JobState::Cancelled).await;
    let reference = row.receipt.unwrap();
    let JobsReply::Completions(page) = job_call(
        &client,
        JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        },
    )
    .await
    .unwrap() else {
        panic!("completion")
    };
    assert_eq!(
        page.items[0].output.as_ref().unwrap()["text"],
        "sent answer"
    );
    job_call(
        &client,
        JobsCommand::AckJobs(vec![(
            page.items[0].delivery.token.clone(),
            Disposition::Discarded,
        )]),
    )
    .await
    .unwrap();
    let conn = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    let (state, usage, recovery): (String, Option<String>, Option<String>) = conn
        .query_row(
            "SELECT state,usage,recovery FROM spend_receipts WHERE reference=?1",
            [reference],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(state, "settled");
    assert!(usage.is_some() && recovery.is_none());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn jobs_owner_erasure_during_transport_preserves_settlement_and_retires_binding() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for measured in [true, false] {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let output = if measured {
                r#"{"choices":[{"message":{"content":"erased answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":3,"cost":"0.1"}}"#
            } else {
                r#"{"choices":[{"message":{"content":"erased answer"},"finish_reason":"stop"}]}"#
            };
            let fixture = Fixture::with_response_gate(
                200, output.into(), Duration::ZERO, "null", true, false, Some(gate.clone()),
            ).await;
            let process = fixture.process().await;
            let client = InProcessEgressClient::new(process.clone());
            let input = queued(&fixture, "erased-during-send");
            let attempt_digest = digest(&input.admission.attempt).unwrap();
            let id = enqueue_id(&client, input).await;
            while fixture.calls.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }

            let runtime = symbiotic_ai_runtime::Runtime::open(symbiotic_ai_runtime::RuntimeConfig {
                state_dir: Some(fixture.config.state_dir.clone()),
                ..Default::default()
            }).unwrap();
            let jobs = runtime.model_jobs(jobs_scope(), fixture.config.jobs.clone()).unwrap();
            assert!(matches!(
                job_call(&client, JobsCommand::PurgeOwner("input-owner".into())).await.unwrap(),
                JobsReply::Purged(1)
            ));
            let symbiotic_queue::jobs::JobResponse::Job(Some(erased)) =
                jobs.request(symbiotic_queue::jobs::JobRequest::Get(id.clone())).await.unwrap()
            else { panic!("erased running job") };
            assert_eq!(erased.state, JobState::Running);
            assert!(erased.purged && erased.owners.is_empty());
            assert!(erased.admission.is_none() && erased.payload.is_none() && erased.output.is_none());
            let reference = erased.receipt.unwrap();
            let conn = rusqlite::Connection::open(fixture.config.state_dir.join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
            let binding: Option<String> = conn.query_row(
                "SELECT request_key FROM egress_permits WHERE attempt_digest=?1",
                [&attempt_digest], |row| row.get(0),
            ).unwrap();
            assert!(binding.is_some());

            gate.add_permits(1);
            let row = wait_job(&client, &id, JobState::Purged).await;
            assert_eq!(row.receipt.as_deref(), Some(reference.as_str()));
            assert!(row.purged && row.owners.is_empty(), "{row:?}");
            assert_eq!(row.diagnostic, Some(symbiotic_ai_runtime::model::DiagnosticCode::InvocationCompleted));
            let (state, usage, recovery): (String, Option<String>, Option<String>) = conn.query_row(
                "SELECT state,usage,recovery FROM spend_receipts WHERE reference=?1",
                [&reference], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ).unwrap();
            assert_eq!(state, if measured { "settled" } else { "unknown" });
            if measured {
                let usage: symbiotic_trace::UsageTrace = serde_json::from_str(&usage.unwrap()).unwrap();
                assert_eq!(usage.input_tokens, Some(7));
                assert_eq!(usage.output_tokens, Some(3));
            } else {
                assert!(usage.is_none());
            }
            assert!(recovery.is_none());
            let binding: Option<String> = conn.query_row(
                "SELECT request_key FROM egress_permits WHERE attempt_digest=?1",
                [&attempt_digest], |row| row.get(0),
            ).unwrap();
            assert!(binding.is_none());
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
    }).await.expect("bounded owner erasure during signed-job transport");
}

#[tokio::test]
async fn jobs_only_local_credential_failures_are_known_zero_charge() {
    for missing_secret in [false, true] {
        let fixture = Fixture::new(401, "refused".into(), Duration::ZERO).await;
        if missing_secret {
            std::fs::remove_file(fixture.dir.path().join("provider")).unwrap();
        }
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process);
        let id = enqueue_id(&client, queued(&fixture, "credential-failure")).await;
        let state = if missing_secret {
            JobState::Failed
        } else {
            JobState::Uncertain
        };
        let row = wait_job(&client, &id, state).await;
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        let accounting: String = conn
            .query_row(
                "SELECT state FROM spend_receipts WHERE reference=?1",
                [row.receipt.unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            accounting,
            if missing_secret {
                "released"
            } else {
                "unknown"
            }
        );
        assert_eq!(
            fixture.calls.load(Ordering::SeqCst),
            usize::from(!missing_secret)
        );
        if !missing_secret {
            let (admission, _) = fixture.job_attempt("credential-failure", 2, 2);
            assert!(matches!(
                job_call(
                    &client,
                    JobsCommand::AdmitJob {
                        job: id,
                        admission: Box::new(admission)
                    }
                )
                .await,
                Err(JobsClientError::Job(JobError::InvalidRequest))
            ));
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn jobs_stored_operations_survive_execution_config_changes_and_misses_do_not_attach() {
    let mut fixture = Fixture::new(200, "saved answer".into(), Duration::ZERO).await;
    let client = InProcessEgressClient::new(fixture.process().await);
    let id = enqueue_id(&client, queued(&fixture, "saved")).await;
    wait_job(&client, &id, JobState::Succeeded).await;
    let mut waiting = queued(&fixture, "waiting");
    waiting.admission.attempt.expires_at = unix_seconds();
    waiting.admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(waiting.admission.attempt)
        .unwrap();
    let waiting = enqueue_id(&client, waiting).await;
    wait_job(&client, &waiting, JobState::AwaitingAdmission).await;
    drop(client);
    fixture.config.routes[0].timeout_seconds += 1;
    fixture.config.routes[0].max_in_flight += 1;
    let client = InProcessEgressClient::new(reopen_jobs(&fixture).await);
    wait_job(&client, &id, JobState::Succeeded).await;
    // Renewal stores unfinished work, but the changed execution binding refuses
    // attachment. That refusal must not gate metadata or saved completions.
    let (admission, _) = fixture.job_attempt("waiting", 2, 2);
    assert!(matches!(
        job_call(
            &client,
            JobsCommand::AdmitJob {
                job: waiting.clone(),
                admission: Box::new(admission)
            }
        )
        .await,
        Err(JobsClientError::Egress(EgressError::StateUnavailable))
    ));
    wait_job(&client, &waiting, JobState::Pending).await;

    let JobsReply::Completions(page) = job_call(
        &client,
        JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        },
    )
    .await
    .unwrap() else {
        panic!("completions")
    };
    assert_eq!(
        page.items[0].output.as_ref().unwrap()["text"],
        "saved answer"
    );
    job_call(
        &client,
        JobsCommand::AckJobs(vec![(
            page.items[0].delivery.token.clone(),
            Disposition::Accepted,
        )]),
    )
    .await
    .unwrap();
    job_call(
        &client,
        JobsCommand::CancelJobs(Selector::Ids(vec![waiting.clone()])),
    )
    .await
    .unwrap();
    wait_job(&client, &waiting, JobState::Cancelled).await;
    for n in 0..4 {
        let mut scope = jobs_scope();
        scope.queue = format!("missing-{n}");
        let jobs = JobsClient::new(
            client.clone(),
            scope.clone(),
            AdmissionKey::new(KEY.to_vec()).unwrap(),
        );
        let missing = JobId {
            scope,
            id: "missing".into(),
        };
        assert!(matches!(
            jobs.request(JobsCommand::JobStatus(missing.clone())).await,
            Err(JobsClientError::Job(JobError::NotFound))
        ));
        let (mut admission, _) = fixture.attempt("missing", 2, 2);
        admission.attempt.job_queue = Some(missing.scope.queue.clone());
        admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(admission.attempt)
            .unwrap();
        assert!(matches!(
            jobs.request(JobsCommand::AdmitJob {
                job: missing,
                admission: Box::new(admission)
            })
            .await,
            Err(JobsClientError::Job(JobError::NotFound))
        ));
        jobs.request(JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        })
        .await
        .unwrap();
    }
    let conn = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM model_job_bindings", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        1
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn regression_jobs_share_unresolved_request_admission_and_completion() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for original_job in [false, true] {
            let mut fixture = Fixture::with_http_response(200,
                r#"{"choices":[{"message":{"content":"paid once"},"finish_reason":"stop"}]}"#.into(),
                Duration::ZERO, "null", true, false).await;
            configure_request_budget(&mut fixture, 3, None);
            let process = fixture.process().await;
            let mut conn = rusqlite::Connection::open(fixture.config.state_dir.join(symbiotic_ai_runtime::QUEUE_DATABASE)).unwrap();
            let (original, reference) = if original_job {
                conn.execute_batch("CREATE TRIGGER reject_completion BEFORE UPDATE OF state ON spend_receipts BEGIN SELECT RAISE(ABORT, 'synthetic completion failure'); END;").unwrap();
                let input = queued(&fixture, "unfinished-job");
                let client = InProcessEgressClient::new(process.clone());
                let id = enqueue_id(&client, input.clone()).await;
                loop {
                    if matches!(job_call(&client, JobsCommand::JobStatus(id.clone())).await,
                        Err(JobsClientError::Egress(EgressError::StateUnavailable))) { break; }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                conn.execute_batch("DROP TRIGGER reject_completion").unwrap();
                let AttemptStatus::Dispatched { receipt } = status(&process, &input.admission).await else { panic!("unfinished job receipt") };
                (input.admission, receipt.reference)
            } else {
                conn.execute_batch("CREATE TRIGGER reject_completion BEFORE UPDATE OF finished ON egress_permits BEGIN SELECT RAISE(ABORT, 'synthetic completion failure'); END;").unwrap();
                let (signed, _) = fixture.attempt("unfinished-direct", 1, 1);
                let result = request_budget_call(&fixture, &process, "unfinished-direct", false, false).await;
                assert!(!result.receipt_persisted);
                conn.execute_batch("DROP TRIGGER reject_completion").unwrap();
                (signed, result.receipt.reference)
            };
            drop(process);
            let process = reopen_jobs(&fixture).await;
            let client = InProcessEgressClient::new(process.clone());
            assert_reconciliation_required(&request_budget_call(
                &fixture, &process, "retry-direct", false, false).await);
            let id = enqueue_id(&client, queued(&fixture, "retry-job")).await;
            let row = loop {
                let JobsReply::Status(row) = job_call(&client, JobsCommand::JobStatus(id.clone())).await.unwrap() else { panic!("status") };
                if !row.state.unfinished() { break row }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            assert_eq!(row.state, JobState::Failed);
            let refused_state: String = conn.query_row("SELECT state FROM spend_receipts WHERE reference=?1", [row.receipt.as_deref().unwrap()], |r| r.get(0)).unwrap();
            assert_eq!(refused_state, "released");
            assert_eq!(row.diagnostic, Some(symbiotic_ai_runtime::model::DiagnosticCode::SpendReconciliationRequired));
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            let AttemptStatus::Dispatched { receipt } = status(&process, &original).await else { panic!("original recovery") };
            assert_eq!(receipt.reference, reference);
            assert_eq!(receipt.spend_state, SpendState::Unknown);
            let mut different = queued(&fixture, "different-job");
            let ProviderPayload::Chat(request) = &mut different.payload else { panic!("chat") };
            request.messages[0].content = "different input".into();
            different.admission.attempt.input_digest = different.payload.digest().unwrap();
            different.admission = AdmissionKey::new(KEY.to_vec()).unwrap().sign_attempt(different.admission.attempt).unwrap();
            let different_id = enqueue_id(&client, different).await;
            wait_job(&client, &different_id, JobState::Succeeded).await;
            // Reconciliation writes after reading the receipt; take the writer first,
            // as production does, so a concurrent runner cannot invalidate the snapshot.
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
            symbiotic_ai_runtime::spend::SqliteSpendLedger::finish_in(&tx, &reference, SpendState::Settled, Some(symbiotic_trace::UsageTrace { input_tokens: Some(7), ..Default::default() }), None).unwrap();
            tx.commit().unwrap();
            let id = enqueue_id(&client, queued(&fixture, "resolved-job")).await;
            wait_job(&client, &id, JobState::Succeeded).await;
            // Completion with missing usage retires the binding while keeping
            // unknown spend; signed jobs retain their separate per-job allowance.
            let id = enqueue_id(&client, queued(&fixture, "completed-job")).await;
            wait_job(&client, &id, JobState::Succeeded).await;
            let completed = request_budget_call(&fixture, &process, "after-completed-job", false, false).await;
            assert!(completed.error.is_none() && completed.output.is_some());
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 5);
        }
    }).await.expect("bounded signed-job request admission regression");
}

#[tokio::test]
async fn jobs_refuse_signed_attempt_already_dispatched_directly_after_restart() {
    let fixture = Fixture::new(200, "paid once".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let input = queued(&fixture, "shared-attempt");
    let permit = permit(&process, &input.admission).await;
    assert!(
        dispatched(
            exchange(
                &process,
                inject(input.admission.clone(), input.payload.clone(), permit)
            )
            .await
            .unwrap()
        )
        .output
        .is_some()
    );
    drop(process);
    let client = InProcessEgressClient::new(reopen_jobs(&fixture).await);
    let id = enqueue_id(&client, input).await;
    let row = wait_job(&client, &id, JobState::Refused).await;
    assert_eq!(
        row.diagnostic,
        Some(symbiotic_ai_runtime::model::DiagnosticCode::InvocationCompleted)
    );
    assert!(row.receipt.is_none());
    assert_eq!(row.generation, 0);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn jobs_keyless_completions_discard_raw_json_for_every_response_type() {
    use symbiotic_ai_runtime::model::{ModelAdapter, RerankRequest};
    for kind in ["chat", "embedding", "rerank"] {
        let body = match kind {
            "chat" => serde_json::json!({"choices":[{"message":{"content":"selected answer"}}]}),
            "embedding" => serde_json::json!({"data":[{"index":0,"embedding":[1,2]}]}),
            _ => serde_json::json!({"results":[{"index":0,"relevance_score":0.8}]}),
        };
        let mut body = body;
        body["debug"] = serde_json::json!({"internal_prompt":"private-provider-debug"});
        let mut fixture =
            Fixture::with_http_response(200, body.to_string(), Duration::ZERO, "null", true, true)
                .await;
        fixture.config.routes[0].secret = SecretSource::None;
        fixture.config.routes[0].secret_ref.clear();
        if kind == "embedding" {
            fixture.config.routes[0].provider = RouteProvider::CompatibleEmbedding {
                adapter: ModelAdapter::OpenAiEmbedding,
                operator: "test".into(),
                dimensions: 2,
                embedding_full_dimensions: 1024,
                embedding_input_tokens: 16,
            };
        } else if kind == "rerank" {
            fixture.config.routes[0].provider = RouteProvider::CohereRerank {
                operator: "test".into(),
                rerank_input_bytes: 64,
                rerank_candidates: 2,
                rerank_context_tokens: 16,
                rerank_query_tokens: 8,
            };
        }
        let mut input = queued(&fixture, kind);
        if kind == "embedding" {
            input.payload = ProviderPayload::Embedding(EmbeddingRequest {
                inputs: vec!["input".into()],
                dimensions: Some(2),
                task: None,
                role_binding: None,
                source: None,
                metadata: serde_json::Value::Null,
            });
        } else if kind == "rerank" {
            input.payload = ProviderPayload::Rerank(RerankRequest {
                query: "query".into(),
                documents: vec!["candidate".into()],
                top_k: Some(1),
                role_binding: None,
                source: None,
                metadata: serde_json::Value::Null,
            });
        }
        input.admission.attempt.input_digest = input.payload.digest().unwrap();
        input.admission = AdmissionKey::new(KEY.to_vec())
            .unwrap()
            .sign_attempt(input.admission.attempt)
            .unwrap();
        let client = InProcessEgressClient::new(fixture.process().await);
        let id = enqueue_id(&client, input).await;
        wait_job(&client, &id, JobState::Succeeded).await;
        let JobsReply::Completions(page) = job_call(
            &client,
            JobsCommand::Completions {
                after: None,
                limit: 1,
                max_bytes: 65536,
                wait_seconds: 0,
            },
        )
        .await
        .unwrap() else {
            panic!("completions")
        };
        let output = page.items[0].output.as_ref().unwrap();
        assert!(
            output["raw_provider_response"].is_null(),
            "raw response escaped for {kind}"
        );
        assert!(!output.to_string().contains("private-provider-debug"));
        match kind {
            "chat" => assert_eq!(output["text"], "selected answer"),
            "embedding" => assert_eq!(output["vectors"], serde_json::json!([[1.0, 2.0]])),
            _ => assert_eq!(output["hits"][0]["index"], 0),
        }
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        let recovery: String = conn
            .query_row(
                "SELECT recovery FROM spend_receipts WHERE recovery IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!recovery.contains("private-provider-debug"));
    }
}

#[tokio::test]
async fn jobs_and_direct_dispatch_share_atomic_signed_attempt_acceptance() {
    for concurrent in [false, true] {
        let fixture = Fixture::new(200, "one dispatch".into(), Duration::ZERO).await;
        let process = fixture.process().await;
        let client = InProcessEgressClient::new(process.clone());
        let input = queued(&fixture, "atomic-attempt");
        // Issuance alone does not accept a dispatch; either path may consume it.
        let permit = permit(&process, &input.admission).await;
        let operation = inject(
            input.admission.clone(),
            input.payload.clone(),
            permit.clone(),
        );
        let id = if concurrent {
            let (id, direct) = tokio::join!(
                enqueue_id(&client, input.clone()),
                exchange(&process, operation)
            );
            assert!(matches!(
                direct,
                Ok(Reply::Dispatched(_)) | Err(EgressError::PermitRefused)
            ));
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let JobsReply::Status(row) =
                        job_call(&client, JobsCommand::JobStatus(id.clone()))
                            .await
                            .unwrap()
                    else {
                        panic!("status")
                    };
                    if matches!(row.state, JobState::Succeeded | JobState::Refused) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            id
        } else {
            let id = enqueue_id(&client, input.clone()).await;
            wait_job(&client, &id, JobState::Succeeded).await;
            assert!(matches!(
                exchange(&process, operation).await,
                Err(EgressError::PermitRefused)
            ));
            id
        };
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        drop(client);
        drop(process);
        let process = reopen_jobs(&fixture).await;
        assert!(matches!(
            exchange(&process, inject(input.admission, input.payload, permit)).await,
            Err(EgressError::PermitRefused)
        ));
        let client = InProcessEgressClient::new(process);
        let JobsReply::Status(row) = job_call(&client, JobsCommand::JobStatus(id)).await.unwrap()
        else {
            panic!("status")
        };
        assert!(matches!(row.state, JobState::Succeeded | JobState::Refused));
        let conn = rusqlite::Connection::open(
            fixture
                .config
                .state_dir
                .join(symbiotic_ai_runtime::QUEUE_DATABASE),
        )
        .unwrap();
        assert_eq!(
            conn.query_row("SELECT count(*) FROM spend_receipts", [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM egress_permits WHERE consumed=1",
                [],
                |r| r.get::<_, usize>(0)
            )
            .unwrap(),
            1
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn jobs_cancel_during_credential_resolution_releases_without_http() {
    initialize_panic_reporting();
    let mut fixture = Fixture::new(200, "unsent".into(), Duration::ZERO).await;
    fixture.config.job_runner.heartbeat_interval_ms = Some(10);
    let entered = Arc::new(tokio::sync::Notify::new());
    let entered_resolver = entered.clone();
    let resolved = Arc::new(tokio::sync::Notify::new());
    let resolved_resolver = resolved.clone();
    let (send, receive) = std::sync::mpsc::channel();
    let receive = std::sync::Mutex::new(receive);
    fixture.config.routes[0].secret = SecretSource::Resolver {
        name: "provider-key".into(),
        resolve: Arc::new(move |_| {
            entered_resolver.notify_one();
            receive.lock().unwrap().recv().unwrap();
            // Use the existing protected fixture source; no credential is logged.
            let secret = symbiotic_ai_runtime::model::SecretValue::new(SECRET.as_bytes().to_vec());
            resolved_resolver.notify_one();
            Ok(secret)
        }),
    };
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process);
    let id = enqueue_id(&client, queued(&fixture, "resolve-cancel")).await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    job_call(
        &client,
        JobsCommand::CancelJobs(Selector::Ids(vec![id.clone()])),
    )
    .await
    .unwrap();
    // Keep resolution blocked until the heartbeat observes cancellation.
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        wait_job(&client, &id, JobState::Cancelled),
    )
    .await;
    send.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), resolved.notified())
        .await
        .unwrap();
    let row = result.expect("cancellation must finish while the resolver is blocked");
    let conn = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    let state: String = conn
        .query_row(
            "SELECT state FROM spend_receipts WHERE reference=?1",
            [row.receipt.unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "released");
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn jobs_signed_queue_scopes_execute_independently_and_fence_replay() {
    let fixture = Fixture::new(200, "scoped".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process.clone());
    let first = queued(&fixture, "same-key");
    let id = enqueue_id(&client, first.clone()).await;
    wait_job(&client, &id, JobState::Succeeded).await;
    let mut second = first.clone();
    second.admission.attempt.job_queue = Some("another-queue".into());
    // Different signed contents must not conflict either.
    second.admission.attempt.caller_binding = "another-caller".into();
    second.admission = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt(second.admission.attempt)
        .unwrap();
    let scope = JobScope {
        queue: "another-queue".into(),
        ..jobs_scope()
    };
    let scoped_client = JobsClient::new(
        InProcessEgressClient::new(process.clone()),
        scope,
        AdmissionKey::new(KEY.to_vec()).unwrap(),
    );
    let permit = permit(&process, &second.admission).await;
    let JobsReply::Enqueued(items) = scoped_client
        .request(JobsCommand::EnqueueJobs(vec![second.clone()]))
        .await
        .unwrap()
    else {
        panic!("enqueue")
    };
    let Enqueued::Inserted(second_id) = &items[0] else {
        panic!("inserted")
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let JobsReply::Status(row) = scoped_client
                .request(JobsCommand::JobStatus(second_id.clone()))
                .await
                .unwrap()
            else {
                panic!("status")
            };
            assert_ne!(row.state, JobState::Refused);
            if row.state == JobState::Succeeded {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
    assert!(matches!(
        scoped_client
            .request(JobsCommand::EnqueueJobs(vec![first.clone()]))
            .await,
        Err(JobsClientError::Egress(EgressError::Unauthorized))
    ));
    assert!(matches!(
        exchange(
            &process,
            inject(second.admission.clone(), second.payload, permit)
        )
        .await,
        Err(EgressError::PermitRefused)
    ));
    for admission in [&first.admission, &second.admission] {
        let id = signed_id(admission);
        assert!(matches!(
            exchange(&process, Operation::AttemptStatus(id.clone())).await,
            Ok(Reply::AttemptStatus(AttemptStatus::Dispatched { .. }))
        ));
        let Ok(Reply::Receipt(Some(receipt))) = exchange(&process, Operation::Receipt(id)).await
        else {
            panic!("scoped receipt");
        };
        assert_eq!(receipt.attempt_id, admission.attempt.attempt_id());
    }
}

#[tokio::test]
async fn jobs_finished_worker_failure_remains_visible_after_acknowledgement() {
    let logs = CapturedLogs::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let mut fixture = Fixture::with_response_gate(
        200,
        "paid".into(),
        Duration::ZERO,
        "null",
        false,
        false,
        Some(gate.clone()),
    )
    .await;
    fixture.config.job_runner.heartbeat_interval_ms = Some(10);
    let process = fixture.process().await;
    let client = InProcessEgressClient::new(process);
    let id = enqueue_id(&client, queued(&fixture, "heartbeat-failure")).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let conn = rusqlite::Connection::open(
        fixture
            .config
            .state_dir
            .join(symbiotic_ai_runtime::QUEUE_DATABASE),
    )
    .unwrap();
    conn.execute_batch("CREATE TRIGGER reject_job_heartbeat BEFORE UPDATE OF lease_until ON jobs WHEN NEW.state='\"Running\"' BEGIN SELECT RAISE(ABORT, 'heartbeat refused'); END;").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !logs
            .0
            .lock()
            .unwrap()
            .contains("model job heartbeat failed")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("heartbeat fails before the provider finishes");
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: String = conn
                .query_row("SELECT state FROM jobs WHERE id=?1", [&id.id], |r| r.get(0))
                .unwrap();
            if state == "\"Succeeded\"" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        loop {
            if matches!(
                job_call(&client, JobsCommand::JobStatus(id.clone())).await,
                Err(JobsClientError::Egress(EgressError::StateUnavailable))
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("finished workers must report their heartbeat failure");
    assert!(matches!(
        job_call(
            &client,
            JobsCommand::Completions {
                after: None,
                limit: 1,
                max_bytes: 65536,
                wait_seconds: 0
            }
        )
        .await,
        Err(JobsClientError::Egress(EgressError::StateUnavailable))
    ));
    // Read canonical completion through the trusted runtime to obtain an ack token.
    let runtime = symbiotic_ai_runtime::Runtime::open(symbiotic_ai_runtime::RuntimeConfig {
        state_dir: Some(fixture.config.state_dir.clone()),
        ..Default::default()
    })
    .unwrap();
    let jobs = runtime
        .model_jobs(jobs_scope(), fixture.config.jobs.clone())
        .unwrap();
    let page = jobs.completions(1, 65536).await.unwrap();
    let token = page[0].delivery.token.clone();
    for command in [
        JobsCommand::JobStatus(id.clone()),
        JobsCommand::AckJobs(vec![(token.clone(), Disposition::Accepted)]),
        JobsCommand::CancelJobs(Selector::Ids(vec![id.clone()])),
        JobsCommand::Completions {
            after: None,
            limit: 1,
            max_bytes: 65536,
            wait_seconds: 0,
        },
    ] {
        assert!(matches!(
            job_call(&client, command).await,
            Err(JobsClientError::Egress(EgressError::StateUnavailable))
        ));
    }
    jobs.request(symbiotic_queue::jobs::JobRequest::Ack(vec![(
        token,
        Disposition::Accepted,
    )]))
    .await
    .unwrap();
    assert!(matches!(
        job_call(
            &client,
            JobsCommand::Completions {
                after: None,
                limit: 1,
                max_bytes: 65536,
                wait_seconds: 0
            }
        )
        .await,
        Err(JobsClientError::Egress(EgressError::StateUnavailable))
    ));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}
