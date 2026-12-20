use super::*;

#[tokio::test]
async fn supervision_concurrent_binders_preserve_the_winning_stale_socket_replacement() {
    use std::sync::{Condvar, Mutex, mpsc};
    let mut fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    // This valid socket name must not collide with the lifetime state lock,
    // credential-process.lock, and make the binder wait on its own process.
    fixture.config.socket_path = fixture.config.state_dir.join("credential-process");
    let process = fixture.process().await;
    let mut other_config = fixture.config.clone();
    other_config.state_dir = fixture.dir.path().join("other-state");
    let other = CredentialProcess::open(other_config).unwrap();
    // Exercise cloned state owners and different state directories naming one socket.
    // Repeating the simultaneous start exposes the probe/unlink/bind race without
    // introducing sleeps or test hooks into socket ownership.
    for round in 0..512 {
        let stale = std::os::unix::net::UnixListener::bind(&fixture.config.socket_path).unwrap();
        drop(stale);
        let (ready, started) = mpsc::channel();
        let (tx, rx) = mpsc::channel();
        let start = Arc::new((Mutex::new(false), Condvar::new()));
        let contenders = [
            process.clone(),
            if round % 2 == 0 {
                process.clone()
            } else {
                other.clone()
            },
        ];
        let mut workers = Vec::new();
        for contender in contenders {
            let start = start.clone();
            let ready = ready.clone();
            let tx = tx.clone();
            let runtime = tokio::runtime::Handle::current();
            workers.push(std::thread::spawn(move || {
                let _runtime = runtime.enter();
                let go = start.0.lock().unwrap();
                ready.send(()).unwrap();
                let (go, timeout) = start
                    .1
                    .wait_timeout_while(go, Duration::from_secs(60), |go| !*go)
                    .unwrap();
                assert!(*go && !timeout.timed_out(), "start hang guard fired");
                drop(go);
                tx.send(server::bind(&contender)).unwrap();
            }));
        }
        drop(tx);
        for _ in 0..2 {
            started
                .recv_timeout(Duration::from_secs(60))
                .expect("ready hang guard fired");
        }
        *start.0.lock().unwrap() = true;
        start.1.notify_all();
        let results: Vec<_> = (0..2)
            .map(|_| {
                rx.recv_timeout(Duration::from_secs(60))
                    .expect("binder hang guard fired")
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        let mut listeners = Vec::new();
        for result in results {
            match result {
                Ok(listener) => listeners.push(listener),
                Err(error) => assert!(matches!(error, EgressError::StateUnavailable)),
            }
        }
        assert_eq!(
            listeners.len(),
            1,
            "only one binder may replace the stale socket, round {round}"
        );
        let listener = listeners.pop().unwrap();
        let client = tokio::time::timeout(
            Duration::from_secs(60),
            tokio::net::UnixStream::connect(&fixture.config.socket_path),
        )
        .await
        .expect("connect hang guard fired")
        .expect("winning socket must remain reachable");
        let peer = tokio::time::timeout(Duration::from_secs(60), listener.accept())
            .await
            .expect("accept hang guard fired")
            .unwrap();
        drop((client, peer, listener));
        std::fs::remove_file(&fixture.config.socket_path).unwrap();
    }
    assert_eq!(
        std::fs::metadata(
            fixture
                .config
                .state_dir
                .join("credential-process.bind.lock")
        )
        .unwrap()
        .permissions()
        .mode()
            & 0o777,
        0o600,
        "the retained socket lock must be owner-only"
    );
}

#[tokio::test]
async fn supervision_socket_recovery_preserves_live_owner_and_non_socket_paths() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let process = fixture.process().await;
    let listener = server::bind(&process).unwrap();
    assert!(
        server::bind(&process).is_err(),
        "a clone must not unlink its own live listener"
    );
    assert!(matches!(
        CredentialProcess::open(fixture.config.clone()),
        Err(EgressError::StateUnavailable)
    ));
    let mut other_config = fixture.config.clone();
    other_config.state_dir = fixture.dir.path().join("other-state");
    let other = CredentialProcess::open(other_config).unwrap();
    assert!(
        server::bind(&other).is_err(),
        "another state lock must not authorize unlinking an active listener"
    );
    drop(other);
    let task = tokio::spawn(server::serve(process, listener));
    let client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(2),
    };
    let (admission, _) = fixture.attempt("readiness", 1, 1);
    let id = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt_id(admission.attempt.attempt_id())
        .unwrap();
    assert!(matches!(
        client.attempt_status(id).await.unwrap(),
        AttemptStatus::NotIssued
    ));
    task.abort();
    let _ = task.await;
    let process = CredentialProcess::open(fixture.config.clone()).unwrap();
    std::fs::remove_file(&fixture.config.socket_path).unwrap();
    std::fs::write(&fixture.config.socket_path, b"keep").unwrap();
    assert!(server::bind(&process).is_err());
    assert_eq!(std::fs::read(&fixture.config.socket_path).unwrap(), b"keep");
    std::fs::remove_file(&fixture.config.socket_path).unwrap();
    std::os::unix::fs::symlink(
        fixture.dir.path().join("admission"),
        &fixture.config.socket_path,
    )
    .unwrap();
    assert!(server::bind(&process).is_err());
    assert!(
        std::fs::symlink_metadata(&fixture.config.socket_path)
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

fn supervision_policy() -> symbiotic_supervise::Policy {
    symbiotic_supervise::Policy {
        version: 1,
        max_restarts: 2,
        crash_window_ms: 10_000,
        backoff_ms: 10,
        stop_grace_ms: 100,
        poll_ms: 5,
    }
}

#[test]
fn supervised_credential_parent_entrypoint() {
    let Some(config) = std::env::var_os("CREDENTIAL_PARENT_CONFIG") else {
        return;
    };
    let pid_path = std::env::var_os("CREDENTIAL_CHILD_PID").unwrap();
    let supervisor = symbiotic_supervise::Supervisor::start(
        move || {
            let mut command = std::process::Command::new(credential_process());
            command.arg("--child").arg(&config);
            command
        },
        supervision_policy(),
    )
    .unwrap();
    let symbiotic_supervise::Event::Started(pid) = supervisor.next_event().unwrap() else {
        panic!("expected child");
    };
    std::fs::write(pid_path, pid.to_string()).unwrap();
    loop {
        match supervisor
            .next_event()
            .expect("credential supervision failed")
        {
            symbiotic_supervise::Event::Started(_) => {}
            symbiotic_supervise::Event::Exited(status) => {
                panic!("credential child exited: {status}");
            }
        }
    }
}

#[tokio::test]
async fn regression_supervised_credential_parent_exits_on_child_startup_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut parent = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "supervision_and_protection::supervised_credential_parent_entrypoint",
                "--nocapture",
            ])
            .env(
                "CREDENTIAL_PARENT_CONFIG",
                dir.path().join("missing-config.json"),
            )
            .env("CREDENTIAL_CHILD_PID", dir.path().join("child.pid"))
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let status = tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        loop {
            if let Some(status) = parent.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("parent stayed alive after credential child startup failure");
    assert!(
        dir.path().join("child.pid").exists(),
        "child must have started"
    );
    assert!(
        !status.success(),
        "child startup failure must fail the parent"
    );
}

#[tokio::test]
async fn supervision_credential_child_exits_when_app_is_killed() {
    let fixture = Fixture::new(200, "answer".into(), Duration::ZERO).await;
    let config = fixture.dir.path().join("config.json");
    std::fs::write(&config, serde_json::to_vec(&fixture.config).unwrap()).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o600)).unwrap();
    let pid_path = fixture.dir.path().join("child.pid");
    let mut parent = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "supervision_and_protection::supervised_credential_parent_entrypoint",
                "--nocapture",
            ])
            .env("CREDENTIAL_PARENT_CONFIG", &config)
            .env("CREDENTIAL_CHILD_PID", &pid_path)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(2),
    };
    let (attempt, _) = fixture.attempt("child-ready", 1, 1);
    let id = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt_id(attempt.attempt.attempt_id())
        .unwrap();
    assert!(matches!(
        wait_for_child_startup(&mut parent, || client.attempt_status(id.clone())).await,
        AttemptStatus::NotIssued
    ));
    let pid: u32 = std::fs::read_to_string(pid_path).unwrap().parse().unwrap();
    parent.0.kill().unwrap();
    parent.0.wait().unwrap();
    // Lock release, rather than PID disappearance, also works with Linux orphan zombies.
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        loop {
            if let Ok(process) = CredentialProcess::open(fixture.config.clone()) {
                assert!(server::bind(&process).is_ok());
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    // SAFETY: signal 0 checks only; on Linux the exited child may await PID 1's reap.
    #[cfg(not(target_os = "linux"))]
    assert_ne!(unsafe { libc::kill(pid as i32, 0) }, 0);
    #[cfg(target_os = "linux")]
    let _ = pid;
}

#[test]
fn supervision_child_mode_requires_parent_pipe_before_configuration() {
    let output = std::process::Command::new(credential_process())
        .args(["--child", "/nonexistent-config"])
        .env_remove("SYMBIOTIC_PARENT_FD")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap().trim(),
        EgressError::StateUnavailable.to_string()
    );
}

#[tokio::test]
async fn supervised_engine_entrypoint() {
    let Some(dir) = std::env::var_os("SUPERVISED_ENGINE_DIR") else {
        return;
    };
    symbiotic_supervise::watch_parent(|| Ok(())).unwrap();
    let dir = std::path::PathBuf::from(dir);
    let id: SignedAttemptId =
        serde_json::from_slice(&std::fs::read(dir.join("status.json")).unwrap()).unwrap();
    let client = socket::UnixEgressClient {
        path: dir.join("egress.sock"),
        max_frame_bytes: 262144,
        timeout: Duration::from_secs(2),
    };
    std::fs::write(dir.join("engine.ready"), "ready").unwrap();
    loop {
        match client.attempt_status(id.clone()).await.unwrap() {
            AttemptStatus::Completed { result } => {
                std::fs::write(
                    dir.join("engine.result.pending"),
                    serde_json::to_vec(&result).unwrap(),
                )
                .unwrap();
                std::fs::rename(dir.join("engine.result.pending"), dir.join("engine.result"))
                    .unwrap();
                std::future::pending::<()>().await;
            }
            AttemptStatus::NotIssued
            | AttemptStatus::Permitted
            | AttemptStatus::Dispatched { .. } => {}
            _ => panic!("unexpected engine recovery state"),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn supervision_engine_restart_consumes_saved_completion_without_second_payment() {
    let response_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let fixture = Fixture::with_response_gate(
        200,
        "saved completion".into(),
        Duration::ZERO,
        r#""0.00001234567890123456789""#,
        false,
        false,
        Some(response_gate.clone()),
    )
    .await;
    let process = fixture.process().await;
    let listener = server::bind(&process).unwrap();
    let task = tokio::spawn(server::serve(process, listener));
    let client = socket::UnixEgressClient {
        path: fixture.config.socket_path.clone(),
        max_frame_bytes: fixture.config.max_frame_bytes,
        timeout: Duration::from_secs(2),
    };
    let (admission, payload) = fixture.attempt("engine-restart", 1, 1);
    let id = AdmissionKey::new(KEY.to_vec())
        .unwrap()
        .sign_attempt_id(admission.attempt.attempt_id())
        .unwrap();
    std::fs::write(
        fixture.dir.path().join("status.json"),
        serde_json::to_vec(&id).unwrap(),
    )
    .unwrap();
    let dir = fixture.dir.path().to_owned();
    let supervisor = symbiotic_supervise::Supervisor::start(
        move || {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "supervision_and_protection::supervised_engine_entrypoint",
                    "--nocapture",
                ])
                .env("SUPERVISED_ENGINE_DIR", &dir)
                .stdout(std::process::Stdio::null());
            command
        },
        supervision_policy(),
    )
    .unwrap();
    let symbiotic_supervise::Event::Started(first_pid) = supervisor.next_event().unwrap() else {
        panic!("missing engine");
    };
    wait_for_engine_startup(first_pid, &fixture.dir.path().join("engine.ready")).await;
    let response = client
        .exchange(Request {
            version: PROTOCOL_VERSION,
            operation: Operation::IssuePermit(admission.clone().into()),
        })
        .await
        .unwrap();
    let Reply::Permit(grant) = response.result.unwrap() else {
        panic!("missing permit");
    };
    let dispatch_client = client.clone();
    let dispatch = tokio::spawn(async move {
        dispatch_client
            .exchange(Request {
                version: PROTOCOL_VERSION,
                operation: inject(admission, payload, grant.permit),
            })
            .await
            .unwrap()
    });
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        while fixture.calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        !dispatch.is_finished(),
        "engine crash must occur during the paid call"
    );
    // SAFETY: the supervisor still owns this child; SIGKILL models a native engine fault.
    assert_eq!(unsafe { libc::kill(first_pid as i32, libc::SIGKILL) }, 0);
    assert!(matches!(
        supervisor.next_event().unwrap(),
        symbiotic_supervise::Event::Exited(_)
    ));
    assert!(
        !fixture.dir.path().join("engine.result").exists(),
        "first engine cannot consume a gated response"
    );
    assert!(
        !dispatch.is_finished(),
        "paid call must remain pending until the first engine is reaped"
    );
    response_gate.add_permits(1);
    let symbiotic_supervise::Event::Started(second_pid) = supervisor.next_event().unwrap() else {
        panic!("engine not restarted");
    };
    assert_ne!(first_pid, second_pid);
    let result = dispatched(dispatch.await.unwrap().result.unwrap());
    assert!(
        matches!(&result.output, Some(ProviderOutput::Chat { text, .. }) if text == "saved completion")
    );
    tokio::time::timeout(OBSERVATION_HANG_GUARD, async {
        while !fixture.dir.path().join("engine.result").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let recovered: DispatchResult =
        serde_json::from_slice(&std::fs::read(fixture.dir.path().join("engine.result")).unwrap())
            .unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        serde_json::to_value(recovered).unwrap()
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    supervisor.stop().unwrap();
    task.abort();
    let _ = task.await;
}

#[test]
fn protection_refusal_embedded_entrypoint() {
    if let Some(path) = std::env::var_os("PROTECTED_READ_PROBE") {
        std::fs::read(path).unwrap();
        return;
    }
    let Ok(config) = std::env::var("REFUSED_PROCESS_CONFIG") else {
        return;
    };
    let config: ProcessConfig = serde_json::from_str(&config).unwrap();
    assert!(matches!(
        CredentialProcess::open(config),
        Err(EgressError::StateUnavailable)
    ));
}

#[cfg(target_os = "linux")]
fn refuse_protection(command: &mut std::process::Command, syscall: libc::c_long) {
    use std::os::unix::process::CommandExt;
    // SAFETY: pre_exec performs only prctl on preallocated BPF data.
    unsafe {
        command.pre_exec(move || {
            let filter = [
                libc::sock_filter {
                    code: 0x20,
                    jt: 0,
                    jf: 0,
                    k: 0,
                },
                libc::sock_filter {
                    code: 0x15,
                    jt: 0,
                    jf: 1,
                    k: syscall as u32,
                },
                libc::sock_filter {
                    code: 0x06,
                    jt: 0,
                    jf: 0,
                    k: libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
                },
                libc::sock_filter {
                    code: 0x06,
                    jt: 0,
                    jf: 0,
                    k: libc::SECCOMP_RET_ALLOW,
                },
            ];
            let program = libc::sock_fprog {
                len: filter.len() as u16,
                filter: filter.as_ptr() as *mut _,
            };
            if libc::prctl(
                libc::PR_SET_NO_NEW_PRIVS,
                1 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            ) != 0
                || libc::prctl(
                    libc::PR_SET_SECCOMP,
                    libc::SECCOMP_MODE_FILTER as libc::c_ulong,
                    &program,
                ) != 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn protection_refusal_aborts_embedded_and_executable_startup_before_protected_reads() {
    let fixture = Fixture::new(200, "unused".into(), Duration::ZERO).await;
    let config_path = fixture.dir.path().join("config.json");
    let config_json = serde_json::to_string(&fixture.config).unwrap();
    std::fs::write(&config_path, &config_json).unwrap();
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    #[cfg(target_os = "macos")]
    let library = {
        let library = fixture.dir.path().join("refuse-protection.dylib");
        let compiler = std::env::var("CC").expect("configured compiler cache");
        let mut compiler = compiler.split_whitespace();
        let output = std::process::Command::new(compiler.next().unwrap())
            .args(compiler)
            .args(["-O2", "-dynamiclib"])
            .arg(manifest_dir().join("tests/refuse_protection.c"))
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        library
    };
    #[cfg(target_os = "macos")]
    let protected_root = fixture.dir.path().canonicalize().unwrap();
    #[cfg(target_os = "macos")]
    {
        // Positive control: the observer must record an actual protected read.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "supervision_and_protection::protection_refusal_embedded_entrypoint",
                "--nocapture",
            ])
            .env("PROTECTED_READ_PROBE", &config_path)
            .env("DYLD_INSERT_LIBRARIES", &library)
            .env("PROTECTED_READ_ROOT", &protected_root)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("protected read"));
    }
    #[cfg(target_os = "linux")]
    let refusals = [libc::SYS_prctl, libc::SYS_prlimit64];
    #[cfg(target_os = "macos")]
    let refusals = [library.as_path()];
    for refusal in refusals {
        for embedded in [true, false] {
            let mut command = if embedded {
                let mut command = std::process::Command::new(std::env::current_exe().unwrap());
                command
                    .args([
                        "--exact",
                        "supervision_and_protection::protection_refusal_embedded_entrypoint",
                        "--nocapture",
                    ])
                    .env("REFUSED_PROCESS_CONFIG", &config_json);
                command
            } else {
                let mut command = std::process::Command::new(credential_process());
                command.arg(&config_path);
                command
            };
            #[cfg(target_os = "linux")]
            refuse_protection(&mut command, refusal);
            #[cfg(target_os = "linux")]
            let monitor = {
                use std::os::fd::{FromRawFd, OwnedFd};
                // Watch only protected files; startup may read ordinary runtime libraries.
                let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
                assert!(fd >= 0);
                let monitor = unsafe { OwnedFd::from_raw_fd(fd) };
                for path in [
                    &config_path,
                    &fixture.dir.path().join("admission"),
                    &fixture.dir.path().join("provider"),
                ] {
                    use std::os::unix::ffi::OsStrExt;
                    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
                    assert!(
                        unsafe {
                            libc::inotify_add_watch(
                                fd,
                                path.as_ptr(),
                                libc::IN_OPEN | libc::IN_ACCESS,
                            )
                        } >= 0
                    );
                }
                monitor
            };
            #[cfg(target_os = "macos")]
            {
                command
                    .env("DYLD_INSERT_LIBRARIES", refusal)
                    .env("PROTECTED_READ_ROOT", &protected_root);
            }
            let output = command.output().unwrap();
            assert_eq!(
                output.status.success(),
                embedded,
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            if !embedded {
                assert_eq!(
                    String::from_utf8_lossy(&output.stderr).trim(),
                    EgressError::StateUnavailable.to_string()
                );
            }
            assert!(
                !fixture.config.state_dir.exists(),
                "refusal must precede state and secret access"
            );
            assert!(!String::from_utf8_lossy(&output.stderr).contains("protected read"));
            #[cfg(target_os = "linux")]
            {
                use std::os::fd::AsRawFd;
                let mut events = [0_u8; 4096];
                assert_eq!(
                    unsafe {
                        libc::read(
                            monitor.as_raw_fd(),
                            events.as_mut_ptr().cast(),
                            events.len(),
                        )
                    },
                    -1
                );
                assert_eq!(
                    std::io::Error::last_os_error().kind(),
                    std::io::ErrorKind::WouldBlock,
                    "protected files must remain unopened"
                );
            }
        }
    }
}
