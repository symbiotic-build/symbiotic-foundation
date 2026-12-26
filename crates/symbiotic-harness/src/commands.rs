use super::{HarnessError, Result, WorkerMcpServer};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    fmt::Write as _,
    fs::File,
    io::{Read, Write as _},
    os::{
        fd::OwnedFd,
        unix::{fs::FileExt, process::ExitStatusExt},
    },
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    net::unix::pipe,
    sync::{oneshot, watch},
};

const KEEP: usize = 16;
const PAGE_BYTES: u64 = 8000;
// Pages start at fixed positions. The other 3 bytes are for a character that crosses the end.
const PAGE_STEP: u64 = PAGE_BYTES - 3;
const LIMIT_REACHED: &str = "output_limit_reached";
type Outcome = Option<std::result::Result<String, String>>;

pub(super) struct Commands {
    limit: u64,
    next_id: u64,
    history: VecDeque<Command>,
}

struct Command {
    id: String,
    file: Arc<File>,
    state: watch::Receiver<Outcome>,
    stop: Option<oneshot::Sender<()>>,
}

impl Commands {
    pub(super) fn new(limit: u64) -> Self {
        Self {
            limit,
            next_id: 1,
            history: VecDeque::new(),
        }
    }

    fn running(&mut self) -> Option<&mut Command> {
        self.history
            .back_mut()
            .filter(|cmd| cmd.state.borrow().is_none())
    }

    fn start(&mut self, root: &std::path::Path, script: &str) -> Result<&mut Command> {
        if let Some(active) = self.running() {
            return Err(HarnessError::Workspace(format!(
                "command_running\ncommand_id: {}\n{}",
                active.id,
                next_wait(&active.id)
            )));
        }
        let file = Arc::new(tempfile::tempfile()?);
        // The command gets a pipe and not the file, so that it cannot overwrite its earlier output.
        let (read_end, write_end) = std::io::pipe()?;
        let pipe = pipe::Receiver::from_owned_fd(OwnedFd::from(read_end))?;
        let mut process = tokio::process::Command::new("/bin/sh");
        process
            .arg("-c")
            .arg(script)
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(write_end.try_clone()?)
            .stderr(write_end)
            .process_group(0)
            .kill_on_drop(true);
        for key in [
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "SYMBIOTIC_VAULT_KEY",
        ] {
            process.env_remove(key);
        }
        let child = process.spawn()?;
        let guard = ProcessGroupGuard::new(child.id());
        let (stop, request) = oneshot::channel();
        let (publish, state) = watch::channel(None);
        let output = Output {
            file: file.clone(),
            left: self.limit,
        };
        // It holds the write end. Without this, the pipe never ends.
        drop(process);
        tokio::spawn(async move {
            let result = supervise(child, guard, request, pipe, output).await;
            publish.send_replace(Some(result.map_err(|err| err.to_string())));
        });
        let id = format!("c{}", self.next_id);
        self.next_id += 1;
        if self.history.len() == KEEP {
            self.history.pop_front();
        }
        self.history.push_back(Command {
            id,
            file,
            state,
            stop: Some(stop),
        });
        self.history
            .back_mut()
            .ok_or_else(|| HarnessError::Workspace("command_unknown".into()))
    }
}

fn next_wait(id: &str) -> String {
    format!(
        "next: read_command {}",
        json!({"command_id":id,"wait_secs":50})
    )
}

fn validate(args: &Value, allowed: &[&str]) -> Result<()> {
    if !args
        .as_object()
        .is_some_and(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
    {
        return Err(HarnessError::Workspace(format!(
            "argument_unknown: the arguments are {}",
            allowed.join(", ")
        )));
    }
    Ok(())
}

fn wait_secs(args: &Value, default: u64) -> Result<u64> {
    match args.get("wait_secs") {
        None => Ok(default),
        Some(value) => value.as_u64().filter(|&n| n <= 50).ok_or_else(|| {
            HarnessError::Workspace("wait_secs must be an integer from 0 to 50".into())
        }),
    }
}

/// Parse the command and the maximum time to wait for its first answer.
pub fn parse_run_command_args(args: &Value) -> Result<(&str, u64)> {
    validate(args, &["command", "wait_secs"])?;
    let command = args["command"]
        .as_str()
        .ok_or_else(|| HarnessError::Workspace("run_command requires command".into()))?;
    Ok((command, wait_secs(args, 30)?))
}

impl Command {
    fn request_stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

impl WorkerMcpServer {
    pub(super) async fn command_tool(&self, name: &str, args: &Value) -> Result<String> {
        if !self.allow_shell {
            return Err(HarnessError::Workspace("shell_tool_disabled".into()));
        }
        let mut commands = self.commands.lock().await;
        let mut page = None;
        let wait;
        let cmd = if name == "run_command" {
            let (script, secs) = parse_run_command_args(args)?;
            wait = Some(secs);
            commands.start(&self.jail.root, script)?
        } else {
            if name == "stop_command" {
                validate(args, &["command_id"])?;
                wait = None;
            } else {
                validate(args, &["command_id", "page", "wait_secs"])?;
                wait = Some(wait_secs(args, 0)?);
                if let Some(value) = args.get("page") {
                    page = Some(value.as_u64().filter(|&n| n > 0).ok_or_else(|| {
                        HarnessError::Workspace("page must be a positive integer".into())
                    })?);
                }
            }
            let id = args["command_id"]
                .as_str()
                .ok_or_else(|| HarnessError::Workspace("command_id required".into()))?;
            let cmd = commands
                .history
                .iter_mut()
                .find(|cmd| cmd.id == id)
                .ok_or_else(|| {
                    HarnessError::Workspace(format!(
                        "command_unknown: only the last {KEEP} commands are kept"
                    ))
                })?;
            if wait.is_none() {
                cmd.request_stop();
            }
            cmd
        };
        let (id, file, mut state) = (cmd.id.clone(), cmd.file.clone(), cmd.state.clone());
        drop(commands);
        match wait {
            Some(0) => {}
            Some(secs) => {
                let _ = tokio::time::timeout(
                    Duration::from_secs(secs),
                    state.wait_for(Option::is_some),
                )
                .await;
            }
            None => {
                let _ = state.wait_for(Option::is_some).await;
            }
        }
        let outcome = state.borrow().clone();
        let status = match outcome.as_ref() {
            None if state.has_changed().is_err() => {
                return Err(HarnessError::Workspace("command task ended".into()));
            }
            None => "running",
            Some(Ok(status)) => status,
            Some(Err(err)) => return Err(HarnessError::Workspace(err.clone())),
        };
        answer(&id, &file, status, page)
    }

    pub(super) async fn stop_running(&self) {
        let mut commands = self.commands.lock().await;
        if let Some(cmd) = commands.running() {
            cmd.request_stop();
            let mut state = cmd.state.clone();
            drop(commands);
            let _ = state.wait_for(Option::is_some).await;
        }
    }
}

struct Output {
    file: Arc<File>,
    left: u64,
}

impl Output {
    /// Keep what fits below the limit. False: there was more.
    fn append(&mut self, bytes: &[u8]) -> std::io::Result<bool> {
        let kept = bytes.len().min(self.left as usize);
        (&*self.file).write_all(&bytes[..kept])?;
        self.left -= kept as u64;
        Ok(kept == bytes.len())
    }
}

async fn supervise(
    mut child: tokio::process::Child,
    mut guard: ProcessGroupGuard,
    mut stop: oneshot::Receiver<()>,
    mut pipe: pipe::Receiver,
    mut output: Output,
) -> std::io::Result<String> {
    let pid = guard
        .pid
        .ok_or_else(|| std::io::Error::other("missing child pid"))?;
    let exit = wait_child_exited_no_reap(pid);
    tokio::pin!(exit);
    let mut buf = vec![0; 64 * 1024];
    let mut open = true;
    let mut reason = loop {
        tokio::select! {
            result = &mut exit => {
                result?;
                break None;
            }
            _ = &mut stop => break Some("stopped"),
            count = pipe.read(&mut buf), if open => {
                let count = count?;
                open = count > 0;
                if !output.append(&buf[..count])? {
                    break Some(LIMIT_REACHED);
                }
            }
        }
    };
    guard.kill_and_drain_before_reap().await;
    if reason.is_some() {
        exit.await?;
    }
    let status = child.wait().await?;
    wait_group_ended(pid).await;
    // No process of the group is left, so the rest of its output is already in the pipe.
    let mut rest = File::from(pipe.into_nonblocking_fd()?);
    while reason != Some(LIMIT_REACHED) {
        match rest.read(&mut buf) {
            Ok(0) => break,
            Ok(count) => {
                if !output.append(&buf[..count])? {
                    reason = Some(LIMIT_REACHED);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    // A command that ended by itself keeps its exit code, also when a stop came at the same moment.
    Ok(match (status.code(), reason, status.signal()) {
        (_, Some(LIMIT_REACHED), _) => LIMIT_REACHED.into(),
        (Some(code), _, _) => format!("exit_code={code}"),
        (None, Some(reason), _) => reason.into(),
        (None, None, signal) => format!(
            "signal={}",
            signal.ok_or_else(|| std::io::Error::other("missing exit signal"))?
        ),
    })
}

/// Move `cut` back to the start of a character that crosses it.
fn character_start(file: &File, cut: u64, len: u64, running: bool) -> Result<u64> {
    let offset = cut.saturating_sub(3);
    let size = ((cut + 3).min(len) - offset) as usize;
    let mut bytes = [0; 6];
    file.read_exact_at(&mut bytes[..size], offset)?;
    let index = (cut - offset) as usize;
    for start in 0..index {
        let width = match bytes[start] {
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => continue,
        };
        let end = start + width;
        if end <= index {
            continue;
        }
        let character = std::str::from_utf8(&bytes[start..end.min(size)]);
        if character.is_ok() || (running && character.is_err_and(|err| err.error_len().is_none())) {
            return Ok(offset + start as u64);
        }
    }
    Ok(cut)
}

fn answer(id: &str, file: &File, status: &str, page: Option<u64>) -> Result<String> {
    let running = status == "running";
    let len = file.metadata()?.len();
    let pages = len.div_ceil(PAGE_STEP).max(1);
    let page = page.unwrap_or(pages);
    if page > pages {
        return Err(HarnessError::Workspace(format!(
            "command_id: {id}\npage must be from 1 to {pages}"
        )));
    }
    let start = character_start(file, (page - 1) * PAGE_STEP, len, running)?;
    let cut = (page * PAGE_STEP).min(len);
    let end = character_start(file, cut, len, running)?;
    let pending = if cut == len { len - end } else { 0 };
    let mut content = vec![0; (end - start) as usize];
    file.read_exact_at(&mut content, start)?;
    let mut invalid = 0;
    let mut index = 0;
    while let Err(err) = std::str::from_utf8(&content[index..]) {
        index += err.valid_up_to();
        let count = err.error_len().unwrap_or(content.len() - index);
        content[index..index + count].fill(b'?');
        invalid += count;
        index += count;
    }
    let mut reply = format!(
        "command_id: {id}\nstate: {status}\npage: {page} of {pages}{}\n",
        if running { " so far" } else { "" }
    );
    if page == pages && pages > 1 {
        let first = if pages > 2 { "1-" } else { "" };
        writeln!(reply, "not_shown: {first}{}", pages - 1).expect("writing to a string");
    }
    if pending > 0 {
        reply.push_str(&format!("pending_utf8_bytes: {pending}\n"));
    }
    if invalid > 0 {
        writeln!(reply, "invalid_utf8_bytes: {invalid}").expect("writing to a string");
    }
    if running {
        reply.push_str(&next_wait(id));
        reply.push('\n');
    }
    if pages > 1 {
        let next = if page == pages { 1 } else { page + 1 };
        writeln!(
            reply,
            "next: read_command {}",
            json!({"command_id":id,"page":next})
        )
        .expect("writing to a string");
    }
    reply.push_str("--- output ---\n");
    reply.push_str(&String::from_utf8(content).expect("invalid bytes replaced"));
    Ok(reply)
}

pub(super) fn definitions() -> [Value; 3] {
    let wait = json!({"type":"integer","minimum":0,"maximum":50});
    let id = json!({"type":"string"});
    [
        json!({
            "name":"run_command",
            "description":"Run a shell command in the workspace. The answer has the state and the last page of the output. A command that is still running after wait_secs (default 30) goes on: use read_command. One command runs at a time.",
            "inputSchema":{"type":"object","additionalProperties":false,
                "properties":{"command":{"type":"string"},"wait_secs":wait},"required":["command"]}
        }),
        json!({
            "name":"read_command",
            "description":"Get the state of a command and one page of its output: the last page, or the given page (1 is the first). wait_secs waits until the command ends, at most 50 seconds.",
            "inputSchema":{"type":"object","additionalProperties":false,
                "properties":{"command_id":id,"page":{"type":"integer","minimum":1},"wait_secs":wait},"required":["command_id"]}
        }),
        json!({
            "name":"stop_command",
            "description":"Stop a running command with all its processes. The answer has the last page of its output.",
            "inputSchema":{"type":"object","additionalProperties":false,
                "properties":{"command_id":id},"required":["command_id"]}
        }),
    ]
}

#[cfg(unix)]
async fn wait_child_exited_no_reap(pid: u32) -> std::io::Result<()> {
    let id = pid as libc::id_t;
    tokio::task::spawn_blocking(move || {
        loop {
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            // SAFETY: `info` is valid writable storage for `siginfo_t`; `WEXITED | WNOWAIT`
            // waits for child `pid` to exit without reaping it so its PGID cannot be recycled
            // before `ProcessGroupGuard::kill_now` signals `-pgid`.
            let rc =
                unsafe { libc::waitid(libc::P_PID, id, &mut info, libc::WEXITED | libc::WNOWAIT) };
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(err);
        }
    })
    .await
    .map_err(|e| std::io::Error::other(format!("waitid task failed: {e}")))?
}

/// Wait until no process of a killed group is left. Linux ends each of them on its own, some after the shell.
async fn wait_group_ended(pid: u32) {
    let Ok(pgid) = i32::try_from(pid) else { return };
    // Without a parent that collects them, ended processes stay in the group. So the wait has an end.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    // SAFETY: signal 0 only asks whether the group exists.
    while unsafe { libc::kill(-pgid, 0) } == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

struct ProcessGroupGuard {
    pid: Option<u32>,
}

impl ProcessGroupGuard {
    fn new(pid: Option<u32>) -> Self {
        Self { pid }
    }

    fn kill_now(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid.take()
            && let Ok(pgid) = i32::try_from(pid)
            && pgid > 0
        {
            // SAFETY: `pgid` came from a child spawned with `process_group(0)` that has
            // not yet been reaped (`waitid(..., WNOWAIT)` leaves it un-reaped until after
            // this call), so sending `SIGKILL` to `-pgid` kills its process group cleanly.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }

    async fn kill_and_drain_before_reap(&mut self) {
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            if let Some(pid) = self.pid.take()
                && let Ok(pgid) = i32::try_from(pid)
                && pgid > 0
            {
                let mut saw_live = false;
                let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
                while tokio::time::Instant::now() < deadline {
                    // SAFETY: `pgid` came from a child spawned with `process_group(0)` that has
                    // not yet been reaped (`waitid(..., WNOWAIT)` keeps it un-reaped until this
                    // method returns), so `pgid` cannot be recycled during this drain loop.
                    let rc = unsafe { libc::kill(-pgid, libc::SIGKILL) };
                    if rc == 0 {
                        saw_live = true;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    } else if saw_live {
                        // Brief grace check in case a descendant was mid-fork (`SIDL`) on XNU/BSD.
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        if unsafe { libc::kill(-pgid, libc::SIGKILL) } == 0 {
                            continue;
                        }
                        break;
                    } else {
                        break;
                    }
                }
            }
        }
        #[cfg(not(all(unix, not(target_os = "linux"))))]
        self.kill_now();
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}
