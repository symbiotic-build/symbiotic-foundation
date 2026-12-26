use super::{
    HarnessError, MAX_NDJSON_FRAME_BYTES, MCP_VERSION, Result, WorkerMcpServer,
    commands::{ProcessGroupGuard, wait_child_exited_no_reap},
    encode_ndjson_line,
    ndjson::NdjsonDecoder,
    pages::PAGE_BYTES,
    tool_definitions, tool_names,
};
use bytes::Buf;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStdout, Command},
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinSet,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(rename = "mcpServers")]
    servers: BTreeMap<String, Spec>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default, rename = "type")]
    transport: Transport,
}

#[derive(Default, Deserialize)]
enum Transport {
    #[default]
    #[serde(rename = "stdio")]
    Stdio,
}

type Request = (Value, Option<oneshot::Sender<Value>>);

struct Server {
    name: String,
    requests: mpsc::Sender<Request>,
}

pub(super) struct Servers {
    pub(super) tools: Vec<Value>,
    routes: HashMap<String, usize>,
    servers: Vec<Server>,
    stop: watch::Sender<()>,
    tasks: Mutex<JoinSet<()>>,
}

impl Default for Servers {
    fn default() -> Self {
        Self {
            tools: Vec::new(),
            routes: HashMap::new(),
            servers: Vec::new(),
            stop: watch::channel(()).0,
            tasks: Mutex::default(),
        }
    }
}

impl Servers {
    pub(super) async fn start(
        root: &Path,
        config: &str,
        cancel: impl std::future::Future<Output = ()>,
    ) -> Result<Self> {
        let config: Config = serde_json::from_str(config)
            .map_err(|err| HarnessError::InvalidInput(format!("--mcp-config: {err}")))?;
        if config.servers.len() > 8 {
            return Err(HarnessError::InvalidInput("at most 8 MCP servers".into()));
        }
        let mut servers = Self::default();
        let result = tokio::select! {
            biased;
            _ = cancel => Err(HarnessError::Protocol("cancelled".into())),
            result = servers.discover(root, config) => result,
        };
        if let Err(err) = result {
            servers.stop().await;
            return Err(err);
        }
        Ok(servers)
    }

    async fn discover(&mut self, root: &Path, config: Config) -> Result<()> {
        let mut owners: HashMap<_, _> = tool_names(&tool_definitions(true))
            .into_iter()
            .map(|name| (name, "worker".to_owned()))
            .collect();
        for (name, spec) in config.servers {
            let server = self.spawn(root, name, spec)?;
            let tools = tokio::time::timeout(Duration::from_secs(60), server.discover())
                .await
                .map_err(|_| {
                    HarnessError::InvalidInput(format!("{}: discovery timed out", server.name))
                })?
                .map_err(|err| HarnessError::InvalidInput(format!("{}: {err}", server.name)))?;
            for tool in tools {
                let name = tool["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        HarnessError::InvalidInput(format!("{}: missing tool name", server.name))
                    })?;
                if let Some(owner) = owners.insert(name.to_owned(), server.name.clone()) {
                    return Err(HarnessError::InvalidInput(format!(
                        "duplicate tool {name} from {owner} and {}",
                        server.name
                    )));
                }
                self.routes.insert(name.to_owned(), self.servers.len());
                self.tools.push(tool);
            }
            self.servers.push(server);
        }
        Ok(())
    }

    fn spawn(&mut self, root: &Path, name: String, spec: Spec) -> Result<Server> {
        let Transport::Stdio = spec.transport;
        let mut command = Command::new(spec.command);
        command.args(spec.args).current_dir(root).env_clear();
        for key in ["PATH", "HOME", "TMPDIR"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        let child = command
            .envs(spec.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|err| HarnessError::InvalidInput(format!("cannot start {name}: {err}")))?;
        let (requests, incoming) = mpsc::channel(super::MAX_CONCURRENT_MCP_TASKS);
        let guard = ProcessGroupGuard::new(child.id());
        self.tasks
            .get_mut()
            .spawn(supervise(child, guard, incoming, self.stop.subscribe()));
        Ok(Server { name, requests })
    }

    pub(super) async fn stop(&self) {
        self.stop.send_replace(());
        let mut tasks = self.tasks.lock().await;
        while tasks.join_next().await.is_some() {}
    }

    pub(super) async fn call(
        &self,
        worker: &WorkerMcpServer,
        name: &str,
        args: &Value,
    ) -> Result<Value> {
        let index = self
            .routes
            .get(name)
            .ok_or_else(|| HarnessError::Workspace(format!("unknown_tool: {name}")))?;
        let mut result = self.servers[*index]
            .request("tools/call", json!({"name":name,"arguments":args}))
            .await?;
        if let Some(parts) = result["content"].as_array() {
            let mut text = Vec::new();
            let mut bytes = 0;
            for part in parts {
                let Some(value) = part["text"].as_str().filter(|_| part["type"] == "text") else {
                    return Ok(result);
                };
                bytes += value.len();
                text.push(value);
            }
            if bytes as u64 > PAGE_BYTES {
                let page = worker.save_answer(text.join("\n")).await?;
                result["content"] = json!([{"type":"text","text":page}]);
            }
        }
        Ok(result)
    }
}

impl Server {
    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let (send, receive) = oneshot::channel();
        let ended = || HarnessError::ToolServerEnded(self.name.clone());
        self.requests
            .send((
                json!({"jsonrpc":"2.0","method":method,"params":params}),
                Some(send),
            ))
            .await
            .map_err(|_| ended())?;
        let mut reply = receive.await.map_err(|_| ended())?;
        if let Some(error) = reply.get("error") {
            return Err(HarnessError::Protocol(error.to_string()));
        }
        reply
            .get_mut("result")
            .map(Value::take)
            .ok_or_else(|| HarnessError::Protocol("missing server result".into()))
    }

    async fn discover(&self) -> Result<Vec<Value>> {
        self.request(
            "initialize",
            json!({
                "protocolVersion": MCP_VERSION, "capabilities": {},
                "clientInfo":{"name":"symbiotic-harness","version":env!("CARGO_PKG_VERSION")}
            }),
        )
        .await?;
        self.requests
            .send((
                json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
                None,
            ))
            .await
            .map_err(|_| HarnessError::ToolServerEnded(self.name.clone()))?;
        let mut tools = Vec::new();
        let mut params = json!({});
        loop {
            let mut page = self.request("tools/list", params).await?;
            let list = page["tools"]
                .as_array_mut()
                .ok_or_else(|| HarnessError::Protocol("tools/list requires tools".into()))?;
            tools.append(list);
            match &page["nextCursor"] {
                Value::Null => return Ok(tools),
                Value::String(cursor) => params = json!({"cursor":cursor}),
                _ => return Err(HarnessError::Protocol("invalid nextCursor".into())),
            }
        }
    }
}

async fn supervise(
    mut child: Child,
    mut guard: ProcessGroupGuard,
    incoming: mpsc::Receiver<Request>,
    mut stop: watch::Receiver<()>,
) {
    if let Some(pid) = child.id() {
        let io = exchange(&mut child, incoming);
        tokio::pin!(io);
        tokio::select! {
            biased;
            _ = stop.changed() => {}
            _ = &mut io => {}
            _ = wait_child_exited_no_reap(pid) => {
                // A descendant can hold stdout open. Close the group before draining its last reply.
                guard.kill_and_drain_before_reap().await;
                tokio::select! {
                    _ = stop.changed() => {}
                    _ = io => {}
                }
            }
        }
    }
    guard.kill_and_drain_before_reap().await;
    let _ = child.wait().await;
}

async fn exchange(child: &mut Child, mut incoming: mpsc::Receiver<Request>) -> Result<()> {
    let (Some(mut stdin), Some(mut stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(HarnessError::Protocol("missing server pipes".into()));
    };
    let mut decoder = NdjsonDecoder::new(MAX_NDJSON_FRAME_BYTES);
    let mut pending = HashMap::new();
    let mut next_id = 0u64;
    // Keep reading while a large request is still being written.
    let mut outgoing = VecDeque::<bytes::Bytes>::new();
    loop {
        let message = tokio::select! {
            written = async { stdin.write(&outgoing[0]).await }, if !outgoing.is_empty() => {
                let count = written?;
                if count == 0 {
                    return Err(HarnessError::Protocol("server closed stdin".into()));
                }
                outgoing[0].advance(count);
                if outgoing[0].is_empty() {
                    outgoing.pop_front();
                }
                continue;
            }
            request = incoming.recv(), if outgoing.len() < super::MAX_CONCURRENT_MCP_TASKS => {
                let Some((mut request, reply)) = request else { return Ok(()) };
                if let Some(reply) = reply {
                    next_id += 1;
                    request["id"] = json!(next_id);
                    pending.insert(next_id, reply);
                }
                request
            }
            response = read_message(&mut stdout, &mut decoder) => {
                let response = response?;
                if response["jsonrpc"] != "2.0" {
                    return Err(HarnessError::Protocol("expected JSON-RPC 2.0".into()));
                }
                if let Some(method) = response["method"].as_str() {
                    let Some(id) = response.get("id") else { continue };
                    if method == "ping" {
                        json!({"jsonrpc":"2.0","id":id,"result":{}})
                    } else {
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"method not found"}})
                    }
                } else {
                    let reply = response["id"].as_u64().and_then(|id| pending.remove(&id))
                        .ok_or_else(|| HarnessError::Protocol("unknown response id".into()))?;
                    let _ = reply.send(response);
                    continue;
                }
            }
        };
        if outgoing.len() >= super::MAX_CONCURRENT_MCP_TASKS {
            return Err(HarnessError::Protocol(
                "too many pending server requests".into(),
            ));
        }
        outgoing.push_back(encode_ndjson_line(&message)?);
    }
}

async fn read_message(stdout: &mut ChildStdout, decoder: &mut NdjsonDecoder) -> Result<Value> {
    let mut buf = [0; 8192];
    loop {
        if let Some(line) = decoder.take_ready(false)? {
            return Ok(serde_json::from_str(&line)?);
        }
        let count = stdout.read(&mut buf).await?;
        if count == 0 {
            return Err(HarnessError::Protocol("server closed stdout".into()));
        }
        decoder.feed_chunk(&buf[..count])?;
    }
}
