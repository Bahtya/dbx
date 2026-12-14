use std::{
    collections::{BTreeSet, HashMap, HashSet},
    env, fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{mpsc, oneshot, Mutex},
    task::JoinSet,
};

use crate::{
    default_app_data_dir, normalize_pipe_name, probe_server, DEFAULT_PIPE_NAME, PIPE_DISCOVERY_FILE,
    WINDOWS_PIPE_PREFIX,
};

pub const DEFAULT_IPC_NODE_NAME: &str = "default";
pub const MCP_IPC_NODES_DIR_NAME: &str = "mcp-ipc-nodes";
pub const MCP_IPC_NODES_DIR_ENV: &str = "DBX_MCP_IPC_NODES_DIR";
pub const DEFAULT_POLL_INTERVAL_MS: u64 = 1500;
pub const UPSTREAM_REQUEST_TIMEOUT_SECS: u64 = 120;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpIpcNodeEntry {
    pub node_name: String,
    pub pipe_name: String,
    pub pid: u32,
    pub data_dir: String,
    pub started_at: String,
}

#[derive(Debug, Clone)]
pub struct RouterConfig {
    pub nodes_dir: Option<PathBuf>,
    pub data_dir: Option<PathBuf>,
    pub default_node: Option<String>,
    pub connect_timeout: Duration,
    pub poll_interval: Duration,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            nodes_dir: default_nodes_dir(),
            data_dir: None,
            default_node: None,
            connect_timeout: Duration::from_secs(3),
            poll_interval: Duration::from_millis(DEFAULT_POLL_INTERVAL_MS),
        }
    }
}

pub fn normalize_node_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MCP IPC node name cannot be empty".to_string());
    }
    if trimmed.len() > 64 {
        return Err("MCP IPC node name must be 64 characters or fewer".to_string());
    }
    if trimmed == "." || trimmed == ".." || trimmed.contains("..") {
        return Err("MCP IPC node name cannot contain relative path segments".to_string());
    }
    if !trimmed.chars().all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')) {
        return Err(
            "MCP IPC node name may contain only ASCII letters, digits, hyphens (-), underscores (_), and dots (.)"
                .to_string(),
        );
    }
    Ok(trimmed.to_string())
}

pub fn default_nodes_dir() -> Option<PathBuf> {
    if let Some(path) = env::var_os(MCP_IPC_NODES_DIR_ENV).filter(|value| !value.is_empty()) {
        return Some(PathBuf::from(path));
    }
    dirs::home_dir().map(|home| home.join(".dbx").join(MCP_IPC_NODES_DIR_NAME))
}

pub fn live_windows_pipe_names() -> Option<HashSet<String>> {
    #[cfg(windows)]
    {
        let entries = fs::read_dir(WINDOWS_PIPE_PREFIX).ok()?;
        let mut names = HashSet::new();
        for entry in entries.flatten() {
            let pipe = format!("{WINDOWS_PIPE_PREFIX}{}", entry.file_name().to_string_lossy());
            names.insert(pipe.to_ascii_lowercase());
        }
        Some(names)
    }
    #[cfg(not(windows))]
    {
        let _ = WINDOWS_PIPE_PREFIX;
        None
    }
}

pub fn discover_live_nodes(nodes_dir: Option<&Path>, data_dir: Option<&Path>) -> Vec<McpIpcNodeEntry> {
    let live_pipes = live_windows_pipe_names();
    let mut entries = Vec::new();
    let mut seen_nodes = HashSet::new();

    if let Some(dir) = nodes_dir {
        if let Ok(read_dir) = fs::read_dir(dir) {
            for dir_entry in read_dir.flatten() {
                let path = dir_entry.path();
                let is_node_file = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("node-") && name.ends_with(".json"));
                if !is_node_file {
                    continue;
                }
                let Ok(content) = fs::read_to_string(&path) else {
                    continue;
                };
                let Ok(mut entry) = serde_json::from_str::<McpIpcNodeEntry>(&content) else {
                    continue;
                };
                let Ok(node_name) = normalize_node_name(&entry.node_name) else {
                    continue;
                };
                let Ok(pipe_name) = normalize_pipe_name(&entry.pipe_name) else {
                    continue;
                };
                if let Some(live) = &live_pipes {
                    if !live.contains(&pipe_name.to_ascii_lowercase()) {
                        continue;
                    }
                }
                let node_key = node_name.to_ascii_lowercase();
                if seen_nodes.insert(node_key) {
                    entry.node_name = node_name;
                    entry.pipe_name = pipe_name;
                    entries.push(entry);
                }
            }
        }
    }

    if entries.is_empty() {
        let fallback_dir = data_dir.map(PathBuf::from).or_else(default_app_data_dir);
        let fallback_pipe = fallback_dir
            .and_then(|dir| fs::read_to_string(dir.join(PIPE_DISCOVERY_FILE)).ok())
            .and_then(|content| normalize_pipe_name(content.trim()).ok())
            .unwrap_or_else(|| DEFAULT_PIPE_NAME.to_string());

        let pipe_is_live = live_pipes.as_ref().is_some_and(|live| live.contains(&fallback_pipe.to_ascii_lowercase()));
        if pipe_is_live {
            entries.push(McpIpcNodeEntry {
                node_name: DEFAULT_IPC_NODE_NAME.to_string(),
                pipe_name: fallback_pipe,
                pid: 0,
                data_dir: String::new(),
                started_at: String::new(),
            });
        }
    }

    entries.sort_by(|left, right| {
        left.node_name
            .to_ascii_lowercase()
            .cmp(&right.node_name.to_ascii_lowercase())
            .then_with(|| left.pid.cmp(&right.pid))
    });
    entries
}

pub fn resolve_node_pipe_name(
    node_name: &str,
    nodes_dir: Option<&Path>,
    data_dir: Option<&Path>,
) -> Result<String, String> {
    let normalized = normalize_node_name(node_name)?;
    let nodes = discover_live_nodes(nodes_dir, data_dir);
    if let Some(found) = nodes.iter().find(|entry| entry.node_name.eq_ignore_ascii_case(&normalized)) {
        return Ok(found.pipe_name.clone());
    }
    if nodes.is_empty() {
        Err(format!(
            "No running DBX MCP IPC node named '{normalized}' was found (no live DBX nodes are currently active). Start DBX Desktop and enable MCP IPC in Settings -> MCP."
        ))
    } else {
        let names = nodes.iter().map(|entry| entry.node_name.as_str()).collect::<Vec<_>>().join(", ");
        Err(format!("DBX MCP IPC node '{normalized}' is not running. Active nodes: {names}"))
    }
}

#[derive(Debug, Clone)]
pub enum RouterEvent {
    UpstreamToolsChanged { node_key: String },
    UpstreamResourcesChanged { node_key: String },
    UpstreamDisconnected { node_key: String, node_name: String, pid: u32, pipe_name: String },
}

type PendingRequests = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>>;

struct UpstreamConnection {
    entry: McpIpcNodeEntry,
    next_id: AtomicU64,
    outbound_tx: mpsc::UnboundedSender<Value>,
    pending: PendingRequests,
    closed: Arc<std::sync::atomic::AtomicBool>,
}

impl UpstreamConnection {
    async fn connect_stream<S>(
        entry: McpIpcNodeEntry,
        stream: S,
        events_tx: mpsc::UnboundedSender<RouterEvent>,
    ) -> Result<Arc<Self>, String>
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (read_half, mut write_half) = tokio::io::split(stream);
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<Value>();
        let pending: PendingRequests = Arc::new(Mutex::new(HashMap::new()));
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let writer_closed = closed.clone();
        tokio::spawn(async move {
            while let Some(message) = outbound_rx.recv().await {
                let Ok(mut bytes) = serde_json::to_vec(&message) else {
                    continue;
                };
                bytes.push(b'\n');
                if write_half.write_all(&bytes).await.is_err() || write_half.flush().await.is_err() {
                    break;
                }
            }
            writer_closed.store(true, Ordering::SeqCst);
            let _ = write_half.shutdown().await;
        });

        let reader_pending = pending.clone();
        let reader_closed = closed.clone();
        let node_key = entry.node_name.to_ascii_lowercase();
        let node_name = entry.node_name.clone();
        let pid = entry.pid;
        let pipe_name = entry.pipe_name.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(message) = serde_json::from_str::<Value>(trimmed) else {
                            continue;
                        };
                        if let Some(id) = message.get("id").and_then(Value::as_u64) {
                            let sender = reader_pending.lock().await.remove(&id);
                            if let Some(tx) = sender {
                                if let Some(error) = message.get("error") {
                                    let _ = tx.send(Err(error.clone()));
                                } else {
                                    let _ = tx.send(Ok(message.get("result").cloned().unwrap_or_else(|| json!({}))));
                                }
                            }
                        } else if let Some(method) = message.get("method").and_then(Value::as_str) {
                            match method {
                                "notifications/tools/list_changed" => {
                                    let _ = events_tx
                                        .send(RouterEvent::UpstreamToolsChanged { node_key: node_key.clone() });
                                }
                                "notifications/resources/list_changed" => {
                                    let _ = events_tx
                                        .send(RouterEvent::UpstreamResourcesChanged { node_key: node_key.clone() });
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            reader_closed.store(true, Ordering::SeqCst);
            let mut waiters = reader_pending.lock().await;
            for (_, tx) in waiters.drain() {
                let _ = tx.send(Err(json!({
                    "code": -32000,
                    "message": format!("DBX IPC node '{node_name}' disconnected")
                })));
            }
            let _ = events_tx.send(RouterEvent::UpstreamDisconnected { node_key, node_name, pid, pipe_name });
        });

        let conn = Arc::new(Self { entry, next_id: AtomicU64::new(1), outbound_tx, pending, closed });

        conn.request(
            "initialize",
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {
                    "name": "dbx-mcp-ipc-router",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        )
        .await
        .map_err(|err| format!("failed to initialize node '{}': {err}", conn.entry.node_name))?;

        conn.notify("notifications/initialized", None)?;
        Ok(conn)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn notify(&self, method: &str, params: Option<Value>) -> Result<(), String> {
        let mut msg = Map::new();
        msg.insert("jsonrpc".to_string(), json!("2.0"));
        msg.insert("method".to_string(), json!(method));
        if let Some(params) = params {
            msg.insert("params".to_string(), params);
        }
        self.outbound_tx
            .send(Value::Object(msg))
            .map_err(|_| format!("DBX IPC node '{}' connection is closed", self.entry.node_name))
    }

    async fn request_raw(&self, method: &str, params: Value) -> Result<Result<Value, Value>, String> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if self.outbound_tx.send(payload).is_err() {
            self.pending.lock().await.remove(&id);
            return Err(format!("DBX IPC node '{}' connection is closed", self.entry.node_name));
        }

        match tokio::time::timeout(Duration::from_secs(UPSTREAM_REQUEST_TIMEOUT_SECS), rx).await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(_)) => Err(format!("DBX IPC node '{}' dropped response for {method}", self.entry.node_name)),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(format!("Timed out waiting for DBX IPC node '{}' to respond to {method}", self.entry.node_name))
            }
        }
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, String> {
        match self.request_raw(method, params).await? {
            Ok(value) => Ok(value),
            Err(error) => Err(format!(
                "MCP error from node '{}': {}",
                self.entry.node_name,
                error.get("message").and_then(Value::as_str).unwrap_or(&error.to_string())
            )),
        }
    }

    async fn list_all_tools(&self) -> Result<Vec<Value>, String> {
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let params = match cursor.take() {
                Some(cursor) => json!({ "cursor": cursor }),
                None => json!({}),
            };
            let page = self.request("tools/list", params).await?;
            if let Some(items) = page.get("tools").and_then(Value::as_array) {
                tools.extend(items.iter().cloned());
            }
            if let Some(next) = page.get("nextCursor").and_then(Value::as_str).filter(|c| !c.is_empty()) {
                cursor = Some(next.to_string());
            } else {
                break;
            }
        }
        Ok(tools)
    }

    async fn list_resources(&self) -> Result<Vec<Value>, String> {
        let mut resources = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let params = match cursor.take() {
                Some(cursor) => json!({ "cursor": cursor }),
                None => json!({}),
            };
            let page = self.request("resources/list", params).await?;
            if let Some(items) = page.get("resources").and_then(Value::as_array) {
                resources.extend(items.iter().cloned());
            }
            if let Some(next) = page.get("nextCursor").and_then(Value::as_str).filter(|c| !c.is_empty()) {
                cursor = Some(next.to_string());
            } else {
                break;
            }
        }
        Ok(resources)
    }

    async fn list_resource_templates(&self) -> Result<Vec<Value>, String> {
        let mut templates = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let params = match cursor.take() {
                Some(cursor) => json!({ "cursor": cursor }),
                None => json!({}),
            };
            let page = self.request("resources/templates/list", params).await?;
            if let Some(items) = page.get("resourceTemplates").and_then(Value::as_array) {
                templates.extend(items.iter().cloned());
            }
            if let Some(next) = page.get("nextCursor").and_then(Value::as_str).filter(|c| !c.is_empty()) {
                cursor = Some(next.to_string());
            } else {
                break;
            }
        }
        Ok(templates)
    }
}

struct ConnectedNode {
    conn: Arc<UpstreamConnection>,
    tools: Vec<Value>,
}

pub async fn run_multi_node_router<R, W>(input: R, output: W, config: RouterConfig) -> Result<(), String>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    #[cfg(windows)]
    {
        let timeout = config.connect_timeout;
        run_multi_node_router_with(
            input,
            output,
            config.clone(),
            move || discover_live_nodes(config.nodes_dir.as_deref(), config.data_dir.as_deref()),
            move |entry| async move {
                let pipe = crate::connect_named_pipe(&entry.pipe_name, timeout).await?;
                Ok(pipe)
            },
        )
        .await
    }
    #[cfg(not(windows))]
    {
        let _ = (input, output, config);
        Err("Windows Named Pipe IPC is only supported on Windows".to_string())
    }
}

pub async fn run_multi_node_router_with<R, W, D, C, CFut, S>(
    input: R,
    mut output: W,
    config: RouterConfig,
    discover: D,
    connect: C,
) -> Result<(), String>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
    D: Fn() -> Vec<McpIpcNodeEntry> + Send + Sync + 'static,
    C: Fn(McpIpcNodeEntry) -> CFut + Send + Sync + 'static,
    CFut: std::future::Future<Output = Result<S, String>> + Send + 'static,
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel::<Value>();
    let writer_task = tokio::spawn(async move {
        while let Some(message) = stdout_rx.recv().await {
            let Ok(mut line) = serde_json::to_vec(&message) else {
                continue;
            };
            line.push(b'\n');
            if output.write_all(&line).await.is_err() || output.flush().await.is_err() {
                break;
            }
        }
        let _ = output.flush().await;
    });

    let (events_tx, mut events_rx) = mpsc::unbounded_channel::<RouterEvent>();
    let state = Arc::new(Mutex::new(RouterPool {
        nodes: HashMap::new(),
        session_routes: HashMap::new(),
        default_node: config.default_node.clone(),
    }));
    let discover = Arc::new(discover);
    let connect = Arc::new(connect);

    let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<Option<String>>();
    tokio::spawn(async move {
        let mut reader = BufReader::new(input);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => {
                    let _ = stdin_tx.send(None);
                    break;
                }
                Ok(_) => {
                    if stdin_tx.send(Some(line.clone())).is_err() {
                        break;
                    }
                }
            }
        }
    });

    let mut poll = tokio::time::interval(config.poll_interval);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut initialized = false;
    let mut in_flight = JoinSet::new();

    loop {
        while in_flight.try_join_next().is_some() {}

        tokio::select! {
            stdin_item = stdin_rx.recv() => {
                match stdin_item {
                    Some(Some(raw_line)) => {
                        let trimmed = raw_line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let message: Value = match serde_json::from_str(trimmed) {
                            Ok(val) => val,
                            Err(error) => {
                                let _ = stdout_tx.send(json!({
                                    "jsonrpc": "2.0",
                                    "id": Value::Null,
                                    "error": { "code": -32700, "message": format!("Invalid JSON: {error}") }
                                }));
                                continue;
                            }
                        };
                        let id = message.get("id").cloned();
                        let method = message.get("method").and_then(Value::as_str).unwrap_or_default().to_string();
                        if id.is_none() || id.as_ref().is_some_and(Value::is_null) && method.starts_with("notifications/") {
                            if method == "notifications/initialized" {
                                initialized = true;
                            }
                            continue;
                        }

                        if method == "initialize" {
                            initialized = true;
                        }

                        let req_id = id.unwrap_or(Value::Null);
                        let params = message.get("params").cloned().unwrap_or_else(|| json!({}));
                        let state = state.clone();
                        let discover = discover.clone();
                        let connect = connect.clone();
                        let events_tx = events_tx.clone();
                        let stdout_tx = stdout_tx.clone();

                        in_flight.spawn(async move {
                            let response = handle_rpc_request(
                                req_id,
                                &method,
                                params,
                                &state,
                                discover.as_ref(),
                                connect.as_ref(),
                                &events_tx,
                            )
                            .await;
                            let _ = stdout_tx.send(response);
                        });
                    }
                    Some(None) | None => break,
                }
            }
            event = events_rx.recv() => {
                let Some(event) = event else {
                    break;
                };
                match event {
                    RouterEvent::UpstreamToolsChanged { node_key } => {
                        let conn = {
                            let guard = state.lock().await;
                            guard.nodes.get(&node_key).map(|n| n.conn.clone())
                        };
                        if let Some(conn) = conn {
                            if let Ok(tools) = conn.list_all_tools().await {
                                let mut guard = state.lock().await;
                                if let Some(slot) = guard.nodes.get_mut(&node_key) {
                                    slot.tools = tools;
                                }
                            }
                        }
                        if initialized {
                            let _ = stdout_tx.send(json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/tools/list_changed"
                            }));
                        }
                    }
                    RouterEvent::UpstreamResourcesChanged { .. } => {
                        if initialized {
                            let _ = stdout_tx.send(json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/resources/list_changed"
                            }));
                        }
                    }
                    RouterEvent::UpstreamDisconnected { node_key, pid, pipe_name, .. } => {
                        let changed = {
                            let mut guard = state.lock().await;
                            let matches = guard.nodes.get(&node_key).is_some_and(|n| {
                                n.conn.entry.pid == pid && n.conn.entry.pipe_name.eq_ignore_ascii_case(&pipe_name)
                            });
                            if matches {
                                guard.nodes.remove(&node_key);
                                guard.session_routes.retain(|_, routed| routed != &node_key);
                                true
                            } else {
                                false
                            }
                        };
                        if changed && initialized {
                            let _ = stdout_tx.send(json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/tools/list_changed"
                            }));
                            let _ = stdout_tx.send(json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/resources/list_changed"
                            }));
                        }
                    }
                }
            }
            _ = poll.tick() => {
                let changed = sync_nodes_with(&state, discover.as_ref(), connect.as_ref(), &events_tx).await;
                if changed && initialized {
                    let _ = stdout_tx.send(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/tools/list_changed"
                    }));
                    let _ = stdout_tx.send(json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/resources/list_changed"
                    }));
                }
            }
        }
    }

    in_flight.abort_all();
    drop(stdout_tx);
    let _ = tokio::time::timeout(Duration::from_millis(500), writer_task).await;
    Ok(())
}

struct RouterPool {
    nodes: HashMap<String, ConnectedNode>,
    session_routes: HashMap<String, String>,
    default_node: Option<String>,
}

async fn sync_nodes_with<D, C, CFut, S>(
    state: &Arc<Mutex<RouterPool>>,
    discover: &D,
    connect: &C,
    events_tx: &mpsc::UnboundedSender<RouterEvent>,
) -> bool
where
    D: Fn() -> Vec<McpIpcNodeEntry>,
    C: Fn(McpIpcNodeEntry) -> CFut,
    CFut: std::future::Future<Output = Result<S, String>>,
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let desired_entries = discover();
    let mut desired_map: HashMap<String, McpIpcNodeEntry> = HashMap::new();
    for entry in desired_entries {
        desired_map.insert(entry.node_name.to_ascii_lowercase(), entry);
    }

    let (removed_any, to_connect) = {
        let mut guard = state.lock().await;
        let before = guard.nodes.len();
        guard.nodes.retain(|key, node| {
            !node.conn.is_closed()
                && desired_map.get(key).is_some_and(|want| {
                    want.pid == node.conn.entry.pid && want.pipe_name.eq_ignore_ascii_case(&node.conn.entry.pipe_name)
                })
        });
        let active_keys: HashSet<String> = guard.nodes.keys().cloned().collect();
        guard.session_routes.retain(|_, routed| active_keys.contains(routed));
        let removed = guard.nodes.len() != before;
        let missing = desired_map
            .into_iter()
            .filter(|(key, _)| !guard.nodes.contains_key(key))
            .map(|(_, entry)| entry)
            .collect::<Vec<_>>();
        (removed, missing)
    };

    let mut added_any = false;
    for entry in to_connect {
        let Ok(stream) = connect(entry.clone()).await else {
            continue;
        };
        let Ok(conn) = UpstreamConnection::connect_stream(entry.clone(), stream, events_tx.clone()).await else {
            continue;
        };
        let tools = conn.list_all_tools().await.unwrap_or_default();
        let mut guard = state.lock().await;
        guard.nodes.insert(entry.node_name.to_ascii_lowercase(), ConnectedNode { conn, tools });
        added_any = true;
    }

    removed_any || added_any
}

async fn handle_rpc_request<D, C, CFut, S>(
    id: Value,
    method: &str,
    params: Value,
    state: &Arc<Mutex<RouterPool>>,
    discover: &D,
    connect: &C,
    events_tx: &mpsc::UnboundedSender<RouterEvent>,
) -> Value
where
    D: Fn() -> Vec<McpIpcNodeEntry>,
    C: Fn(McpIpcNodeEntry) -> CFut,
    CFut: std::future::Future<Output = Result<S, String>>,
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    match method {
        "initialize" => {
            let _ = sync_nodes_with(state, discover, connect, events_tx).await;
            let protocol =
                params.get("protocolVersion").and_then(Value::as_str).filter(|v| !v.is_empty()).unwrap_or("2024-11-05");
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": protocol,
                    "capabilities": {
                        "tools": { "listChanged": true },
                        "resources": { "listChanged": true }
                    },
                    "serverInfo": {
                        "name": "dbx-mcp-ipc-router",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": "DBX multi-instance MCP router. When more than one DBX Desktop node is running, call dbx_list_nodes to inspect available nodes and pass `node` to route a tool call to a specific DBX instance."
                }
            })
        }
        "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        "tools/list" => {
            let _ = sync_nodes_with(state, discover, connect, events_tx).await;
            let tools = aggregate_tools(state).await;
            json!({ "jsonrpc": "2.0", "id": id, "result": { "tools": tools } })
        }
        "tools/call" => {
            let result = handle_tools_call(params, state, discover, connect, events_tx).await;
            json!({ "jsonrpc": "2.0", "id": id, "result": result })
        }
        "resources/list" => {
            let _ = sync_nodes_with(state, discover, connect, events_tx).await;
            let resources = aggregate_resources(state).await;
            json!({ "jsonrpc": "2.0", "id": id, "result": { "resources": resources } })
        }
        "resources/templates/list" => {
            let _ = sync_nodes_with(state, discover, connect, events_tx).await;
            let templates = aggregate_resource_templates(state).await;
            json!({ "jsonrpc": "2.0", "id": id, "result": { "resourceTemplates": templates } })
        }
        "resources/read" => {
            let uri = params.get("uri").and_then(Value::as_str).unwrap_or_default().to_string();
            match handle_resource_read(&uri, state, discover, connect, events_tx).await {
                Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                Err((code, message)) => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": code, "message": message }
                }),
            }
        }
        "prompts/list" => json!({ "jsonrpc": "2.0", "id": id, "result": { "prompts": [] } }),
        _ => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("Method not found: {method}") }
        }),
    }
}

pub fn build_list_nodes_tool() -> Value {
    json!({
        "name": "dbx_list_nodes",
        "description": "List all currently running DBX Desktop instances (Named Pipe IPC nodes) available through this router, including each node's `nodeName`, pipe path, PID, and exposed tool count.",
        "inputSchema": {
            "type": "object",
            "properties": {},
            "additionalProperties": false
        }
    })
}

pub fn merge_node_tools(node_tools: &[(String, Vec<Value>)]) -> Vec<Value> {
    let all_nodes: BTreeSet<String> = node_tools.iter().map(|(node, _)| node.clone()).collect();
    let multi_node = all_nodes.len() > 1;

    struct MergedTool {
        base: Value,
        providers: BTreeSet<String>,
    }

    let mut ordered_names: Vec<String> = Vec::new();
    let mut by_name: HashMap<String, MergedTool> = HashMap::new();

    for (node_name, tools) in node_tools {
        for tool in tools {
            let Some(name) = tool.get("name").and_then(Value::as_str) else {
                continue;
            };
            if name == "dbx_list_nodes" {
                continue;
            }
            if let Some(existing) = by_name.get_mut(name) {
                existing.providers.insert(node_name.clone());
            } else {
                ordered_names.push(name.to_string());
                let mut providers = BTreeSet::new();
                providers.insert(node_name.clone());
                by_name.insert(name.to_string(), MergedTool { base: tool.clone(), providers });
            }
        }
    }

    let mut merged = Vec::with_capacity(ordered_names.len() + 1);
    merged.push(build_list_nodes_tool());

    for name in ordered_names {
        let Some(entry) = by_name.remove(&name) else {
            continue;
        };
        let mut tool = entry.base;
        let provider_list: Vec<String> = entry.providers.into_iter().collect();

        if multi_node {
            let suffix = format!(" [DBX nodes: {}]", provider_list.join(", "));
            let existing_desc = tool.get("description").and_then(Value::as_str).unwrap_or("").to_string();
            if let Some(obj) = tool.as_object_mut() {
                obj.insert("description".to_string(), json!(format!("{existing_desc}{suffix}")));
            }
        }

        if let Some(schema) = tool.get_mut("inputSchema").and_then(Value::as_object_mut) {
            if !schema.contains_key("type") {
                schema.insert("type".to_string(), json!("object"));
            }
            let props_value = schema.entry("properties".to_string()).or_insert_with(|| json!({}));
            if let Some(props) = props_value.as_object_mut() {
                if !props.contains_key("node") {
                    props.insert(
                        "node".to_string(),
                        json!({
                            "type": "string",
                            "description": "Target DBX Desktop node name (see dbx_list_nodes). Optional when only one DBX node provides this tool.",
                            "enum": provider_list
                        }),
                    );
                }
            }
        }

        merged.push(tool);
    }

    merged
}

async fn refresh_connected_tools(state: &Arc<Mutex<RouterPool>>) {
    let conns: Vec<(String, Arc<UpstreamConnection>)> = {
        let guard = state.lock().await;
        guard.nodes.iter().map(|(k, n)| (k.clone(), n.conn.clone())).collect()
    };
    let mut set = JoinSet::new();
    for (key, conn) in conns {
        set.spawn(async move {
            let tools = conn.list_all_tools().await;
            (key, tools)
        });
    }
    let mut updates = Vec::new();
    while let Some(Ok((key, Ok(tools)))) = set.join_next().await {
        updates.push((key, tools));
    }
    if !updates.is_empty() {
        let mut guard = state.lock().await;
        for (key, tools) in updates {
            if let Some(node) = guard.nodes.get_mut(&key) {
                node.tools = tools;
            }
        }
    }
}

async fn aggregate_tools(state: &Arc<Mutex<RouterPool>>) -> Vec<Value> {
    refresh_connected_tools(state).await;
    let guard = state.lock().await;
    let mut node_tools: Vec<(String, Vec<Value>)> =
        guard.nodes.values().map(|node| (node.conn.entry.node_name.clone(), node.tools.clone())).collect();
    node_tools.sort_by_key(|a| a.0.to_ascii_lowercase());
    merge_node_tools(&node_tools)
}

fn tool_error_result(code: &str, message: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": format!("Error [{code}]: {message}") }],
        "isError": true
    })
}

async fn handle_tools_call<D, C, CFut, S>(
    params: Value,
    state: &Arc<Mutex<RouterPool>>,
    discover: &D,
    connect: &C,
    events_tx: &mpsc::UnboundedSender<RouterEvent>,
) -> Value
where
    D: Fn() -> Vec<McpIpcNodeEntry>,
    C: Fn(McpIpcNodeEntry) -> CFut,
    CFut: std::future::Future<Output = Result<S, String>>,
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
        return tool_error_result("INVALID_PARAMS", "Missing tool `name`.");
    };

    if tool_name == "dbx_list_nodes" {
        let _ = sync_nodes_with(state, discover, connect, events_tx).await;
        refresh_connected_tools(state).await;
        let guard = state.lock().await;
        let default_node = guard.default_node.clone();
        let mut nodes: Vec<Value> = guard
            .nodes
            .values()
            .map(|node| {
                let is_default =
                    default_node.as_ref().is_some_and(|d| d.eq_ignore_ascii_case(&node.conn.entry.node_name));
                json!({
                    "nodeName": node.conn.entry.node_name,
                    "pipeName": node.conn.entry.pipe_name,
                    "pid": node.conn.entry.pid,
                    "dataDir": node.conn.entry.data_dir,
                    "startedAt": node.conn.entry.started_at,
                    "toolCount": node.tools.len(),
                    "default": is_default,
                })
            })
            .collect();
        nodes.sort_by(|a, b| {
            a["nodeName"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .cmp(&b["nodeName"].as_str().unwrap_or_default().to_ascii_lowercase())
        });
        let payload = json!({
            "nodes": nodes,
            "defaultNode": default_node,
            "totalNodes": nodes.len(),
        });
        return json!({
            "content": [{
                "type": "text",
                "text": serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
            }],
            "isError": false
        });
    }

    let mut args_map = params.get("arguments").and_then(Value::as_object).cloned().unwrap_or_default();
    let explicit_node = args_map
        .remove("node")
        .and_then(|value| value.as_str().map(str::trim).map(ToString::to_string))
        .filter(|value| !value.is_empty());
    let session_id = args_map
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let target = resolve_target_node(
        tool_name,
        explicit_node.as_deref(),
        session_id.as_deref(),
        state,
        discover,
        connect,
        events_tx,
    )
    .await;

    let (node_key, conn) = match target {
        Ok(found) => found,
        Err(err_result) => return err_result,
    };

    let upstream_params = json!({
        "name": tool_name,
        "arguments": Value::Object(args_map),
    });

    match conn.request_raw("tools/call", upstream_params).await {
        Ok(Ok(result)) => {
            if tool_name == "dbx_open_session" && result.get("isError").and_then(Value::as_bool) != Some(true) {
                if let Some(opened_sid) = extract_session_id_from_result(&result) {
                    state.lock().await.session_routes.insert(opened_sid, node_key);
                }
            } else if tool_name == "dbx_close_session" && result.get("isError").and_then(Value::as_bool) != Some(true) {
                if let Some(sid) = session_id {
                    state.lock().await.session_routes.remove(&sid);
                }
            }
            result
        }
        Ok(Err(error)) => {
            let msg = error.get("message").and_then(Value::as_str).unwrap_or("upstream MCP error");
            tool_error_result("UPSTREAM_MCP_ERROR", msg)
        }
        Err(error) => tool_error_result("DBX_NODE_UNAVAILABLE", &error),
    }
}

async fn resolve_target_node<D, C, CFut, S>(
    tool_name: &str,
    explicit_node: Option<&str>,
    session_id: Option<&str>,
    state: &Arc<Mutex<RouterPool>>,
    discover: &D,
    connect: &C,
    events_tx: &mpsc::UnboundedSender<RouterEvent>,
) -> Result<(String, Arc<UpstreamConnection>), Value>
where
    D: Fn() -> Vec<McpIpcNodeEntry>,
    C: Fn(McpIpcNodeEntry) -> CFut,
    CFut: std::future::Future<Output = Result<S, String>>,
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    if let Some(requested) = explicit_node {
        let key = requested.to_ascii_lowercase();
        let cached_conn = state.lock().await.nodes.get(&key).map(|n| n.conn.clone());
        if let Some(conn) = cached_conn {
            if !conn.is_closed() {
                return Ok((key, conn));
            }
        }
        let _ = sync_nodes_with(state, discover, connect, events_tx).await;
        let guard = state.lock().await;
        if let Some(node) = guard.nodes.get(&key) {
            return Ok((key, node.conn.clone()));
        }
        let active = sorted_node_names(&guard);
        let hint = if active.is_empty() {
            "No DBX IPC nodes are currently running.".to_string()
        } else {
            format!("Active nodes: {}.", active.join(", "))
        };
        return Err(tool_error_result(
            "UNKNOWN_DBX_NODE",
            &format!("DBX node '{requested}' is not connected. {hint} Call dbx_list_nodes to inspect live nodes."),
        ));
    }

    if let Some(sid) = session_id {
        let guard = state.lock().await;
        if let Some(routed_key) = guard.session_routes.get(sid) {
            if let Some(node) = guard.nodes.get(routed_key) {
                if !node.conn.is_closed() {
                    return Ok((routed_key.clone(), node.conn.clone()));
                }
            }
        }
    }

    let needs_sync = state.lock().await.nodes.is_empty();
    if needs_sync {
        let _ = sync_nodes_with(state, discover, connect, events_tx).await;
    }

    let guard = state.lock().await;
    if guard.nodes.is_empty() {
        return Err(tool_error_result(
            "DBX_NO_ACTIVE_NODES",
            "No running DBX Desktop IPC node was found. Start DBX Desktop and enable Named Pipe IPC in Settings -> MCP.",
        ));
    }

    if let Some(default_node) = &guard.default_node {
        let key = default_node.to_ascii_lowercase();
        if let Some(node) = guard.nodes.get(&key) {
            return Ok((key, node.conn.clone()));
        }
    }

    if guard.nodes.len() == 1 {
        let (key, node) = guard.nodes.iter().next().expect("non-empty map");
        return Ok((key.clone(), node.conn.clone()));
    }

    let matching: Vec<(String, Arc<UpstreamConnection>)> = guard
        .nodes
        .iter()
        .filter(|(_, node)| node.tools.iter().any(|tool| tool.get("name").and_then(Value::as_str) == Some(tool_name)))
        .map(|(key, node)| (key.clone(), node.conn.clone()))
        .collect();

    if matching.len() == 1 {
        return Ok(matching.into_iter().next().expect("single match"));
    }

    let candidates = if matching.is_empty() {
        sorted_node_names(&guard)
    } else {
        let mut names = matching.iter().map(|(_, c)| c.entry.node_name.clone()).collect::<Vec<_>>();
        names.sort_by_key(|name| name.to_ascii_lowercase());
        names
    };

    Err(tool_error_result(
        "AMBIGUOUS_DBX_NODE",
        &format!(
            "Multiple DBX Desktop instances provide '{tool_name}' ({}). Pass the `node` parameter (or call `dbx_list_nodes` first) to select which DBX instance should run this call.",
            candidates.join(", ")
        ),
    ))
}

fn sorted_node_names(pool: &RouterPool) -> Vec<String> {
    let mut names: Vec<String> = pool.nodes.values().map(|node| node.conn.entry.node_name.clone()).collect();
    names.sort_by_key(|name| name.to_ascii_lowercase());
    names
}

fn extract_session_id_from_result(result: &Value) -> Option<String> {
    if let Some(sid) = result.get("structuredContent").and_then(|v| v.get("session_id")).and_then(Value::as_str) {
        return Some(sid.to_string());
    }
    let content = result.get("content")?.as_array()?;
    for item in content {
        if let Some(text) = item.get("text").and_then(Value::as_str) {
            if let Ok(parsed) = serde_json::from_str::<Value>(text) {
                if let Some(sid) = parsed.get("session_id").and_then(Value::as_str) {
                    return Some(sid.to_string());
                }
            }
        }
    }
    None
}

async fn aggregate_resources(state: &Arc<Mutex<RouterPool>>) -> Vec<Value> {
    let conns: Vec<(String, Arc<UpstreamConnection>)> = {
        let guard = state.lock().await;
        let mut list: Vec<(String, Arc<UpstreamConnection>)> =
            guard.nodes.values().map(|n| (n.conn.entry.node_name.clone(), n.conn.clone())).collect();
        list.sort_by_key(|(name, _)| name.to_ascii_lowercase());
        list
    };
    let multi_node = conns.len() > 1;
    let mut all = Vec::new();
    for (node_name, conn) in conns {
        if let Ok(items) = conn.list_resources().await {
            for mut item in items {
                if multi_node {
                    if let Some(uri) = item.get("uri").and_then(Value::as_str).map(ToString::to_string) {
                        if let Some(obj) = item.as_object_mut() {
                            obj.insert("uri".to_string(), json!(format!("dbx-node://{node_name}/{uri}")));
                            let name = obj.get("name").and_then(Value::as_str).unwrap_or("").to_string();
                            obj.insert("name".to_string(), json!(format!("[{node_name}] {name}")));
                        }
                    }
                }
                all.push(item);
            }
        }
    }
    all
}

async fn aggregate_resource_templates(state: &Arc<Mutex<RouterPool>>) -> Vec<Value> {
    let conns: Vec<(String, Arc<UpstreamConnection>)> = {
        let guard = state.lock().await;
        let mut list: Vec<(String, Arc<UpstreamConnection>)> =
            guard.nodes.values().map(|n| (n.conn.entry.node_name.clone(), n.conn.clone())).collect();
        list.sort_by_key(|(name, _)| name.to_ascii_lowercase());
        list
    };
    let multi_node = conns.len() > 1;
    let mut all = Vec::new();
    for (node_name, conn) in conns {
        if let Ok(items) = conn.list_resource_templates().await {
            for mut item in items {
                if multi_node {
                    if let Some(uri) = item.get("uriTemplate").and_then(Value::as_str).map(ToString::to_string) {
                        if let Some(obj) = item.as_object_mut() {
                            obj.insert("uriTemplate".to_string(), json!(format!("dbx-node://{node_name}/{uri}")));
                            let name = obj.get("name").and_then(Value::as_str).unwrap_or("").to_string();
                            obj.insert("name".to_string(), json!(format!("[{node_name}] {name}")));
                        }
                    }
                }
                all.push(item);
            }
        }
    }
    all
}

async fn handle_resource_read<D, C, CFut, S>(
    uri: &str,
    state: &Arc<Mutex<RouterPool>>,
    discover: &D,
    connect: &C,
    events_tx: &mpsc::UnboundedSender<RouterEvent>,
) -> Result<Value, (i64, String)>
where
    D: Fn() -> Vec<McpIpcNodeEntry>,
    C: Fn(McpIpcNodeEntry) -> CFut,
    CFut: std::future::Future<Output = Result<S, String>>,
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    if let Some(rest) = uri.strip_prefix("dbx-node://") {
        let Some((node_name, upstream_uri)) = rest.split_once('/') else {
            return Err((-32602, format!("Invalid dbx-node resource URI: {uri}")));
        };
        let key = node_name.to_ascii_lowercase();
        let conn = {
            let mut guard = state.lock().await;
            if !guard.nodes.contains_key(&key) {
                drop(guard);
                let _ = sync_nodes_with(state, discover, connect, events_tx).await;
                guard = state.lock().await;
                guard.nodes.get(&key).map(|n| n.conn.clone())
            } else {
                guard.nodes.get(&key).map(|n| n.conn.clone())
            }
        }
        .ok_or_else(|| (-32002, format!("DBX IPC node '{node_name}' is not connected")))?;

        return conn.request("resources/read", json!({ "uri": upstream_uri })).await.map_err(|err| (-32002, err));
    }

    let _ = sync_nodes_with(state, discover, connect, events_tx).await;
    let guard = state.lock().await;
    if guard.nodes.len() == 1 {
        let conn = guard.nodes.values().next().expect("single node").conn.clone();
        drop(guard);
        return conn.request("resources/read", json!({ "uri": uri })).await.map_err(|err| (-32002, err));
    }
    if guard.nodes.is_empty() {
        return Err((-32002, "No running DBX Desktop IPC node found".to_string()));
    }
    let names = sorted_node_names(&guard);
    Err((
        -32602,
        format!(
            "Multiple DBX nodes are running ({}). Prefix resource URI with dbx-node://<nodeName>/",
            names.join(", ")
        ),
    ))
}

pub async fn list_nodes_summary(config: &RouterConfig) -> Vec<McpIpcNodeEntry> {
    discover_live_nodes(config.nodes_dir.as_deref(), config.data_dir.as_deref())
}

pub async fn probe_all_nodes(config: &RouterConfig) -> Result<Vec<crate::ServerProbeResult>, String> {
    #[cfg(windows)]
    {
        let nodes = discover_live_nodes(config.nodes_dir.as_deref(), config.data_dir.as_deref());
        if nodes.is_empty() {
            return Err(
                "No running DBX MCP IPC nodes found. Please start DBX Desktop and enable MCP IPC (Named Pipe) in Settings -> MCP."
                    .to_string(),
            );
        }
        let mut results = Vec::with_capacity(nodes.len());
        for entry in nodes {
            let pipe = crate::connect_named_pipe(&entry.pipe_name, config.connect_timeout).await?;
            let probe = probe_server(&entry.pipe_name, pipe).await?;
            results.push(probe);
        }
        Ok(results)
    }
    #[cfg(not(windows))]
    {
        let _ = (config, probe_server::<tokio::io::DuplexStream>);
        Err("Windows Named Pipe IPC is only supported on Windows".to_string())
    }
}

pub async fn list_aggregated_tools_for_cli(config: &RouterConfig) -> Result<Vec<crate::ProbeToolInfo>, String> {
    #[cfg(windows)]
    {
        let nodes = discover_live_nodes(config.nodes_dir.as_deref(), config.data_dir.as_deref());
        if nodes.is_empty() {
            return Err(
                "No running DBX MCP IPC nodes found. Please start DBX Desktop and enable MCP IPC (Named Pipe) in Settings -> MCP."
                    .to_string(),
            );
        }
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut node_tools = Vec::with_capacity(nodes.len());
        for entry in nodes {
            let pipe = crate::connect_named_pipe(&entry.pipe_name, config.connect_timeout).await?;
            let conn = UpstreamConnection::connect_stream(entry.clone(), pipe, tx.clone()).await?;
            let tools = conn.list_all_tools().await?;
            node_tools.push((entry.node_name, tools));
        }
        let merged = merge_node_tools(&node_tools);
        Ok(merged
            .into_iter()
            .filter_map(|tool| {
                let name = tool.get("name").and_then(Value::as_str)?.to_string();
                let description = tool.get("description").and_then(Value::as_str).map(ToString::to_string);
                Some(crate::ProbeToolInfo { name, description })
            })
            .collect())
    }
    #[cfg(not(windows))]
    {
        let _ = config;
        Err("Windows Named Pipe IPC is only supported on Windows".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    #[test]
    fn merges_tools_across_nodes_and_injects_optional_node_parameter() {
        let alpha_tools = vec![json!({
            "name": "dbx_query",
            "description": "Execute SQL",
            "inputSchema": {
                "type": "object",
                "properties": { "sql": { "type": "string" } },
                "required": ["sql"]
            }
        })];
        let beta_tools = vec![
            json!({
                "name": "dbx_query",
                "description": "Execute SQL",
                "inputSchema": {
                    "type": "object",
                    "properties": { "sql": { "type": "string" } },
                    "required": ["sql"]
                }
            }),
            json!({
                "name": "dbx_ssh__exec",
                "description": "Run SSH command",
                "inputSchema": { "type": "object", "properties": { "cmd": { "type": "string" } } }
            }),
        ];

        let merged = merge_node_tools(&[("alpha".to_string(), alpha_tools), ("beta".to_string(), beta_tools)]);
        assert_eq!(merged[0]["name"], "dbx_list_nodes");

        let query = merged.iter().find(|t| t["name"] == "dbx_query").unwrap();
        assert!(query["description"].as_str().unwrap().contains("[DBX nodes: alpha, beta]"));
        assert_eq!(query["inputSchema"]["properties"]["node"]["enum"], json!(["alpha", "beta"]));
        assert_eq!(query["inputSchema"]["required"], json!(["sql"]));

        let ssh = merged.iter().find(|t| t["name"] == "dbx_ssh__exec").unwrap();
        assert!(ssh["description"].as_str().unwrap().contains("[DBX nodes: beta]"));
        assert_eq!(ssh["inputSchema"]["properties"]["node"]["enum"], json!(["beta"]));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn routes_across_two_real_windows_named_pipe_nodes_and_forwards_hotplug() {
        use tokio::io::AsyncReadExt;
        use tokio::net::windows::named_pipe::ServerOptions;

        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp-tests");
        fs::create_dir_all(&base).unwrap();
        let nodes_dir = tempfile::tempdir_in(&base).unwrap();

        let pipe_alpha = format!(r"\\.\pipe\dbx-router-alpha-{}", uuid::Uuid::new_v4().simple());
        let pipe_beta = format!(r"\\.\pipe\dbx-router-beta-{}", uuid::Uuid::new_v4().simple());

        let server_alpha =
            ServerOptions::new().first_pipe_instance(true).reject_remote_clients(true).create(&pipe_alpha).unwrap();
        let server_beta =
            ServerOptions::new().first_pipe_instance(true).reject_remote_clients(true).create(&pipe_beta).unwrap();

        fs::write(
            nodes_dir.path().join("node-101.json"),
            serde_json::to_string(&McpIpcNodeEntry {
                node_name: "alpha".to_string(),
                pipe_name: pipe_alpha.clone(),
                pid: 101,
                data_dir: "C:\\dbx".to_string(),
                started_at: "2026-01-01T00:00:00Z".to_string(),
            })
            .unwrap(),
        )
        .unwrap();
        fs::write(
            nodes_dir.path().join("node-102.json"),
            serde_json::to_string(&McpIpcNodeEntry {
                node_name: "beta".to_string(),
                pipe_name: pipe_beta.clone(),
                pid: 102,
                data_dir: "C:\\dbx".to_string(),
                started_at: "2026-01-01T00:00:00Z".to_string(),
            })
            .unwrap(),
        )
        .unwrap();

        let alpha_task = tokio::spawn(async move {
            server_alpha.connect().await.unwrap();
            let (r, mut w) = tokio::io::split(server_alpha);
            let mut reader = BufReader::new(r);
            let mut line = String::new();
            while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                let msg: Value = serde_json::from_str(line.trim()).unwrap();
                line.clear();
                let id = msg.get("id").cloned();
                match msg["method"].as_str().unwrap_or("") {
                    "initialize" => {
                        let resp = json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2024-11-05","capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":"dbx","version":"0.6.80"}}});
                        w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                        w.flush().await.unwrap();
                    }
                    "notifications/initialized" => {}
                    "tools/list" => {
                        let resp = json!({"jsonrpc":"2.0","id":id,"result":{"tools":[{"name":"dbx_query","description":"Run SQL","inputSchema":{"type":"object","properties":{"sql":{"type":"string"}}}}]}});
                        w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                        w.flush().await.unwrap();
                    }
                    "tools/call" => {
                        assert!(msg["params"]["arguments"].get("node").is_none());
                        let sql = msg["params"]["arguments"]["sql"].as_str().unwrap_or("");
                        let resp = json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":format!("alpha:{sql}")}],"isError":false}});
                        w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                        w.flush().await.unwrap();
                    }
                    _ => {}
                }
            }
            let mut rest = String::new();
            let _ = reader.read_to_string(&mut rest).await;
        });

        let (beta_drop_tx, mut beta_drop_rx) = tokio::sync::oneshot::channel::<()>();
        let beta_task = tokio::spawn(async move {
            server_beta.connect().await.unwrap();
            let (r, mut w) = tokio::io::split(server_beta);
            let mut reader = BufReader::new(r);
            let mut line = String::new();
            loop {
                tokio::select! {
                    _ = &mut beta_drop_rx => break,
                    read = reader.read_line(&mut line) => {
                        if read.unwrap_or(0) == 0 { break; }
                        let msg: Value = serde_json::from_str(line.trim()).unwrap();
                        line.clear();
                        let id = msg.get("id").cloned();
                        match msg["method"].as_str().unwrap_or("") {
                            "initialize" => {
                                let resp = json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2024-11-05","capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":"dbx","version":"0.6.80"}}});
                                w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                                w.flush().await.unwrap();
                            }
                            "notifications/initialized" => {}
                            "tools/list" => {
                                let resp = json!({"jsonrpc":"2.0","id":id,"result":{"tools":[
                                    {"name":"dbx_query","description":"Run SQL","inputSchema":{"type":"object","properties":{"sql":{"type":"string"}}}},
                                    {"name":"dbx_ssh__exec","description":"Run SSH","inputSchema":{"type":"object","properties":{"cmd":{"type":"string"}}}}
                                ]}});
                                w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                                w.flush().await.unwrap();
                            }
                            "tools/call" => {
                                assert!(msg["params"]["arguments"].get("node").is_none());
                                let tool = msg["params"]["name"].as_str().unwrap_or("");
                                let resp = json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":format!("beta:{tool}")}],"isError":false}});
                                w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                                w.flush().await.unwrap();
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        let (client_in_writer, client_in_reader) = tokio::io::duplex(16384);
        let (client_out_writer, client_out_reader) = tokio::io::duplex(16384);
        let router_config = RouterConfig {
            nodes_dir: Some(nodes_dir.path().to_path_buf()),
            data_dir: None,
            default_node: None,
            connect_timeout: Duration::from_secs(2),
            poll_interval: Duration::from_millis(100),
        };
        let router_task = tokio::spawn(async move {
            run_multi_node_router(client_in_reader, client_out_writer, router_config).await.unwrap();
        });

        let mut in_w = client_in_writer;
        let mut out_r = BufReader::new(client_out_reader);

        async fn rpc(
            in_w: &mut tokio::io::DuplexStream,
            out_r: &mut BufReader<tokio::io::DuplexStream>,
            req: Value,
        ) -> Value {
            in_w.write_all(format!("{req}\n").as_bytes()).await.unwrap();
            in_w.flush().await.unwrap();
            let mut line = String::new();
            loop {
                line.clear();
                let n = out_r.read_line(&mut line).await.unwrap();
                assert!(n > 0);
                let msg: Value = serde_json::from_str(line.trim()).unwrap();
                if msg.get("id").is_some() {
                    return msg;
                }
            }
        }

        let init = rpc(
            &mut in_w,
            &mut out_r,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}),
        )
        .await;
        assert_eq!(init["result"]["capabilities"]["tools"]["listChanged"], true);

        let list = rpc(&mut in_w, &mut out_r, json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}})).await;
        let tools = list["result"]["tools"].as_array().unwrap();
        assert!(tools.iter().any(|t| t["name"] == "dbx_list_nodes"));
        let query_tool = tools.iter().find(|t| t["name"] == "dbx_query").unwrap();
        assert_eq!(query_tool["inputSchema"]["properties"]["node"]["enum"], json!(["alpha", "beta"]));

        let nodes_res = rpc(
            &mut in_w,
            &mut out_r,
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dbx_list_nodes","arguments":{}}}),
        )
        .await;
        assert!(nodes_res["result"]["content"][0]["text"].as_str().unwrap().contains("alpha"));
        assert!(nodes_res["result"]["content"][0]["text"].as_str().unwrap().contains("beta"));

        // Explicit routing to alpha
        let call_alpha = rpc(&mut in_w, &mut out_r, json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"dbx_query","arguments":{"node":"alpha","sql":"SELECT 1"}}})).await;
        assert_eq!(call_alpha["result"]["content"][0]["text"], "alpha:SELECT 1");

        // Omitting `node` when both provide `dbx_query` returns clear ambiguity error
        let call_ambig = rpc(&mut in_w, &mut out_r, json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"dbx_query","arguments":{"sql":"SELECT 1"}}})).await;
        assert_eq!(call_ambig["result"]["isError"], true);
        assert!(call_ambig["result"]["content"][0]["text"].as_str().unwrap().contains("AMBIGUOUS_DBX_NODE"));

        // Tool only available on beta routes automatically without `node`
        let call_ssh = rpc(&mut in_w, &mut out_r, json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"dbx_ssh__exec","arguments":{"cmd":"whoami"}}})).await;
        assert_eq!(call_ssh["result"]["content"][0]["text"], "beta:dbx_ssh__exec");

        // Disconnect beta and remove its node file -> only alpha remains -> `node` no longer required
        let _ = beta_drop_tx.send(());
        let _ = fs::remove_file(nodes_dir.path().join("node-102.json"));
        tokio::time::sleep(Duration::from_millis(250)).await;

        let call_after_drop = rpc(&mut in_w, &mut out_r, json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"dbx_query","arguments":{"sql":"SELECT 2"}}})).await;
        assert_eq!(call_after_drop["result"]["content"][0]["text"], "alpha:SELECT 2");

        drop(in_w);
        let _ = tokio::time::timeout(Duration::from_secs(2), router_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), alpha_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), beta_task).await;
    }
}
