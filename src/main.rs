#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::{
    collections::{BTreeMap, HashMap},
    fs as stdfs,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, Sender},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{OriginalUri, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use eframe::egui;
use hmac::{Hmac, Mac};
use percent_encoding::{percent_decode_str, utf8_percent_encode, NON_ALPHANUMERIC};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::{fs, sync::RwLock};
use tray_icon::{
    menu::{Menu, MenuEvent, MenuItem},
    TrayIcon, TrayIconBuilder,
};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

const APP_TITLE: &str = "WebFetch-MCP bridge";
const CONFIG_FILE: &str = "bridge_config.json";
const ICON_PNG_BYTES: &[u8] = include_bytes!("../Assets/app_icon_v2.png");

#[derive(Clone, Serialize, Deserialize)]
struct DiscoveredMcpTool {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default, rename = "inputSchema")]
    input_schema: Value,
}

#[derive(Clone, Serialize, Deserialize)]
struct McpHeaderEntry {
    name: String,
    value: String,
    #[serde(default)]
    secret: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct McpServerEntry {
    alias: String,
    endpoint_url: String,
    #[serde(default)]
    headers: Vec<McpHeaderEntry>,
    #[serde(default, skip_serializing)]
    bearer_token: String,
    #[serde(default)]
    tools: Vec<DiscoveredMcpTool>,
}

fn default_font_size() -> f32 {
    14.0
}

#[derive(Clone, Serialize, Deserialize)]
struct BridgeConfig {
    bind_ip: String,
    port: u16,
    domain: String,
    hmac_secret: String,
    ts_window_secs: i64,
    allowed_root: String,
    staging_root: String,
    dark_mode: bool,
    #[serde(default = "default_font_size")]
    font_size: f32,
    #[serde(default = "default_minimize_to_tray")]
    minimize_to_tray_on_close: bool,
    #[serde(default)]
    mcp_servers: Vec<McpServerEntry>,
}

fn default_minimize_to_tray() -> bool {
    true
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            bind_ip: "127.0.0.1".into(),
            port: 6969,
            domain: "bridge.yourdomain.com".into(),
            hmac_secret: "change-this-to-a-strong-random-secret".into(),
            ts_window_secs: 120,
            allowed_root: "C:\\BridgeWorkspace".into(),
            staging_root: "C:\\BridgeWorkspace\\.staging".into(),
            dark_mode: true,
            font_size: 14.0,
            minimize_to_tray_on_close: true,
            mcp_servers: Vec::new(),
        }
    }
}

impl BridgeConfig {
    fn load_or_default() -> Self {
        let mut cfg = stdfs::read_to_string(CONFIG_FILE)
            .ok()
            .and_then(|raw| serde_json::from_str::<Self>(&raw).ok())
            .unwrap_or_default();
        if cfg.port == 0 {
            cfg.port = 6969;
        }
        cfg
    }

    fn save(&self) -> Result<(), String> {
        let json_str = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        stdfs::write(CONFIG_FILE, json_str).map_err(|e| e.to_string())
    }
}

struct StagedBuffer {
    created_at: Instant,
    chunks: BTreeMap<u32, String>,
}

#[derive(Clone)]
enum JobState {
    Pending,
    Completed(String),
    Failed(String),
}

#[derive(Clone)]
struct JobRecord {
    state: JobState,
}

#[derive(Clone)]
struct ServerState {
    config: Arc<RwLock<BridgeConfig>>,
    buffers: Arc<RwLock<HashMap<String, StagedBuffer>>>,
    jobs: Arc<RwLock<HashMap<String, JobRecord>>>,
    logs: Arc<Mutex<Vec<String>>>,
    http: reqwest::Client,
}

impl ServerState {
    fn log(&self, line: impl Into<String>) {
        let msg = line.into();
        if let Ok(mut guard) = self.logs.lock() {
            if guard.len() >= 300 {
                guard.remove(0);
            }
            guard.push(msg);
        }
    }
}

#[derive(Deserialize)]
struct RunParams {
    t: String,
    #[serde(default)]
    p: Option<String>,
    #[serde(default)]
    a: Option<String>,
    #[serde(default)]
    tool: Option<String>,
    #[serde(default)]
    f: Option<String>,
    ts: i64,
    sig: String,
}

#[derive(Deserialize)]
struct StageParams {
    id: String,
    n: u32,
    d: String,
    #[serde(default)]
    f: Option<String>,
    ts: i64,
    sig: String,
}

#[derive(Deserialize)]
struct CommitParams {
    id: String,
    action: String,
    #[serde(default)]
    dest: Option<String>,
    #[serde(default)]
    f: Option<String>,
    ts: i64,
    sig: String,
}

#[derive(Deserialize)]
struct StatusParams {
    job: String,
    #[serde(default)]
    f: Option<String>,
    ts: i64,
    sig: String,
}

#[derive(Serialize)]
struct McpRpcRequest {
    jsonrpc: &'static str,
    id: String,
    method: &'static str,
    params: Value,
}

fn format_body(body: String, fmt: Option<&str>) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    match fmt.unwrap_or("text").to_lowercase().as_str() {
        "h" | "html" => {
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("text/html; charset=utf-8"),
            );
            let escaped = body
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            (StatusCode::OK, headers, Html(format!("<pre>{escaped}</pre>"))).into_response()
        }
        _ => {
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            (StatusCode::OK, headers, body).into_response()
        }
    }
}

fn verify_domain_and_hmac(
    cfg: &BridgeConfig,
    headers: &HeaderMap,
    method: &str,
    path: &str,
    raw_query: &str,
    ts: i64,
    sig_hex: &str,
) -> Result<(), (StatusCode, String)> {
    let expected_domain = cfg.domain.trim().to_lowercase();
    if !expected_domain.is_empty() {
        let host_val = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(':').next().unwrap_or("").trim().to_lowercase())
            .unwrap_or_default();
        if host_val != expected_domain {
            return Err((StatusCode::FORBIDDEN, "403 Forbidden: invalid domain".into()));
        }
    }

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    if (now_secs - ts).abs() > cfg.ts_window_secs.max(1) {
        return Err((StatusCode::UNAUTHORIZED, "401 Unauthorized: timestamp expired".into()));
    }

    let mut params: BTreeMap<String, String> = BTreeMap::new();
    for pair in raw_query.split('&').filter(|s| !s.is_empty()) {
        let (k_raw, v_raw) = pair.split_once('=').unwrap_or((pair, ""));
        let k_dec = percent_decode_str(k_raw).decode_utf8_lossy().into_owned();
        if k_dec == "sig" {
            continue;
        }
        let v_dec = percent_decode_str(v_raw).decode_utf8_lossy().into_owned();
        params.insert(k_dec, v_dec);
    }

    let canonical_query = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical_msg = format!("{method}\n{path}\n{canonical_query}");

    let mut mac = HmacSha256::new_from_slice(cfg.hmac_secret.as_bytes())
        .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Invalid HMAC secret".into()))?;
    mac.update(canonical_msg.as_bytes());
    let expected_bytes = mac.finalize().into_bytes();

    let provided_bytes = hex::decode(sig_hex.trim())
        .map_err(|_| (StatusCode::UNAUTHORIZED, "401 Unauthorized: invalid signature".into()))?;

    if expected_bytes.len() != provided_bytes.len()
        || expected_bytes.ct_eq(&provided_bytes).unwrap_u8() != 1
    {
        return Err((StatusCode::UNAUTHORIZED, "401 Unauthorized: signature mismatch".into()));
    }

    Ok(())
}

fn resolve_safe_path(root_str: &str, rel_or_sub: &str) -> Result<PathBuf, String> {
    let root = PathBuf::from(root_str);
    let candidate = Path::new(rel_or_sub);
    if candidate.is_absolute() {
        return Err("Absolute paths are not allowed".into());
    }
    for comp in candidate.components() {
        match comp {
            Component::Normal(_) => {}
            _ => return Err("Invalid path component".into()),
        }
    }
    Ok(root.join(candidate))
}

fn parse_mcp_json(body: &str) -> Result<Value, String> {
    if let Ok(value) = serde_json::from_str::<Value>(body) {
        return Ok(value);
    }
    for line in body.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            let data = data.trim();
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            if let Ok(value) = serde_json::from_str::<Value>(data) {
                return Ok(value);
            }
        }
    }
    Err("MCP response was neither JSON nor a supported SSE data event".into())
}

async fn post_mcp_json(
    http: &reqwest::Client,
    endpoint_url: &str,
    headers: &[McpHeaderEntry],
    session_id: Option<&str>,
    payload: &Value,
) -> Result<(Value, Option<String>), String> {
    let request = http
        .post(endpoint_url)
        .header(reqwest::header::ACCEPT, "application/json, text/event-stream")
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(payload);
    let mut request = apply_mcp_headers(request, headers)?;
    if let Some(session_id) = session_id {
        request = request.header("Mcp-Session-Id", session_id);
    }
    let response = request.send().await.map_err(|e| format!("MCP request failed: {e}"))?;
    let status = response.status();
    let returned_session = response
        .headers()
        .get("Mcp-Session-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = response.text().await.map_err(|e| format!("MCP read failed: {e}"))?;
    if !status.is_success() {
        return Err(format!("MCP HTTP {status}: {body}"));
    }
    Ok((parse_mcp_json(&body)?, returned_session))
}

async fn discover_mcp_tools(
    endpoint_url: &str,
    headers: &[McpHeaderEntry],
) -> Result<Vec<DiscoveredMcpTool>, String> {
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| e.to_string())?;

    let initialize_id = Uuid::new_v4().to_string();
    let initialize = json!({
        "jsonrpc": "2.0",
        "id": initialize_id,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {
                "name": "WebFetch-MCP-bridge",
                "version": env!("CARGO_PKG_VERSION")
            }
        }
    });
    let (initialize_response, session_id) =
        post_mcp_json(&http, endpoint_url, headers, None, &initialize).await?;
    if initialize_response.get("error").is_some() {
        return Err(format!("MCP initialize failed: {}", initialize_response["error"]));
    }
    if initialize_response.get("result").is_none() {
        return Err("Endpoint did not return a valid MCP initialize result".into());
    }

    let initialized = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized",
        "params": {}
    });
    let mut notification_request = http
        .post(endpoint_url)
        .header(reqwest::header::ACCEPT, "application/json, text/event-stream")
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(&initialized);
    notification_request = apply_mcp_headers(notification_request, headers)?;
    if let Some(ref session) = session_id {
        notification_request = notification_request.header("Mcp-Session-Id", session);
    }
    let notification_response = notification_request
        .send()
        .await
        .map_err(|e| format!("MCP initialized notification failed: {e}"))?;
    if !notification_response.status().is_success() {
        return Err(format!(
            "MCP initialized notification returned {}",
            notification_response.status()
        ));
    }

    let mut tools = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let params = cursor
            .as_ref()
            .map(|value| json!({ "cursor": value }))
            .unwrap_or_else(|| json!({}));
        let request = json!({
            "jsonrpc": "2.0",
            "id": Uuid::new_v4().to_string(),
            "method": "tools/list",
            "params": params
        });
        let (response, _) = post_mcp_json(
            &http,
            endpoint_url,
            headers,
            session_id.as_deref(),
            &request,
        )
        .await?;
        if response.get("error").is_some() {
            return Err(format!("tools/list failed: {}", response["error"]));
        }
        let page = response
            .get("result")
            .and_then(|r| r.get("tools"))
            .cloned()
            .ok_or_else(|| "tools/list response did not contain result.tools".to_string())?;
        let mut page_tools: Vec<DiscoveredMcpTool> =
            serde_json::from_value(page).map_err(|e| format!("Invalid tool list: {e}"))?;
        tools.append(&mut page_tools);
        cursor = response
            .get("result")
            .and_then(|r| r.get("nextCursor"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    Ok(tools)
}

fn is_reserved_mcp_header(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "host"
            | "content-length"
            | "connection"
            | "transfer-encoding"
            | "mcp-session-id"
    )
}

fn apply_mcp_headers(
    mut request: reqwest::RequestBuilder,
    headers: &[McpHeaderEntry],
) -> Result<reqwest::RequestBuilder, String> {
    for entry in headers {
        if is_reserved_mcp_header(&entry.name) {
            return Err(format!("Reserved MCP header is not allowed: {}", entry.name));
        }
        let name = reqwest::header::HeaderName::from_bytes(entry.name.trim().as_bytes())
            .map_err(|error| format!("Invalid MCP header name '{}': {error}", entry.name))?;
        let value = reqwest::header::HeaderValue::from_str(entry.value.trim())
            .map_err(|error| format!("Invalid value for MCP header '{}': {error}", entry.name))?;
        request = request.header(name, value);
    }
    Ok(request)
}

fn effective_mcp_headers(server: &McpServerEntry) -> Vec<McpHeaderEntry> {
    let mut headers = server.headers.clone();
    if headers.is_empty() && !server.bearer_token.trim().is_empty() {
        headers.push(McpHeaderEntry {
            name: "Authorization".into(),
            value: format!("Bearer {}", server.bearer_token.trim()),
            secret: true,
        });
    }
    headers
}

async fn call_mcp_tool(
    http: &reqwest::Client,
    endpoint_url: &str,
    headers: &[McpHeaderEntry],
    tool_name: &str,
    args_val: Value,
) -> Result<String, String> {
    let rpc_req = McpRpcRequest {
        jsonrpc: "2.0",
        id: Uuid::new_v4().to_string(),
        method: "tools/call",
        params: json!({
            "name": tool_name,
            "arguments": args_val,
        }),
    };
    let req_builder = apply_mcp_headers(http.post(endpoint_url).json(&rpc_req), headers)?;

    let resp = req_builder.send().await.map_err(|e| format!("MCP request failed: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| format!("MCP read failed: {e}"))?;
    if !status.is_success() {
        return Err(format!("MCP HTTP {status}: {text}"));
    }
    Ok(text)
}

async fn handle_run(
    State(state): State<ServerState>,
    headers: HeaderMap,
    uri: OriginalUri,
    Query(params): Query<RunParams>,
) -> Response {
    let cfg = state.config.read().await.clone();
    let path = uri.path();
    let raw_query = uri.query().unwrap_or("");
    if let Err((code, msg)) =
        verify_domain_and_hmac(&cfg, &headers, "GET", path, raw_query, params.ts, &params.sig)
    {
        state.log(format!("Rejected /run: {msg}"));
        return (code, msg).into_response();
    }

    match params.t.as_str() {
        "m" => {
            let server_alias = params.a.unwrap_or_default();
            let tool_name = params.tool.unwrap_or_default();
            if server_alias.trim().is_empty() {
                return format_body("Missing MCP server alias: a".into(), params.f.as_deref());
            }
            if tool_name.trim().is_empty() {
                return format_body("Missing MCP tool name: tool".into(), params.f.as_deref());
            }
            let args_value = match params.p.as_deref() {
                Some(raw) if !raw.trim().is_empty() => match serde_json::from_str::<Value>(raw) {
                    Ok(value) => value,
                    Err(error) => return format_body(
                        format!("Invalid MCP arguments JSON: {error}"),
                        params.f.as_deref(),
                    ),
                },
                _ => json!({}),
            };
            let Some(server) = cfg
                .mcp_servers
                .iter()
                .find(|server| server.alias.eq_ignore_ascii_case(&server_alias))
            else {
                return format_body(
                    format!("Unknown MCP server alias: {server_alias}"),
                    params.f.as_deref(),
                );
            };
            let result = call_mcp_tool(
                &state.http,
                &server.endpoint_url,
                &effective_mcp_headers(server),
                &tool_name,
                args_value,
            )
            .await
            .unwrap_or_else(|error| error);
            format_body(result, params.f.as_deref())
        }
        other => format_body(
            format!("Unsupported run type: {other}"),
            params.f.as_deref(),
        ),
    }

}

async fn handle_stage(
    State(state): State<ServerState>,
    headers: HeaderMap,
    uri: OriginalUri,
    Query(params): Query<StageParams>,
) -> Response {
    let cfg = state.config.read().await.clone();
    let path = uri.path();
    let raw_query = uri.query().unwrap_or("");
    if let Err((code, msg)) =
        verify_domain_and_hmac(&cfg, &headers, "GET", path, raw_query, params.ts, &params.sig)
    {
        return (code, msg).into_response();
    }

    if params.d.len() > 16 * 1024 {
        return format_body("Error: chunk exceeds 16 KB limit".into(), params.f.as_deref());
    }

    let mut buffers = state.buffers.write().await;
    buffers.retain(|_, buf| buf.created_at.elapsed() < Duration::from_secs(900));

    let entry = buffers.entry(params.id.clone()).or_insert_with(|| StagedBuffer {
        created_at: Instant::now(),
        chunks: BTreeMap::new(),
    });

    let current_total: usize = entry.chunks.values().map(|v| v.len()).sum();
    if current_total + params.d.len() > 512 * 1024 {
        return format_body("Error: staged buffer exceeds 512 KB limit".into(), params.f.as_deref());
    }

    entry.chunks.insert(params.n, params.d);
    let count = entry.chunks.len();
    format_body(
        format!("Staged id={} chunk={} total_chunks={count}", params.id, params.n),
        params.f.as_deref(),
    )
}

async fn handle_commit(
    State(state): State<ServerState>,
    headers: HeaderMap,
    uri: OriginalUri,
    Query(params): Query<CommitParams>,
) -> Response {
    let cfg = state.config.read().await.clone();
    let path = uri.path();
    let raw_query = uri.query().unwrap_or("");
    if let Err((code, msg)) =
        verify_domain_and_hmac(&cfg, &headers, "GET", path, raw_query, params.ts, &params.sig)
    {
        return (code, msg).into_response();
    }

    let assembled = {
        let mut buffers = state.buffers.write().await;
        match buffers.remove(&params.id) {
            Some(buf) => buf.chunks.into_values().collect::<Vec<_>>().concat(),
            None => {
                return format_body(
                    format!("Error: no staged buffer for id={}", params.id),
                    params.f.as_deref(),
                );
            }
        }
    };

    match params.action.as_str() {
        "write" => {
            let dest_rel = params.dest.unwrap_or_else(|| "output.txt".into());
            let target_path = match resolve_safe_path(&cfg.allowed_root, &dest_rel) {
                Ok(p) => p,
                Err(e) => return format_body(format!("Path error: {e}"), params.f.as_deref()),
            };
            if let Some(parent) = target_path.parent() {
                if let Err(e) = fs::create_dir_all(parent).await {
                    return format_body(format!("Dir error: {e}"), params.f.as_deref());
                }
            }
            let tmp_path = target_path.with_extension("tmp_commit");
            if let Err(e) = fs::write(&tmp_path, assembled.as_bytes()).await {
                return format_body(format!("Write error: {e}"), params.f.as_deref());
            }
            if let Err(e) = fs::rename(&tmp_path, &target_path).await {
                return format_body(format!("Rename error: {e}"), params.f.as_deref());
            }
            format_body(
                format!("Committed write to {}", target_path.display()),
                params.f.as_deref(),
            )
        }
        "ps1" => {
            let job_id = Uuid::new_v4().to_string();
            {
                let mut jobs = state.jobs.write().await;
                jobs.insert(job_id.clone(), JobRecord { state: JobState::Pending });
            }
            let state_clone = state.clone();
            let job_id_clone = job_id.clone();
            let staging_root = cfg.staging_root.clone();
            tokio::spawn(async move {
                let _ = fs::create_dir_all(&staging_root).await;
                let script_path = PathBuf::from(&staging_root).join(format!("{job_id_clone}.ps1"));
                if let Err(e) = fs::write(&script_path, assembled.as_bytes()).await {
                    let mut jobs = state_clone.jobs.write().await;
                    jobs.insert(
                        job_id_clone,
                        JobRecord {
                            state: JobState::Failed(format!("Script write failed: {e}")),
                        },
                    );
                    return;
                }
                let output = tokio::process::Command::new("powershell")
                    .args(["-NoProfile", "-ExecutionPolicy", "Bypass", "-File"])
                    .arg(&script_path)
                    .output()
                    .await;
                let mut jobs = state_clone.jobs.write().await;
                match output {
                    Ok(out) if out.status.success() => {
                        let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                        jobs.insert(
                            job_id_clone,
                            JobRecord {
                                state: JobState::Completed(stdout),
                            },
                        );
                    }
                    Ok(out) => {
                        let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                        jobs.insert(
                            job_id_clone,
                            JobRecord {
                                state: JobState::Failed(stderr),
                            },
                        );
                    }
                    Err(e) => {
                        jobs.insert(
                            job_id_clone,
                            JobRecord {
                                state: JobState::Failed(format!("Execution failed: {e}")),
                            },
                        );
                    }
                }
            });
            format_body(format!("Job started: {job_id}"), params.f.as_deref())
        }
        other => format_body(format!("Unsupported commit action: {other}"), params.f.as_deref()),
    }
}

async fn handle_status(
    State(state): State<ServerState>,
    headers: HeaderMap,
    uri: OriginalUri,
    Query(params): Query<StatusParams>,
) -> Response {
    let cfg = state.config.read().await.clone();
    let path = uri.path();
    let raw_query = uri.query().unwrap_or("");
    if let Err((code, msg)) =
        verify_domain_and_hmac(&cfg, &headers, "GET", path, raw_query, params.ts, &params.sig)
    {
        return (code, msg).into_response();
    }

    let jobs = state.jobs.read().await;
    let body = match jobs.get(&params.job) {
        Some(rec) => match &rec.state {
            JobState::Pending => "Status: Pending".to_string(),
            JobState::Completed(out) => format!("Status: Completed\n{out}"),
            JobState::Failed(err) => format!("Status: Failed\n{err}"),
        },
        None => format!("Status: Unknown job {}", params.job),
    };
    format_body(body, params.f.as_deref())
}

fn load_rgba_icon(png_bytes: &[u8]) -> Option<(Vec<u8>, u32, u32)> {
    let img = image::load_from_memory(png_bytes).ok()?.into_rgba8();
    let (width, height) = img.dimensions();
    Some((img.into_raw(), width, height))
}

#[derive(Clone, Copy, Debug)]
enum TrayAction {
    ShowGui,
    EndBridge,
}

struct TrayController {
    _tray: TrayIcon,
}

impl TrayController {
    fn new(action_tx: Sender<TrayAction>, repaint_ctx: egui::Context) -> Option<Self> {
        let (rgba, width, height) = load_rgba_icon(ICON_PNG_BYTES)?;
        let tray_icon = tray_icon::Icon::from_rgba(rgba, width, height).ok()?;
        let menu = Menu::new();
        let show_item = MenuItem::new("Show GUI", true, None);
        let quit_item = MenuItem::new("End Bridge", true, None);
        let show_id = show_item.id().clone();
        let quit_id = quit_item.id().clone();
        menu.append(&show_item).ok()?;
        menu.append(&quit_item).ok()?;

        MenuEvent::set_event_handler(Some(move |event: MenuEvent| {
            let action = if event.id == show_id {
                Some(TrayAction::ShowGui)
            } else if event.id == quit_id {
                Some(TrayAction::EndBridge)
            } else {
                None
            };
            if let Some(action) = action {
                let _ = action_tx.send(action);
                repaint_ctx.request_repaint();
            }
        }));

        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip(APP_TITLE)
            .with_icon(tray_icon)
            .build()
            .ok()?;
        Some(Self { _tray: tray })
    }
}

struct DiscoveryResult {
    index: usize,
    result: Result<Vec<DiscoveredMcpTool>, String>,
}

struct BridgeGuiApp {
    config: BridgeConfig,
    live_config: Arc<RwLock<BridgeConfig>>,
    logs: Arc<Mutex<Vec<String>>>,
    running: Arc<AtomicBool>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    status_msg: String,
    theme_applied: bool,
    minimized_to_tray: bool,
    allow_real_exit: bool,
    tray: Option<TrayController>,
    tray_action_rx: Receiver<TrayAction>,
    discovery_tx: Sender<DiscoveryResult>,
    discovery_rx: Receiver<DiscoveryResult>,
    discovering: Option<usize>,
    new_server_alias: String,
    new_server_endpoint: String,
    new_header_name: String,
    new_header_value: String,
    new_header_secret: bool,
    new_server_headers: Vec<McpHeaderEntry>,
    sign_path: String,
    sign_raw_query: String,
    signed_url_preview: String,
    generated_skill_preview: String,
}

impl BridgeGuiApp {

    fn apply_font_size(&self, ctx: &egui::Context) {
        let font_size = self.config.font_size.clamp(10.0, 24.0);

        for theme in [
            egui::Theme::Dark,
            egui::Theme::Light,
        ] {
            let mut style = (*ctx.style_of(theme)).clone();

            style.text_styles.insert(
                egui::TextStyle::Small,
                egui::FontId::new(
                    (font_size - 2.0).max(8.0),
                    egui::FontFamily::Proportional,
                ),
            );

            style.text_styles.insert(
                egui::TextStyle::Body,
                egui::FontId::new(
                    font_size,
                    egui::FontFamily::Proportional,
                ),
            );

            style.text_styles.insert(
                egui::TextStyle::Button,
                egui::FontId::new(
                    font_size,
                    egui::FontFamily::Proportional,
                ),
            );

            style.text_styles.insert(
                egui::TextStyle::Monospace,
                egui::FontId::new(
                    font_size,
                    egui::FontFamily::Monospace,
                ),
            );

            style.text_styles.insert(
                egui::TextStyle::Heading,
                egui::FontId::new(
                    font_size + 4.0,
                    egui::FontFamily::Proportional,
                ),
            );

            ctx.set_style_of(theme, style);
        }
    }


    fn new(ctx: &egui::Context) -> Self {
        let cfg = BridgeConfig::load_or_default();
        let live_config = Arc::new(RwLock::new(cfg.clone()));
        let (tray_action_tx, tray_action_rx) = mpsc::channel();
        let tray = TrayController::new(tray_action_tx, ctx.clone());
        let (discovery_tx, discovery_rx) = mpsc::channel();
        Self {
            config: cfg,
            live_config,
            logs: Arc::new(Mutex::new(vec![format!(
                "{APP_TITLE} ready. Add an HTTP or HTTPS MCP endpoint, then discover its tools."
            )])),
            running: Arc::new(AtomicBool::new(false)),
            shutdown_tx: None,
            status_msg: "Stopped".into(),
            theme_applied: false,
            minimized_to_tray: false,
            allow_real_exit: false,
            tray,
            tray_action_rx,
            discovery_tx,
            discovery_rx,
            discovering: None,
            new_server_alias: String::new(),
            new_server_endpoint: String::new(),
            new_header_name: String::new(),
            new_header_value: String::new(),
            new_header_secret: true,
            new_server_headers: Vec::new(),
            sign_path: "/run".into(),
            sign_raw_query: "t=m&a=my-server&tool=my-tool&p=%7B%7D".into(),
            signed_url_preview: String::new(),
            generated_skill_preview: String::new(),
        }
    }

    fn apply_theme(&mut self, ctx: &egui::Context) {
        if self.config.dark_mode {
            ctx.set_visuals(egui::Visuals::dark());
        } else {
            ctx.set_visuals(egui::Visuals::light());
        }
        self.theme_applied = true;
    }

    fn hide_to_tray(&mut self, ctx: &egui::Context) {
        self.minimized_to_tray = true;
        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
    }

    fn restore_from_tray(&mut self, ctx: &egui::Context) {
        self.minimized_to_tray = false;
        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
        ctx.request_repaint();
    }

    fn end_bridge_process(&mut self, ctx: &egui::Context) {
        self.stop_server();
        self.tray = None;
        self.allow_real_exit = true;
        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
    }

    fn start_server(&mut self) {
        if self.running.load(Ordering::SeqCst) {
            return;
        }
        if let Err(e) = self.config.save() {
            self.status_msg = format!("Save failed: {e}");
            return;
        }

        let cfg = self.config.clone();
        let addr_str = format!("{}:{}", cfg.bind_ip.trim(), cfg.port);
        let addr: SocketAddr = match addr_str.parse() {
            Ok(a) => a,
            Err(e) => {
                self.status_msg = format!("Invalid bind address ({addr_str}): {e}");
                return;
            }
        };

        let live_cfg = self.live_config.clone();
        let logs = self.logs.clone();
        let running = self.running.clone();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime failed");

            rt.block_on(async move {
                {
                    let mut w = live_cfg.write().await;
                    *w = cfg;
                }

                let state = ServerState {
                    config: live_cfg,
                    buffers: Arc::new(RwLock::new(HashMap::new())),
                    jobs: Arc::new(RwLock::new(HashMap::new())),
                    logs: logs.clone(),
                    http: reqwest::Client::builder()
                        .timeout(Duration::from_secs(60))
                        .build()
                        .unwrap(),
                };

                let router = Router::new()
                    .route("/run", get(handle_run))
                    .route("/stage", get(handle_stage))
                    .route("/commit", get(handle_commit))
                    .route("/status", get(handle_status))
                    .with_state(state.clone());

                match tokio::net::TcpListener::bind(addr).await {
                    Ok(listener) => {
                        running.store(true, Ordering::SeqCst);
                        state.log(format!("{APP_TITLE} listening on http://{addr}"));
                        let _ = axum::serve(listener, router)
                            .with_graceful_shutdown(async move {
                                let _ = rx.await;
                            })
                            .await;
                        state.log(format!("{APP_TITLE} server stopped."));
                    }
                    Err(e) => {
                        state.log(format!("Bind error on {addr}: {e}"));
                    }
                }
                running.store(false, Ordering::SeqCst);
            });
        });

        self.shutdown_tx = Some(tx);
        self.status_msg = format!("Running on {}:{}", self.config.bind_ip, self.config.port);
    }

    fn stop_server(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.running.store(false, Ordering::SeqCst);
        self.status_msg = "Stopping...".into();
    }

    fn start_tool_discovery(&mut self, index: usize, ctx: &egui::Context) {
        let Some(server) = self.config.mcp_servers.get(index).cloned() else {
            return;
        };
        self.discovering = Some(index);
        self.status_msg = format!("Discovering tools from {}...", server.alias);
        let tx = self.discovery_tx.clone();
        let repaint_ctx = ctx.clone();
        std::thread::spawn(move || {
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())
                .and_then(|runtime| {
                    runtime.block_on(discover_mcp_tools(
                        &server.endpoint_url,
                        &effective_mcp_headers(&server),
                    ))
                });
            let _ = tx.send(DiscoveryResult { index, result });
            repaint_ctx.request_repaint();
        });
    }

    fn generate_ai_skill(&mut self) {
        let public_base = if self.config.domain.contains("localhost")
            || self.config.domain.starts_with("127.")
        {
            format!("http://{}:{}", self.config.bind_ip, self.config.port)
        } else {
            format!("https://{}", self.config.domain.trim())
        };

        let mut servers = String::new();
        for server in &self.config.mcp_servers {
            servers.push_str(&format!("\n## Server: {}\n", server.alias));
            servers.push_str(&format!("Bridge alias: `{}`\n\n", server.alias));
            if server.tools.is_empty() {
                servers.push_str("No cached tools. Run Discover Tools in the bridge before using this server.\n");
                continue;
            }
            for tool in &server.tools {
                servers.push_str(&format!("\n### Tool: `{}`\n", tool.name));
                if !tool.description.is_empty() {
                    servers.push_str(&format!("{}\n", tool.description));
                }
                let schema = serde_json::to_string_pretty(&tool.input_schema)
                    .unwrap_or_else(|_| "{}".into());
                servers.push_str("\nInput schema:\n\n```json\n");
                servers.push_str(&schema);
                servers.push_str("\n```\n");
            }
        }

        self.generated_skill_preview = format!(
            r#"---
name: webfetch-bridge-tools
description: invoke the configured mcp tools exposed through the webfetch-mcp bridge. use when a request requires one of the listed bridge tool names or server aliases.
---
# WebFetch MCP Bridge Tools

Use the bridge at `{public_base}` to invoke configured MCP tools.

## Required request format

Send `GET {public_base}/run` with these query parameters:

- `t=m`
- `a=<server-alias>`
- `tool=<tool-name>`
- `p=<url-encoded-json-arguments>`
- `ts=<current-unix-seconds>`
- `sig=<hmac-sha256-signature>`

Construct the canonical message as `GET\n/run\n<sorted-decoded-query-without-sig>`. Sign it with the bridge HMAC secret supplied through a secure runtime secret. Never store or print the secret in chat, logs, or this skill. The timestamp must be inside the bridge window of {} seconds.

Use only server aliases and tool names listed below. Validate arguments against each tool's input schema. Do not invent unavailable tools.
{}
"#,
            self.config.ts_window_secs,
            servers
        );

        let output_dir = PathBuf::from("generated_skill");
        match stdfs::create_dir_all(&output_dir)
            .and_then(|_| stdfs::write(output_dir.join("SKILL.md"), &self.generated_skill_preview))
        {
            Ok(_) => self.status_msg = "Generated generated_skill\\SKILL.md".into(),
            Err(error) => self.status_msg = format!("Skill generation failed: {error}"),
        }
    }

    fn build_signed_url(&mut self) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        let path = if self.sign_path.starts_with('/') {
            self.sign_path.trim().to_string()
        } else {
            format!("/{}", self.sign_path.trim())
        };

        let mut params: BTreeMap<String, String> = BTreeMap::new();
        for pair in self.sign_raw_query.split('&').filter(|s| !s.is_empty()) {
            let (k_raw, v_raw) = pair.split_once('=').unwrap_or((pair, ""));
            let k_dec = percent_decode_str(k_raw).decode_utf8_lossy().into_owned();
            if k_dec == "sig" || k_dec == "ts" {
                continue;
            }
            let v_dec = percent_decode_str(v_raw).decode_utf8_lossy().into_owned();
            params.insert(k_dec, v_dec);
        }
        params.insert("ts".into(), ts.to_string());

        let canonical_query = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let canonical_msg = format!("GET\n{path}\n{canonical_query}");

        let Ok(mut mac) = HmacSha256::new_from_slice(self.config.hmac_secret.as_bytes()) else {
            self.signed_url_preview = "Invalid HMAC secret".into();
            return;
        };
        mac.update(canonical_msg.as_bytes());
        let sig_hex = hex::encode(mac.finalize().into_bytes());

        let encoded_query = params
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(k, NON_ALPHANUMERIC),
                    utf8_percent_encode(v, NON_ALPHANUMERIC)
                )
            })
            .collect::<Vec<_>>()
            .join("&");

        let scheme = if self.config.domain.contains("localhost")
            || self.config.domain.starts_with("127.")
        {
            "http"
        } else {
            "https"
        };
        let host_part = if scheme == "http" {
            format!("{}:{}", self.config.bind_ip, self.config.port)
        } else {
            self.config.domain.trim().to_string()
        };

        self.signed_url_preview =
            format!("{scheme}://{host_part}{path}?{encoded_query}&sig={sig_hex}");
    }
}

impl eframe::App for BridgeGuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        if !self.theme_applied {
            self.apply_theme(&ctx);
            self.apply_font_size(&ctx);
        }

        while let Ok(action) = self.tray_action_rx.try_recv() {
            match action {
                TrayAction::ShowGui => self.restore_from_tray(&ctx),
                TrayAction::EndBridge => {
                    self.end_bridge_process(&ctx);
                    return;
                }
            }
        }

        while let Ok(message) = self.discovery_rx.try_recv() {
            self.discovering = None;
            match message.result {
                Ok(tools) => {
                    let count = tools.len();
                    if let Some(server) = self.config.mcp_servers.get_mut(message.index) {
                        server.tools = tools;
                        self.status_msg = format!("Discovered {count} tools from {}", server.alias);
                    }
                }
                Err(error) => self.status_msg = format!("Tool discovery failed: {error}"),
            }
        }

        if ctx.input(|i| i.viewport().close_requested()) {
            if self.allow_real_exit {
                return;
            }
            if self.config.minimize_to_tray_on_close && self.tray.is_some() {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                self.hide_to_tray(&ctx);
                return;
            }
            self.stop_server();
            self.tray = None;
            return;
        }

        if self.minimized_to_tray {
            return;
        }

        let is_running = self.running.load(Ordering::SeqCst);

        egui::Panel::top("top_bar").show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.add(
                    egui::Image::new(egui::include_image!("../Assets/app_icon_v2.png"))
                        .fit_to_exact_size(egui::vec2(22.0, 22.0)),
                );
                ui.heading(APP_TITLE);
                ui.separator();
                if !is_running {
                    if ui.button("Start Bridge").clicked() {
                        self.start_server();
                    }
                } else if ui.button("Stop Bridge").clicked() {
                    self.stop_server();
                }
                if ui.button("Save Config").clicked() {
                    match self.config.save() {
                        Ok(_) => self.status_msg = "Saved bridge_config.json".into(),
                        Err(e) => self.status_msg = format!("Save error: {e}"),
                    }
                }
                if ui.checkbox(&mut self.config.dark_mode, "Dark Mode").changed() {
                    self.apply_theme(&ctx);
                }

                ui.checkbox(
                    &mut self.config.minimize_to_tray_on_close,
                    "Minimize to tray on close",
                );
                ui.separator();
                ui.label(if is_running {
                    "Status: RUNNING"
                } else {
                    &self.status_msg
                });
            });
        });

        egui::CentralPanel::default().show(ui, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.group(|ui| {
                    ui.strong("Server, Domain & HMAC Settings");
                    egui::Grid::new("server_grid")
                        .num_columns(2)
                        .spacing([10.0, 6.0])
                        .show(ui, |ui| {
                            ui.label("Bind IP:");
                            ui.text_edit_singleline(&mut self.config.bind_ip);
                            ui.end_row();

                            ui.label("Port:");
                            ui.add(egui::DragValue::new(&mut self.config.port).range(1..=65535));
                            ui.end_row();

                            ui.label("Allowed Domain (Host):");
                            ui.text_edit_singleline(&mut self.config.domain);
                            ui.end_row();

                            ui.label("HMAC-SHA256 Secret:");
                            ui.horizontal(|ui| {
                                ui.add(
                                    egui::TextEdit::singleline(&mut self.config.hmac_secret)
                                        .password(true),
                                );
                                if ui.button("Randomize").clicked() {
                                    self.config.hmac_secret = format!(
                                        "{}{}",
                                        Uuid::new_v4().simple(),
                                        Uuid::new_v4().simple()
                                    );
                                }
                            });
                            ui.end_row();

                            ui.label("Timestamp Window (sec):");
                            ui.add(
                                egui::DragValue::new(&mut self.config.ts_window_secs)
                                    .range(10..=3600),
                            );
                            ui.end_row();

                            ui.label("Interface Font Size:");

                            let old_font_size = self.config.font_size;

                            ui.horizontal(|ui| {
                                ui.add(
                                    egui::Slider::new(
                                        &mut self.config.font_size,
                                        10.0..=24.0,
                                    )
                                    .step_by(1.0)
                                    .suffix(" px"),
                                );

                                ui.label(format!(
                                    "{:.0} px",
                                    self.config.font_size
                                ));
                            });

                            if (self.config.font_size - old_font_size).abs()
                                > f32::EPSILON
                            {
                                self.apply_font_size(&ctx);
                            }

                            ui.end_row();

                            ui.label("Allowed Root Path:");
                            ui.text_edit_singleline(&mut self.config.allowed_root);
                            ui.end_row();

                            ui.label("Staging Root Path:");
                            ui.text_edit_singleline(&mut self.config.staging_root);
                            ui.end_row();
                        });
                });

                ui.add_space(8.0);
                ui.group(|ui| {
                    ui.strong("MCP Servers");
                    ui.label("Add any Streamable HTTP MCP endpoint, then discover its available tools.");

                    let mut remove_index: Option<usize> = None;
                    let mut discover_index: Option<usize> = None;
                    for (index, server) in self.config.mcp_servers.iter().enumerate() {
                        ui.separator();
                        ui.horizontal(|ui| {
                            ui.strong(&server.alias);
                            ui.label(&server.endpoint_url);
                            let busy = self.discovering == Some(index);
                            if ui
                                .add_enabled(!busy && self.discovering.is_none(), egui::Button::new(
                                    if server.tools.is_empty() { "Discover Tools" } else { "Refresh Tools" },
                                ))
                                .clicked()
                            {
                                discover_index = Some(index);
                            }
                            if ui.small_button("Remove").clicked() {
                                remove_index = Some(index);
                            }
                        });
                        if self.discovering == Some(index) {
                            ui.label("Discovering...");
                        }
                        if !server.tools.is_empty() {
                            egui::CollapsingHeader::new(format!("{} discovered tools", server.tools.len()))
                                .id_salt(format!("server_tools_{index}"))
                                .show(ui, |ui| {
                                    for tool in &server.tools {
                                        ui.horizontal_wrapped(|ui| {
                                            ui.monospace(&tool.name);
                                            if !tool.description.is_empty() {
                                                ui.label(&tool.description);
                                            }
                                        });
                                    }
                                });
                        }
                    }
                    if let Some(index) = remove_index {
                        self.config.mcp_servers.remove(index);
                    }
                    if let Some(index) = discover_index {
                        self.start_tool_discovery(index, &ctx);
                    }

                    ui.separator();
                    egui::Grid::new("add_mcp_server_grid")
                        .num_columns(2)
                        .spacing([8.0, 4.0])
                        .show(ui, |ui| {
                            ui.label("Server Alias:");
                            ui.text_edit_singleline(&mut self.new_server_alias);
                            ui.end_row();
                            ui.label("Endpoint URL:");
                            ui.text_edit_singleline(&mut self.new_server_endpoint);
                            ui.end_row();
                            ui.label("Header Name:");
                            ui.text_edit_singleline(&mut self.new_header_name);
                            ui.end_row();

                            ui.label("Header Value:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.new_header_value).password(self.new_header_secret),
                            );
                            ui.end_row();

                            ui.label("Secret:");
                            ui.checkbox(&mut self.new_header_secret, "Hide value");
                            ui.end_row();
                        });
                    if ui
                        .add_enabled(
                            !self.new_header_name.trim().is_empty()
                                && !self.new_header_value.trim().is_empty()
                                && !is_reserved_mcp_header(&self.new_header_name),
                            egui::Button::new("Add Header"),
                        )
                        .clicked()
                    {
                        self.new_server_headers.push(McpHeaderEntry {
                            name: self.new_header_name.trim().into(),
                            value: self.new_header_value.trim().into(),
                            secret: self.new_header_secret,
                        });
                        self.new_header_name.clear();
                        self.new_header_value.clear();
                        self.new_header_secret = true;
                    }

                    let mut remove_header: Option<usize> = None;
                    for (index, header) in self.new_server_headers.iter().enumerate() {
                        ui.horizontal(|ui| {
                            ui.monospace(&header.name);
                            ui.label(if header.secret { "••••••••" } else { &header.value });
                            if ui.small_button("Remove").clicked() {
                                remove_header = Some(index);
                            }
                        });
                    }
                    if let Some(index) = remove_header {
                        self.new_server_headers.remove(index);
                    }

                    let can_add = !self.new_server_alias.trim().is_empty()
                        && (self.new_server_endpoint.trim().starts_with("http://")
                            || self.new_server_endpoint.trim().starts_with("https://"));
                    if ui
                        .add_enabled(can_add, egui::Button::new("Add MCP Server"))
                        .clicked()
                    {
                        let alias = self.new_server_alias.trim();
                        let duplicate = self
                            .config
                            .mcp_servers
                            .iter()
                            .any(|server| server.alias.eq_ignore_ascii_case(alias)
                                || server.endpoint_url.eq_ignore_ascii_case(self.new_server_endpoint.trim()));
                        if duplicate {
                            self.status_msg = "MCP alias or endpoint already exists".into();
                        } else {
                            self.config.mcp_servers.push(McpServerEntry {
                                alias: alias.into(),
                                endpoint_url: self.new_server_endpoint.trim().into(),
                                headers: std::mem::take(&mut self.new_server_headers),
                                bearer_token: String::new(),
                                tools: Vec::new(),
                            });
                            self.new_server_alias.clear();
                            self.new_server_endpoint.clear();
                            self.status_msg = "MCP server added. Click Discover Tools to inspect it.".into();
                        }
                    }
                });

                ui.add_space(8.0);
                ui.group(|ui| {
                    ui.strong("AI Skill Generator");
                    ui.label("Generate a SKILL.md from the configured MCP aliases and discovered tool schemas. The HMAC secret is never embedded.");
                    if ui.button("Generate AI Skill").clicked() {
                        self.generate_ai_skill();
                    }
                    if !self.generated_skill_preview.is_empty() {
                        ui.label(r"Saved to generated_skill\skill.zip");
                        ui.add(
                            egui::TextEdit::multiline(&mut self.generated_skill_preview)
                                .desired_rows(12)
                                .code_editor(),
                        );
                    }
                });

                ui.add_space(8.0);
                ui.group(|ui| {
                    ui.strong("Signed GET URL Generator");
                    egui::Grid::new("sign_grid")
                        .num_columns(2)
                        .spacing([8.0, 4.0])
                        .show(ui, |ui| {
                            ui.label("Path:");
                            ui.text_edit_singleline(&mut self.sign_path);
                            ui.end_row();

                            ui.label("Query Params:");
                            ui.text_edit_singleline(&mut self.sign_raw_query);
                            ui.end_row();
                        });
                    if ui.button("Generate Signed URL").clicked() {
                        self.build_signed_url();
                    }
                    if !self.signed_url_preview.is_empty() {
                        ui.text_edit_multiline(&mut self.signed_url_preview);
                    }
                });

                ui.add_space(8.0);
                ui.group(|ui| {
                    ui.strong("Bridge Logs");
                    if let Ok(guard) = self.logs.lock() {
                        for line in guard.iter().rev().take(60) {
                            ui.monospace(line);
                        }
                    }
                });
            });
        });
    }
}

fn main() -> eframe::Result<()> {
    let mut viewport = egui::ViewportBuilder::default().with_inner_size([900.0, 660.0]);
    if let Some((rgba, width, height)) = load_rgba_icon(ICON_PNG_BYTES) {
        viewport = viewport.with_icon(egui::IconData {
            rgba: rgba.clone(),
            width,
            height,
        });
    }

    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    eframe::run_native(
        APP_TITLE,
        options,
        Box::new(|cc| {
            cc.egui_ctx.set_visuals(egui::Visuals::dark());
            egui_extras::install_image_loaders(&cc.egui_ctx);
            Ok(Box::new(BridgeGuiApp::new(&cc.egui_ctx)))
        }),
    )
}
