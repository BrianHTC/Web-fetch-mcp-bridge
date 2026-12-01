#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::{
    collections::{BTreeMap, HashMap},
    fs as stdfs,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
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
struct McpToolEntry {
    alias: String,
    endpoint_url: String,
    rpc_tool_name: String,
    bearer_token: String,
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
    omnisearch_url: String,
    omnisearch_api_key: String,
    default_poshmcp_url: String,
    default_poshmcp_bearer: String,
    allowed_root: String,
    staging_root: String,
    dark_mode: bool,
    #[serde(default = "default_font_size")]
    font_size: f32,
    #[serde(default = "default_minimize_to_tray")]
    minimize_to_tray_on_close: bool,
    mcp_tools: Vec<McpToolEntry>,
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
            omnisearch_url: "http://127.0.0.1:27123/omnisearch".into(),
            omnisearch_api_key: String::new(),
            default_poshmcp_url: "http://127.0.0.1:3000/mcp".into(),
            default_poshmcp_bearer: String::new(),
            allowed_root: "C:\\BridgeWorkspace".into(),
            staging_root: "C:\\BridgeWorkspace\\.staging".into(),
            dark_mode: true,
            font_size: 14.0,
            minimize_to_tray_on_close: true,
            mcp_tools: vec![McpToolEntry {
                alias: "invoke-powershell".into(),
                endpoint_url: "http://127.0.0.1:3000/mcp".into(),
                rpc_tool_name: "invoke-powershell".into(),
                bearer_token: String::new(),
            }],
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
    q: Option<String>,
    #[serde(default)]
    p: Option<String>,
    #[serde(default)]
    a: Option<String>,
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

async fn call_mcp_tool(
    http: &reqwest::Client,
    endpoint_url: &str,
    bearer_token: &str,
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

    let mut req_builder = http.post(endpoint_url).json(&rpc_req);
    if !bearer_token.trim().is_empty() {
        req_builder = req_builder.bearer_auth(bearer_token.trim());
    }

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
        "o" => {
            let query_str = params.q.unwrap_or_default();
            let mut req = state
                .http
                .get(&cfg.omnisearch_url)
                .query(&[("q", query_str.as_str())]);
            if !cfg.omnisearch_api_key.trim().is_empty() {
                req = req.header("Authorization", format!("Bearer {}", cfg.omnisearch_api_key.trim()));
            }
            let out = match req.send().await {
                Ok(r) => match r.text().await {
                    Ok(t) => t,
                    Err(e) => format!("Omnisearch read error: {e}"),
                },
                Err(e) => format!("Omnisearch request error: {e}"),
            };
            format_body(out, params.f.as_deref())
        }
        "m" => {
            let alias = params.a.clone().unwrap_or_default();
            let args_json: Value = params
                .p
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_else(|| json!({ "input": params.p.unwrap_or_default() }));

            if let Some(entry) = cfg.mcp_tools.iter().find(|t| t.alias == alias) {
                let res = call_mcp_tool(
                    &state.http,
                    &entry.endpoint_url,
                    &entry.bearer_token,
                    &entry.rpc_tool_name,
                    args_json,
                )
                .await
                .unwrap_or_else(|e| e);
                return format_body(res, params.f.as_deref());
            }

            let fallback = call_mcp_tool(
                &state.http,
                &cfg.default_poshmcp_url,
                &cfg.default_poshmcp_bearer,
                "invoke-powershell",
                args_json,
            )
            .await
            .unwrap_or_else(|e| e);
            format_body(fallback, params.f.as_deref())
        }
        other => format_body(format!("Unsupported run type: {other}"), params.f.as_deref()),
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

struct TrayController {
    _tray: TrayIcon,
    show_id: tray_icon::menu::MenuId,
    quit_id: tray_icon::menu::MenuId,
}

impl TrayController {
    fn new() -> Option<Self> {
        let (rgba, width, height) = load_rgba_icon(ICON_PNG_BYTES)?;
        let tray_icon = tray_icon::Icon::from_rgba(rgba, width, height).ok()?;
        let menu = Menu::new();
        let show_item = MenuItem::new("Show GUI", true, None);
        let quit_item = MenuItem::new("End Bridge", true, None);
        let show_id = show_item.id().clone();
        let quit_id = quit_item.id().clone();
        menu.append(&show_item).ok()?;
        menu.append(&quit_item).ok()?;
        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip(APP_TITLE)
            .with_icon(tray_icon)
            .build()
            .ok()?;
        Some(Self {
            _tray: tray,
            show_id,
            quit_id,
        })
    }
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
    new_alias: String,
    new_endpoint: String,
    new_rpc_name: String,
    new_bearer: String,
    sign_path: String,
    sign_raw_query: String,
    signed_url_preview: String,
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


    fn new() -> Self {
        let cfg = BridgeConfig::load_or_default();
        let live_config = Arc::new(RwLock::new(cfg.clone()));
        let tray = TrayController::new();
        Self {
            config: cfg,
            live_config,
            logs: Arc::new(Mutex::new(vec![format!(
                "{APP_TITLE} ready. Default port is 6969, dark mode & zero-repaint tray-on-close enabled."
            )])),
            running: Arc::new(AtomicBool::new(false)),
            shutdown_tx: None,
            status_msg: "Stopped".into(),
            theme_applied: false,
            minimized_to_tray: false,
            allow_real_exit: false,
            tray,
            new_alias: String::new(),
            new_endpoint: "http://127.0.0.1:3000/mcp".into(),
            new_rpc_name: String::new(),
            new_bearer: String::new(),
            sign_path: "/run".into(),
            sign_raw_query: "t=o&q=project%20notes".into(),
            signed_url_preview: String::new(),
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

        if let Some(ref tray_ctrl) = self.tray {
            if let Ok(event) = MenuEvent::receiver().try_recv() {
                if event.id == tray_ctrl.show_id {
                    self.restore_from_tray(&ctx);
                } else if event.id == tray_ctrl.quit_id {
                    self.end_bridge_process(&ctx);
                    return;
                }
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
                    ui.strong("Omnisearch & Default PoshMCP Settings");
                    egui::Grid::new("backends_grid")
                        .num_columns(2)
                        .spacing([10.0, 6.0])
                        .show(ui, |ui| {
                            ui.label("Omnisearch URL:");
                            ui.text_edit_singleline(&mut self.config.omnisearch_url);
                            ui.end_row();

                            ui.label("Omnisearch API Key:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.config.omnisearch_api_key)
                                    .password(true),
                            );
                            ui.end_row();

                            ui.label("Default PoshMCP URL:");
                            ui.text_edit_singleline(&mut self.config.default_poshmcp_url);
                            ui.end_row();

                            ui.label("Default PoshMCP Bearer:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.config.default_poshmcp_bearer)
                                    .password(true),
                            );
                            ui.end_row();
                        });
                });

                ui.add_space(8.0);
                ui.group(|ui| {
                    ui.strong("MCP Tool Aliases");
                    let mut remove_idx: Option<usize> = None;
                    for (idx, tool) in self.config.mcp_tools.iter().enumerate() {
                        ui.horizontal(|ui| {
                            ui.label(format!(
                                "{} -> {} ({})",
                                tool.alias, tool.endpoint_url, tool.rpc_tool_name
                            ));
                            if ui.small_button("Remove").clicked() {
                                remove_idx = Some(idx);
                            }
                        });
                    }
                    if let Some(idx) = remove_idx {
                        self.config.mcp_tools.remove(idx);
                    }

                    ui.separator();
                    egui::Grid::new("add_mcp_grid")
                        .num_columns(2)
                        .spacing([8.0, 4.0])
                        .show(ui, |ui| {
                            ui.label("Alias:");
                            ui.text_edit_singleline(&mut self.new_alias);
                            ui.end_row();

                            ui.label("Endpoint URL:");
                            ui.text_edit_singleline(&mut self.new_endpoint);
                            ui.end_row();

                            ui.label("RPC Tool Name:");
                            ui.text_edit_singleline(&mut self.new_rpc_name);
                            ui.end_row();

                            ui.label("Bearer Token:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.new_bearer).password(true),
                            );
                            ui.end_row();
                        });
                    if ui.button("Add MCP Tool").clicked() && !self.new_alias.trim().is_empty() {
                        self.config.mcp_tools.push(McpToolEntry {
                            alias: self.new_alias.trim().into(),
                            endpoint_url: self.new_endpoint.trim().into(),
                            rpc_tool_name: self.new_rpc_name.trim().into(),
                            bearer_token: self.new_bearer.trim().into(),
                        });
                        self.new_alias.clear();
                        self.new_rpc_name.clear();
                        self.new_bearer.clear();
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
            Ok(Box::new(BridgeGuiApp::new()))
        }),
    )
}
