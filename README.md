# WebFetch-MCP bridge

**WebFetch-MCP bridge** (`webfetch-mcp-bridge`, v0.2.3) is a native desktop control panel and local HTTP/MCP bridge server written in Rust using `eframe`/`egui` and `axum`/`tokio`. It defaults to `127.0.0.1:6969` with dark mode enabled, enforces `Host` header validation and `HMAC-SHA256` signed GET requests with timestamp window checks, supports chunked staging and atomic file or PowerShell commits, polls async jobs, and hides cleanly to the system tray with zero UI repaints while minimized.

---

## Key Features

* **Native Desktop Control Panel (`eframe`/`egui`):** Configure bind IP, port, allowed `Host` domain, `HMAC-SHA256` secret, timestamp window, allowed/staging directories, Omnisearch settings, MCP tool aliases, dark mode, and tray-on-close behavior.
* **Zero-Repaint Tray Lifecycle (`tray-icon`):** Closing the window hides it to the system tray without requesting periodic UI repaints while hidden; right-clicking the tray icon lets you **Show GUI** or **End Bridge** in-process with no detached background services.
* **Request Security (`verify_domain_and_hmac`):** Validates the `Host` header against the configured domain, checks `ts` within `ts_window_secs` (default `120`s), canonicalizes query parameters (excluding `sig`), and verifies `HMAC-SHA256` using constant-time comparison.
* **HTTP Bridge Endpoints (`axum`):**
  * `GET /run`: Dispatches Omnisearch queries (`t=o`) or JSON-RPC `tools/call` MCP requests (`t=m`) with fallback to `invoke-powershell`.
  * `GET /stage` & `GET /commit`: Buffers ordered chunks (`<= 16 KB` per chunk, `<= 512 KB` total, `900`s TTL) under an `id`, then atomically writes a relative path inside `allowed_root` (`action=write`) or runs a staged `.ps1` script asynchronously (`action=ps1`).
  * `GET /status`: Returns `Pending`, `Completed`, or `Failed` status for background `ps1` jobs.
* **Signed URL Generator:** Built-in GUI helper to generate timestamped, `HMAC-SHA256`-signed `GET` URLs for quick testing.
* **Unified `#39c5bb` Branding & Windows `.exe` Icon:** Embeds `Assets/app_icon_v2.png` at runtime for the window/tray/header and compiles `Assets/app_icon_v2.ico` into the Windows executable at build time via `build.rs` and `winres`.

---

## How It Works

### 1. Dual-Thread Architecture & Tray Lifecycle
* **GUI Thread vs. Tokio Server Thread:** Clicking **Start Bridge** persists `BridgeConfig` to `bridge_config.json`, creates a `oneshot` shutdown channel, and spawns a dedicated background thread running a multi-threaded `tokio` runtime and `axum` HTTP server. Route handlers read live configuration snapshots through `Arc<RwLock<BridgeConfig>>` so server traffic never blocks UI rendering.
* **Zero-Repaint Minimize-to-Tray:** When `minimize_to_tray_on_close` is enabled, a window close request triggers `ViewportCommand::CancelClose` and hides the viewport (`ViewportCommand::Visible(false)`). While `minimized_to_tray` is true, `BridgeGuiApp::update()` returns early without calling `request_repaint()`, keeping GUI CPU/GPU redraw work at zero while `axum` continues serving requests in the background. Choosing **End Bridge** signals the `oneshot` channel, drops the tray icon, and closes the process cleanly.

### 2. Static / Stateless Web Fetcher & Server Communication
A static or stateless web fetcher (such as a server-side `WebFetch` tool, headless/static HTTP fetcher, or browser-like `GET` client without persistent WebSockets or local filesystem access) communicates with the bridge purely over single-request HTTPS/HTTP `GET` calls:

1. **Request Construction & Canonical Signing:** Because a static fetcher only issues `GET` URLs and has no shared session memory or direct local disk access on the host machine, the caller constructs a target path (`/run`, `/stage`, `/commit`, or `/status`), attaches a current UNIX epoch timestamp `ts`, sorts all query parameters lexicographically by decoded key name (excluding `sig`) into `k=v&...`, and formats the canonical payload:
   ```text
   GET
   <path>
   <sorted_canonical_query>
   ```
   It computes a hex-encoded `HMAC-SHA256` digest over that string using the shared `hmac_secret` and appends `sig=<hex>`.
2. **Tunnel & Reverse Proxy Forwarding:** When exposed through a tunnel (such as Cloudflare Tunnel), the proxy forwards the `GET` request to `127.0.0.1:6969` while preserving the `Host` header and full query string.
3. **Host, Timestamp & Constant-Time Signature Check:** `verify_domain_and_hmac` checks that the `Host` header (stripped of any port, lowercased) matches `config.domain` (`403 Forbidden` otherwise), verifies `|now - ts| <= ts_window_secs` (`401 Unauthorized` otherwise), rebuilds the canonical query from the raw URI query string, and compares the expected and provided MAC bytes via `subtle::ConstantTimeEq`.
4. **Chunked Transfer, Atomic Commit & Async Polling:** Because `GET` query strings and static fetchers have length/payload constraints, large payloads or scripts are sent in ordered `GET /stage?id=<id>&n=<seq>&d=<chunk>...` calls (`<= 16 KB` each, `<= 512 KB` total per `id`, `900`s expiration). Once all chunks are staged, a single `GET /commit?id=<id>&action=write&dest=<rel_path>...` atomically writes the reassembled content inside `allowed_root`, or `action=ps1` launches a detached PowerShell script and returns a `job_id` that the static client polls via `GET /status?job=<job_id>...`.
5. **Stateless Response Formatting:** Every bridge response includes `Cache-Control: no-store` so intermediate caches or static fetchers do not serve stale or sensitive outputs. By default (`f=text` or omitted), responses are returned as `text/plain; charset=utf-8`; passing `f=h` or `f=html` HTML-escapes the output and wraps it in `<pre>...</pre>` with `text/html; charset=utf-8`.

### 3. Safe Path Resolution & Backend Dispatch
* **Path Traversal Protection:** `resolve_safe_path` rejects absolute paths and any non-`Component::Normal` segments (such as `..`), keeping `action=write` outputs constrained under `allowed_root` and staging via a temporary `.tmp_commit` file before `fs::rename`.
* **Omnisearch & MCP Forwarding:** `GET /run?t=o&q=...` forwards search queries to `omnisearch_url` (with optional `Authorization: Bearer` header), while `GET /run?t=m&a=<alias>&p=<json_or_text>` dispatches a JSON-RPC `2.0` `tools/call` request to the matching entry in `mcp_tools` or falls back to `default_poshmcp_url` using `invoke-powershell`.

---

## Project Layout

```text
Web fetch mcp bridge/
├── Assets/
│   ├── app_icon_v2.ico     # Multi-resolution Windows icon (embedded via winres)
│   └── app_icon_v2.png     # #39c5bb emblem (embedded via include_bytes!)
├── src/
│   └── main.rs             # GUI app, tray controller, and axum HTTP/MCP bridge server
├── build.rs                # Embeds Assets\app_icon_v2.ico into Windows builds
├── Cargo.toml              # Crate manifest and dependencies (v0.2.3)
├── prompt.md               # Agent system prompt
├── readme.md               # Project documentation
└── skill.md                # Skill specification
```

---

## Prerequisites & Building on Windows

Compiling `webfetch-mcp-bridge` on Windows requires the **Rust toolchain** (`rustc`, `cargo`, `rustup`) and **Visual Studio C++ Build Tools** (MSVC linker + Windows SDK for `winres`). Code editors such as VS Code can edit files and run terminals, but do not replace the Rust or MSVC toolchains.

1. **Install Visual Studio C++ Build Tools & Windows SDK:**
   ```powershell
   Invoke-WebRequest -Uri "https://aka.ms/vs/17/release/vs_BuildTools.exe" -OutFile ".\vs_BuildTools.exe"
   Start-Process -FilePath ".\vs_BuildTools.exe" -ArgumentList "--add Microsoft.VisualStudio.Workload.VCTools --includeRecommended --passive --norestart" -Wait
   ```
   *(If you have `winget` available, you can alternatively install `Microsoft.VisualStudio.2022.Community` and `Microsoft.WindowsSDK.10.0.26100`.)*

2. **Install Rust (`rustup`):**
   ```powershell
   Invoke-WebRequest -Uri "https://win.rustup.rs/x86_64" -OutFile ".\rustup-init.exe"
   .\rustup-init.exe -y
   ```
   Open a new terminal (or refresh `PATH`) and verify:
   ```powershell
   rustc --version
   cargo --version
   ```

3. **Build Release Binary:**
   ```powershell
   cd "Web fetch mcp bridge"
   cargo build --release
   ```
   The compiled binary is output to `target\release\webfetch-mcp-bridge.exe`.

---

## Configuration & Usage

On startup, the app loads `bridge_config.json` from the working directory if present, or initializes defaults (`127.0.0.1:6969`, `ts_window_secs: 120`, `dark_mode: true`, `minimize_to_tray_on_close: true`).

* **Start & Save:** Set your `Allowed Domain (Host)`, `HMAC-SHA256 Secret`, allowed/staging paths, and backend URLs/tokens in the GUI, click **Save Config** to write `bridge_config.json`, and click **Start Bridge**.
* **Output Format (`f` query param):** All bridge endpoints return `text/plain; charset=utf-8` with `Cache-Control: no-store` by default, or HTML-escaped content inside `<pre>...</pre>` (`text/html; charset=utf-8`) when `f=h` or `f=html` is passed.
* **Clock Synchronization:** Keep client and host clocks synchronized within `ts_window_secs` (default `120` seconds) so signed requests do not fail with `401 Unauthorized: timestamp expired`.

---

## Exposing Over HTTPS via Cloudflare Tunnel

To reach the local `127.0.0.1:6969` server over HTTPS without opening local firewall ports:

1. Set **Allowed Domain (Host)** in the GUI to your tunnel hostname (for example, `bridge.yourdomain.com`) and start the bridge.
2. Route your tunnel hostname to `http://127.0.0.1:6969` while preserving the `Host` header and all query parameters (`ts`, `sig`, and endpoint parameters).

Example `cloudflared` `config.yml`:

```yaml
tunnel: <YOUR-TUNNEL-ID>
credentials-file: C:\Users\<YourUser>\.cloudflared\<YOUR-TUNNEL-ID>.json

ingress:
  - hostname: bridge.yourdomain.com
    service: http://127.0.0.1:6969
    originRequest:
      httpHostHeader: bridge.yourdomain.com
  - service: http_status:404
```