---
name: webfetch-mcp-bridge-v2
description: operate and maintain the webfetch-mcp bridge v2, including adding http or https mcp endpoints, authenticating with bearer tokens, discovering tools, generating signed bridge requests, invoking discovered mcp tools through the /run endpoint, and updating the rust eframe/egui and axum/tokio implementation. use when copilot must call a configured mcp tool through this bridge or modify the bridge project.
---
# WebFetch-MCP Bridge v2

Use the bridge as a signed HTTP gateway to configured Streamable HTTP MCP servers.

## Invoke a tool

1. Identify the configured server alias and discovered tool name.
2. Build JSON arguments that satisfy the tool's stored `inputSchema`.
3. URL-encode the JSON as the `p` query parameter.
4. Use `t=m`, `a=<server-alias>`, and `tool=<tool-name>`.
5. Add a Unix timestamp as `ts`.
6. Sign the canonical request exactly as documented in [references/bridge-api.md](references/bridge-api.md).
7. Send one GET request to `/run` and return the bridge response.

Never expose the HMAC secret, bearer token, or generated signature in explanatory output. Do not invent server aliases, tool names, or schemas. If discovery data is absent, instruct the user to select **Discover Tools** in the bridge first.

## Maintain the application

- Inspect the current `src/main.rs`, `Cargo.toml`, `build.rs`, and configuration before editing.
- Preserve port `6969`, HMAC-SHA256 validation, `/stage`, `/commit`, `/status`, safe relative-path enforcement, and tray behavior unless explicitly requested otherwise.
- Keep MCP endpoints generic. Do not add built-in Omnisearch, PoshMCP, or hardcoded tool names.
- Support both `http://` and `https://` endpoints through `reqwest`.
- Discover tools through `initialize`, `notifications/initialized`, and paginated `tools/list`.
- Keep bearer credentials in configuration and send them only to the associated MCP endpoint.
- Run `cargo fmt` and `cargo check` after Rust changes.

## Branding

Use `Assets/app_icon_v2.png` for the egui viewport and header. Use `Assets/app_icon_v2.ico` through `winres` for the Windows executable. Preserve the `#39c5bb` chatbox, signal-wave, and MCP-ribbon identity.
