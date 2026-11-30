---
name: webfetch-mcp-bridge-v2
description: Build, brand, and maintain the WebFetch-MCP bridge (v2) Rust eframe/egui GUI and axum/tokio bridge server on port 6969 with unified #39c5bb chatbox-signal-MCP ribbon branding and Windows .exe icon embedding.
---

# WebFetch-MCP bridge (v2) Skill

Use this skill when working on WebFetch-MCP bridge (v2), including updating the eframe/egui desktop GUI, configuring the axum/tokio HTTP bridge server, embedding the unified #39c5bb application icon into the window and Windows .exe, or organizing v2 project files.

## When to Use

- Updating or reviewing src/main.rs, Cargo.toml, or build.rs for WebFetch-MCP bridge (v2).
- Wiring the window title-bar icon, header bar icon, or Windows executable (.exe) icon using Assets/app_icon_v2.png and Assets/app_icon_v2.ico.
- Maintaining default port 6969, dark-mode defaults, HMAC-SHA256 verification, staged chunking (/stage, /commit), job polling (/status), or MCP tool dispatch (/run).
- Packaging or organizing v2 deliverables and documentation in Google Drive.

## Standard Workflow

1. Inspect Current v2 State: Check existing v2 source code, manifest dependencies, and asset paths before proposing or writing edits.
2. Apply Unified Branding:
   - Ensure the icon represents the unified #39c5bb chatbox, signal waves, and folded MCP ribbon emblem with consistent stroke thickness.
   - Wire ViewportBuilder::with_icon and the UI header image in src/main.rs using Assets/app_icon_v2.png.
   - Configure build.rs with winres to embed Assets/app_icon_v2.ico on Windows targets.
3. Preserve Bridge & GUI Behavior: Keep default port 6969, dark mode enabled by default, and existing HMAC/path/staging safeguards intact unless requested otherwise.
4. Deliver & Document Clearly: Provide complete, copy-ready Rust/TOML/build code and clearly distinguish automated file creation from any manual Google Drive folder moves.

## Key Conventions & Constraints

| Area | v2 Convention |
| :--- | :--- |
| App Title | WebFetch-MCP bridge |
| Default Port & Theme | Port 6969; dark mode enabled by default |
| Icon Color & Motif | Unified #39c5bb chatbox + signal wave + MCP ribbon emblem |
| Icon Asset Paths | Assets/app_icon_v2.png (viewport & header) and Assets/app_icon_v2.ico (winres in build.rs) |
| Key Crates | eframe, egui, egui_extras, image, axum, tokio, reqwest, serde, serde_json, hmac, sha2, hex, subtle, uuid, and winres (build) |
