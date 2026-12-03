CloudWin 11 — Complete Bundle (v2)
==================================

Included Files:
1. Dockerfile
   - Ready for Render Docker deployment on port 8000 with /app/data and /app/storage directories.
2. main.py
   - Full FastAPI + WebSocket backend with:
     * Account-level one-time Windows 11 install tracking (persisted by account, not device ID).
     * Automatic installation progress updates (`run_auto_install`) + manual progress hooks.
     * Automatic state backup & restore across Render container resets (`/state/export`, `/state/import`, and WebSocket `RESTORE_STATE`).
     * Mobile CPU/RAM -> PC equivalent specs mapping (Ryzen class + allocated RAM + FPS/resolution).
     * Lag-free input handling (inline PING/PONG, coalesced MOUSE_MOVE & JOYSTICK, bounded queue, token-bucket rate limit).
     * Built-in `/ui` endpoint serving `client_workspace.html` directly.
3. requirements.txt
   - fastapi, uvicorn[standard], orjson
4. client_workspace.html
   - Complete mobile/WebView workspace client with TeraBox login, automatic state backup/restore, requestAnimationFrame anti-lag loop, PC specs display, and YouTube / app launcher.
