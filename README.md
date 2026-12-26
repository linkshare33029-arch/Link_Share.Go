# Link-Share Telegram Bot (Go High-Performance Edition)

100% feature-parity Go migration of the Link-Share Telegram Bot with MongoDB Atlas persistence, HTTP/2 connection pooling, RAM caching, and Render Free Tier bandwidth optimization.

## Render Settings

- **Runtime:** `Go`
- **Build Command:** `go mod tidy && go build -ldflags="-s -w" -o link-share .`
- **Start Command:** `./link-share`
- **Environment Variables** (100% identical to the Python version):
  - `BOT_TOKEN`: Telegram bot token
  - `OWNER_ID`: one numeric Telegram user ID (or comma-separated IDs)
  - `OWNER_IDS`: optional comma-separated list of additional owner IDs
  - `OWNER_ID_2`, `OWNER_ID_3`, etc.: optional numbered owner variables
  - `URI`: MongoDB Atlas SRV URI
  - `DB_NAME`: optional; defaults to `link_share`
  - `WEBHOOK_SECRET`: optional; auto-generated if omitted

## Performance & Behavior Highlights

- **Zero Idle Bandwidth (Render Free Tier Friendly):** No periodic background polling loops. Idle traffic is 0 bytes.
- **0 ms Deep-Link Lookup & User Tracking:** Active chats, Link Post config, Start config, and seen users are cached in RAM.
- **Exact Public vs Private Links (1-Use + Instant Join Revoke):**
  - Public chats receive normal single-use links (`member_limit: 1`).
  - Private chats receive approval-required join-request links (`creates_join_request: true`).
  - Both are revoked immediately as soon as 1 member joins (`chat_member`). If nobody joins, each invite expires after **2 minutes** and revocation starts at the exact expiry timestamp, with **3 retries at 30-second intervals** after the initial attempt. Retry count, next retry time, and the last error are persisted in MongoDB so a restart does not reset the retry budget. If all attempts fail, the owner receives the chat, invite, and exact error details.
  - Public <-> Private changes are automatically synced passively from incoming chat updates (0 API calls) and asynchronously on deeplink tap (30s cooldown, 0 ms hot-path delay) plus live error fallback.
- **Instant Webhook ACK:** Incoming webhook updates return `200 OK` immediately and run concurrently in goroutines over persistent HTTP/2 connections.

## Render deployment defaults

This repository is a native Go web service. The included `render.yaml` Blueprint matches the existing `Link_Share.Go` Render service so it can be adopted instead of creating a duplicate. After the first Blueprint sync is reviewed and approved, it configures deploys to wait for CI checks and enables the `/health` endpoint for Render health checks.

- Build: `go build -trimpath -ldflags="-s -w" -o link-share .`
- Start: `./link-share`

The existing Dashboard service also has explicit commands configured. If creating a service manually in the Dashboard, keep these commands or enter equivalent valid commands. Render's public documentation lists runtime-specific example commands but does not promise that blank command fields are auto-detected for every service; do not rely on both fields being blank unless the creation flow explicitly supplies defaults. Custom commands work when they build the binary at the path used by the start command.

Required environment variables: `BOT_TOKEN`, `OWNER_IDS` (comma-separated Telegram user IDs), and `URI`. `DB_NAME` is optional and defaults to `link_share`.

