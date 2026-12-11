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
  - Both are revoked immediately as soon as 1 member joins (`chat_member`), and otherwise revoked **exact `expiry + 5 seconds`** after creation (with 3x retry + owner alert on failure).
  - Public <-> Private changes are automatically synced passively from incoming chat updates (0 API calls) and asynchronously on deeplink tap (30s cooldown, 0 ms hot-path delay) plus live error fallback.
- **Instant Webhook ACK:** Incoming webhook updates return `200 OK` immediately and run concurrently in goroutines over persistent HTTP/2 connections.
