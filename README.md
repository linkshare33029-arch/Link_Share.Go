# Link-Share Telegram Bot (Go High-Performance Edition)

100% feature-parity Go migration of the Link-Share Telegram Bot with MongoDB Atlas persistence, HTTP/2 connection pooling, RAM caching, and Render Free Tier bandwidth optimization.

## Render Settings

- **Runtime:** `Go`
- **Build Command:** `go build -trimpath -ldflags="-s -w" -o link-share .`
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

- **Zero Idle Bandwidth (Render Free Tier Friendly):** Webhook-only operation; no long-polling fallback, periodic background polling, or TCP keepalive probes. The application makes no periodic outbound requests while idle. The service requires Render's `RENDER_EXTERNAL_URL` and fails fast if it is missing.
- **In-Memory Deep-Link Lookup & User Tracking:** Active chats, Link Post config, Start config, and seen users are cached in RAM.
- **Public vs Private Links and Expiry:**
  - Public chats receive normal single-use links (`member_limit: 1`); private chats receive approval-required join-request links (`creates_join_request: true`).
  - Both receive a **2-minute lifetime**. The bot never manually revokes a link before Telegram's returned expiry timestamp. It then makes **3 retries at 30-second intervals** after the initial attempt. Retry count, next retry time, and the last error are persisted in MongoDB so a restart does not reset the retry budget.
  - If all revoke attempts fail, the exact error, chat, and invite are reported to every owner. The database row is retained until all owner reports are delivered, then deleted.
  - Public/private changes are automatically synced passively from incoming chat updates and asynchronously on deeplink tap.
- **Bounded Webhook Processing:** 8 workers and a 128-update queue cap memory use. Updates are acknowledged only after queue admission; when full, the service returns `503` so Telegram can retry. Webhook bodies are capped at 256 KiB.

## Render deployment defaults

This repository is a native Go web service. The included `render.yaml` Blueprint matches the existing `Link_Share.Go` Render service so it can be adopted instead of creating a duplicate. After the first Blueprint sync is reviewed and approved, it configures deploys to wait for CI checks and enables the `/health` endpoint for Render health checks.

- Build: `go build -trimpath -ldflags="-s -w" -o link-share .`
- Start: `./link-share`

The existing Dashboard service also has explicit commands configured. If creating a service manually in the Dashboard, keep these commands or enter equivalent valid commands. Render's public documentation lists runtime-specific example commands but does not promise that blank command fields are auto-detected for every service; do not rely on both fields being blank unless the creation flow explicitly supplies defaults. Custom commands work when they build the binary at the path used by the start command.

Required environment variables: `BOT_TOKEN`, `OWNER_IDS` (comma-separated Telegram user IDs), and `URI`. `DB_NAME` is optional and defaults to `link_share`.

