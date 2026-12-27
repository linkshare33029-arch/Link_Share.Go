# Link-Share Telegram Bot (Go High-Performance Edition)

Go implementation of the Link-Share Telegram bot with MongoDB Atlas persistence, HTTP/2 connection pooling, RAM caching, and Render bandwidth optimization.

## Render deployment

This repository supports two valid Render deployment modes. Choose the mode that matches how you want to configure a new service.

### Option A — Leave both command fields empty (Docker runtime)

1. Create a new **Web Service** from this repository.
2. Select **Docker** as the runtime.
3. Leave **Dockerfile Path** as `./Dockerfile`.
4. Leave the **Build Command** and **Docker Command** fields empty.

Render builds the included multi-stage Dockerfile and starts the container using its `ENTRYPOINT`. The container compiles the Go application, includes CA certificates for Telegram and MongoDB TLS connections, runs as a non-root user, and listens on Render's injected `PORT` (defaulting to `10000` in the application).

### Option B — Supply explicit commands (native Go runtime)

1. Create a new **Web Service** from this repository.
2. Select **Go** as the runtime.
3. Set these commands:

   - **Build Command:** `go build -trimpath -ldflags="-s -w" -o link-share .`
   - **Start Command:** `./link-share`

The included `render.yaml` uses this native Go configuration. Native Go services should use explicit commands: Render's Blueprint specification requires a build command for non-Docker services and a start command for most services. Do not assume blank command fields are auto-detected for native Go services.

Both deployment modes use the same application code and environment variables. Do not combine Docker runtime with native Go build/start commands; Docker builds from the Dockerfile and starts from its ENTRYPOINT.

## Environment variables

- `BOT_TOKEN`: Telegram bot token.
- `OWNER_IDS`: comma-separated Telegram owner user IDs. The legacy `OWNER_ID` and numbered `OWNER_ID_2`, `OWNER_ID_3`, etc. forms are also accepted.
- `URI`: MongoDB Atlas SRV URI.
- `DB_NAME`: optional database name; defaults to `link_share`.
- `WEBHOOK_SECRET`: optional webhook secret; generated at startup if omitted.

## Performance and behavior

- **Webhook-only operation:** no long-polling fallback, periodic background polling, artificial keep-alive, or periodic outbound requests while idle. The service requires Render's `RENDER_EXTERNAL_URL`.
- **Bounded webhook processing:** 8 workers and a 128-update queue cap. Updates are acknowledged only after queue admission; a full queue returns `503` so Telegram can retry. Webhook bodies are capped at 256 KiB.
- **In-memory lookups:** active chats, Link Post configuration, Start configuration, and seen users are cached in RAM.
- **Invite links:** public chats receive single-use links (`member_limit: 1`); private chats receive approval-required links (`creates_join_request: true`). Links expire after 2 minutes. The bot does not revoke a link before Telegram's returned expiry time. It makes 3 retries at 30-second intervals after the initial attempt, persisting retry state in MongoDB.
- **Revoke failure reporting:** if all revoke attempts fail, the exact error, chat, and invite are reported to every owner. The database row is retained until all owner reports are delivered, then deleted.
- **Chat visibility changes:** public/private changes are synced passively from incoming chat updates and asynchronously when a deeplink is used.
- **Media preservation:** the bot reuses Telegram File IDs instead of downloading and re-uploading stored media.

## Render Blueprint

The included `render.yaml` is the native Go deployment profile for the existing `Link_Share.Go` service. It includes the Singapore region, health check endpoint, environment variable declarations, and CI-gated deploy behavior. The first Blueprint sync must be reviewed and approved in the Render Dashboard before Blueprint-managed settings take effect.

## CI checks

GitHub Actions verifies Go module consistency and formatting, runs the full test suite with race detection and shuffled order, benchmarks hot paths, enforces minimum coverage, and runs `go vet`.
