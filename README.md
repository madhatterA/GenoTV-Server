# GenoMeta

<img src="branding/official_logo.png" width="120" alt="GenoTV Server logo">

GenoMeta is a Go metadata gateway for a movie and TV application. It serves cached TMDB responses, fetches title details on demand, exposes ratings from a locally imported catalog, and offers PostgreSQL-backed search and catalogue routes. Meilisearch is optional at startup; when configured, the service requires a loopback URL and a search-only API key.

## Local monitoring capture

HTTP request counters, response bytes, status classes, and latency histograms can be persisted for local evaluation by setting `MONITOR_METRICS_ENABLED=true`. It defaults to off. Capture uses fixed route groups and does not store URLs, query strings, client identifiers, or request bodies. It writes minute aggregates, hourly rollups, and daily usage into local PostgreSQL tables. This flag does not register a dashboard or metrics HTTP endpoint.

## Local cutover probe

The loopback-only probe checks `/healthz`, caller-selected route statuses, and the current admin/metrics boundaries. It does not follow redirects, use proxy environment settings, send credentials, or connect to non-loopback hosts. Run from this directory after starting the local GenoMeta service:

```sh
python3 ops_probe.py --base-url http://127.0.0.1:8080 --admin-state disabled --route /api/collection/1=501
```

The default health expectation is 200. To rehearse the database-unavailable check after stopping the local database, run `python3 ops_probe.py --health-status 503`. Set `--admin-state enabled` only when testing a service configured with the local admin prerequisites below; the probe expects `/admin` and `/admin/api/captcha` to return 200 and an unauthenticated `/admin/api/session` request to return 401. When `--admin-state disabled`, `/admin`, `/admin/api/captcha`, `/admin/api/session`, and `/metrics` are expected to return 404. In either state `/metrics` is expected to return 404. `MONITOR_METRICS_ENABLED` turns local database capture on or off; it does not expose a metrics HTTP route.

Production rollout checklist (deferred; no external monitor or dashboard was configured here):

1. After an approved deployment, verify `https://meta.genotv.net/healthz` and `https://direct.genotv.net/healthz` return 200 over TLS.
2. Choose the monitoring provider and recipient, then configure a 5-minute HTTPS check with a bounded timeout and failure threshold for both hosts.
3. Send a test alert and verify recovery notification delivery to the intended recipient.
4. Review request and 429/5xx rates from Caddy and local metrics before changing per-route rate limits; record the measured window and rollback values.
5. Keep `ADMIN_DASHBOARD_ENABLED=false` in production until the HTTPS-only Caddy reverse proxy route, origin, auth credentials, CAPTCHA secret, and login/session checks are verified.

## Admin authentication and monitoring dashboard

Admin UI and API routes are absent unless `ADMIN_DASHBOARD_ENABLED=true` and PostgreSQL, `ADMIN_USERNAME`, an Argon2id PHC `ADMIN_PASSWORD_HASH`, a 32-byte hex `ADMIN_CAPTCHA_HMAC_SECRET`, and an HTTPS `ADMIN_ORIGIN` are configured. Generate the password hash with `genometa hash-password`; the command reads from the terminal without echoing the password. When enabled, the service embeds the dark-mode UI (`GET /admin` and `/admin/assets/*`), exposes `GET /admin/api/captcha`, `POST /admin/api/login`, session management routes (`/admin/api/session`, `/admin/api/sessions*`, `/admin/api/logout`), protected metrics/history/usage/diagnostics endpoints, and a 1-second SSE stream (`/admin/api/stream`). Login checks the per-IP limit, exact Origin, signed ALTCHA challenge and replay cache before constant-time username comparison and Argon2id verification. Sessions store only a SHA-256 token hash in PostgreSQL and use Secure, HttpOnly, SameSite=Strict `__Host-` cookies with 12-hour idle and 24-hour absolute expiry.

Production Caddy TLS host configuration for the admin route remains an operator deployment step; keep `ADMIN_DASHBOARD_ENABLED=false` until the HTTPS reverse proxy has been configured and verified.

## Data and attribution

This repository contains server code and database schemas only. No copyrighted movie metadata, ratings datasets, or images are included. Tests use synthetic records and local HTTP fakes.

This product uses the TMDB API but is not endorsed or certified by TMDB. See the [TMDB logo and attribution guidance](https://www.themoviedb.org/about/logos-attribution).

## Architecture

- PostgreSQL stores the response cache, hit counts, quota ledger, deferred enrichment queue, and the separately imported title/rating catalog.
- TMDB requests use a singleflight cache-miss path, a foreground rate lane, and a slower background refresh lane. Stored not-found responses expire after 24 hours.
- OMDb enrichment is best effort. PostgreSQL atomically reserves daily live and backfill quotas, keeps a 50-call safety buffer, and allows late-night backfill to borrow unused live capacity while preserving a 100-call live floor.
- Deferred OMDb misses are retried by the existing 10-minute worker. TMDB artwork is streamed through the image route; this service does not keep poster files.

The catalog schema and its bulk import are intentionally not included. A full service instance needs an operator-provided catalog and credentials. Do not add production exports, provider responses, or images to this repository.

## Contributor quickstart

The test suite uses synthetic PostgreSQL records and local fake HTTP servers. It does not call TMDB or OMDb and does not need API keys. Go 1.26 and PostgreSQL 16 or 17 server binaries (`initdb`, `pg_ctl`) are required by the Go integration tests, and Python 3 with Node.js is required for the probe and embedded dashboard JS unit tests.

```sh
go test ./...
go vet ./...
go build -o /dev/null .
python3 -m unittest discover -v -s . -p 'test_*.py'
```

The tests start throwaway local PostgreSQL instances. They do not use `DATABASE_URL` or the production catalog.

## Local service configuration

Copy `.env.example` to `.env` and supply your own TMDB and OMDb credentials before running a service instance. Keep `SEED=off` unless you deliberately opt into population. Search can be disabled by leaving `MEILI_URL` unset; if enabled, configure a loopback Meilisearch address and a search-only key. Never use the Meilisearch master key as the application search key.

```sh
set -a
. ./.env
set +a
go run .
```

The service expects an operator-provided catalog before search and ratings routes can serve full results. The included migrations create only GenoMeta's operational tables; they do not create or populate the imported catalog.

## Clean-room export

Do not copy this working tree's Git history or production operations files into a public repository. The local export helper copies an explicit source allowlist, checks file types and sizes, runs Gitleaks and TruffleHog without echoing scanner output, checks for common machine fingerprints, and initializes a fresh local Git repository without a remote.

The export helper intentionally refuses to run until an owner-approved `LICENSE` file exists, `OSS_LICENSE` matches it, and all three local audit tools (`gitleaks`, `trufflehog`, and `rg`) are installed. After the license decision and audit setup:

Run `OSS_LICENSE=<owner-approved-SPDX-identifier> ./scripts/oss_export.sh /tmp/genometa-clean-export` only after the owner has chosen the license and added the corresponding `LICENSE` file.

This only creates a local staging repository. Fingerprint checks for owner-held credential prefixes, repository identity, GitHub security settings, and publication approval remain manual gates. No remote is configured by the helper.
