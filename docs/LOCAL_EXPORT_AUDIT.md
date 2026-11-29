# Local clean-room export audit

This folder was absent before export. It was created as a new repository from an explicit source/schema allowlist; the parent repository's Git directory and history were not copied.

## Included

- Go runtime source, `go.mod`, and `go.sum`.
- Service migrations `001` through `005`, including empty-only catalog schema.
- Sanitized PostgreSQL search migrations from phases 1 through 4.
- Meilisearch media/people settings templates and generic setup/schema/security docs.
- Generic ignore rules for credentials, runtime files, data dumps, images, logs, and build output.

## Excluded

- All `.env` files, credentials, database dumps, PostgreSQL data directories, catalog rows, bulk datasets, images, API snapshots, and runtime logs.
- Deployment/backup scripts, real service units, host-specific proxy/firewall configuration, and uploader/importer scripts.
- Upstream tests and fixtures containing real catalog identifiers/records.
- A license, remote, GitHub workflow, Kaggle URL, or third-party account configuration.

## Local checks

- Go package compile/build check: passed. The exported copy contains no Go test files; `go test ./...` therefore reported `[no test files]`.
- Isolated PostgreSQL migration smoke check: passed for top-level service migrations and the phase 1–4 search migration sequence. The test asserted that the search catalog remained empty.
- Manual inventory scan: passed for personal identifiers/paths, private IPv4 ranges, common credential markers, non-approved hostnames, forbidden data/runtime file extensions, and files above 250 KB.
- Gitleaks and TruffleHog executables were unavailable in the local environment; their scans were not run. This local audit is not publication clearance.
- Isolated service boot smoke: passed with temporary PostgreSQL, empty TMDB/OMDb credentials, seed disabled, admin/metrics disabled, and HTTP(S) egress routed to a closed loopback proxy. `/healthz` returned 200 and the disabled admin route returned 404. Temporary database files and the compiled binary were outside the repository and removed at exit.

## Publication hold

The owner has not selected a license. Keep this copy private and local. Do not publish or configure a remote until a license is chosen and the owner authorizes a separate publication review with independent secret/history scanners.
