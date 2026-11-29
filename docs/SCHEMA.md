# Database schema reference

All schemas are created empty. The files under `migrations/` are authoritative; no title, person, rating, artwork, or episode rows are included.

## Catalog tables (`migrations/005_catalog_schema.sql`)

- `catalog.titles`: `kind`, `tmdb_id`, `imdb_id`, `imdb_id_source`, `imdb_verified`, `tvdb_id`, `title`, `original_title`, `original_language`, `overview`, `tagline`, `status`, `type`, `release_date`, `last_air_date`, `year`, `runtime`, `number_of_seasons`, `number_of_episodes`, `in_production`, `adult`, `genres`, `keywords`, `production_companies`, `production_countries`, `origin_countries`, `spoken_languages`, `networks`, `created_by`, `directors`, `writers`, `cast_names`, `homepage`, `budget`, `revenue`, `popularity`, `tmdb_rating`, `tmdb_votes`, `data_source`, `data_as_of`, `tmdb_api_fetched_at`; primary key `(kind, tmdb_id)`.
- `catalog.ratings`: `imdb_id`, `imdb_rating`, `imdb_votes`, `rt`, `rt_audience`, `metacritic`, `rt_source`, `rt_as_of`, `metacritic_source`, `metacritic_as_of`, `rt_checked_at`, `imdb_as_of`; primary key `imdb_id`.
- `catalog.episodes`: `imdb_id`, `series_imdb_id`, `season`, `episode`, `title`, `year`, `runtime`; primary key `imdb_id`.
- `catalog.alt_titles`: `imdb_id`, `ordering`, `title`, `region`, `language`, `types`, `is_original`; primary key `(imdb_id, ordering)`.
- `catalog.image_links`: `kind`, `tmdb_id`, `role`, `source`, `rank`, `lang`, `path`, `checked_at`; primary key `(kind, tmdb_id, role, source, rank)`. Paths are metadata references only; image files are not stored here.
- `catalog.credits`: `imdb_id`, `ordering`, `person_id`, `category`, `job`, `characters`; primary key `(imdb_id, ordering)`.
- `catalog.people`: `person_id`, `name`, `birth_year`, `death_year`, `professions`, `known_for`; primary key `person_id`.

## Service tables (`migrations/001_init.sql` through `004_admin_auth.sql`)

- `responses`: cache key, resource kind, optional TMDB ID, HTTP status, compressed body, ETag, fetch time, and freshness deadline.
- `daily_hits`: request key, day, and hit count; primary key `(key, day)`.
- `schema_version`: migration version and applied time.
- `api_quota_ledger`: provider, UTC quota date, live/backfill reservations, circuit deadline, and update time; primary key `(provider, quota_date)`.
- `upstream_negative_cache`: provider, external ID, reason, and expiration; primary key `(provider, external_id)`.
- `ingestion_queue`: queue ID, provider, media type, external ID, priority, state, attempts, retry time, create/update times; unique `(provider, media_type, external_id)`.
- `monitor_metrics_1m` and `monitor_metrics_1h`: bucket start, low-cardinality route group, request/response-byte totals, HTTP status class totals, latency sum, and maximum latency; composite primary key `(bucket_start, route_group)`.
- `monitor_latency_1m` and `monitor_latency_1h`: bucket start, route group, latency upper bound, and sample count; composite primary key `(bucket_start, route_group, upper_bound_ms)`.
- `monitor_daily_usage`: UTC usage date, route group, request count, and response bytes; composite primary key `(usage_date, route_group)`.
- `admin_sessions`: SHA-256 token hash, username, client IP, user agent, creation/last-seen times, and expiry.
- `admin_audit_log`: event ID/type, optional username, client IP, user agent, bounded detail, and creation time.

## Search projection (`migrations/search/`)

- `public.media_search_catalog`: `media_uid`, `media_type`, TMDB/IMDb IDs, display and alternate title fields, director/cast names, genres, language, year, poster reference, IMDb/TMDB/RT/Metacritic scores and votes, rank and consensus scores, hot-index/pinning/promotion flags, click count/time, Meilisearch sync time, update time, normalized title fields, trigram text, and PostgreSQL search vector. Unique key `(media_type, tmdb_id)`.
- `public.media_search_backfill_state`: source name, cursor kind, cursor TMDB ID, and update time.
- `public.people_search_catalog`: person ID/name, alternate names, department, known-for titles, rank, hot-index state, Meilisearch sync time, and update time.
- `public.search_query_log` and `public.search_click_events`: pseudonymous search/click IDs, query/tier/latency/count fields, clicked media UID, token expiry, and timestamps. These tables are operational telemetry, not catalog imports.
- `public.phase4_people_projection_state`: singleton projection cursor time.
- `public.media_meili_sync_catalog` and `public.people_meili_sync_catalog` are views used by the index lifecycle.

Apply `migrations/search/phase-1/` after catalog import, then phase 2, phase 3, and phase 4 in filename order. Concurrent-index migrations must run outside an explicit transaction. The Go startup migrator applies only the numbered top-level files.
