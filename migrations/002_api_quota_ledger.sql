CREATE TABLE IF NOT EXISTS api_quota_ledger (
  provider           text NOT NULL,
  quota_date         date NOT NULL,
  live_used          integer NOT NULL DEFAULT 0 CHECK (live_used >= 0),
  backfill_used      integer NOT NULL DEFAULT 0 CHECK (backfill_used >= 0),
  circuit_open_until timestamptz,
  updated_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (provider, quota_date)
);

CREATE TABLE IF NOT EXISTS upstream_negative_cache (
  provider    text NOT NULL,
  external_id text NOT NULL,
  reason      text NOT NULL,
  expires_at  timestamptz NOT NULL,
  PRIMARY KEY (provider, external_id)
);
CREATE INDEX IF NOT EXISTS idx_upstream_negative_cache_expiry
  ON upstream_negative_cache (expires_at);

CREATE TABLE IF NOT EXISTS ingestion_queue (
  id            bigserial PRIMARY KEY,
  provider      text NOT NULL,
  media_type    varchar(10) NOT NULL,
  external_id   text NOT NULL,
  priority      smallint NOT NULL DEFAULT 50,
  status        text NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'processing', 'done', 'failed')),
  attempts      smallint NOT NULL DEFAULT 0,
  next_retry_at timestamptz NOT NULL DEFAULT now(),
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (provider, media_type, external_id)
);
CREATE INDEX IF NOT EXISTS idx_ingestion_queue_pick
  ON ingestion_queue (provider, priority, next_retry_at, id)
  WHERE status = 'pending';
