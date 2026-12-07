CREATE SCHEMA IF NOT EXISTS catalog;

-- A bad read credential parks all provider work across service instances until
-- the configured credential changes; store only a one-way fingerprint.
CREATE TABLE IF NOT EXISTS tmdb_provider_auth_status (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  blocked boolean NOT NULL DEFAULT false,
  credential_fingerprint text NOT NULL DEFAULT '',
  status_code integer,
  blocked_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO tmdb_provider_auth_status(singleton) VALUES(true) ON CONFLICT(singleton) DO NOTHING;

-- Full provider documents are durable catalogue records, separate from the TTL HTTP cache.
CREATE TABLE IF NOT EXISTS catalog.tmdb_authoritative_records (
  entity_kind text NOT NULL CHECK (entity_kind IN ('movie','tv','season','episode','person','collection','company','network')),
  tmdb_id bigint NOT NULL CHECK (tmdb_id > 0),
  season_number integer NOT NULL DEFAULT -1 CHECK (season_number >= -1),
  episode_number integer NOT NULL DEFAULT -1 CHECK (episode_number >= -1),
  endpoint text NOT NULL CHECK (endpoint <> ''),
  locale text NOT NULL DEFAULT '',
  scope_key text NOT NULL DEFAULT '',
  fetched_at timestamptz NOT NULL,
  response_sha256 text NOT NULL CHECK (response_sha256 ~ '^[0-9a-f]{64}$'),
  response jsonb NOT NULL CHECK (jsonb_typeof(response) = 'object'),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key),
  CHECK ((entity_kind NOT IN ('season','episode')) OR season_number >= 0),
  CHECK ((entity_kind <> 'episode') OR episode_number >= 0),
  CHECK ((entity_kind <> 'season') OR episode_number = -1)
);
CREATE INDEX IF NOT EXISTS tmdb_authoritative_records_due
  ON catalog.tmdb_authoritative_records (entity_kind,fetched_at,tmdb_id);

-- Raw successful responses are handed off before live response filtering. This queue
-- is independent of the expiring HTTP cache and keeps the original fetch time.
CREATE TABLE IF NOT EXISTS catalog.tmdb_authoritative_response_queue (
  response_id bigserial PRIMARY KEY,
  entity_kind text NOT NULL,
  tmdb_id bigint NOT NULL,
  season_number integer NOT NULL DEFAULT -1,
  episode_number integer NOT NULL DEFAULT -1,
  endpoint text NOT NULL,
  locale text NOT NULL DEFAULT '',
  scope_key text NOT NULL DEFAULT '',
  fetched_at timestamptz NOT NULL,
  response jsonb NOT NULL CHECK (jsonb_typeof(response)='object'),
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','done','review')),
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at)
);
CREATE INDEX IF NOT EXISTS tmdb_authoritative_response_queue_due
  ON catalog.tmdb_authoritative_response_queue(status,response_id) WHERE status='pending';

CREATE TABLE IF NOT EXISTS catalog.tmdb_authoritative_fetch_queue (
  work_id bigserial PRIMARY KEY,
  entity_kind text NOT NULL CHECK (entity_kind IN ('season','episode','person')),
  tmdb_id bigint NOT NULL,
  season_number integer NOT NULL DEFAULT -1,
  episode_number integer NOT NULL DEFAULT -1,
  endpoint text NOT NULL,
  locale text NOT NULL DEFAULT '',
  scope_key text NOT NULL DEFAULT '',
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','done','review')),
  lease_token text,
  lease_expires timestamptz,
  due_at timestamptz NOT NULL DEFAULT now(),
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  UNIQUE(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key)
);
CREATE INDEX IF NOT EXISTS tmdb_authoritative_fetch_queue_due
  ON catalog.tmdb_authoritative_fetch_queue(due_at,work_id) WHERE status='pending';

-- One row per asserted field and scope; JSONB null means an authoritative explicit clear.
CREATE TABLE IF NOT EXISTS catalog.tmdb_authoritative_field_state (
  entity_kind text NOT NULL CHECK (entity_kind IN ('movie','tv')),
  tmdb_id bigint NOT NULL CHECK (tmdb_id > 0),
  field_name text NOT NULL,
  locale text NOT NULL DEFAULT '',
  scope_key text NOT NULL DEFAULT '',
  observed_at timestamptz NOT NULL,
  response_sha256 text NOT NULL CHECK (response_sha256 ~ '^[0-9a-f]{64}$'),
  value jsonb,
  PRIMARY KEY (entity_kind,tmdb_id,field_name,locale,scope_key)
);

CREATE TABLE IF NOT EXISTS catalog.tmdb_identity_claims (
  claim_id bigserial PRIMARY KEY,
  entity_kind text NOT NULL CHECK (entity_kind IN ('movie','tv')),
  tmdb_id bigint NOT NULL CHECK (tmdb_id>0),
  field_name text NOT NULL CHECK (field_name IN ('imdb_id','tvdb_id')),
  external_value text,
  fetched_at timestamptz NOT NULL,
  response_sha256 text NOT NULL CHECK (response_sha256 ~ '^[0-9a-f]{64}$'),
  disposition text NOT NULL CHECK (disposition IN ('applied','cleared','conflict','stale')),
  prior_value text,
  UNIQUE(entity_kind,tmdb_id,field_name,fetched_at,response_sha256)
);

CREATE TABLE IF NOT EXISTS catalog.tmdb_identity_resolution_queue (
  resolution_id bigserial PRIMARY KEY,
  imdb_id text NOT NULL CHECK (imdb_id ~ '^tt[0-9]{7,10}$'),
  claim_kind text NOT NULL CHECK (claim_kind IN ('movie','tv')),
  claim_tmdb_id bigint NOT NULL,
  owner_kind text NOT NULL CHECK (owner_kind IN ('movie','tv')),
  owner_tmdb_id bigint NOT NULL,
  fetched_at timestamptz NOT NULL,
  response_sha256 text NOT NULL,
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','done','unresolved','review')),
  lease_token text,
  lease_expires timestamptz,
  due_at timestamptz NOT NULL DEFAULT now(),
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  UNIQUE(imdb_id,claim_kind,claim_tmdb_id,owner_kind,owner_tmdb_id,fetched_at,response_sha256)
);
CREATE INDEX IF NOT EXISTS tmdb_identity_resolution_due
  ON catalog.tmdb_identity_resolution_queue(due_at,resolution_id) WHERE status='pending';

CREATE TABLE IF NOT EXISTS catalog.tmdb_authoritative_observations (
  observation_id bigserial PRIMARY KEY,
  entity_kind text NOT NULL,
  tmdb_id bigint NOT NULL,
  season_number integer NOT NULL DEFAULT -1,
  episode_number integer NOT NULL DEFAULT -1,
  endpoint text NOT NULL,
  locale text NOT NULL DEFAULT '',
  scope_key text NOT NULL DEFAULT '',
  fetched_at timestamptz NOT NULL,
  response_sha256 text NOT NULL CHECK (response_sha256 ~ '^[0-9a-f]{64}$'),
  outcome text NOT NULL CHECK (outcome IN ('changed','unchanged','stale','identity_conflict')),
  changed_fields text[] NOT NULL DEFAULT '{}',
  before_document jsonb,
  after_document jsonb NOT NULL,
  observed_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,response_sha256)
);

CREATE TABLE IF NOT EXISTS catalog.tmdb_artwork_paths (
  entity_kind text NOT NULL CHECK (entity_kind IN ('movie','tv','season','episode','person','collection','company','network')),
  tmdb_id bigint NOT NULL CHECK (tmdb_id > 0),
  season_number integer NOT NULL DEFAULT -1 CHECK (season_number >= -1),
  episode_number integer NOT NULL DEFAULT -1 CHECK (episode_number >= -1),
  role text NOT NULL CHECK (role IN ('poster','backdrop','logo','still','profile')),
  path text NOT NULL CHECK (path LIKE '/%' AND path NOT LIKE '//%' AND path !~ '[?#]' AND path !~* '^https?://' AND position('/../' in path)=0 AND position('/./' in path)=0),
  language text NOT NULL DEFAULT '',
  width integer CHECK (width IS NULL OR width >= 0),
  height integer CHECK (height IS NULL OR height >= 0),
  aspect_ratio double precision CHECK (aspect_ratio IS NULL OR aspect_ratio >= 0),
  vote_average double precision CHECK (vote_average IS NULL OR vote_average >= 0),
  vote_count integer CHECK (vote_count IS NULL OR vote_count >= 0),
  file_type text NOT NULL DEFAULT '',
  source_scope text NOT NULL,
  preferred boolean NOT NULL DEFAULT false,
  observed_at timestamptz NOT NULL,
  PRIMARY KEY (entity_kind,tmdb_id,season_number,episode_number,role,language,source_scope,path),
  CHECK ((entity_kind NOT IN ('season','episode')) OR season_number >= 0),
  CHECK ((entity_kind <> 'episode') OR episode_number >= 0),
  CHECK ((entity_kind <> 'season') OR episode_number = -1)
);
CREATE INDEX IF NOT EXISTS tmdb_artwork_paths_lookup
  ON catalog.tmdb_artwork_paths (entity_kind,tmdb_id,season_number,episode_number,role,preferred DESC,observed_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS tmdb_artwork_one_preferred_per_scope
  ON catalog.tmdb_artwork_paths (entity_kind,tmdb_id,season_number,episode_number,role,source_scope,language)
  WHERE preferred;
