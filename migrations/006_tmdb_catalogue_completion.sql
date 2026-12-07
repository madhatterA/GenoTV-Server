CREATE TABLE IF NOT EXISTS tmdb_http_attempt_windows (
  id bigserial PRIMARY KEY,
  attempted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS tmdb_http_attempts_recent ON tmdb_http_attempt_windows(attempted_at);
CREATE TABLE IF NOT EXISTS tmdb_provider_cooldown (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  cooldown_until timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO tmdb_provider_cooldown(singleton) VALUES(true) ON CONFLICT(singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS tmdb_catalogue_queue (
  media_type text NOT NULL CHECK (media_type IN ('movie','tv')),
  tmdb_id integer NOT NULL CHECK (tmdb_id > 0),
  priority smallint NOT NULL DEFAULT 50 CHECK (priority BETWEEN 0 AND 100),
  due_at timestamptz NOT NULL DEFAULT now(),
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','done','review')),
  lease_token text,
  lease_expires timestamptz,
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (media_type, tmdb_id)
);
CREATE INDEX IF NOT EXISTS tmdb_catalogue_queue_due
  ON tmdb_catalogue_queue (due_at, media_type, tmdb_id) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS tmdb_catalogue_observations (
  media_type text NOT NULL,
  tmdb_id integer NOT NULL,
  observed_at timestamptz NOT NULL DEFAULT now(),
  imdb_id text,
  tvdb_id integer,
  response_hash text NOT NULL,
  disposition text NOT NULL,
  before_image jsonb,
  after_image jsonb,
  PRIMARY KEY (media_type, tmdb_id, observed_at)
);

DO $$ BEGIN
  IF to_regnamespace('catalog') IS NOT NULL THEN
    EXECUTE 'CREATE TABLE IF NOT EXISTS catalog.reviewed_identity_rejections (
      kind text NOT NULL CHECK (kind IN (''movie'',''tv'')),
      tmdb_id integer NOT NULL CHECK (tmdb_id>0),
      rejected_imdb_id text NOT NULL CHECK (rejected_imdb_id ~ ''^tt[0-9]{7,10}$''),
      delta_id text NOT NULL, group_id text NOT NULL, reason text NOT NULL,
      PRIMARY KEY(kind,tmdb_id,rejected_imdb_id))';
  END IF;
END $$;
