CREATE TABLE IF NOT EXISTS public.tmdb_authoritative_write_pilot_runs (
  run_id text PRIMARY KEY CHECK (run_id='genometa-tmdb-write-pilot-v1'),
  max_attempts smallint NOT NULL DEFAULT 10 CHECK (max_attempts BETWEEN 1 AND 10),
  max_details smallint NOT NULL DEFAULT 5 CHECK (max_details BETWEEN 1 AND 5),
  reserved_attempts smallint NOT NULL DEFAULT 0 CHECK (reserved_attempts BETWEEN 0 AND 10),
  selected_targets jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(selected_targets)='array'),
  status text NOT NULL DEFAULT 'prepared' CHECK (status IN ('prepared','running','complete','failed')),
  started_at timestamptz,
  finished_at timestamptz
);

CREATE TABLE IF NOT EXISTS public.tmdb_authoritative_write_pilot_calls (
  run_id text NOT NULL REFERENCES public.tmdb_authoritative_write_pilot_runs(run_id),
  attempt_no smallint NOT NULL CHECK (attempt_no BETWEEN 1 AND 10),
  entity_kind text NOT NULL CHECK (entity_kind IN ('movie','tv','season','episode','person')),
  tmdb_id bigint NOT NULL CHECK (tmdb_id>0),
  season_number integer NOT NULL DEFAULT -1,
  episode_number integer NOT NULL DEFAULT -1,
  endpoint text NOT NULL,
  http_status integer,
  disposition text NOT NULL CHECK (disposition IN ('reserved','written','confirmed','error')),
  response_sha256 text,
  fields_present jsonb NOT NULL DEFAULT '[]'::jsonb,
  fields_changed jsonb NOT NULL DEFAULT '[]'::jsonb,
  fields_confirmed jsonb NOT NULL DEFAULT '[]'::jsonb,
  saved_artwork_paths jsonb NOT NULL DEFAULT '{}'::jsonb,
  error_class text,
  reserved_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  PRIMARY KEY(run_id,attempt_no),
  CHECK ((entity_kind='season' AND season_number>=0 AND episode_number=-1) OR
         (entity_kind='episode' AND season_number>=0 AND episode_number>=0) OR
         (entity_kind IN ('movie','tv','person') AND season_number=-1 AND episode_number=-1))
);
