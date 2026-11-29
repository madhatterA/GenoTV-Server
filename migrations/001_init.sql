-- Plan 7.6. The serving cache; the imported catalog lives beside it in schema "catalog".
CREATE TABLE IF NOT EXISTS responses (
  key          text PRIMARY KEY,
  kind         text NOT NULL,
  tmdb_id      integer,
  status       smallint NOT NULL,
  body         bytea NOT NULL,
  etag         text NOT NULL,
  fetched_at   timestamptz NOT NULL,
  fresh_until  timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS responses_stale ON responses (fresh_until);
CREATE INDEX IF NOT EXISTS responses_title ON responses (kind, tmdb_id);

CREATE TABLE IF NOT EXISTS daily_hits (
  key  text NOT NULL,
  day  date NOT NULL,
  hits integer NOT NULL,
  PRIMARY KEY (key, day)
);

CREATE TABLE IF NOT EXISTS schema_version (
  version    integer PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);
