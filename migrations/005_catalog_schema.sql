CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TABLE IF NOT EXISTS catalog.titles (
  kind text NOT NULL CHECK (kind IN ('movie','tv')),
  tmdb_id integer NOT NULL,
  imdb_id text CHECK (imdb_id ~ '^tt\d+$'),
  imdb_id_source text,
  imdb_verified boolean,
  tvdb_id integer,
  title text,
  original_title text,
  original_language text,
  overview text,
  tagline text,
  status text,
  type text,
  release_date date,
  last_air_date date,
  year smallint,
  runtime integer,
  number_of_seasons integer,
  number_of_episodes integer,
  in_production boolean,
  adult boolean,
  genres text[],
  keywords text[],
  production_companies text[],
  production_countries text[],
  origin_countries text[] NOT NULL DEFAULT '{}',
  spoken_languages text[],
  networks text[],
  created_by text[],
  directors text[],
  writers text[],
  cast_names text[],
  homepage text,
  budget bigint,
  revenue bigint,
  popularity real,
  tmdb_rating real,
  tmdb_votes integer,
  data_source text NOT NULL,
  data_as_of date NOT NULL,
  tmdb_api_fetched_at timestamptz,
  PRIMARY KEY (kind, tmdb_id)
);
CREATE INDEX IF NOT EXISTS catalog_titles_imdb ON catalog.titles(imdb_id);

CREATE TABLE IF NOT EXISTS catalog.ratings (
  imdb_id text PRIMARY KEY CHECK (imdb_id ~ '^tt\d+$'),
  imdb_rating real CHECK (imdb_rating BETWEEN 1 AND 10),
  imdb_votes integer,
  rt text CHECK (rt ~ '^(\d{1,3}%)?$'),
  rt_audience text CHECK (rt_audience ~ '^\d{1,3}%$'),
  metacritic text CHECK (metacritic ~ '^(\d{1,3}/100)?$'),
  rt_source text,
  rt_as_of date,
  metacritic_source text,
  metacritic_as_of date,
  rt_checked_at timestamptz,
  imdb_as_of date NOT NULL
);

CREATE TABLE IF NOT EXISTS catalog.episodes (
  imdb_id text PRIMARY KEY,
  series_imdb_id text NOT NULL,
  season integer,
  episode integer,
  title text,
  year smallint,
  runtime integer
);
CREATE INDEX IF NOT EXISTS catalog_episodes_series ON catalog.episodes(series_imdb_id, season, episode);

CREATE TABLE IF NOT EXISTS catalog.alt_titles (
  imdb_id text NOT NULL,
  ordering integer NOT NULL,
  title text NOT NULL,
  region text,
  language text,
  types text,
  is_original boolean,
  PRIMARY KEY (imdb_id, ordering)
);

CREATE TABLE IF NOT EXISTS catalog.image_links (
  kind text NOT NULL,
  tmdb_id integer NOT NULL,
  role text NOT NULL,
  source text NOT NULL,
  rank smallint NOT NULL DEFAULT 0,
  lang text,
  path text NOT NULL,
  checked_at timestamptz NOT NULL,
  PRIMARY KEY (kind, tmdb_id, role, source, rank)
);

CREATE TABLE IF NOT EXISTS catalog.credits (
  imdb_id text NOT NULL,
  ordering integer NOT NULL,
  person_id text NOT NULL,
  category text NOT NULL,
  job text,
  characters text[],
  PRIMARY KEY (imdb_id, ordering)
);
CREATE INDEX IF NOT EXISTS catalog_credits_person ON catalog.credits(person_id);

CREATE TABLE IF NOT EXISTS catalog.people (
  person_id text PRIMARY KEY,
  name text NOT NULL,
  birth_year smallint,
  death_year smallint,
  professions text[],
  known_for text[]
);
