-- Additive Phase 1 search catalog for the existing catalog.* source schema.
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;

CREATE OR REPLACE FUNCTION public.immutable_unaccent(input text)
RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT
AS $$ SELECT public.unaccent('public.unaccent', input) $$;

CREATE TABLE IF NOT EXISTS public.media_search_catalog (
  media_uid text PRIMARY KEY,
  media_type text NOT NULL CHECK (media_type IN ('movie','tv')),
  tmdb_id integer NOT NULL,
  imdb_id text,
  title text NOT NULL,
  original_title text,
  alt_titles text[] NOT NULL DEFAULT '{}',
  former_titles text[] NOT NULL DEFAULT '{}',
  director_names text[] NOT NULL DEFAULT '{}',
  top_cast_names text[] NOT NULL DEFAULT '{}',
  genres text[] NOT NULL DEFAULT '{}',
  original_language text,
  release_year smallint,
  poster_path text,
  imdb_rating real,
  imdb_votes integer NOT NULL DEFAULT 0,
  tmdb_rating real,
  tmdb_votes integer NOT NULL DEFAULT 0,
  tmdb_popularity real NOT NULL DEFAULT 0,
  tmdb_popularity_observed_at timestamptz,
  rt_score smallint,
  meta_score smallint,
  search_rank_score real NOT NULL DEFAULT 0,
  consensus_quality_score real,
  in_hot_index boolean NOT NULL DEFAULT false,
  hot_pinned boolean NOT NULL DEFAULT false,
  promotion_pending boolean NOT NULL DEFAULT false,
  local_click_count integer NOT NULL DEFAULT 0,
  last_clicked_at timestamptz,
  meili_synced_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  title_norm text NOT NULL,
  original_title_norm text NOT NULL DEFAULT '',
  trgm_title_text text NOT NULL,
  search_tsv tsvector NOT NULL,
  UNIQUE (media_type, tmdb_id)
);

-- One durable cursor makes each committed batch safe to retry after interruption.
CREATE TABLE IF NOT EXISTS public.media_search_backfill_state (
  source_name text PRIMARY KEY,
  cursor_kind text NOT NULL DEFAULT 'movie',
  cursor_tmdb_id integer NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO public.media_search_backfill_state(source_name)
VALUES ('catalog.titles') ON CONFLICT (source_name) DO NOTHING;
