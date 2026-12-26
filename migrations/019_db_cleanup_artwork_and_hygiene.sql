-- Phase 03 (Phases D0-D6): Database audit journal, artwork rank/uniqueness,
-- queue hot-path indexes, lossless genre-to-tag normalizing trigger, search
-- projection columns, people enrichment columns, and catalog_drift_health view.
-- All statements are idempotent and transaction-safe for migrate().

CREATE SCHEMA IF NOT EXISTS catalog;

-- D0: Audit journal for database maintenance operations.
CREATE TABLE IF NOT EXISTS catalog.db_cleanup_audit (
  audit_id bigserial PRIMARY KEY,
  phase text NOT NULL,
  table_name text NOT NULL,
  action text NOT NULL,
  row_count bigint NOT NULL DEFAULT 0,
  details jsonb NOT NULL DEFAULT '{}'::jsonb,
  recorded_at timestamptz NOT NULL DEFAULT now()
);

-- D1: Partial hot-path indexes for queue pollers (eliminates seq-scan storms).
DO $$
BEGIN
  IF to_regclass('catalog.tmdb_authoritative_fetch_queue') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_fetch_queue_processing
      ON catalog.tmdb_authoritative_fetch_queue (lease_expires)
      WHERE status = 'processing';
  END IF;

  IF to_regclass('catalog.tmdb_authoritative_response_queue') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_response_queue_processing
      ON catalog.tmdb_authoritative_response_queue (created_at)
      WHERE status = 'processing';
  END IF;

  IF to_regclass('catalog.tmdb_identity_resolution_queue') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_identity_res_processing
      ON catalog.tmdb_identity_resolution_queue (lease_expires)
      WHERE status = 'processing';
  END IF;

  IF to_regclass('public.tmdb_catalogue_queue') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_catalogue_queue_processing
      ON public.tmdb_catalogue_queue (lease_expires)
      WHERE status = 'processing';
  END IF;
END $$;

-- D2: Artwork rank column, single-preferred uniqueness, and img.genotv.net guard.
DO $$
BEGIN
  IF to_regclass('catalog.settings') IS NOT NULL THEN
    UPDATE catalog.settings
    SET value = 'img.genotv.net'
    WHERE key = 'img_domain'
      AND (value IS NULL OR value !~ '^[a-z0-9.-]+\.[a-z]{2,}$' OR value ~ '[<>]');

    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conrelid = 'catalog.settings'::regclass
        AND conname = 'settings_img_domain_check'
    ) THEN
      ALTER TABLE catalog.settings
        ADD CONSTRAINT settings_img_domain_check
        CHECK (key <> 'img_domain' OR (value ~ '^[a-z0-9.-]+\.[a-z]{2,}$' AND value !~ '[<>]'));
    END IF;
  END IF;

  IF to_regclass('catalog.tmdb_artwork_paths') IS NOT NULL THEN
    ALTER TABLE catalog.tmdb_artwork_paths
      ADD COLUMN IF NOT EXISTS rank smallint NOT NULL DEFAULT 0;

    CREATE UNIQUE INDEX IF NOT EXISTS idx_artwork_one_preferred
      ON catalog.tmdb_artwork_paths (entity_kind, tmdb_id, season_number, episode_number, role)
      WHERE preferred = true;
  END IF;
END $$;

-- D3: Canonical Movie/TV genre taxonomy and lossless genre-to-tag migration map.
CREATE TABLE IF NOT EXISTS catalog.genre_taxonomy (
  kind text NOT NULL CHECK (kind IN ('movie', 'tv')),
  genre text NOT NULL,
  PRIMARY KEY (kind, genre)
);

CREATE TABLE IF NOT EXISTS catalog.genre_tag_migration_map (
  kind text NOT NULL CHECK (kind IN ('movie', 'tv')),
  raw_label text NOT NULL,
  canonical_genres text[] NOT NULL DEFAULT '{}',
  preserve_as_tag text,
  PRIMARY KEY (kind, raw_label)
);

INSERT INTO catalog.genre_taxonomy (kind, genre) VALUES
  ('movie', 'Action'),
  ('movie', 'Adventure'),
  ('movie', 'Animation'),
  ('movie', 'Comedy'),
  ('movie', 'Crime'),
  ('movie', 'Documentary'),
  ('movie', 'Drama'),
  ('movie', 'Family'),
  ('movie', 'Fantasy'),
  ('movie', 'History'),
  ('movie', 'Horror'),
  ('movie', 'Music'),
  ('movie', 'Mystery'),
  ('movie', 'Romance'),
  ('movie', 'Science Fiction'),
  ('movie', 'TV Movie'),
  ('movie', 'Thriller'),
  ('movie', 'War'),
  ('movie', 'Western'),
  ('tv', 'Action & Adventure'),
  ('tv', 'Animation'),
  ('tv', 'Comedy'),
  ('tv', 'Crime'),
  ('tv', 'Documentary'),
  ('tv', 'Drama'),
  ('tv', 'Family'),
  ('tv', 'Kids'),
  ('tv', 'Mystery'),
  ('tv', 'News'),
  ('tv', 'Reality'),
  ('tv', 'Sci-Fi & Fantasy'),
  ('tv', 'Soap'),
  ('tv', 'Talk'),
  ('tv', 'War & Politics'),
  ('tv', 'Western')
ON CONFLICT (kind, genre) DO NOTHING;

INSERT INTO catalog.genre_tag_migration_map (kind, raw_label, canonical_genres, preserve_as_tag) VALUES
  -- Canonical identities (movie)
  ('movie', 'Action', ARRAY['Action'], NULL),
  ('movie', 'Adventure', ARRAY['Adventure'], NULL),
  ('movie', 'Animation', ARRAY['Animation'], NULL),
  ('movie', 'Comedy', ARRAY['Comedy'], NULL),
  ('movie', 'Crime', ARRAY['Crime'], NULL),
  ('movie', 'Documentary', ARRAY['Documentary'], NULL),
  ('movie', 'Drama', ARRAY['Drama'], NULL),
  ('movie', 'Family', ARRAY['Family'], NULL),
  ('movie', 'Fantasy', ARRAY['Fantasy'], NULL),
  ('movie', 'History', ARRAY['History'], NULL),
  ('movie', 'Horror', ARRAY['Horror'], NULL),
  ('movie', 'Music', ARRAY['Music'], NULL),
  ('movie', 'Mystery', ARRAY['Mystery'], NULL),
  ('movie', 'Romance', ARRAY['Romance'], NULL),
  ('movie', 'Science Fiction', ARRAY['Science Fiction'], NULL),
  ('movie', 'TV Movie', ARRAY['TV Movie'], NULL),
  ('movie', 'Thriller', ARRAY['Thriller'], NULL),
  ('movie', 'War', ARRAY['War'], NULL),
  ('movie', 'Western', ARRAY['Western'], NULL),
  -- Non-canonical / legacy movie labels (losslessly preserved in tags)
  ('movie', 'Sci-Fi', ARRAY['Science Fiction'], 'Sci-Fi'),
  ('movie', 'Sci-Fi & Fantasy', ARRAY['Science Fiction', 'Fantasy'], 'Sci-Fi & Fantasy'),
  ('movie', 'Action & Adventure', ARRAY['Action', 'Adventure'], 'Action & Adventure'),
  ('movie', 'War & Politics', ARRAY['War'], 'War & Politics'),
  ('movie', 'Short', '{}', 'Short'),
  ('movie', 'Biography', ARRAY['History'], 'Biography'),
  ('movie', 'Sport', '{}', 'Sport'),
  ('movie', 'Musical', ARRAY['Music'], 'Musical'),
  ('movie', 'Film-Noir', ARRAY['Crime', 'Mystery'], 'Film-Noir'),
  ('movie', 'Game-Show', '{}', 'Game-Show'),
  ('movie', 'Reality-TV', ARRAY['Documentary'], 'Reality-TV'),
  ('movie', 'Reality', ARRAY['Documentary'], 'Reality'),
  ('movie', 'Talk-Show', '{}', 'Talk-Show'),
  ('movie', 'Talk', '{}', 'Talk'),
  ('movie', 'News', ARRAY['Documentary'], 'News'),
  ('movie', 'Adult', '{}', 'Adult'),
  ('movie', 'Kids', ARRAY['Family'], 'Kids'),
  ('movie', 'Soap', ARRAY['Drama'], 'Soap'),
  -- Canonical identities (tv)
  ('tv', 'Action & Adventure', ARRAY['Action & Adventure'], NULL),
  ('tv', 'Animation', ARRAY['Animation'], NULL),
  ('tv', 'Comedy', ARRAY['Comedy'], NULL),
  ('tv', 'Crime', ARRAY['Crime'], NULL),
  ('tv', 'Documentary', ARRAY['Documentary'], NULL),
  ('tv', 'Drama', ARRAY['Drama'], NULL),
  ('tv', 'Family', ARRAY['Family'], NULL),
  ('tv', 'Kids', ARRAY['Kids'], NULL),
  ('tv', 'Mystery', ARRAY['Mystery'], NULL),
  ('tv', 'News', ARRAY['News'], NULL),
  ('tv', 'Reality', ARRAY['Reality'], NULL),
  ('tv', 'Sci-Fi & Fantasy', ARRAY['Sci-Fi & Fantasy'], NULL),
  ('tv', 'Soap', ARRAY['Soap'], NULL),
  ('tv', 'Talk', ARRAY['Talk'], NULL),
  ('tv', 'War & Politics', ARRAY['War & Politics'], NULL),
  ('tv', 'Western', ARRAY['Western'], NULL),
  -- Non-canonical / legacy TV labels (losslessly preserved in tags)
  ('tv', 'Action', ARRAY['Action & Adventure'], 'Action'),
  ('tv', 'Adventure', ARRAY['Action & Adventure'], 'Adventure'),
  ('tv', 'Sci-Fi', ARRAY['Sci-Fi & Fantasy'], 'Sci-Fi'),
  ('tv', 'Science Fiction', ARRAY['Sci-Fi & Fantasy'], 'Science Fiction'),
  ('tv', 'Fantasy', ARRAY['Sci-Fi & Fantasy'], 'Fantasy'),
  ('tv', 'War', ARRAY['War & Politics'], 'War'),
  ('tv', 'Reality-TV', ARRAY['Reality'], 'Reality-TV'),
  ('tv', 'Talk-Show', ARRAY['Talk'], 'Talk-Show'),
  ('tv', 'Game-Show', ARRAY['Reality'], 'Game-Show'),
  ('tv', 'Short', '{}', 'Short'),
  ('tv', 'Biography', ARRAY['Documentary'], 'Biography'),
  ('tv', 'Sport', '{}', 'Sport'),
  ('tv', 'Musical', '{}', 'Musical'),
  ('tv', 'Music', '{}', 'Music'),
  ('tv', 'History', ARRAY['Documentary'], 'History'),
  ('tv', 'Horror', ARRAY['Mystery'], 'Horror'),
  ('tv', 'Thriller', ARRAY['Drama'], 'Thriller'),
  ('tv', 'Romance', ARRAY['Drama'], 'Romance'),
  ('tv', 'Film-Noir', ARRAY['Crime', 'Mystery'], 'Film-Noir'),
  ('tv', 'Adult', '{}', 'Adult')
ON CONFLICT (kind, raw_label) DO NOTHING;

-- Helper to decode common HTML entities and collapse whitespace.
CREATE OR REPLACE FUNCTION catalog.clean_display_text(raw text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  v text;
BEGIN
  IF raw IS NULL THEN
    RETURN NULL;
  END IF;
  v := replace(raw, '&amp;', '&');
  v := replace(v, '&#39;', '''');
  v := replace(v, '&#x27;', '''');
  v := replace(v, '&quot;', '"');
  v := replace(v, '&lt;', '<');
  v := replace(v, '&gt;', '>');
  v := btrim(regexp_replace(v, '[[:space:]]+', ' ', 'g'));
  IF v = '' THEN
    RETURN NULL;
  END IF;
  RETURN v;
END;
$$;

-- Non-rejecting BEFORE INSERT OR UPDATE normalizing trigger for catalog.titles.
CREATE OR REPLACE FUNCTION catalog.normalize_title_before_write() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  cleaned_overview text;
  merged_tags text[];
  mapped_genres text[];
  raw_g text;
  canon_arr text[];
BEGIN
  -- Normalize title & overview text without rejecting raw TMDB payloads.
  IF NEW.title IS NOT NULL THEN
    NEW.title := COALESCE(catalog.clean_display_text(NEW.title), btrim(NEW.title));
  END IF;

  cleaned_overview := catalog.clean_display_text(NEW.overview);
  IF cleaned_overview IS NOT NULL AND lower(cleaned_overview) IN (
    'n/a', 'tbd', 'tba', 'none', 'plot unknown.', 'plot unknown',
    'no overview found.', 'no overview', 'add a plot'
  ) THEN
    cleaned_overview := NULL;
  END IF;
  NEW.overview := cleaned_overview;

  IF NEW.tagline IS NOT NULL AND btrim(NEW.tagline) = '' THEN
    NEW.tagline := NULL;
  END IF;
  IF NEW.homepage IS NOT NULL AND btrim(NEW.homepage) = '' THEN
    NEW.homepage := NULL;
  END IF;

  -- Auto-NULL bogus zeros from raw TMDB responses.
  IF COALESCE(NEW.tmdb_votes, 0) = 0 AND NEW.tmdb_rating = 0 THEN
    NEW.tmdb_rating := NULL;
  END IF;
  IF NEW.runtime IS NOT NULL AND NEW.runtime <= 0 THEN
    NEW.runtime := NULL;
  END IF;
  IF NEW.budget IS NOT NULL AND NEW.budget <= 0 THEN
    NEW.budget := NULL;
  END IF;
  IF NEW.revenue IS NOT NULL AND NEW.revenue <= 0 THEN
    NEW.revenue := NULL;
  END IF;

  NEW.adult := COALESCE(NEW.adult, false);
  NEW.softcore := COALESCE(NEW.softcore, false);
  NEW.is_video := COALESCE(NEW.is_video, false);
  NEW.is_shadow_duplicate := COALESCE(NEW.is_shadow_duplicate, false);

  IF NEW.release_date IS NOT NULL THEN
    NEW.year := EXTRACT(YEAR FROM NEW.release_date)::smallint;
  END IF;

  -- Step 1 (Lossless): preserve all trimmed non-empty tags, raw genres, and keywords into tags first.
  SELECT COALESCE(array_agg(val ORDER BY first_ord), '{}'::text[])
  INTO merged_tags
  FROM (
    SELECT val, min(ord) AS first_ord
    FROM (
      SELECT btrim(elem) AS val, ord
      FROM unnest(
        COALESCE(NEW.tags, '{}'::text[])
        || COALESCE(NEW.genres, '{}'::text[])
        || COALESCE(NEW.keywords, '{}'::text[])
      ) WITH ORDINALITY AS u(elem, ord)
      WHERE elem IS NOT NULL AND btrim(elem) <> ''
    ) cleaned
    GROUP BY val
  ) dedup;
  NEW.tags := COALESCE(merged_tags, '{}'::text[]);

  IF 'Adult' = ANY(NEW.tags) THEN
    NEW.adult := true;
  END IF;

  -- Step 2: canonicalize major genres for NEW.kind without losing granular labels.
  mapped_genres := '{}'::text[];
  IF NEW.genres IS NOT NULL AND cardinality(NEW.genres) > 0 THEN
    FOREACH raw_g IN ARRAY NEW.genres LOOP
      raw_g := btrim(raw_g);
      IF raw_g IS NULL OR raw_g = '' THEN
        CONTINUE;
      END IF;
      SELECT m.canonical_genres INTO canon_arr
      FROM catalog.genre_tag_migration_map m
      WHERE m.kind = NEW.kind AND lower(m.raw_label) = lower(raw_g)
      LIMIT 1;
      IF FOUND THEN
        mapped_genres := mapped_genres || COALESCE(canon_arr, '{}'::text[]);
      ELSE
        -- Keep only if already canonical in taxonomy.
        IF EXISTS (SELECT 1 FROM catalog.genre_taxonomy gt WHERE gt.kind = NEW.kind AND gt.genre = raw_g) THEN
          mapped_genres := array_append(mapped_genres, raw_g);
        END IF;
      END IF;
    END LOOP;
    SELECT COALESCE(array_agg(val ORDER BY first_ord), '{}'::text[])
    INTO mapped_genres
    FROM (
      SELECT val, min(ord) AS first_ord
      FROM unnest(mapped_genres) WITH ORDINALITY AS u(val, ord)
      WHERE val IS NOT NULL AND val <> ''
      GROUP BY val
    ) dedup_g;
  END IF;
  NEW.genres := COALESCE(mapped_genres, '{}'::text[]);

  RETURN NEW;
END;
$$;

-- Attach hygiene columns, schedule index, and normalizing trigger when full catalog.titles schema is present.
DO $$
DECLARE
  has_full_titles boolean;
BEGIN
  IF to_regclass('catalog.titles') IS NULL THEN
    RETURN;
  END IF;

  ALTER TABLE catalog.titles
    ADD COLUMN IF NOT EXISTS tags text[] NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS is_video boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS content_class text NOT NULL DEFAULT 'feature_film',
    ADD COLUMN IF NOT EXISTS softcore boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS is_shadow_duplicate boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS projected_sha256 text,
    ADD COLUMN IF NOT EXISTS projection_version integer NOT NULL DEFAULT 1;

  SELECT (
    SELECT count(*) FROM information_schema.columns
    WHERE table_schema = 'catalog' AND table_name = 'titles'
      AND column_name IN (
        'title', 'overview', 'tagline', 'homepage', 'tmdb_votes', 'tmdb_rating',
        'runtime', 'budget', 'revenue', 'adult', 'release_date', 'year', 'genres', 'keywords', 'tvdb_id', 'tmdb_api_fetched_at'
      )
  ) = 16 INTO has_full_titles;

  IF has_full_titles THEN
    UPDATE catalog.titles SET adult = false WHERE adult IS NULL;
    ALTER TABLE catalog.titles ALTER COLUMN adult SET DEFAULT false;

    CREATE INDEX IF NOT EXISTS idx_titles_catalogue_schedule
      ON catalog.titles (
        (CASE WHEN imdb_id IS NULL THEN 10 WHEN kind = 'tv' AND tvdb_id IS NULL THEN 25 ELSE 50 END),
        popularity DESC NULLS LAST,
        kind,
        tmdb_id
      )
      WHERE tmdb_api_fetched_at IS NULL;

    DROP TRIGGER IF EXISTS trg_titles_normalize_before_write ON catalog.titles;
    CREATE TRIGGER trg_titles_normalize_before_write
      BEFORE INSERT OR UPDATE ON catalog.titles
      FOR EACH ROW
      EXECUTE FUNCTION catalog.normalize_title_before_write();
  END IF;
END $$;

-- D4 & D6: Ensure media_search_catalog projection columns and hot-path indexes exist.
DO $$
DECLARE
  has_hot_cols boolean;
  has_norm_cols boolean;
BEGIN
  IF to_regclass('public.media_search_catalog') IS NULL THEN
    RETURN;
  END IF;

  ALTER TABLE public.media_search_catalog
    ADD COLUMN IF NOT EXISTS backdrop_path text,
    ADD COLUMN IF NOT EXISTS artwork_reuse_count integer NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS tags text[] NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS is_video boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS content_class text NOT NULL DEFAULT 'feature_film',
    ADD COLUMN IF NOT EXISTS softcore boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS adult boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS status text,
    ADD COLUMN IF NOT EXISTS release_date date,
    ADD COLUMN IF NOT EXISTS runtime integer,
    ADD COLUMN IF NOT EXISTS tv_type text,
    ADD COLUMN IF NOT EXISTS origin_countries text[] NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS collection_id bigint,
    ADD COLUMN IF NOT EXISTS collection_name text,
    ADD COLUMN IF NOT EXISTS discover_score real NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS consensus_quality_score real,
    ADD COLUMN IF NOT EXISTS is_active boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS is_shadow_duplicate boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS projected_sha256 text,
    ADD COLUMN IF NOT EXISTS projection_version integer NOT NULL DEFAULT 1;

  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'media_search_catalog'
      AND column_name = 'is_released'
  ) THEN
    ALTER TABLE public.media_search_catalog
      ADD COLUMN is_released boolean
      GENERATED ALWAYS AS (status IN ('Released', 'Ended', 'Returning Series')) STORED;
  END IF;

  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'media_search_catalog'
      AND column_name = 'release_year'
  ) THEN
    CREATE INDEX IF NOT EXISTS idx_msc_collection_id
      ON public.media_search_catalog (collection_id, release_year ASC NULLS LAST, release_date ASC NULLS LAST, media_uid ASC)
      WHERE collection_id IS NOT NULL AND is_active AND NOT is_shadow_duplicate;
  END IF;

  SELECT (
    SELECT count(*) FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
      AND column_name IN ('in_hot_index', 'meili_synced_at', 'updated_at')
  ) = 3 INTO has_hot_cols;

  IF has_hot_cols THEN
    CREATE INDEX IF NOT EXISTS idx_msc_meili_dirty
      ON public.media_search_catalog (updated_at, media_uid)
      WHERE in_hot_index AND meili_synced_at IS DISTINCT FROM updated_at;
  END IF;

  SELECT (
    SELECT count(*) FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
      AND column_name IN ('original_title_norm', 'title_norm')
  ) = 2 INTO has_norm_cols;

  IF has_norm_cols THEN
    CREATE INDEX IF NOT EXISTS idx_msc_orig_prefix_partial
      ON public.media_search_catalog (original_title_norm text_pattern_ops)
      WHERE original_title_norm IS NOT NULL AND original_title_norm <> '' AND original_title_norm <> title_norm;
  END IF;
END $$;

-- D4: People search catalog IMDb-preserving enrichment columns.
DO $$
BEGIN
  IF to_regclass('public.people_search_catalog') IS NULL THEN
    RETURN;
  END IF;

  ALTER TABLE public.people_search_catalog
    ADD COLUMN IF NOT EXISTS tmdb_person_id bigint,
    ADD COLUMN IF NOT EXISTS profile_path text;

  CREATE UNIQUE INDEX IF NOT EXISTS idx_people_search_catalog_tmdb_person_id
    ON public.people_search_catalog (tmdb_person_id)
    WHERE tmdb_person_id IS NOT NULL;
END $$;

-- D6: Automated read-only drift & health telemetry view.
DO $$
DECLARE
  has_drift_prereqs boolean;
  has_people_table boolean;
  people_expr text;
BEGIN
  SELECT (
    to_regclass('catalog.titles') IS NOT NULL
    AND to_regclass('catalog.tmdb_artwork_paths') IS NOT NULL
    AND to_regclass('public.media_search_catalog') IS NOT NULL
    AND (
      SELECT count(*) FROM information_schema.columns
      WHERE table_schema = 'catalog' AND table_name = 'titles'
        AND column_name IN ('title', 'original_language', 'imdb_id', 'genres', 'tags', 'content_class', 'tmdb_votes', 'projected_sha256', 'release_date', 'last_air_date')
    ) = 10
    AND (
      SELECT count(*) FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
        AND column_name IN ('title', 'original_language', 'poster_path', 'backdrop_path', 'imdb_id', 'genres', 'tags', 'content_class', 'tmdb_votes', 'projected_sha256', 'in_hot_index', 'meili_synced_at', 'updated_at')
    ) = 13
  ) INTO has_drift_prereqs;

  IF NOT has_drift_prereqs THEN
    RETURN;
  END IF;

  SELECT (
    to_regclass('public.people_search_catalog') IS NOT NULL
    AND (
      SELECT count(*) FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'people_search_catalog'
        AND column_name IN ('in_hot_index', 'meili_synced_at', 'updated_at')
    ) = 3
  ) INTO has_people_table;
  IF has_people_table THEN
    people_expr := '(SELECT count(*) FROM public.people_search_catalog WHERE in_hot_index AND meili_synced_at IS DISTINCT FROM updated_at)';
  ELSE
    people_expr := '0::bigint';
  END IF;

  EXECUTE format($view$
    CREATE OR REPLACE VIEW public.catalog_drift_health AS
    SELECT
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE COALESCE(NULLIF(t.title, ''), NULLIF(t.original_title, ''), t.kind || ' ' || t.tmdb_id) IS DISTINCT FROM m.title) AS title_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE t.original_language IS DISTINCT FROM m.original_language) AS original_language_drift,
      (SELECT count(*) FROM catalog.tmdb_artwork_paths a
       JOIN public.media_search_catalog m ON m.media_type = a.entity_kind AND m.tmdb_id = a.tmdb_id
       WHERE a.entity_kind IN ('movie', 'tv') AND a.season_number = -1 AND a.episode_number = -1
         AND a.role = 'poster' AND a.preferred = true
         AND a.path IS DISTINCT FROM m.poster_path) AS poster_path_drift,
      (SELECT count(*) FROM catalog.tmdb_artwork_paths a
       JOIN public.media_search_catalog m ON m.media_type = a.entity_kind AND m.tmdb_id = a.tmdb_id
       WHERE a.entity_kind IN ('movie', 'tv') AND a.season_number = -1 AND a.episode_number = -1
         AND a.role = 'backdrop' AND a.preferred = true
         AND a.path IS DISTINCT FROM m.backdrop_path) AS backdrop_path_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE t.imdb_id IS DISTINCT FROM m.imdb_id) AS imdb_id_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE COALESCE(t.genres, '{}'::text[]) IS DISTINCT FROM COALESCE(m.genres, '{}'::text[])) AS genres_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE COALESCE(t.tags, '{}'::text[]) IS DISTINCT FROM COALESCE(m.tags, '{}'::text[])) AS tags_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE t.content_class IS DISTINCT FROM m.content_class) AS content_class_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE COALESCE(t.tmdb_votes, 0) IS DISTINCT FROM COALESCE(m.tmdb_votes, 0)) AS tmdb_votes_drift,
      (SELECT count(*) FROM catalog.titles t
       JOIN public.media_search_catalog m ON m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
       WHERE t.projected_sha256 IS DISTINCT FROM m.projected_sha256) AS unprojected_count,
      (SELECT count(*) FROM public.media_search_catalog
       WHERE in_hot_index AND meili_synced_at IS DISTINCT FROM updated_at) AS hot_unsynced_meili,
      (SELECT count(*) FROM public.media_search_catalog
       WHERE NOT in_hot_index AND meili_synced_at IS NOT NULL AND updated_at > meili_synced_at) AS hot_pending_meili_deletes,
      %s AS people_unsynced_meili,
      (SELECT count(*) FROM catalog.titles
       WHERE last_air_date IS NOT NULL AND release_date IS NOT NULL AND last_air_date < release_date) AS last_air_lt_release_anomalies,
      (SELECT count(*) FROM pg_stat_user_tables
       WHERE schemaname IN ('public', 'catalog') AND last_analyze IS NULL AND last_autoanalyze IS NULL) AS unanalyzed_tables,
      (SELECT count(*) FROM pg_index WHERE NOT indisvalid) AS invalid_indexes
  $view$, people_expr);
END $$;
