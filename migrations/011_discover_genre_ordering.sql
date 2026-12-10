-- Search Phase 2: date each TMDB popularity observation so Discover's
-- Popularity sort ranks fresh (48h) interest ahead of stale observations and
-- missing/NULL values last, and index catalogue-wide Popularity and Rating
-- orderings served by PostgreSQL.
DO $$
BEGIN
  IF to_regclass('public.media_search_catalog') IS NULL THEN
    RETURN;
  END IF;

  IF (
    SELECT count(*) FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
      AND column_name IN ('tmdb_rating', 'tmdb_votes', 'tmdb_popularity')
  ) < 3 THEN
    RETURN;
  END IF;

  ALTER TABLE public.media_search_catalog
    ADD COLUMN IF NOT EXISTS tmdb_popularity_observed_at timestamptz;

  IF to_regclass('catalog.titles') IS NOT NULL AND EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'catalog' AND table_name = 'titles' AND column_name = 'tmdb_api_fetched_at'
  ) THEN
    UPDATE public.media_search_catalog m
    SET tmdb_popularity_observed_at = t.tmdb_api_fetched_at
    FROM catalog.titles t
    WHERE t.kind = m.media_type AND t.tmdb_id = m.tmdb_id
      AND t.popularity IS NOT NULL AND t.tmdb_api_fetched_at IS NOT NULL
      AND m.tmdb_popularity_observed_at IS DISTINCT FROM t.tmdb_api_fetched_at;
  END IF;

  -- Matches discoverSQLSort("top_rated"): stored TMDB vote_average descending,
  -- unrated/zero/NULL last, then TMDB vote count and stable typed ID.
  CREATE INDEX IF NOT EXISTS idx_msc_discover_tmdb_rating
    ON public.media_search_catalog (
      media_type,
      (NULLIF(GREATEST(tmdb_rating, 0::real), 0::real)) DESC NULLS LAST,
      tmdb_votes DESC,
      media_uid ASC
    );

  -- Matches Bucket 0 (fresh <= 48h) of discoverSQLSort("popular").
  CREATE INDEX IF NOT EXISTS idx_msc_discover_popularity_fresh
    ON public.media_search_catalog (media_type, tmdb_popularity DESC, media_uid ASC)
    WHERE tmdb_popularity_observed_at IS NOT NULL;

  -- Matches Bucket 1 (stale/undated) of discoverSQLSort("popular").
  CREATE INDEX IF NOT EXISTS idx_msc_discover_popularity
    ON public.media_search_catalog (media_type, tmdb_popularity DESC, media_uid ASC);

  -- Matches Bucket 2 (missing/NULL popularity) of discoverSQLSort("popular").
  CREATE INDEX IF NOT EXISTS idx_msc_discover_popularity_missing
    ON public.media_search_catalog (media_type, media_uid ASC)
    WHERE tmdb_popularity IS NULL OR (tmdb_popularity <= 0::real AND tmdb_popularity_observed_at IS NULL);
END $$;
