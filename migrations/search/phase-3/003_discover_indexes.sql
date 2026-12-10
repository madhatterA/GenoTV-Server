-- Supports the default archive Discover order and its deterministic media UID
-- tie-break. Keep the descending score's default NULLS FIRST behavior aligned
-- with discoverSQLSort's ORDER BY search_rank_score DESC.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_rank_uid
  ON public.media_search_catalog(search_rank_score DESC, media_uid ASC);

-- Supports catalogue-wide TMDB vote_average.desc ("top_rated") ordering with
-- unrated/zero/NULL entries last, broken by tmdb_votes DESC then media_uid ASC.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_tmdb_rating
  ON public.media_search_catalog (
    media_type,
    (NULLIF(GREATEST(tmdb_rating, 0::real), 0::real)) DESC NULLS LAST,
    tmdb_votes DESC,
    media_uid ASC
  );

-- Supports fresh (<= 48h) TMDB popularity.desc ("popular") ordering.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_popularity_fresh
  ON public.media_search_catalog (media_type, tmdb_popularity DESC, media_uid ASC)
  WHERE tmdb_popularity_observed_at IS NOT NULL;

-- Supports stale/undated TMDB popularity.desc ("popular") ordering.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_popularity
  ON public.media_search_catalog (media_type, tmdb_popularity DESC, media_uid ASC);

-- Supports missing/NULL TMDB popularity entries ordered last by media_uid ASC.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_popularity_missing
  ON public.media_search_catalog (media_type, media_uid ASC)
  WHERE tmdb_popularity IS NULL OR (tmdb_popularity <= 0::real AND tmdb_popularity_observed_at IS NULL);

-- Supports catalogue-wide IMDb rating ordering ("imdb").
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_imdb
  ON public.media_search_catalog (media_type, imdb_rating DESC NULLS LAST, search_rank_score DESC, media_uid ASC);

-- Supports catalogue-wide newest release year ordering ("newest").
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_newest
  ON public.media_search_catalog (media_type, release_year DESC NULLS LAST, search_rank_score DESC, media_uid ASC);
