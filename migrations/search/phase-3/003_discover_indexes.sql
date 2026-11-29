-- Supports the default archive Discover order and its deterministic media UID
-- tie-break. Keep the descending score's default NULLS FIRST behavior aligned
-- with discoverSQLSort's ORDER BY search_rank_score DESC.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_discover_rank_uid
  ON public.media_search_catalog(search_rank_score DESC, media_uid ASC);
