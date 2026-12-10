-- Run after the initial catalog load. CONCURRENTLY must not be wrapped in a transaction.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_imdb_id
  ON public.media_search_catalog(imdb_id) WHERE imdb_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_hot_rank
  ON public.media_search_catalog(search_rank_score DESC) WHERE in_hot_index;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_promotion_queue
  ON public.media_search_catalog(media_uid) WHERE promotion_pending;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_title_prefix
  ON public.media_search_catalog(title_norm text_pattern_ops);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_orig_prefix
  ON public.media_search_catalog(original_title_norm text_pattern_ops);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_tsv_gin
  ON public.media_search_catalog USING GIN(search_tsv);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_alias_norms_gin
  ON public.media_search_catalog USING GIN(public.media_search_alias_norms(alt_titles, former_titles));
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_trgm_gin
  ON public.media_search_catalog USING GIN(trgm_title_text gin_trgm_ops);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_genres_gin
  ON public.media_search_catalog USING GIN(genres);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_msc_type_year_rank
  ON public.media_search_catalog(media_type, release_year, search_rank_score DESC);

-- Entity-page access paths on source relations that actually exist in catalog.*.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_credits_person_title
  ON catalog.credits(person_id, imdb_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_titles_genres_gin
  ON catalog.titles USING GIN(genres);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_image_links_title_poster
  ON catalog.image_links(kind, tmdb_id, source, rank) WHERE role='poster' AND path <> '';
