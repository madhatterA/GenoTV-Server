-- Additive access paths for the Phase 3 entity pages. Run outside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_titles_production_companies_gin
  ON catalog.titles USING GIN (production_companies);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_titles_networks_gin
  ON catalog.titles USING GIN (networks);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_titles_keywords_gin
  ON catalog.titles USING GIN (keywords);

-- Phase 1 already adds idx_credits_person_title and idx_msc_imdb_id. Together,
-- those indexes support person_id -> IMDb credits -> the complete linked catalog.
