-- Index catalog.titles country arrays for movie production_country and TV
-- origin_country Discover queries without full table scans.
DO $$
BEGIN
  IF to_regclass('catalog.titles') IS NULL THEN
    RETURN;
  END IF;

  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'catalog' AND table_name = 'titles' AND column_name = 'kind'
  ) THEN
    IF EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'catalog' AND table_name = 'titles' AND column_name = 'production_countries'
    ) THEN
      CREATE INDEX IF NOT EXISTS idx_titles_movie_production_countries_gin
        ON catalog.titles USING GIN (production_countries)
        WHERE kind = 'movie';
    END IF;

    IF EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'catalog' AND table_name = 'titles' AND column_name = 'origin_countries'
    ) THEN
      CREATE INDEX IF NOT EXISTS idx_titles_tv_origin_countries_gin
        ON catalog.titles USING GIN (origin_countries)
        WHERE kind = 'tv';
    END IF;
  END IF;
END $$;
