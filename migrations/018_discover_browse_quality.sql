-- Discover browse quality: ensure Phase D4 quality/safety/classification
-- columns exist on public.media_search_catalog and add partial browse indexes
-- aligned with Discover's default feature/series filters and Bayesian top-rated
-- ordering.
DO $$
BEGIN
  IF to_regclass('public.media_search_catalog') IS NULL THEN
    RETURN;
  END IF;

  ALTER TABLE public.media_search_catalog
    ADD COLUMN IF NOT EXISTS is_active boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS adult boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS softcore boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS is_shadow_duplicate boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS content_class text NOT NULL DEFAULT 'feature_film',
    ADD COLUMN IF NOT EXISTS status text,
    ADD COLUMN IF NOT EXISTS discover_score real NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS consensus_quality_score real;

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

  CREATE INDEX IF NOT EXISTS idx_msc_discover_browse_popular
    ON public.media_search_catalog (media_type, discover_score DESC, media_uid ASC)
    WHERE is_active
      AND is_released
      AND NOT adult
      AND NOT softcore
      AND NOT is_shadow_duplicate
      AND content_class IN ('feature_film', 'scripted_series', 'miniseries');

  CREATE INDEX IF NOT EXISTS idx_msc_discover_browse_top_rated
    ON public.media_search_catalog (
      media_type,
      (tmdb_votes >= 250) DESC,
      consensus_quality_score DESC NULLS LAST,
      tmdb_votes DESC,
      media_uid ASC
    )
    WHERE is_active
      AND is_released
      AND NOT adult
      AND NOT softcore
      AND NOT is_shadow_duplicate
      AND content_class IN ('feature_film', 'scripted_series', 'miniseries');
END $$;
