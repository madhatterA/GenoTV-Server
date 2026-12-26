-- Phase 04 (S09): Remove historical blank search telemetry rows and enforce
-- non-empty query_norm at the database level so zero-result analytics stay clean.

DO $$
BEGIN
  IF to_regclass('public.search_query_log') IS NULL THEN
    RETURN;
  END IF;

  DELETE FROM public.search_query_log
  WHERE query_norm IS NULL OR btrim(query_norm) = '';

  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'public.search_query_log'::regclass
      AND conname = 'chk_search_query_log_nonempty'
  ) THEN
    ALTER TABLE public.search_query_log
      ADD CONSTRAINT chk_search_query_log_nonempty
      CHECK (btrim(query_norm) <> '');
  END IF;
END $$;
