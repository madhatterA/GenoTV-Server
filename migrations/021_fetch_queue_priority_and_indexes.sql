-- Prioritize TV season fetches ahead of person/episode backlog and support
-- fast popularity-ordered claiming and missing-season backfill lookups.

DO $$
BEGIN
  IF to_regclass('catalog.tmdb_authoritative_fetch_queue') IS NOT NULL THEN
    ALTER TABLE catalog.tmdb_authoritative_fetch_queue
      ADD COLUMN IF NOT EXISTS show_popularity double precision NOT NULL DEFAULT 0;

    CREATE INDEX IF NOT EXISTS tmdb_authoritative_fetch_queue_priority_due
      ON catalog.tmdb_authoritative_fetch_queue (
        (CASE entity_kind
          WHEN 'season' THEN 0
          WHEN 'tv' THEN 1
          WHEN 'movie' THEN 2
          WHEN 'person' THEN 3
          ELSE 4
        END),
        show_popularity DESC,
        due_at,
        work_id
      )
      WHERE status = 'pending';
  END IF;

  IF to_regclass('catalog.titles') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_titles_tv_popularity
      ON catalog.titles (popularity DESC NULLS LAST, tmdb_votes DESC NULLS LAST, tmdb_id)
      WHERE kind = 'tv';
  END IF;
END $$;
