-- Search Phase 4: propagate rating-only updates and full Hot sync fields,
-- and harden compare-and-set Meilisearch sync acknowledgements against stale
-- or duplicate replays.
DO $$
DECLARE
  v_has_ratings_rt boolean := false;
  v_has_ratings_meta boolean := false;
  v_has_msc_rt boolean := false;
  v_has_msc_meta boolean := false;
  v_has_titles_rel boolean := false;
BEGIN
  CREATE OR REPLACE FUNCTION public.parse_score_0_to_100(p_value text)
  RETURNS smallint
  LANGUAGE sql IMMUTABLE PARALLEL SAFE
  AS $fn$
    SELECT CASE
      WHEN score BETWEEN 0 AND 100 THEN score::smallint
      ELSE NULL
    END
    FROM (
      SELECT CASE
        WHEN p_value ~ '^[[:space:]]*[0-9]{1,3}[[:space:]]*(%|/100)?[[:space:]]*$'
        THEN substring(p_value FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::integer
        ELSE NULL
      END AS score
    ) parsed;
  $fn$;

  CREATE OR REPLACE FUNCTION public.media_release_recency_boost(p_release_date date)
  RETURNS real
  LANGUAGE sql STABLE PARALLEL SAFE
  AS $fn$
    SELECT CASE
      WHEN p_release_date BETWEEN CURRENT_DATE - 90 AND CURRENT_DATE + 180 THEN 1.0
      WHEN p_release_date >= CURRENT_DATE - 365 AND p_release_date < CURRENT_DATE - 90 THEN 0.4
      ELSE 0.0
    END::real;
  $fn$;

  IF to_regclass('public.media_search_catalog') IS NOT NULL
     AND to_regclass('catalog.alt_titles') IS NOT NULL
     AND (
       SELECT count(*) FROM information_schema.columns
       WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
         AND column_name IN ('former_titles', 'tmdb_votes', 'tmdb_popularity', 'top_cast_names', 'director_names')
     ) = 5 THEN
    CREATE OR REPLACE VIEW public.media_meili_sync_catalog AS
    SELECT m.media_uid AS id,
           m.tmdb_id,
           m.imdb_id,
           m.media_type,
           m.title,
           m.original_title,
           m.release_year,
           (m.release_year / 10) * 10 AS decade,
           m.genres,
           m.original_language,
           m.poster_path,
           m.director_names,
           m.top_cast_names AS cast_names,
           COALESCE(a.alt_titles, '{}'::text[]) AS alt_titles,
           m.imdb_rating,
           m.rt_score,
           m.meta_score,
           m.tmdb_rating,
           m.consensus_quality_score,
           m.search_rank_score,
           m.in_hot_index,
           m.meili_synced_at,
           m.updated_at,
           m.tmdb_votes,
           m.tmdb_popularity
    FROM public.media_search_catalog m
    LEFT JOIN LATERAL (
      SELECT array_agg(x.title ORDER BY x.prio, x.ordering, x.title) AS alt_titles
      FROM (
        SELECT DISTINCT ON (lower(btrim(src.title)))
               btrim(src.title) AS title,
               src.prio,
               src.ordering
        FROM (
          SELECT f.title, 0 AS prio, f.ord AS ordering
          FROM unnest(COALESCE(m.former_titles, '{}'::text[])) WITH ORDINALITY AS f(title, ord)
          UNION ALL
          SELECT a.title,
                 CASE WHEN a.is_original IS TRUE THEN 1
                      WHEN a.types = 'working' THEN 2
                      WHEN lower(COALESCE(a.language, '')) IN ('en', 'fa') THEN 3
                      WHEN upper(COALESCE(a.region, '')) IN ('US', 'GB', 'CA', 'AU', 'IE', 'NZ', 'IR') THEN 4
                      WHEN a.types = 'imdbDisplay' THEN 5
                      ELSE 6 END AS prio,
                 a.ordering
          FROM catalog.alt_titles a
          WHERE m.imdb_id IS NOT NULL AND a.imdb_id = m.imdb_id
          UNION ALL
          SELECT ma.title, 7 AS prio, ma.ord AS ordering
          FROM unnest(COALESCE(m.alt_titles, '{}'::text[])) WITH ORDINALITY AS ma(title, ord)
        ) src
        WHERE src.title IS NOT NULL
          AND btrim(src.title) <> ''
          AND lower(btrim(src.title)) <> lower(btrim(m.title))
        ORDER BY lower(btrim(src.title)), src.prio, src.ordering, btrim(src.title)
        LIMIT 25
      ) x
    ) a ON true
    WHERE m.in_hot_index OR m.meili_synced_at IS NOT NULL;
  END IF;

  IF to_regclass('public.media_search_catalog') IS NOT NULL
     AND (
       SELECT count(*) FROM information_schema.columns
       WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
         AND column_name IN ('meili_synced_at', 'promotion_pending', 'in_hot_index', 'updated_at')
     ) = 4 THEN
    CREATE OR REPLACE FUNCTION public.phase4_ack_media_sync(
      p_media_uid text,
      p_expected_updated_at timestamptz
    )
    RETURNS boolean
    LANGUAGE plpgsql
    AS $fn$
    DECLARE v_rows integer;
    BEGIN
      UPDATE public.media_search_catalog
      SET meili_synced_at = CASE WHEN in_hot_index THEN p_expected_updated_at ELSE NULL END,
          promotion_pending = CASE WHEN in_hot_index THEN FALSE ELSE promotion_pending END
      WHERE media_uid = p_media_uid
        AND updated_at = p_expected_updated_at
        AND (
          (in_hot_index AND (meili_synced_at IS NULL OR meili_synced_at < p_expected_updated_at))
          OR (NOT in_hot_index AND meili_synced_at IS NOT NULL AND meili_synced_at < p_expected_updated_at)
        );
      GET DIAGNOSTICS v_rows = ROW_COUNT;
      RETURN v_rows = 1;
    END;
    $fn$;
  END IF;

  IF to_regclass('public.people_search_catalog') IS NOT NULL
     AND (
       SELECT count(*) FROM information_schema.columns
       WHERE table_schema = 'public' AND table_name = 'people_search_catalog'
         AND column_name IN ('id', 'in_hot_index', 'meili_synced_at', 'updated_at')
     ) = 4 THEN
    CREATE OR REPLACE FUNCTION public.phase4_ack_person_sync(
      p_person_id text,
      p_expected_updated_at timestamptz
    )
    RETURNS boolean
    LANGUAGE plpgsql
    AS $fn$
    DECLARE v_rows integer;
    BEGIN
      UPDATE public.people_search_catalog
      SET meili_synced_at = CASE WHEN in_hot_index THEN p_expected_updated_at ELSE NULL END
      WHERE id = p_person_id
        AND updated_at = p_expected_updated_at
        AND (
          (in_hot_index AND (meili_synced_at IS NULL OR meili_synced_at < p_expected_updated_at))
          OR (NOT in_hot_index AND meili_synced_at IS NOT NULL AND meili_synced_at < p_expected_updated_at)
        );
      GET DIAGNOSTICS v_rows = ROW_COUNT;
      RETURN v_rows = 1;
    END;
    $fn$;
  END IF;

  IF to_regclass('catalog.ratings') IS NOT NULL AND to_regclass('public.media_search_catalog') IS NOT NULL THEN
    SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='catalog' AND table_name='ratings' AND column_name='rt'),
           EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='catalog' AND table_name='ratings' AND column_name='metacritic'),
           EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='rt_score'),
           EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='meta_score'),
           (to_regclass('catalog.titles') IS NOT NULL AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='catalog' AND table_name='titles' AND column_name='release_date'))
      INTO v_has_ratings_rt, v_has_ratings_meta, v_has_msc_rt, v_has_msc_meta, v_has_titles_rel;

    IF v_has_ratings_rt AND v_has_ratings_meta AND v_has_msc_rt AND v_has_msc_meta
       AND (
         SELECT count(*) FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'media_search_catalog'
           AND column_name IN ('imdb_id', 'imdb_rating', 'imdb_votes', 'tmdb_votes', 'tmdb_popularity', 'poster_path', 'release_year', 'search_rank_score', 'updated_at')
       ) = 9 THEN
      IF v_has_titles_rel THEN
        CREATE OR REPLACE FUNCTION public.sync_media_search_ratings_ins()
        RETURNS trigger
        LANGUAGE plpgsql AS $fn$
        BEGIN
          WITH src AS (
            SELECT m.media_uid,
                   n.imdb_rating AS next_imdb_rating,
                   GREATEST(COALESCE(n.imdb_votes, 0), 0) AS next_imdb_votes,
                   public.parse_score_0_to_100(n.rt) AS next_rt_score,
                   public.parse_score_0_to_100(n.metacritic) AS next_meta_score,
                   LEAST(100.0, GREATEST(0.0, 12.0 * (
                     0.60 * log(10, GREATEST(COALESCE(n.imdb_votes, 0), 0)::numeric + 1) +
                     0.25 * log(10, GREATEST(COALESCE(m.tmdb_popularity, 0), 0)::numeric + 1) +
                     0.15 * log(10, GREATEST(COALESCE(m.tmdb_votes, 0), 0)::numeric + 1) +
                     public.media_release_recency_boost(t.release_date)
                   ) * CASE WHEN m.poster_path IS NULL OR COALESCE(m.release_year, EXTRACT(YEAR FROM t.release_date)::smallint) IS NULL
                            THEN 0.5 ELSE 1.0 END))::real AS next_rank_score
            FROM new_rows n
            JOIN public.media_search_catalog m ON m.imdb_id = n.imdb_id
            LEFT JOIN catalog.titles t ON t.kind = m.media_type AND t.tmdb_id = m.tmdb_id
          )
          UPDATE public.media_search_catalog m
          SET imdb_rating = s.next_imdb_rating,
              imdb_votes = s.next_imdb_votes,
              rt_score = s.next_rt_score,
              meta_score = s.next_meta_score,
              search_rank_score = s.next_rank_score,
              updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
          FROM src s
          WHERE m.media_uid = s.media_uid
            AND (
              m.imdb_rating IS DISTINCT FROM s.next_imdb_rating OR
              m.imdb_votes IS DISTINCT FROM s.next_imdb_votes OR
              m.rt_score IS DISTINCT FROM s.next_rt_score OR
              m.meta_score IS DISTINCT FROM s.next_meta_score OR
              m.search_rank_score IS DISTINCT FROM s.next_rank_score
            );
          RETURN NULL;
        END $fn$;

        CREATE OR REPLACE FUNCTION public.sync_media_search_ratings_upd()
        RETURNS trigger
        LANGUAGE plpgsql AS $fn$
        BEGIN
          WITH changed AS (
            SELECT n.imdb_id, n.imdb_rating, n.imdb_votes, n.rt, n.metacritic
            FROM new_rows n
            JOIN old_rows o ON o.imdb_id = n.imdb_id
            WHERE (o.imdb_rating, o.imdb_votes, o.rt, o.metacritic)
              IS DISTINCT FROM (n.imdb_rating, n.imdb_votes, n.rt, n.metacritic)
          ), src AS (
            SELECT m.media_uid,
                   c.imdb_rating AS next_imdb_rating,
                   GREATEST(COALESCE(c.imdb_votes, 0), 0) AS next_imdb_votes,
                   public.parse_score_0_to_100(c.rt) AS next_rt_score,
                   public.parse_score_0_to_100(c.metacritic) AS next_meta_score,
                   LEAST(100.0, GREATEST(0.0, 12.0 * (
                     0.60 * log(10, GREATEST(COALESCE(c.imdb_votes, 0), 0)::numeric + 1) +
                     0.25 * log(10, GREATEST(COALESCE(m.tmdb_popularity, 0), 0)::numeric + 1) +
                     0.15 * log(10, GREATEST(COALESCE(m.tmdb_votes, 0), 0)::numeric + 1) +
                     public.media_release_recency_boost(t.release_date)
                   ) * CASE WHEN m.poster_path IS NULL OR COALESCE(m.release_year, EXTRACT(YEAR FROM t.release_date)::smallint) IS NULL
                            THEN 0.5 ELSE 1.0 END))::real AS next_rank_score
            FROM changed c
            JOIN public.media_search_catalog m ON m.imdb_id = c.imdb_id
            LEFT JOIN catalog.titles t ON t.kind = m.media_type AND t.tmdb_id = m.tmdb_id
          )
          UPDATE public.media_search_catalog m
          SET imdb_rating = s.next_imdb_rating,
              imdb_votes = s.next_imdb_votes,
              rt_score = s.next_rt_score,
              meta_score = s.next_meta_score,
              search_rank_score = s.next_rank_score,
              updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
          FROM src s
          WHERE m.media_uid = s.media_uid
            AND (
              m.imdb_rating IS DISTINCT FROM s.next_imdb_rating OR
              m.imdb_votes IS DISTINCT FROM s.next_imdb_votes OR
              m.rt_score IS DISTINCT FROM s.next_rt_score OR
              m.meta_score IS DISTINCT FROM s.next_meta_score OR
              m.search_rank_score IS DISTINCT FROM s.next_rank_score
            );
          RETURN NULL;
        END $fn$;

        IF NOT EXISTS (
          SELECT 1 FROM pg_trigger
          WHERE tgname = 'trg_ratings_sync_msc_ins'
            AND tgrelid = 'catalog.ratings'::regclass
        ) THEN
          CREATE TRIGGER trg_ratings_sync_msc_ins
            AFTER INSERT ON catalog.ratings
            REFERENCING NEW TABLE AS new_rows
            FOR EACH STATEMENT EXECUTE FUNCTION public.sync_media_search_ratings_ins();
        END IF;

        IF NOT EXISTS (
          SELECT 1 FROM pg_trigger
          WHERE tgname = 'trg_ratings_sync_msc_upd'
            AND tgrelid = 'catalog.ratings'::regclass
        ) THEN
          CREATE TRIGGER trg_ratings_sync_msc_upd
            AFTER UPDATE ON catalog.ratings
            REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
            FOR EACH STATEMENT EXECUTE FUNCTION public.sync_media_search_ratings_upd();
        END IF;
      END IF;
    END IF;
  END IF;
END $$;
