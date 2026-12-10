-- Bounded Phase 4 lifecycle transitions. Apply after Phase 1 and Phase 2.
-- Workers read the existing media_meili_sync_catalog plus the people sync view
-- below, then acknowledge each row only after its Meilisearch task succeeds.

CREATE OR REPLACE VIEW public.people_meili_sync_catalog AS
SELECT id, name, also_known_as, known_for_department, known_for_titles,
       search_rank_score, in_hot_index, meili_synced_at, updated_at
FROM public.people_search_catalog
WHERE in_hot_index OR meili_synced_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS public.phase4_people_projection_state (
  singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  source_max_updated_at timestamptz NOT NULL DEFAULT '-infinity'::timestamptz
);
INSERT INTO public.phase4_people_projection_state(singleton) VALUES (TRUE)
ON CONFLICT (singleton) DO NOTHING;

CREATE OR REPLACE FUNCTION public.phase4_ack_media_sync(
  p_media_uid text,
  p_expected_updated_at timestamptz
)
RETURNS boolean
LANGUAGE plpgsql
AS $$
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
$$;

CREATE OR REPLACE FUNCTION public.phase4_ack_person_sync(
  p_person_id text,
  p_expected_updated_at timestamptz
)
RETURNS boolean
LANGUAGE plpgsql
AS $$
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
$$;

CREATE OR REPLACE FUNCTION public.phase4_maintain_hot_tier(
  p_media_cap integer DEFAULT 75000,
  p_people_cap integer DEFAULT 25000,
  p_batch_size integer DEFAULT 5000,
  p_refresh_people boolean DEFAULT FALSE
)
RETURNS TABLE(media_evicted integer, media_admitted integer,
              people_evicted integer, people_admitted integer,
              media_over_cap integer, people_over_cap integer)
LANGUAGE plpgsql
AS $$
DECLARE
  v_hot bigint;
  v_pending_deletes bigint;
  v_required bigint;
  v_score_refresh_count bigint;
  v_projection_watermark timestamptz;
  v_hot_media_max timestamptz;
BEGIN
  IF p_media_cap NOT BETWEEN 0 AND 75000 OR
     p_people_cap NOT BETWEEN 0 AND 25000 OR
     p_batch_size NOT BETWEEN 1 AND 10000 THEN
    RAISE EXCEPTION 'caps must be 0..75000/0..25000 and batch size 1..10000';
  END IF;

  SELECT source_max_updated_at INTO v_projection_watermark
  FROM public.phase4_people_projection_state WHERE singleton;
  SELECT COALESCE(max(updated_at), '-infinity'::timestamptz) INTO v_hot_media_max
  FROM public.media_search_catalog WHERE in_hot_index;

  -- Phase 1 backfill is the available source-refresh path. Recalculate its
  -- canonical score for projection rows it refreshed within the last day,
  -- using the original release-date recency function and completeness factor.
  UPDATE public.media_search_catalog m
  SET search_rank_score = LEAST(100.0, GREATEST(0.0, 12.0 * (
        0.60 * log(10, GREATEST(COALESCE(m.imdb_votes,0),0)::numeric + 1) +
        0.25 * log(10, GREATEST(COALESCE(m.tmdb_popularity,0),0)::numeric + 1) +
        0.15 * log(10, GREATEST(COALESCE(m.tmdb_votes,0),0)::numeric + 1) +
        public.media_release_recency_boost(t.release_date)
      ) * CASE WHEN m.poster_path IS NULL OR
                    COALESCE(m.release_year, EXTRACT(YEAR FROM t.release_date)::smallint) IS NULL
               THEN 0.5 ELSE 1.0 END))::real,
      updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
  FROM catalog.titles t
  WHERE t.kind = m.media_type AND t.tmdb_id = m.tmdb_id
    AND m.updated_at >= now() - interval '24 hours'
    AND m.search_rank_score IS DISTINCT FROM LEAST(100.0, GREATEST(0.0, 12.0 * (
          0.60 * log(10, GREATEST(COALESCE(m.imdb_votes,0),0)::numeric + 1) +
          0.25 * log(10, GREATEST(COALESCE(m.tmdb_popularity,0),0)::numeric + 1) +
          0.15 * log(10, GREATEST(COALESCE(m.tmdb_votes,0),0)::numeric + 1) +
          public.media_release_recency_boost(t.release_date)
        ) * CASE WHEN m.poster_path IS NULL OR
                      COALESCE(m.release_year, EXTRACT(YEAR FROM t.release_date)::smallint) IS NULL
                 THEN 0.5 ELSE 1.0 END))::real;
  GET DIAGNOSTICS v_score_refresh_count = ROW_COUNT;

  -- Make removal a separate acknowledged stage. Reserve room for this bounded
  -- page of pending clicks and newly refreshed fresh rows before admitting any.
  SELECT count(*) INTO v_hot FROM public.media_search_catalog WHERE in_hot_index;
  SELECT LEAST(p_batch_size, count(*)) INTO v_required
  FROM public.media_search_catalog m
  WHERE NOT m.in_hot_index AND (
    m.promotion_pending OR (
      m.updated_at >= now() - interval '24 hours' AND m.poster_path IS NOT NULL AND
      m.release_year >= EXTRACT(YEAR FROM CURRENT_DATE)::integer - 1 AND
      (m.tmdb_popularity >= 5 OR m.imdb_votes >= 20)
    )
  );

  WITH overflow AS (
    SELECT m.media_uid
    FROM public.media_search_catalog m
    WHERE m.in_hot_index AND NOT m.hot_pinned
      AND (m.last_clicked_at IS NULL OR m.last_clicked_at < now() - interval '60 days')
      AND NOT (m.poster_path IS NOT NULL AND
               m.release_year >= EXTRACT(YEAR FROM CURRENT_DATE)::integer - 1 AND
               (m.tmdb_popularity >= 5 OR m.imdb_votes >= 20))
    ORDER BY m.search_rank_score ASC,
             COALESCE(m.last_clicked_at, '-infinity'::timestamptz) ASC,
             m.media_uid ASC
    LIMIT LEAST(p_batch_size,
                GREATEST(0, v_hot + v_required - p_media_cap))
    FOR UPDATE OF m SKIP LOCKED
  ), evicted AS (
    UPDATE public.media_search_catalog m
    SET in_hot_index = FALSE,
        updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
    FROM overflow o WHERE m.media_uid = o.media_uid
    RETURNING m.media_uid
  ) SELECT count(*) INTO media_evicted FROM evicted;

  -- Deactivated documents remain in the sync view until their delete ack. No
  -- admission proceeds while those deletes are outstanding.
  SELECT count(*) INTO v_hot FROM public.media_search_catalog WHERE in_hot_index;
  SELECT count(*) INTO v_pending_deletes
  FROM public.media_search_catalog
  WHERE NOT in_hot_index AND meili_synced_at IS NOT NULL
    AND updated_at > meili_synced_at;
  media_admitted := 0;
  IF v_hot <= p_media_cap AND v_pending_deletes = 0 THEN
    WITH candidates AS (
      SELECT m.media_uid
      FROM public.media_search_catalog m
      WHERE NOT m.in_hot_index AND (
        m.promotion_pending OR (
          m.updated_at >= now() - interval '24 hours' AND m.poster_path IS NOT NULL AND
          m.release_year >= EXTRACT(YEAR FROM CURRENT_DATE)::integer - 1 AND
          (m.tmdb_popularity >= 5 OR m.imdb_votes >= 20)
        )
      )
      ORDER BY m.promotion_pending DESC, m.last_clicked_at ASC NULLS LAST,
               m.search_rank_score DESC, m.media_uid
      LIMIT LEAST(p_batch_size, GREATEST(0, p_media_cap - v_hot))
      FOR UPDATE OF m SKIP LOCKED
    ), admitted AS (
      UPDATE public.media_search_catalog m
      SET in_hot_index = TRUE,
          updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
      FROM candidates c
      WHERE m.media_uid = c.media_uid
      RETURNING m.media_uid
    ) SELECT count(*) INTO media_admitted FROM admitted;
  END IF;

  -- Promotion ticks retry existing outbox rows without rescanning the full
  -- credits relation. The nightly worker explicitly refreshes the projection.
  IF NOT p_refresh_people AND media_evicted=0 AND media_admitted=0 AND
     v_score_refresh_count=0 AND v_hot_media_max <= v_projection_watermark THEN
    SELECT count(*) INTO v_hot FROM public.media_search_catalog WHERE in_hot_index;
    media_over_cap := GREATEST(0,v_hot-p_media_cap)::integer;
    SELECT count(*) INTO v_hot FROM public.people_search_catalog WHERE in_hot_index;
    people_over_cap := GREATEST(0,v_hot-p_people_cap)::integer;
    people_evicted := 0;
    people_admitted := 0;
    RETURN NEXT;
    RETURN;
  END IF;

  -- Materialize the bounded target projection for all currently hot media.
  -- This mirrors Phase 2's top-director/top-six-cast rank and title projection.
  DROP TABLE IF EXISTS pg_temp.phase4_people_desired;
  CREATE TEMP TABLE phase4_people_desired ON COMMIT DROP AS
  WITH hot_credit AS (
    SELECT c.person_id,m.media_uid,m.title,m.search_rank_score,c.category,
           CASE WHEN c.category='director' THEN 1.0::numeric
                ELSE (7-c.ordering)::numeric/6 END *
           (1+ln(1+GREATEST(m.search_rank_score,0)::numeric)) AS prominence
    FROM public.media_search_catalog m JOIN catalog.credits c ON c.imdb_id=m.imdb_id
    WHERE m.in_hot_index AND m.imdb_id IS NOT NULL
      AND (c.category='director' OR (c.category IN ('actor','actress','self') AND c.ordering BETWEEN 1 AND 6))
  ), category_weight AS (
    SELECT person_id,category,sum(prominence) AS weight
    FROM hot_credit GROUP BY person_id,category
  ), departments AS (
    SELECT DISTINCT ON (person_id) person_id,
      CASE WHEN category='director' THEN 'Directing' ELSE 'Acting' END AS department
    FROM category_weight ORDER BY person_id,weight DESC,category
  ), titles AS (
    SELECT DISTINCT ON (person_id,title) person_id,title,prominence,search_rank_score,media_uid
    FROM hot_credit ORDER BY person_id,title,prominence DESC,search_rank_score DESC,media_uid
  ), known_titles AS (
    SELECT person_id,array_agg(title ORDER BY title_rank) AS known_for_titles
    FROM (
      SELECT person_id,title,row_number() OVER
        (PARTITION BY person_id ORDER BY prominence DESC,search_rank_score DESC,media_uid) AS title_rank
      FROM titles
    ) ranked
    WHERE title_rank<=5 GROUP BY person_id
  ), projections AS (
    SELECT p.person_id AS id,p.name,
      COALESCE(d.department,CASE WHEN 'director'=ANY(p.professions) THEN 'Directing' ELSE 'Acting' END) AS department,
      LEAST(100.0,sum(h.prominence))::real AS search_rank_score,
      COALESCE(k.known_for_titles,'{}'::text[]) AS known_for_titles
    FROM hot_credit h JOIN catalog.people p ON p.person_id=h.person_id
    LEFT JOIN departments d ON d.person_id=h.person_id
    LEFT JOIN known_titles k ON k.person_id=h.person_id
    GROUP BY p.person_id,p.name,p.professions,d.department,k.known_for_titles
  )
  SELECT id,name,department,search_rank_score,known_for_titles
  FROM projections ORDER BY search_rank_score DESC,id LIMIT p_people_cap;

  -- Remove rows outside the current hot-media credit set first. The worker
  -- must acknowledge their tombstones before this function admits replacements.
  WITH stale AS (
    SELECT p.id FROM public.people_search_catalog p
    WHERE p.in_hot_index AND NOT EXISTS (
      SELECT 1 FROM phase4_people_desired d WHERE d.id=p.id
    )
    ORDER BY p.search_rank_score ASC,p.id ASC
    LIMIT p_batch_size
    FOR UPDATE OF p SKIP LOCKED
  ), removed AS (
    UPDATE public.people_search_catalog p SET in_hot_index=FALSE,
      updated_at=GREATEST(clock_timestamp(),p.updated_at+interval '1 microsecond')
    FROM stale s WHERE p.id=s.id RETURNING p.id
  ) SELECT count(*) INTO people_evicted FROM removed;

  SELECT count(*) INTO v_hot FROM public.people_search_catalog WHERE in_hot_index;
  SELECT count(*) INTO v_pending_deletes
  FROM public.people_search_catalog
  WHERE NOT in_hot_index AND meili_synced_at IS NOT NULL AND updated_at > meili_synced_at;
  people_admitted := 0;
  IF v_hot <= p_people_cap AND v_pending_deletes = 0 THEN
    WITH ranked AS (
      SELECT d.*,COALESCE(p.in_hot_index,FALSE) AS is_hot,
        row_number() OVER (ORDER BY d.search_rank_score DESC,d.id) AS slot
      FROM phase4_people_desired d
      LEFT JOIN public.people_search_catalog p ON p.id=d.id
    ), candidates AS (
      SELECT id,name,department,search_rank_score,known_for_titles
      FROM ranked
      WHERE is_hot OR slot <= p_people_cap-v_hot
      ORDER BY search_rank_score DESC,id
      LIMIT p_batch_size
    ), changed AS (
      INSERT INTO public.people_search_catalog AS current
        (id,name,known_for_department,search_rank_score,known_for_titles,in_hot_index,updated_at)
      SELECT id,name,department,search_rank_score,known_for_titles,TRUE,now() FROM candidates
      ON CONFLICT(id) DO UPDATE SET
        name=EXCLUDED.name,known_for_department=EXCLUDED.known_for_department,
        search_rank_score=EXCLUDED.search_rank_score,known_for_titles=EXCLUDED.known_for_titles,
        in_hot_index=TRUE,
        updated_at=GREATEST(clock_timestamp(),current.updated_at+interval '1 microsecond')
      WHERE (current.name,current.known_for_department,current.search_rank_score,current.known_for_titles,current.in_hot_index)
        IS DISTINCT FROM (EXCLUDED.name,EXCLUDED.known_for_department,EXCLUDED.search_rank_score,EXCLUDED.known_for_titles,TRUE)
      RETURNING id
    ) SELECT count(*) INTO people_admitted FROM changed;
  END IF;

  UPDATE public.phase4_people_projection_state
  SET source_max_updated_at = COALESCE(
    (SELECT max(updated_at) FROM public.media_search_catalog WHERE in_hot_index),
    '-infinity'::timestamptz
  )
  WHERE singleton;


  SELECT count(*) INTO v_hot FROM public.media_search_catalog WHERE in_hot_index;
  media_over_cap := GREATEST(0,v_hot-p_media_cap)::integer;
  SELECT count(*) INTO v_hot FROM public.people_search_catalog WHERE in_hot_index;
  people_over_cap := GREATEST(0,v_hot-p_people_cap)::integer;
  RETURN NEXT;
END;
$$;
