-- Phase 2 hot-tier selection and Meilisearch document projections.
-- Apply after Phase 1 on a disposable/approved PostgreSQL database.

DO $$
DECLARE hot_count bigint;
BEGIN
  SELECT count(*) INTO hot_count
  FROM public.media_search_catalog
  WHERE in_hot_index OR hot_pinned OR promotion_pending;
  IF hot_count > 75000 THEN
    RAISE EXCEPTION 'protected hot media rows (%) exceed the hard 75000 cap', hot_count;
  END IF;
END;
$$;

WITH protected AS (
  SELECT media_uid
  FROM public.media_search_catalog
  WHERE in_hot_index OR hot_pinned OR promotion_pending
),
capacity AS (
  SELECT greatest(0, 65000 - count(*))::integer AS seed_slots
  FROM protected
),
core AS (
  SELECT m.media_uid, 1 AS bucket, m.search_rank_score
  FROM public.media_search_catalog m
  WHERE m.poster_path IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM protected p WHERE p.media_uid = m.media_uid)
  ORDER BY m.search_rank_score DESC, m.media_uid
  LIMIT least(55000, (SELECT seed_slots FROM capacity))
),
fresh AS (
  SELECT m.media_uid, 2 AS bucket, m.search_rank_score
  FROM public.media_search_catalog m
  WHERE m.poster_path IS NOT NULL
    AND m.release_year >= extract(year FROM current_date)::integer - 1
    AND (m.tmdb_popularity >= 5 OR m.imdb_votes >= 20)
    AND NOT EXISTS (SELECT 1 FROM protected p WHERE p.media_uid = m.media_uid)
    AND NOT EXISTS (SELECT 1 FROM core c WHERE c.media_uid = m.media_uid)
  ORDER BY m.search_rank_score DESC, m.media_uid
  LIMIT least(10000, greatest(0, (SELECT seed_slots FROM capacity) - (SELECT count(*) FROM core)))
),
ranked_fill AS (
  SELECT m.media_uid, 3 AS bucket, m.search_rank_score
  FROM public.media_search_catalog m
  WHERE m.poster_path IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM protected p WHERE p.media_uid = m.media_uid)
    AND NOT EXISTS (SELECT 1 FROM core c WHERE c.media_uid = m.media_uid)
    AND NOT EXISTS (SELECT 1 FROM fresh f WHERE f.media_uid = m.media_uid)
  ORDER BY m.search_rank_score DESC, m.media_uid
  LIMIT greatest(0, (SELECT seed_slots FROM capacity) - (SELECT count(*) FROM core) - (SELECT count(*) FROM fresh))
),
seed AS (
  SELECT media_uid FROM core
  UNION ALL SELECT media_uid FROM fresh
  UNION ALL SELECT media_uid FROM ranked_fill
),
to_hot AS (
  SELECT media_uid FROM protected
  UNION
  SELECT media_uid FROM seed
)
UPDATE public.media_search_catalog m
SET in_hot_index = TRUE,
    meili_synced_at = CASE WHEN m.in_hot_index THEN m.meili_synced_at ELSE NULL END,
    updated_at = CASE WHEN m.in_hot_index THEN m.updated_at ELSE now() END
FROM to_hot h
WHERE m.media_uid = h.media_uid
  AND (NOT m.in_hot_index OR m.meili_synced_at IS NULL);

-- The Meilisearch media contract maps the Phase 1 name `top_cast_names` to
-- `cast_names`. Locale metadata is still available in catalog.alt_titles.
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

CREATE TABLE IF NOT EXISTS public.people_search_catalog (
  id text PRIMARY KEY,
  name text NOT NULL,
  also_known_as text[] NOT NULL DEFAULT '{}',
  known_for_department text,
  known_for_titles text[] NOT NULL DEFAULT '{}',
  search_rank_score real NOT NULL DEFAULT 0,
  in_hot_index boolean NOT NULL DEFAULT TRUE,
  meili_synced_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE public.people_search_catalog
  ADD COLUMN IF NOT EXISTS in_hot_index boolean NOT NULL DEFAULT TRUE;

DROP TABLE IF EXISTS pg_temp.phase2_selected_people;
CREATE TEMP TABLE phase2_selected_people AS
WITH hot_credit AS (
  SELECT c.person_id,
         m.media_uid,
         m.title,
         m.search_rank_score,
         c.category,
         CASE WHEN c.category = 'director' THEN 1.0::numeric
              ELSE (7 - c.ordering)::numeric / 6 END
           * (1 + ln(1 + greatest(m.search_rank_score, 0)::numeric)) AS prominence
  FROM public.media_search_catalog m
  JOIN catalog.credits c ON c.imdb_id = m.imdb_id
  WHERE m.in_hot_index AND m.imdb_id IS NOT NULL
    AND (c.category = 'director' OR (c.category IN ('actor','actress','self') AND c.ordering BETWEEN 1 AND 6))
),
by_category AS (
  SELECT person_id, category, sum(prominence) AS weight
  FROM hot_credit
  GROUP BY person_id, category
),
departments AS (
  SELECT DISTINCT ON (person_id) person_id,
         CASE WHEN category = 'director' THEN 'Directing'
              WHEN category IN ('actor','actress','self') THEN 'Acting'
              ELSE initcap(category) END AS department
  FROM by_category
  ORDER BY person_id, weight DESC, category
),
distinct_titles AS (
  SELECT DISTINCT ON (person_id, title) person_id, title, prominence, search_rank_score, media_uid
  FROM hot_credit
  ORDER BY person_id, title, prominence DESC, search_rank_score DESC, media_uid
),
ranked_titles AS (
  SELECT person_id, title,
         row_number() OVER (PARTITION BY person_id ORDER BY prominence DESC, search_rank_score DESC, media_uid) AS title_rank
  FROM distinct_titles
),
known_titles AS (
  SELECT person_id, array_agg(title ORDER BY title_rank) AS known_for_titles
  FROM ranked_titles
  WHERE title_rank <= 5
  GROUP BY person_id
),
person_prominence AS (
  SELECT person_id, LEAST(100.0, sum(prominence))::real AS search_rank_score
  FROM hot_credit
  GROUP BY person_id
),
people AS (
  SELECT p.person_id AS id,
         p.name,
         COALESCE(d.department, CASE WHEN 'director' = ANY(p.professions) THEN 'Directing' ELSE 'Acting' END) AS known_for_department,
         pp.search_rank_score,
         COALESCE(kt.known_for_titles, '{}'::text[]) AS known_for_titles
  FROM person_prominence pp
  JOIN catalog.people p ON p.person_id = pp.person_id
  LEFT JOIN departments d ON d.person_id = p.person_id
  LEFT JOIN known_titles kt ON kt.person_id = pp.person_id
),
selected AS (
  SELECT * FROM people
  ORDER BY search_rank_score DESC, id
  LIMIT 25000
)
SELECT * FROM selected;

INSERT INTO public.people_search_catalog AS current
  (id, name, known_for_department, search_rank_score, known_for_titles, in_hot_index, updated_at)
SELECT id, name, known_for_department, search_rank_score, known_for_titles, TRUE, now()
FROM phase2_selected_people
ON CONFLICT (id) DO UPDATE SET
  name = EXCLUDED.name,
  known_for_department = EXCLUDED.known_for_department,
  search_rank_score = EXCLUDED.search_rank_score,
  known_for_titles = EXCLUDED.known_for_titles,
  in_hot_index = TRUE,
  meili_synced_at = CASE
    WHEN NOT current.in_hot_index OR
         (current.name, current.known_for_department, current.search_rank_score, current.known_for_titles)
      IS DISTINCT FROM
         (EXCLUDED.name, EXCLUDED.known_for_department, EXCLUDED.search_rank_score, EXCLUDED.known_for_titles)
    THEN NULL ELSE current.meili_synced_at END,
  updated_at = CASE
    WHEN NOT current.in_hot_index OR
         (current.name, current.known_for_department, current.search_rank_score, current.known_for_titles)
      IS DISTINCT FROM
         (EXCLUDED.name, EXCLUDED.known_for_department, EXCLUDED.search_rank_score, EXCLUDED.known_for_titles)
    THEN now() ELSE current.updated_at END;

UPDATE public.people_search_catalog p
SET in_hot_index = FALSE, meili_synced_at = NULL, updated_at = now()
WHERE p.in_hot_index
  AND NOT EXISTS (SELECT 1 FROM phase2_selected_people s WHERE s.id = p.id);
DROP TABLE phase2_selected_people;

-- Keep a rerun from silently dropping a previously selected person. A full
-- catalog rebuild is the explicit point where retired people may be pruned.
