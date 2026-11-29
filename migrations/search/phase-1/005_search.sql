CREATE OR REPLACE FUNCTION public.search_media_catalog(p_query text, p_year smallint DEFAULT NULL)
RETURNS TABLE (
  media_uid text,
  media_type text,
  tmdb_id integer,
  title text,
  release_year smallint,
  poster_path text,
  search_rank_score real,
  candidate_tier integer,
  title_similarity real
)
LANGUAGE plpgsql STABLE
SET pg_trgm.similarity_threshold = '0.35'
AS $$
DECLARE
  v_q text := lower(public.immutable_unaccent(btrim(COALESCE(p_query,''))));
  v_prefix text;
  v_year_predicate text := '';
BEGIN
  IF v_q = '' THEN RETURN; END IF;
  v_prefix := replace(replace(replace(v_q, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');
  IF p_year IS NOT NULL THEN
    v_year_predicate := 'AND m.release_year = $2::smallint';
  END IF;
  RETURN QUERY EXECUTE replace($search$
WITH params AS (
  SELECT $1 AS q
), escaped AS (
  SELECT q,
    CASE WHEN q ~ '[[:alnum:]]' THEN websearch_to_tsquery('simple', q) END AS tsq
  FROM params
), exact_hits AS (
  SELECT m.media_uid, 0 AS tier FROM public.media_search_catalog m, escaped p
  WHERE p.q <> '' /*YEAR_FILTER*/ AND (m.title_norm=p.q OR m.original_title_norm=p.q)
  ORDER BY m.search_rank_score DESC, m.media_uid
  LIMIT 150
), prefix_hits AS (
  SELECT m.media_uid, 1 AS tier FROM public.media_search_catalog m, escaped p
  WHERE p.q <> '' /*YEAR_FILTER*/ AND (
    m.title_norm LIKE $3 || '%' ESCAPE E'\\' OR
    m.original_title_norm LIKE $3 || '%' ESCAPE E'\\'
  )
  ORDER BY m.search_rank_score DESC, m.media_uid
  LIMIT 150
), fts_hits AS (
  SELECT m.media_uid, 2 AS tier FROM public.media_search_catalog m, escaped p
  WHERE p.q <> '' /*YEAR_FILTER*/ AND p.tsq IS NOT NULL AND m.search_tsv @@ p.tsq
  ORDER BY m.search_rank_score DESC, m.media_uid
  LIMIT 150
), indexed_hits AS (
  SELECT media_uid, min(tier) AS tier
  FROM (SELECT * FROM exact_hits UNION ALL SELECT * FROM prefix_hits UNION ALL SELECT * FROM fts_hits) hits
  GROUP BY media_uid
), trigram_hits AS (
  SELECT m.media_uid, 3 AS tier FROM public.media_search_catalog m, escaped p
  WHERE p.q <> '' /*YEAR_FILTER*/ AND m.trgm_title_text % p.q
    AND (SELECT count(*) FROM indexed_hits) < 5
  ORDER BY similarity(m.trgm_title_text, p.q) DESC, m.search_rank_score DESC, m.media_uid
  LIMIT 150
), candidates AS (
  SELECT media_uid, min(tier) AS tier
  FROM (SELECT * FROM indexed_hits UNION ALL SELECT * FROM trigram_hits) h
  GROUP BY media_uid
  ORDER BY min(tier), media_uid
  LIMIT 150
)
SELECT m.media_uid, m.media_type, m.tmdb_id, m.title, m.release_year, m.poster_path,
       m.search_rank_score, c.tier,
       GREATEST(similarity(m.title_norm, p.q), similarity(m.original_title_norm, p.q))::real
FROM candidates c
JOIN public.media_search_catalog m USING (media_uid)
CROSS JOIN escaped p
ORDER BY (m.title_norm=p.q OR m.original_title_norm=p.q) DESC,
         c.tier,
         GREATEST(similarity(m.title_norm, p.q), similarity(m.original_title_norm, p.q)) DESC,
         m.search_rank_score DESC,
         m.release_year DESC NULLS LAST,
         m.media_uid
LIMIT 20
$search$, '/*YEAR_FILTER*/', v_year_predicate) USING v_q, p_year, v_prefix;
END;
$$;
