-- Additive typed overload: the Phase 1 function and its untyped behavior stay intact.
CREATE OR REPLACE FUNCTION public.search_media_catalog_typed(
  p_query text, p_year smallint DEFAULT NULL, p_media_type text DEFAULT NULL, p_limit integer DEFAULT 20
) RETURNS TABLE (
  media_uid text, media_type text, tmdb_id integer, imdb_id text, title text,
  release_year smallint, poster_path text, search_rank_score real
) LANGUAGE plpgsql STABLE SET pg_trgm.similarity_threshold = '0.35' AS $$
DECLARE
  v_q text := lower(public.immutable_unaccent(btrim(COALESCE(p_query,''))));
  v_prefix text;
  v_limit integer := least(greatest(COALESCE(p_limit,20),1),50);
BEGIN
  IF v_q = '' THEN RETURN; END IF;
  IF p_media_type IS NOT NULL AND p_media_type NOT IN ('movie','tv') THEN
    RAISE EXCEPTION 'invalid media type';
  END IF;
  v_prefix := replace(replace(replace(v_q, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');
  RETURN QUERY
  WITH params AS (SELECT v_q AS q), escaped AS (
    SELECT q, CASE WHEN q ~ '[[:alnum:]]' THEN websearch_to_tsquery('simple', q) END AS tsq FROM params
  ), exact_hits AS (
    SELECT m.media_uid, 0 AS tier FROM public.media_search_catalog m, escaped p
    WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year) AND (m.title_norm=p.q OR m.original_title_norm=p.q)
    ORDER BY m.search_rank_score DESC, m.media_uid LIMIT 150
  ), prefix_hits AS (
    SELECT m.media_uid, 1 AS tier FROM public.media_search_catalog m, escaped p
    WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
      AND (m.title_norm LIKE v_prefix || '%' ESCAPE E'\\' OR m.original_title_norm LIKE v_prefix || '%' ESCAPE E'\\')
    ORDER BY m.search_rank_score DESC, m.media_uid LIMIT 150
  ), fts_hits AS (
    SELECT m.media_uid, 2 AS tier FROM public.media_search_catalog m, escaped p
    WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
      AND p.tsq IS NOT NULL AND m.search_tsv @@ p.tsq
    ORDER BY similarity(m.title_norm,p.q) DESC, m.search_rank_score DESC, m.media_uid LIMIT 150
  ), indexed_hits AS (
    SELECT h.media_uid, min(h.tier) AS tier FROM (SELECT * FROM exact_hits UNION ALL SELECT * FROM prefix_hits UNION ALL SELECT * FROM fts_hits) h GROUP BY h.media_uid
  ), trigram_hits AS (
    SELECT m.media_uid, 3 AS tier FROM public.media_search_catalog m, escaped p
    WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
      AND m.trgm_title_text % p.q AND (SELECT count(*) FROM indexed_hits)<5
      AND NOT EXISTS (
        SELECT 1 FROM regexp_split_to_table(p.q, '[^[:alnum:]]+') AS query_token
        WHERE query_token ~ '[0-9]'
          AND m.trgm_title_text !~ ('(^|[^[:alnum:]])' || query_token || '([^[:alnum:]]|$)')
      )
    ORDER BY similarity(m.trgm_title_text,p.q) DESC, m.search_rank_score DESC, m.media_uid LIMIT 150
  ), candidates AS (
    SELECT h.media_uid, min(h.tier) AS tier FROM (SELECT * FROM indexed_hits UNION ALL SELECT * FROM trigram_hits) h
    GROUP BY h.media_uid ORDER BY min(h.tier), h.media_uid LIMIT 150
  )
  SELECT m.media_uid,m.media_type,m.tmdb_id,COALESCE(m.imdb_id,''),m.title,COALESCE(m.release_year,0::smallint),COALESCE(m.poster_path,''),m.search_rank_score
  FROM candidates c JOIN public.media_search_catalog m USING(media_uid) CROSS JOIN escaped p
  ORDER BY (m.title_norm=p.q OR m.original_title_norm=p.q) DESC, c.tier,
    greatest(similarity(m.title_norm,p.q),similarity(m.original_title_norm,p.q)) DESC,
    m.search_rank_score DESC,m.release_year DESC NULLS LAST,m.media_uid
  LIMIT v_limit;
END $$;

-- Full-catalog IMDb name lookup paths; the source does not contain person aliases.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_people_name_prefix
  ON catalog.people (lower(public.immutable_unaccent(name)) text_pattern_ops);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_people_name_trgm
  ON catalog.people USING GIN (lower(public.immutable_unaccent(name)) gin_trgm_ops);

CREATE OR REPLACE FUNCTION public.search_people_catalog(p_query text, p_limit integer DEFAULT 5)
RETURNS TABLE (person_id text, name text)
LANGUAGE plpgsql STABLE SET pg_trgm.similarity_threshold = '0.35' AS $$
DECLARE
  v_q text := lower(public.immutable_unaccent(btrim(COALESCE(p_query,''))));
  v_prefix text;
  v_limit integer := least(greatest(COALESCE(p_limit,5),1),20);
  v_exact_count integer;
BEGIN
  IF v_q = '' THEN RETURN; END IF;
  v_prefix := replace(replace(replace(v_q, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');

  -- Resolve all exact-name matches through the equality index before sorting the small result set.
  RETURN QUERY WITH exact_matches AS MATERIALIZED (
    SELECT p.person_id, p.name FROM catalog.people p
    WHERE lower(public.immutable_unaccent(p.name))=v_q
  )
  SELECT candidate.person_id, candidate.name FROM exact_matches candidate
  ORDER BY candidate.person_id
  LIMIT v_limit;
  GET DIAGNOSTICS v_exact_count = ROW_COUNT;
  IF v_exact_count > 0 THEN RETURN; END IF;

  RETURN QUERY SELECT p.person_id, p.name FROM catalog.people p
  WHERE lower(public.immutable_unaccent(p.name)) LIKE v_prefix || '%' ESCAPE E'\\'
     OR lower(public.immutable_unaccent(p.name)) % v_q
  ORDER BY similarity(lower(public.immutable_unaccent(p.name)),v_q) DESC, p.person_id
  LIMIT v_limit;
END $$;
