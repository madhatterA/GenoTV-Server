-- Helper normalizers for exact and alias phrase matching across both tiers.
CREATE OR REPLACE FUNCTION public.normalize_search_phrase(input text)
RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $$
  SELECT btrim(regexp_replace(lower(public.immutable_unaccent(input)), '[^[:alnum:]]+', ' ', 'g'));
$$;

CREATE OR REPLACE FUNCTION public.media_search_alias_norms(p_alt text[], p_former text[])
RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT COALESCE(array_agg(DISTINCT val), '{}'::text[])
  FROM unnest(COALESCE(p_alt, '{}'::text[]) || COALESCE(p_former, '{}'::text[])) AS raw_title
  CROSS JOIN LATERAL (
    VALUES
      (lower(public.immutable_unaccent(btrim(raw_title)))),
      (public.normalize_search_phrase(raw_title))
  ) AS expanded(val)
  WHERE val <> '';
$$;

-- Additive typed overload: the Phase 1 function and its untyped behavior stay intact.
CREATE OR REPLACE FUNCTION public.search_media_catalog_typed(
  p_query text, p_year smallint DEFAULT NULL, p_media_type text DEFAULT NULL, p_limit integer DEFAULT 20
) RETURNS TABLE (
  media_uid text, media_type text, tmdb_id integer, imdb_id text, title text,
  release_year smallint, poster_path text, search_rank_score real
) LANGUAGE plpgsql STABLE SET pg_trgm.similarity_threshold = '0.35' AS $$
DECLARE
  v_q text := lower(public.immutable_unaccent(btrim(COALESCE(p_query,''))));
  v_phrase text := public.normalize_search_phrase(COALESCE(p_query,''));
  v_prefix text;
  v_prefix_pat text;
  v_phrase_like text;
  v_limit integer := least(greatest(COALESCE(p_limit,20),1),50);
  v_tsq tsquery;
BEGIN
  IF v_q = '' THEN RETURN; END IF;
  IF p_media_type IS NOT NULL AND p_media_type NOT IN ('movie','tv') THEN
    RAISE EXCEPTION 'invalid media type';
  END IF;
  v_prefix := replace(replace(replace(v_q, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');
  v_prefix_pat := v_prefix || '%';
  v_phrase_like := replace(replace(replace(v_phrase, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');
  IF v_q ~ '[[:alnum:]]' THEN
    v_tsq := websearch_to_tsquery('simple', v_q);
  END IF;
  RETURN QUERY
  WITH raw_exact AS MATERIALIZED (
    SELECT m.media_uid, m.media_type, m.release_year,
           (m.title_norm=v_q OR m.original_title_norm=v_q) AS is_primary,
           m.search_rank_score
    FROM public.media_search_catalog m
    WHERE m.title_norm=v_q
       OR m.original_title_norm=v_q
       OR public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[v_q]
       OR (v_phrase <> '' AND public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[v_phrase])
  ), exact_hits AS MATERIALIZED (
    SELECT r.media_uid, 0 AS tier FROM raw_exact r
    WHERE (p_media_type IS NULL OR r.media_type=p_media_type) AND (p_year IS NULL OR r.release_year=p_year)
    ORDER BY r.is_primary DESC, r.search_rank_score DESC, r.media_uid LIMIT 150
  ), raw_prefix AS MATERIALIZED (
    (SELECT m.media_uid, m.media_type, m.release_year, m.search_rank_score
     FROM public.media_search_catalog m
     WHERE m.title_norm LIKE v_prefix_pat ESCAPE E'\\'
     ORDER BY m.title_norm, m.search_rank_score DESC
     LIMIT 300)
    UNION ALL
    (SELECT m.media_uid, m.media_type, m.release_year, m.search_rank_score
     FROM public.media_search_catalog m
     WHERE m.original_title_norm LIKE v_prefix_pat ESCAPE E'\\'
     ORDER BY m.original_title_norm, m.search_rank_score DESC
     LIMIT 300)
  ), prefix_hits AS (
    SELECT r.media_uid, 1 AS tier FROM raw_prefix r
    WHERE (p_media_type IS NULL OR r.media_type=p_media_type) AND (p_year IS NULL OR r.release_year=p_year)
    ORDER BY r.search_rank_score DESC, r.media_uid LIMIT 150
  ), fts_hits AS (
    SELECT m.media_uid, 2 AS tier FROM public.media_search_catalog m
    WHERE v_tsq IS NOT NULL
      AND (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
      AND m.search_tsv @@ v_tsq
    ORDER BY (m.title_norm=v_q OR m.original_title_norm=v_q OR public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[v_q]) DESC,
      ts_rank_cd('{0.1, 0.2, 0.4, 1.0}'::float4[], m.search_tsv, v_tsq) DESC,
      m.search_rank_score DESC, m.media_uid LIMIT 150
  ), indexed_hits AS MATERIALIZED (
    SELECT h.media_uid, min(h.tier) AS tier FROM (SELECT * FROM exact_hits UNION ALL SELECT * FROM prefix_hits UNION ALL SELECT * FROM fts_hits) h GROUP BY h.media_uid
  ), trigram_hits AS (
    SELECT m.media_uid, 3 AS tier FROM public.media_search_catalog m
    WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
      AND NOT EXISTS (SELECT 1 FROM exact_hits)
      AND (SELECT count(*) FROM indexed_hits)<5
      AND m.trgm_title_text % v_q
      AND NOT EXISTS (
        SELECT 1 FROM regexp_split_to_table(v_q, '[^[:alnum:]]+') AS query_token
        WHERE query_token ~ '[0-9]'
          AND m.trgm_title_text !~ ('(^|[^[:alnum:]])' || query_token || '([^[:alnum:]]|$)')
      )
    ORDER BY similarity(m.trgm_title_text,v_q) DESC, m.search_rank_score DESC, m.media_uid LIMIT 150
  ), candidates AS (
    SELECT h.media_uid, min(h.tier) AS tier FROM (SELECT * FROM indexed_hits UNION ALL SELECT * FROM trigram_hits) h
    GROUP BY h.media_uid ORDER BY min(h.tier), h.media_uid LIMIT 150
  )
  SELECT m.media_uid,m.media_type,m.tmdb_id,COALESCE(m.imdb_id,''),m.title,COALESCE(m.release_year,0::smallint),COALESCE(m.poster_path,''),m.search_rank_score
  FROM candidates c JOIN public.media_search_catalog m USING(media_uid)
  CROSS JOIN LATERAL (
    SELECT public.media_search_alias_norms(m.alt_titles, m.former_titles) AS alias_norms,
           public.normalize_search_phrase(m.title_norm) AS norm_title_phrase,
           public.normalize_search_phrase(m.original_title_norm) AS norm_orig_phrase
  ) norm
  ORDER BY
    (m.title_norm=v_q OR m.original_title_norm=v_q OR (v_phrase <> '' AND (norm.norm_title_phrase=v_phrase OR norm.norm_orig_phrase=v_phrase))) DESC,
    (norm.alias_norms @> ARRAY[v_q] OR (v_phrase <> '' AND norm.alias_norms @> ARRAY[v_phrase])) DESC,
    c.tier,
    (v_phrase_like <> '' AND (
      norm.norm_title_phrase LIKE '%' || v_phrase_like || '%' ESCAPE E'\\'
      OR norm.norm_orig_phrase LIKE '%' || v_phrase_like || '%' ESCAPE E'\\'
    )) DESC,
    (v_phrase_like <> '' AND
      EXISTS (SELECT 1 FROM unnest(norm.alias_norms) a WHERE a LIKE '%' || v_phrase_like || '%' ESCAPE E'\\')
    ) DESC,
    CASE WHEN v_tsq IS NOT NULL THEN ts_rank_cd('{0.1, 0.2, 0.4, 1.0}'::float4[], m.search_tsv, v_tsq) ELSE 0 END DESC,
    greatest(
      similarity(m.title_norm,v_q),
      similarity(m.original_title_norm,v_q),
      COALESCE((SELECT max(similarity(a, v_q)) FROM unnest(norm.alias_norms) a), 0)
    ) DESC,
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
