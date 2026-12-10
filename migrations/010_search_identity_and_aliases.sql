-- Search Phase 1: preserve former titles as aliases, index verified aliases on
-- both tiers, and rank exact/alias phrase and coverage ahead of popularity.
DO $$
BEGIN
  IF to_regclass('public.media_search_catalog') IS NULL THEN
    RETURN;
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'media_search_catalog' AND column_name = 'title_norm'
  ) THEN
    RETURN;
  END IF;

  ALTER TABLE public.media_search_catalog
    ADD COLUMN IF NOT EXISTS former_titles text[] NOT NULL DEFAULT '{}';

  IF to_regprocedure('public.immutable_unaccent(text)') IS NOT NULL THEN
    CREATE OR REPLACE FUNCTION public.normalize_search_phrase(input text)
    RETURNS text
    LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $fn$
      SELECT btrim(regexp_replace(lower(public.immutable_unaccent(input)), '[^[:alnum:]]+', ' ', 'g'));
    $fn$;

    CREATE OR REPLACE FUNCTION public.media_search_alias_norms(p_alt text[], p_former text[])
    RETURNS text[]
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $fn$
      SELECT COALESCE(array_agg(DISTINCT val), '{}'::text[])
      FROM unnest(COALESCE(p_alt, '{}'::text[]) || COALESCE(p_former, '{}'::text[])) AS raw_title
      CROSS JOIN LATERAL (
        VALUES
          (lower(public.immutable_unaccent(btrim(raw_title)))),
          (public.normalize_search_phrase(raw_title))
      ) AS expanded(val)
      WHERE val <> '';
    $fn$;

    CREATE INDEX IF NOT EXISTS idx_msc_alias_norms_gin
      ON public.media_search_catalog USING GIN (public.media_search_alias_norms(alt_titles, former_titles));

    CREATE OR REPLACE FUNCTION public.search_media_catalog_typed(
      p_query text, p_year smallint DEFAULT NULL, p_media_type text DEFAULT NULL, p_limit integer DEFAULT 20
    ) RETURNS TABLE (
      media_uid text, media_type text, tmdb_id integer, imdb_id text, title text,
      release_year smallint, poster_path text, search_rank_score real
    ) LANGUAGE plpgsql STABLE SET pg_trgm.similarity_threshold = '0.35' AS $fn$
    DECLARE
      v_q text := lower(public.immutable_unaccent(btrim(COALESCE(p_query,''))));
      v_phrase text := public.normalize_search_phrase(COALESCE(p_query,''));
      v_prefix text;
      v_phrase_like text;
      v_limit integer := least(greatest(COALESCE(p_limit,20),1),50);
    BEGIN
      IF v_q = '' THEN RETURN; END IF;
      IF p_media_type IS NOT NULL AND p_media_type NOT IN ('movie','tv') THEN
        RAISE EXCEPTION 'invalid media type';
      END IF;
      v_prefix := replace(replace(replace(v_q, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');
      v_phrase_like := replace(replace(replace(v_phrase, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');
      RETURN QUERY
      WITH params AS (SELECT v_q AS q, v_phrase AS phrase), escaped AS (
        SELECT q, phrase, CASE WHEN q ~ '[[:alnum:]]' THEN websearch_to_tsquery('simple', q) END AS tsq FROM params
      ), exact_hits AS (
        SELECT m.media_uid, 0 AS tier FROM public.media_search_catalog m, escaped p
        WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
          AND (
            m.title_norm=p.q
            OR m.original_title_norm=p.q
            OR public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[p.q]
            OR (p.phrase <> '' AND public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[p.phrase])
          )
        ORDER BY (m.title_norm=p.q OR m.original_title_norm=p.q) DESC, m.search_rank_score DESC, m.media_uid LIMIT 150
      ), prefix_hits AS (
        SELECT m.media_uid, 1 AS tier FROM public.media_search_catalog m, escaped p
        WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
          AND (m.title_norm LIKE v_prefix || '%' ESCAPE E'\\' OR m.original_title_norm LIKE v_prefix || '%' ESCAPE E'\\')
        ORDER BY m.search_rank_score DESC, m.media_uid LIMIT 150
      ), fts_hits AS (
        SELECT m.media_uid, 2 AS tier FROM public.media_search_catalog m, escaped p
        WHERE (p_media_type IS NULL OR m.media_type=p_media_type) AND (p_year IS NULL OR m.release_year=p_year)
          AND p.tsq IS NOT NULL AND m.search_tsv @@ p.tsq
        ORDER BY (m.title_norm=p.q OR m.original_title_norm=p.q OR public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[p.q]) DESC,
          ts_rank_cd('{0.1, 0.2, 0.4, 1.0}'::float4[], m.search_tsv, p.tsq) DESC,
          m.search_rank_score DESC, m.media_uid LIMIT 150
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
      ORDER BY
        (m.title_norm=p.q OR m.original_title_norm=p.q OR (p.phrase <> '' AND (public.normalize_search_phrase(m.title_norm)=p.phrase OR public.normalize_search_phrase(m.original_title_norm)=p.phrase))) DESC,
        (public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[p.q] OR (p.phrase <> '' AND public.media_search_alias_norms(m.alt_titles, m.former_titles) @> ARRAY[p.phrase])) DESC,
        c.tier,
        (v_phrase_like <> '' AND (
          public.normalize_search_phrase(m.title_norm) LIKE '%' || v_phrase_like || '%' ESCAPE E'\\'
          OR public.normalize_search_phrase(m.original_title_norm) LIKE '%' || v_phrase_like || '%' ESCAPE E'\\'
        )) DESC,
        (v_phrase_like <> '' AND
          EXISTS (SELECT 1 FROM unnest(public.media_search_alias_norms(m.alt_titles, m.former_titles)) a WHERE a LIKE '%' || v_phrase_like || '%' ESCAPE E'\\')
        ) DESC,
        CASE WHEN p.tsq IS NOT NULL THEN ts_rank_cd('{0.1, 0.2, 0.4, 1.0}'::float4[], m.search_tsv, p.tsq) ELSE 0 END DESC,
        greatest(
          similarity(m.title_norm,p.q),
          similarity(m.original_title_norm,p.q),
          COALESCE((SELECT max(similarity(a, p.q)) FROM unnest(public.media_search_alias_norms(m.alt_titles, m.former_titles)) a), 0)
        ) DESC,
        m.search_rank_score DESC,m.release_year DESC NULLS LAST,m.media_uid
      LIMIT v_limit;
    END $fn$;
  END IF;

  IF to_regclass('public.media_meili_sync_catalog') IS NOT NULL AND to_regclass('catalog.alt_titles') IS NOT NULL THEN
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
           m.updated_at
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
END $$;
