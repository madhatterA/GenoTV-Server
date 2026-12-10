CREATE OR REPLACE FUNCTION public.parse_score_0_to_100(p_value text)
RETURNS smallint
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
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
$$;

CREATE OR REPLACE FUNCTION public.media_release_recency_boost(p_release_date date)
RETURNS real
LANGUAGE sql STABLE PARALLEL SAFE
AS $$
  SELECT CASE
    WHEN p_release_date BETWEEN CURRENT_DATE - 90 AND CURRENT_DATE + 180 THEN 1.0
    WHEN p_release_date >= CURRENT_DATE - 365 AND p_release_date < CURRENT_DATE - 90 THEN 0.4
    ELSE 0.0
  END::real;
$$;

CREATE OR REPLACE PROCEDURE public.backfill_media_search_catalog(
  p_batch_size integer DEFAULT 5000,
  p_max_batches integer DEFAULT 10
)
LANGUAGE plpgsql
AS $$
DECLARE
  v_after_kind text;
  v_after_id integer;
  v_last_kind text;
  v_last_id integer;
  v_rows integer;
  v_batch integer := 0;
BEGIN
  IF p_batch_size NOT BETWEEN 1 AND 50000 OR p_max_batches NOT BETWEEN 1 AND 100 THEN
    RAISE EXCEPTION 'batch size must be 1..50000 and max batches 1..100';
  END IF;

  LOOP
    SELECT cursor_kind, cursor_tmdb_id INTO v_after_kind, v_after_id
    FROM public.media_search_backfill_state
    WHERE source_name='catalog.titles' FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing catalog.titles checkpoint row'; END IF;

    SELECT kind, tmdb_id INTO v_last_kind, v_last_id
    FROM (
      SELECT kind, tmdb_id FROM catalog.titles
      WHERE (kind, tmdb_id) > (v_after_kind, v_after_id)
      ORDER BY kind, tmdb_id LIMIT p_batch_size
    ) batch
    ORDER BY kind DESC, tmdb_id DESC LIMIT 1;
    IF NOT FOUND THEN RETURN; END IF;

    WITH batch AS MATERIALIZED (
      SELECT t.* FROM catalog.titles t
      WHERE (t.kind, t.tmdb_id) > (v_after_kind, v_after_id)
        AND (t.kind, t.tmdb_id) <= (v_last_kind, v_last_id)
    ), enriched AS (
      SELECT t.*, r.imdb_rating, r.imdb_votes,
             public.parse_score_0_to_100(r.rt) AS rt_score,
             public.parse_score_0_to_100(r.metacritic) AS meta_score,
             a.alt_titles, p.poster_path
      FROM batch t
      LEFT JOIN catalog.ratings r ON r.imdb_id=t.imdb_id
      LEFT JOIN LATERAL (
        SELECT array_agg(dedup.title ORDER BY dedup.ordering, dedup.title) AS alt_titles
        FROM (
          SELECT DISTINCT ON (lower(btrim(x.title))) x.title, x.ordering
          FROM catalog.alt_titles x
          WHERE x.imdb_id = t.imdb_id
            AND x.title IS NOT NULL
            AND btrim(x.title) <> ''
          ORDER BY lower(btrim(x.title)), x.ordering, x.title
        ) dedup
      ) a ON true
      LEFT JOIN LATERAL (
        SELECT i.path AS poster_path FROM catalog.image_links i
        WHERE i.kind=t.kind AND i.tmdb_id=t.tmdb_id AND i.role='poster' AND i.path<>''
        ORDER BY (i.source='tmdb') DESC, i.rank, i.source LIMIT 1
      ) p ON true
    ), normalized AS (
      SELECT e.*,
        lower(public.immutable_unaccent(COALESCE(NULLIF(e.title,''), NULLIF(e.original_title,''), e.kind || ' ' || e.tmdb_id))) AS title_norm,
        lower(public.immutable_unaccent(COALESCE(e.original_title,''))) AS original_title_norm,
        lower(public.immutable_unaccent(COALESCE(NULLIF(e.title,''), NULLIF(e.original_title,''), e.kind || ' ' || e.tmdb_id) || ' ' || COALESCE(e.original_title,''))) AS trgm_title_text
      FROM enriched e
    )
    INSERT INTO public.media_search_catalog (
      media_uid, media_type, tmdb_id, imdb_id, title, original_title, alt_titles,
      director_names, top_cast_names, genres, original_language, release_year, poster_path,
      imdb_rating, imdb_votes, tmdb_rating, tmdb_votes, tmdb_popularity, tmdb_popularity_observed_at, rt_score, meta_score,
      search_rank_score, in_hot_index, title_norm, original_title_norm, trgm_title_text, search_tsv, updated_at
    )
    SELECT n.kind || '_' || n.tmdb_id, n.kind, n.tmdb_id, n.imdb_id,
      COALESCE(NULLIF(n.title,''), NULLIF(n.original_title,''), n.kind || ' ' || n.tmdb_id),
      n.original_title, COALESCE(n.alt_titles, '{}'), COALESCE(n.directors, '{}'),
      COALESCE(n.cast_names, '{}'), COALESCE(n.genres, '{}'), n.original_language,
      COALESCE(n.year, EXTRACT(YEAR FROM n.release_date)::smallint), n.poster_path,
      n.imdb_rating, GREATEST(COALESCE(n.imdb_votes,0),0), n.tmdb_rating,
      GREATEST(COALESCE(n.tmdb_votes,0),0), GREATEST(COALESCE(n.popularity,0),0),
      CASE WHEN n.popularity IS NOT NULL THEN n.tmdb_api_fetched_at ELSE NULL END,
      n.rt_score, n.meta_score,
      LEAST(100.0, GREATEST(0.0, 12.0 * (
        0.60 * log(10, GREATEST(COALESCE(n.imdb_votes,0),0)::numeric + 1) +
        0.25 * log(10, GREATEST(COALESCE(n.popularity,0),0)::numeric + 1) +
        0.15 * log(10, GREATEST(COALESCE(n.tmdb_votes,0),0)::numeric + 1) +
        public.media_release_recency_boost(n.release_date)
      ) * CASE WHEN n.poster_path IS NULL OR COALESCE(n.year, EXTRACT(YEAR FROM n.release_date)::smallint) IS NULL
               THEN 0.5 ELSE 1.0 END)),
      false, n.title_norm, n.original_title_norm, n.trgm_title_text,
      setweight(to_tsvector('simple', public.immutable_unaccent(COALESCE(n.title,''))), 'A') ||
      setweight(to_tsvector('simple', public.immutable_unaccent(COALESCE(n.original_title,''))), 'A') ||
      setweight(to_tsvector('simple', public.immutable_unaccent(array_to_string(COALESCE(n.alt_titles,'{}'), ' '))), 'B') ||
      setweight(to_tsvector('simple', public.immutable_unaccent(array_to_string(COALESCE(n.directors,'{}') || COALESCE(n.cast_names,'{}'), ' '))), 'C'),
      now()
    FROM normalized n
    ON CONFLICT (media_uid) DO UPDATE SET
      media_type=EXCLUDED.media_type, tmdb_id=EXCLUDED.tmdb_id, imdb_id=EXCLUDED.imdb_id,
      title=EXCLUDED.title, original_title=EXCLUDED.original_title, alt_titles=EXCLUDED.alt_titles,
      director_names=EXCLUDED.director_names, top_cast_names=EXCLUDED.top_cast_names,
      genres=EXCLUDED.genres, original_language=EXCLUDED.original_language,
      release_year=EXCLUDED.release_year, poster_path=EXCLUDED.poster_path,
      imdb_rating=EXCLUDED.imdb_rating, imdb_votes=EXCLUDED.imdb_votes,
      tmdb_rating=EXCLUDED.tmdb_rating, tmdb_votes=EXCLUDED.tmdb_votes,
      tmdb_popularity=EXCLUDED.tmdb_popularity,
      tmdb_popularity_observed_at=EXCLUDED.tmdb_popularity_observed_at,
      rt_score=EXCLUDED.rt_score,
      meta_score=EXCLUDED.meta_score, search_rank_score=EXCLUDED.search_rank_score,
      former_titles=(
        SELECT COALESCE(array_agg(DISTINCT t) FILTER (WHERE t IS NOT NULL AND btrim(t) <> ''), '{}'::text[])
        FROM unnest(
          public.media_search_catalog.former_titles
          || CASE WHEN lower(btrim(public.media_search_catalog.title)) <> lower(btrim(EXCLUDED.title))
                    AND lower(btrim(public.media_search_catalog.title)) <> lower(btrim(COALESCE(EXCLUDED.original_title, '')))
                  THEN ARRAY[public.media_search_catalog.title] ELSE '{}'::text[] END
          || CASE WHEN COALESCE(public.media_search_catalog.original_title, '') <> ''
                    AND lower(btrim(public.media_search_catalog.original_title)) <> lower(btrim(EXCLUDED.title))
                    AND lower(btrim(public.media_search_catalog.original_title)) <> lower(btrim(COALESCE(EXCLUDED.original_title, '')))
                  THEN ARRAY[public.media_search_catalog.original_title] ELSE '{}'::text[] END
        ) AS t
      ),
      title_norm=EXCLUDED.title_norm, original_title_norm=EXCLUDED.original_title_norm,
      trgm_title_text=EXCLUDED.trgm_title_text,
      search_tsv=EXCLUDED.search_tsv || setweight(to_tsvector('simple', public.immutable_unaccent(array_to_string(
        public.media_search_catalog.former_titles
        || CASE WHEN lower(btrim(public.media_search_catalog.title)) <> lower(btrim(EXCLUDED.title))
                  AND lower(btrim(public.media_search_catalog.title)) <> lower(btrim(COALESCE(EXCLUDED.original_title, '')))
                THEN ARRAY[public.media_search_catalog.title] ELSE '{}'::text[] END
        || CASE WHEN COALESCE(public.media_search_catalog.original_title, '') <> ''
                  AND lower(btrim(public.media_search_catalog.original_title)) <> lower(btrim(EXCLUDED.title))
                  AND lower(btrim(public.media_search_catalog.original_title)) <> lower(btrim(COALESCE(EXCLUDED.original_title, '')))
                THEN ARRAY[public.media_search_catalog.original_title] ELSE '{}'::text[] END, ' '))), 'B'),
      updated_at=GREATEST(clock_timestamp(), public.media_search_catalog.updated_at + interval '1 microsecond');
    GET DIAGNOSTICS v_rows = ROW_COUNT;

    UPDATE public.media_search_backfill_state
    SET cursor_kind=v_last_kind, cursor_tmdb_id=v_last_id, updated_at=now()
    WHERE source_name='catalog.titles';
    COMMIT;
    v_batch := v_batch + 1;
    RAISE NOTICE 'backfill batch % committed: % rows through %_%', v_batch, v_rows, v_last_kind, v_last_id;
    EXIT WHEN v_batch >= p_max_batches;
  END LOOP;
END;
$$;
