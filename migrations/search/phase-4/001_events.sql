-- Search events stay separate from the imported catalog and are safe to apply
-- repeatedly during Phase 4 rollout.
CREATE TABLE IF NOT EXISTS public.search_query_log (
  search_id text PRIMARY KEY,
  query_norm text NOT NULL,
  mode text NOT NULL CHECK (mode IN ('instant','full')),
  tier_used text NOT NULL CHECK (tier_used IN ('hot','cold','id_shortcut')),
  hot_hit_count integer NOT NULL CHECK (hot_hit_count >= 0),
  result_count integer NOT NULL CHECK (result_count >= 0),
  top_ranking_score real,
  total_latency_ms bigint NOT NULL CHECK (total_latency_ms >= 0),
  clicked_uid text,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS search_query_log_created_idx
  ON public.search_query_log(created_at);

CREATE TABLE IF NOT EXISTS public.search_click_events (
  click_id text PRIMARY KEY,
  search_id text NOT NULL,
  media_uid text NOT NULL,
  tier text NOT NULL CHECK (tier IN ('hot','cold')),
  token_expires_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS search_click_events_search_idx
  ON public.search_click_events(search_id, created_at);
CREATE INDEX IF NOT EXISTS search_click_events_cold_idx
  ON public.search_click_events(created_at, media_uid) WHERE tier='cold';

CREATE OR REPLACE VIEW public.search_telemetry_health AS
SELECT
  count(*) FILTER (WHERE mode='full') AS full_searches_30d,
  round(100.0 * count(*) FILTER (WHERE mode='full' AND tier_used='hot') /
        NULLIF(count(*) FILTER (WHERE mode='full'), 0), 2) AS hot_only_full_search_pct,
  round(100.0 * count(*) FILTER (WHERE result_count=0) / NULLIF(count(*), 0), 2) AS zero_result_pct
FROM public.search_query_log
WHERE created_at >= now() - interval '30 days';

CREATE OR REPLACE VIEW public.search_top_cold_promotions AS
SELECT c.media_uid, m.title, count(*) AS cold_clicks, max(c.created_at) AS last_clicked_at
FROM public.search_click_events c
JOIN public.media_search_catalog m USING (media_uid)
WHERE c.tier='cold' AND c.created_at >= now() - interval '30 days'
GROUP BY c.media_uid, m.title
ORDER BY cold_clicks DESC, last_clicked_at DESC
LIMIT 20;
