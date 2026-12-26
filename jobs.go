package main

// Plan 7.8: the background jobs — hit flush, stale refresh, hot keys, seed,
// prune — plus 7.13's daily IMDb ratings file import and RT top-up.

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// seedLists: 7.8 seed (first day only): list pages per preload language, then
// the title row for every id not yet stored.
var seedLists = []struct {
	path  string
	pages int
	kind  string
}{
	{"trending/movie/day", 10, "movie"}, {"trending/movie/week", 10, "movie"},
	{"trending/tv/day", 10, "tv"}, {"trending/tv/week", 10, "tv"},
	{"movie/popular", 50, "movie"}, {"movie/top_rated", 50, "movie"},
	{"movie/now_playing", 10, "movie"}, {"movie/upcoming", 10, "movie"},
	{"tv/popular", 50, "tv"}, {"tv/top_rated", 50, "tv"},
	{"tv/on_the_air", 10, "tv"}, {"tv/airing_today", 10, "tv"},
}

func (s *server) runJobs(ctx context.Context) {
	tick(ctx, time.Minute, s.flushHits)
	tick(ctx, time.Second, s.processTMDBCatalogueBatch)
	tick(ctx, time.Second, s.processTMDBAuthoritativeResponse)
	tick(ctx, time.Second, s.processTMDBAuthoritativeFetch)
	tick(ctx, 30*time.Second, s.backfillMissingTVSeasons)
	tick(ctx, time.Second, s.processTMDBIdentityResolution)
	tick(ctx, 10*time.Minute, func(ctx context.Context) {
		s.refreshStale(ctx)
		s.omdbTopUp(ctx)
	})
	tick(ctx, 6*time.Hour, s.refreshHot)
	tick(ctx, 12*time.Hour, s.refreshTrending)
	tickAt(ctx, 3, s.pruneNow)      // daily 03:00 UTC
	tickAt(ctx, 9, s.importRatings) // daily 09:00 UTC
	go s.backfillMissingTVSeasons(ctx)
	go s.seedIfNeeded(ctx)
}

func tick(ctx context.Context, every time.Duration, fn func(context.Context)) {
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				fn(ctx)
			}
		}
	}()
}

// tickAt runs fn daily at the given UTC hour.
func tickAt(ctx context.Context, hourUTC int, fn func(context.Context)) {
	go func() {
		for {
			now := time.Now().UTC()
			next := time.Date(now.Year(), now.Month(), now.Day(), hourUTC, 0, 0, 0, time.UTC)
			if !next.After(now) {
				next = next.Add(24 * time.Hour)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(next)):
				fn(ctx)
			}
		}
	}()
}

// Refresh the first page on a fixed cadence even when nobody opens the app.
func (s *server) refreshTrending(ctx context.Context) {
	if !populationEnabled() {
		return
	}
	for _, path := range []string{"trending/movie/week", "trending/tv/week"} {
		q := url.Values{"page": {"1"}, "language": {"en-US"}}
		key, err := canonicalKey(path, q)
		if err != nil {
			s.log.Error("trending key failed", "path", path, "err", err)
			continue
		}
		f, err := s.tmdb.fetchOne(ctx, key, path, q, "list", true)
		if err != nil || f.status != http.StatusOK {
			s.log.Warn("trending refresh failed", "path", path, "err", err)
			continue
		}
		if err := s.store.put(ctx, &putRequest{key: key, kind: f.kind, status: f.status, body: f.body, etag: f.etag, fresh: time.Now().Add(12 * time.Hour)}); err != nil {
			s.log.Error("trending save failed", "path", path, "err", err)
		}
	}
}

func (s *server) flushHits(ctx context.Context) {
	m := s.hits.swap()
	if len(m) == 0 {
		return
	}
	if err := s.store.flushHits(ctx, m); err != nil {
		s.log.Error("hit flush failed", "keys", len(m), "err", err)
		for k, n := range m { // do not lose the counts
			s.hits.merge(k, n)
		}
	}
}

// refreshStale: up to 300 stale rows that had at least one hit in the last
// 30 days, most-requested first; rows nobody asked for stay stale (7.8).
func (s *server) refreshStale(ctx context.Context) {
	if !populationEnabled() {
		return
	}
	keys, err := s.store.staleWithHits(ctx, 300)
	if err != nil {
		s.log.Error("stale select failed", "err", err)
		return
	}
	for _, k := range keys {
		if ctx.Err() != nil {
			return
		}
		s.refreshKey(ctx, k, true)
	}
	s.log.Info("refresh pass", "stale_with_hits", len(keys))
}

// refreshHot: the 2,000 keys with the most hits in the last 7 days whose row
// goes stale within the next 6 h, refreshed early (7.8).
func (s *server) refreshHot(ctx context.Context) {
	if !populationEnabled() {
		return
	}
	keys, err := s.store.hotKeys(ctx, 2000, "6 hours")
	if err != nil {
		s.log.Error("hot keys select failed", "err", err)
		return
	}
	for _, k := range keys {
		if ctx.Err() != nil {
			return
		}
		s.refreshKey(ctx, k, true)
	}
	s.log.Info("hot keys pass", "keys", len(keys))
}

func (s *server) pruneNow(ctx context.Context) {
	if err := s.store.prune(ctx); err != nil {
		s.log.Error("prune failed", "err", err)
		return
	}
	s.log.Info("prune done")
}

// seedIfNeeded: once, when responses has < 1,000 title rows (first day only,
// before there are any hits). Idempotent: fresh rows are skipped.
func (s *server) seedIfNeeded(ctx context.Context) {
	if !populationEnabled() {
		s.log.Info("seed disabled (POPULATION env)")
		return
	}
	// The owner pauses population (SEED=off in /etc/genometa/.env via
	// env-sync.sh) so the TMDB limit is spent gradually, not on day one.
	if getenv("SEED", "on") != "on" {
		s.log.Info("seed disabled (SEED env)")
		return
	}
	if s.tmdb.token == "" {
		s.log.Warn("seed skipped: no TMDB token yet; it will run when the token is in place")
		return
	}
	n, err := s.store.countTitles(ctx)
	if err != nil {
		s.log.Error("seed count failed", "err", err)
		return
	}
	if n >= 1000 {
		s.log.Info("seed skipped", "title_rows", n)
		return
	}
	start := time.Now()
	for _, lang := range s.preload {
		for _, l := range seedLists {
			ids := []int{}
			for p := 1; p <= l.pages; p++ {
				if ctx.Err() != nil {
					return
				}
				q := map[string][]string{"language": {lang}, "page": {strconv.Itoa(p)}}
				key, err := canonicalKey(l.path, q)
				if err != nil {
					s.log.Warn("seed list path rejected", "path", l.path, "err", err)
					continue
				}
				if res, err := s.store.get(ctx, key); err == nil && res != nil && res.fresh.After(time.Now()) {
					continue // already seeded by a previous run
				}
				res, err := s.fetchSingle(ctx, key, l.path, q, classifyKind(l.path), true)
				if err != nil {
					s.log.Warn("seed list failed", "key", key, "err", err)
					continue
				}
				if res.status == 200 {
					ids = append(ids, listIDs(gunzipBytes(res.body))...)
				}
			}
			for _, id := range ids {
				if ctx.Err() != nil {
					return
				}
				path := l.kind + "/" + strconv.Itoa(id)
				key := path + "?language=" + lang
				if res, err := s.store.get(ctx, key); err == nil && res != nil && res.fresh.After(time.Now()) {
					continue
				}
				if _, err := s.fetchSingle(ctx, key, path,
					map[string][]string{"language": {lang}}, l.kind, true); err != nil {
					s.log.Warn("seed title failed", "key", key, "err", err)
				}
			}
		}
	}
	s.log.Info("seed done", "langs", strings.Join(s.preload, ","), "took", time.Since(start).Round(time.Second))
}

func classifyKind(path string) string {
	k, _ := classify(path)
	return k
}

func listIDs(body []byte) []int {
	j := decodeBody(body)
	if j == nil {
		return nil
	}
	var out []int
	for _, e := range asSlice(j["results"]) {
		if id, ok := e["id"].(float64); ok {
			out = append(out, int(id))
		}
	}
	return out
}

// importRatings: 7.13 daily job — IMDb's own ratings file, one a day; a bad
// or half file changes nothing (>= 1M rows and >= 98% of the current count).
func (s *server) importRatings(ctx context.Context) {
	client := &http.Client{Timeout: 120 * time.Second}
	res, err := client.Get(s.ratingsURL)
	if err != nil {
		s.log.Error("ratings download failed", "err", err)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		s.log.Error("ratings download status", "code", res.StatusCode)
		return
	}
	zr, err := gzip.NewReader(res.Body)
	if err != nil {
		s.log.Error("ratings gunzip failed", "err", err)
		return
	}
	defer zr.Close()

	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		s.log.Error("ratings conn failed", "err", err)
		return
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		s.log.Error("ratings tx failed", "err", err)
		return
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE ratings_imp
		(tconst text, averageRating real, numVotes integer) ON COMMIT DROP`); err != nil {
		s.log.Error("ratings temp table failed", "err", err)
		return
	}
	rows := [][]any{}
	first := true
	buf, err := io.ReadAll(zr)
	if err != nil {
		s.log.Error("ratings read failed", "err", err)
		return
	}
	for _, line := range strings.Split(string(buf), "\n") {
		if first {
			first = false
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 3 {
			continue
		}
		r, err1 := strconv.ParseFloat(f[1], 32)
		v, err2 := strconv.Atoi(f[2])
		if err1 != nil || err2 != nil {
			continue
		}
		rows = append(rows, []any{f[0], float32(r), v})
	}
	if len(rows) < 1_000_000 {
		s.log.Error("ratings file too small; nothing written", "rows", len(rows))
		return
	}
	var cur int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM catalog.ratings`).Scan(&cur); err != nil {
		s.log.Error("ratings count failed", "err", err)
		return
	}
	if cur > 0 && len(rows) < cur*98/100 {
		s.log.Error("ratings file shrank; nothing written", "rows", len(rows), "current", cur)
		return
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"ratings_imp"},
		[]string{"tconst", "averagerating", "numvotes"}, pgx.CopyFromRows(rows)); err != nil {
		s.log.Error("ratings copy failed", "err", err)
		return
	}
	if _, err := tx.Exec(ctx, `INSERT INTO catalog.ratings (imdb_id, imdb_rating, imdb_votes, imdb_as_of)
		SELECT tconst, averageRating, numVotes, current_date FROM ratings_imp
		WHERE tconst ~ '^tt\d+$' AND averageRating BETWEEN 1 AND 10
		ON CONFLICT (imdb_id) DO UPDATE SET
		  imdb_rating = EXCLUDED.imdb_rating, imdb_votes = EXCLUDED.imdb_votes,
		  imdb_as_of = EXCLUDED.imdb_as_of`); err != nil {
		s.log.Error("ratings upsert failed", "err", err)
		return
	}
	if err := syncImportedRatingsProjection(ctx, tx); err != nil {
		s.log.Error("ratings search projection failed", "err", err)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		s.log.Error("ratings commit failed", "err", err)
		return
	}
	s.log.Info("ratings imported", "rows", len(rows))
}

func syncImportedRatingsProjection(ctx context.Context, tx pgx.Tx) error {
	var ready bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.media_search_catalog') IS NOT NULL
		AND to_regclass('catalog.titles') IS NOT NULL
		AND (SELECT count(*) FROM information_schema.columns
		     WHERE table_schema='public' AND table_name='media_search_catalog'
		       AND column_name IN ('imdb_id','imdb_rating','imdb_votes','tmdb_votes','tmdb_popularity','poster_path','release_year','search_rank_score','updated_at')) = 9`).Scan(&ready); err != nil || !ready {
		return err
	}
	_, err := tx.Exec(ctx, `
WITH src AS (
  SELECT m.media_uid,
         r.averageRating AS next_imdb_rating,
         GREATEST(COALESCE(r.numVotes, 0), 0) AS next_imdb_votes,
         LEAST(100.0, GREATEST(0.0, 12.0 * (
           0.60 * log(10, GREATEST(COALESCE(r.numVotes, 0), 0)::numeric + 1) +
           0.25 * log(10, GREATEST(COALESCE(m.tmdb_popularity, 0), 0)::numeric + 1) +
           0.15 * log(10, GREATEST(COALESCE(m.tmdb_votes, 0), 0)::numeric + 1) +
           CASE
             WHEN t.release_date BETWEEN CURRENT_DATE - 90 AND CURRENT_DATE + 180 THEN 1.0
             WHEN t.release_date >= CURRENT_DATE - 365 AND t.release_date < CURRENT_DATE - 90 THEN 0.4
             ELSE 0.0
           END
         ) * CASE WHEN m.poster_path IS NULL OR COALESCE(m.release_year, EXTRACT(YEAR FROM t.release_date)::smallint) IS NULL
                  THEN 0.5 ELSE 1.0 END))::real AS next_rank_score
  FROM ratings_imp r
  JOIN public.media_search_catalog m ON m.imdb_id = r.tconst
  LEFT JOIN catalog.titles t ON t.kind = m.media_type AND t.tmdb_id = m.tmdb_id
  WHERE r.tconst ~ '^tt\d+$' AND r.averageRating BETWEEN 1 AND 10
)
UPDATE public.media_search_catalog m
SET imdb_rating = s.next_imdb_rating,
    imdb_votes = s.next_imdb_votes,
    search_rank_score = s.next_rank_score,
    updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
FROM src s
WHERE m.media_uid = s.media_uid
  AND (
    m.imdb_rating IS DISTINCT FROM s.next_imdb_rating OR
    m.imdb_votes IS DISTINCT FROM s.next_imdb_votes OR
    m.search_rank_score IS DISTINCT FROM s.next_rank_score
  )`)
	return err
}
