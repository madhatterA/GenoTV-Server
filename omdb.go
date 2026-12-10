package main

// Plan 7.13: scores answered from the catalog in OMDb's own shape, so the
// app never depends on OMDb's free key; Rotten Tomatoes is topped up through
// a persistent live/backfill quota, most-requested first, re-checked after 90 days.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/singleflight"
)

const (
	omdbDailyLimitDefault = 1000
	omdbBackfillDefault   = 400
	omdbSafetyBuffer      = 50
	omdbLiveFloor         = 100
)

const (
	quotaLive     = "live"
	quotaBackfill = "backfill"
)

var reImdbID = regexp.MustCompile(`^tt\d{7,9}$`)

type omdbState struct {
	key              string // empty = RT top-up disabled, scores still answered
	base             string // tests point this at an httptest server
	dailyLimit       int
	backfillCap      int
	now              func() time.Time
	http             *http.Client
	pool             *pgxpool.Pool
	log              *slog.Logger
	sf               singleflight.Group
	totalCalls       atomic.Int64
	totalErrs        atomic.Int64
	totalRateLimited atomic.Int64
}

func newOmdbState(key string, pool *pgxpool.Pool, log *slog.Logger) *omdbState {
	dailyLimit := quotaSetting("OMDB_DAILY_LIMIT", omdbDailyLimitDefault, log)
	backfillCap := quotaSetting("OMDB_BACKFILL_CAP", omdbBackfillDefault, log)
	if dailyLimit <= omdbSafetyBuffer || backfillCap < 1 || backfillCap > dailyLimit-omdbSafetyBuffer {
		if log != nil {
			log.Warn("invalid OMDb quota settings; using defaults", "daily_limit", dailyLimit, "backfill_cap", backfillCap)
		}
		dailyLimit, backfillCap = omdbDailyLimitDefault, omdbBackfillDefault
	}
	o := &omdbState{
		key: key, base: "https://www.omdbapi.com",
		dailyLimit: dailyLimit, backfillCap: backfillCap, now: time.Now,
		http: &http.Client{Timeout: 10 * time.Second}, pool: pool, log: log,
	}
	return o
}

func quotaSetting(name string, fallback int, log *slog.Logger) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err == nil && n >= 0 {
		return n
	}
	if log != nil {
		log.Warn("invalid integer quota setting; using default", "setting", name)
	}
	return fallback
}

func (o *omdbState) reserveQuota(ctx context.Context, now time.Time, bucket string) (bool, error) {
	if o.pool == nil || (bucket != quotaLive && bucket != quotaBackfill) {
		return false, errors.New("OMDb quota store unavailable")
	}
	var live, backfill int
	err := o.pool.QueryRow(ctx, `INSERT INTO api_quota_ledger
		(provider, quota_date, live_used, backfill_used)
		SELECT 'omdb', ($1::timestamptz AT TIME ZONE 'UTC')::date,
			CASE WHEN $2='live' THEN 1 ELSE 0 END,
			CASE WHEN $2='backfill' THEN 1 ELSE 0 END
		WHERE NOT EXISTS (SELECT 1 FROM api_quota_ledger
			WHERE provider='omdb' AND circuit_open_until > $1)
		ON CONFLICT (provider, quota_date) DO UPDATE
		SET live_used = api_quota_ledger.live_used + CASE WHEN $2='live' THEN 1 ELSE 0 END,
		    backfill_used = api_quota_ledger.backfill_used + CASE WHEN $2='backfill' THEN 1 ELSE 0 END,
		    updated_at = now()
		WHERE NOT EXISTS (SELECT 1 FROM api_quota_ledger AS circuit
			WHERE circuit.provider='omdb' AND circuit.circuit_open_until > $1)
		  AND CASE WHEN $2='live' THEN
			(api_quota_ledger.live_used + api_quota_ledger.backfill_used) < ($3::integer - $5::integer)
		  ELSE (api_quota_ledger.backfill_used < $4 AND
			(api_quota_ledger.live_used + api_quota_ledger.backfill_used) < ($3::integer - $5::integer)) OR (
			EXTRACT(HOUR FROM ($1::timestamptz AT TIME ZONE 'UTC')) >= 22
			AND ($1::timestamptz AT TIME ZONE 'UTC')::time < time '23:45'
			AND (api_quota_ledger.live_used + api_quota_ledger.backfill_used) < ($3::integer - $5::integer - $6::integer)
		  ) END
		RETURNING live_used, backfill_used`, now.UTC(), bucket, o.dailyLimit,
		o.backfillCap, omdbSafetyBuffer, omdbLiveFloor).Scan(&live, &backfill)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (o *omdbState) tripCircuit(ctx context.Context, now time.Time) error {
	_, err := o.pool.Exec(ctx, `UPDATE api_quota_ledger
		SET circuit_open_until = ((($1::timestamptz AT TIME ZONE 'UTC')::date + 1)::timestamp AT TIME ZONE 'UTC')
			+ interval '15 minutes',
		    updated_at = now()
		WHERE provider = 'omdb' AND quota_date = ($1::timestamptz AT TIME ZONE 'UTC')::date`, now.UTC())
	return err
}

func (o *omdbState) negativeCached(ctx context.Context, id string, now time.Time) (bool, error) {
	var cached bool
	err := o.pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM upstream_negative_cache
		WHERE provider='omdb' AND external_id=$1 AND expires_at > $2
	)`, id, now.UTC()).Scan(&cached)
	return cached, err
}

func (o *omdbState) deferLiveMiss(ctx context.Context, id string) error {
	_, err := o.pool.Exec(ctx, `INSERT INTO ingestion_queue
		(provider, media_type, external_id, priority)
		VALUES ('omdb', 'unknown', $1, 10)
		ON CONFLICT (provider, media_type, external_id) DO UPDATE
		SET priority = LEAST(ingestion_queue.priority, EXCLUDED.priority),
		    status = CASE WHEN ingestion_queue.status='processing' THEN 'processing' ELSE 'pending' END,
		    next_retry_at = LEAST(ingestion_queue.next_retry_at, now()),
		    updated_at = now()`, id)
	return err
}

type omdbAnswer struct {
	Response   string       `json:"Response"`
	ImdbID     string       `json:"imdbID,omitempty"`
	ImdbRating string       `json:"imdbRating,omitempty"`
	ImdbVotes  string       `json:"imdbVotes,omitempty"`
	Ratings    []omdbRating `json:"Ratings,omitempty"`
	Error      string       `json:"Error,omitempty"`
}

func (s *server) quotaStatusHandler(w http.ResponseWriter, r *http.Request) {
	peer, _, err := net.SplitHostPort(r.RemoteAddr)
	peerIP, client := net.ParseIP(peer), net.ParseIP(clientIP(r))
	if err != nil || peerIP == nil || !peerIP.IsLoopback() || client == nil || !client.IsLoopback() {
		http.NotFound(w, r)
		return
	}
	if s.pool == nil {
		http.Error(w, "quota status unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	var omdb struct {
		QuotaDate      time.Time  `json:"quota_date"`
		LiveUsed       int        `json:"live_used"`
		BackfillUsed   int        `json:"backfill_used"`
		CircuitOpenTil *time.Time `json:"circuit_open_until,omitempty"`
	}
	omdb.QuotaDate = time.Now().UTC().Truncate(24 * time.Hour)
	err = s.pool.QueryRow(r.Context(), `SELECT quota_date, live_used, backfill_used, circuit_open_until
		FROM api_quota_ledger WHERE provider='omdb'
		AND quota_date=(now() AT TIME ZONE 'UTC')::date`).Scan(
		&omdb.QuotaDate, &omdb.LiveUsed, &omdb.BackfillUsed, &omdb.CircuitOpenTil)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		s.log.Error("quota status query failed", "err", err)
		http.Error(w, "quota status unavailable", http.StatusInternalServerError)
		return
	}
	type backlog struct {
		Provider string `json:"provider"`
		Priority int    `json:"priority"`
		Count    int    `json:"count"`
	}
	rows, err := s.pool.Query(r.Context(), `SELECT provider, priority, count(*)
		FROM ingestion_queue WHERE status IN ('pending','processing')
		GROUP BY provider, priority ORDER BY provider, priority`)
	if err != nil {
		s.log.Error("quota backlog query failed", "err", err)
		http.Error(w, "quota status unavailable", http.StatusInternalServerError)
		return
	}
	backlogs := make([]backlog, 0)
	for rows.Next() {
		var item backlog
		if err := rows.Scan(&item.Provider, &item.Priority, &item.Count); err != nil {
			rows.Close()
			s.log.Error("quota backlog scan failed", "err", err)
			http.Error(w, "quota status unavailable", http.StatusInternalServerError)
			return
		}
		backlogs = append(backlogs, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		s.log.Error("quota backlog read failed", "err", err)
		http.Error(w, "quota status unavailable", http.StatusInternalServerError)
		return
	}
	rows.Close()
	remaining := max(oQuotaUsable(s.omdb)-omdb.LiveUsed-omdb.BackfillUsed, 0)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"omdb": map[string]any{
			"quota_date": omdb.QuotaDate, "live_used": omdb.LiveUsed,
			"backfill_used": omdb.BackfillUsed, "remaining_usable": remaining,
			"circuit_open_until": omdb.CircuitOpenTil,
		},
		"tmdb":    map[string]any{"persistent_quota": false},
		"backlog": backlogs,
	})
}

func oQuotaUsable(o *omdbState) int {
	if o == nil {
		return omdbDailyLimitDefault - omdbSafetyBuffer
	}
	return o.dailyLimit - omdbSafetyBuffer
}

type omdbRating struct {
	Source string `json:"Source"`
	Value  string `json:"Value"`
}

// omdbHandler: only the `i` setting, ^tt\d{7,9}$; anything else -> 400.
// No row -> {"Response":"False","Error":"Not found"}, as OMDb does.
func (s *server) omdbHandler(w http.ResponseWriter, r *http.Request) {
	s.serveRatings(w, r, false)
}

func (s *server) catalogueRatingsHandler(w http.ResponseWriter, r *http.Request) {
	s.serveRatings(w, r, true)
}

func (s *server) serveRatings(w http.ResponseWriter, r *http.Request, databaseOnly bool) {
	q := r.URL.Query()
	id := q.Get("i")
	if len(q) != 1 || !reImdbID.MatchString(id) {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "i=<imdb id> only", http.StatusBadRequest)
		return
	}
	var rating, rt *string
	var votes *int
	var rtChecked *time.Time
	err := s.pool.QueryRow(r.Context(),
		`SELECT imdb_rating::text, rt, imdb_votes, rt_checked_at
		 FROM catalog.ratings WHERE imdb_id=$1`, id).
		Scan(&rating, &rt, &votes, &rtChecked)
	if errors.Is(err, pgx.ErrNoRows) {
		s.writeOmdb(w, r, omdbAnswer{Response: "False", Error: "Not found"}, time.Hour)
		if !databaseOnly {
			s.hits.add("omdb/" + id)
		}
		return
	}
	if err != nil {
		s.log.Error("omdb read failed", "err", err)
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "db error", http.StatusInternalServerError)
		return
	}
	a := omdbAnswer{Response: "True", ImdbID: id}
	if rating != nil {
		a.ImdbRating = *rating
	}
	if votes != nil {
		a.ImdbVotes = commaThousands(*votes)
	}
	known := rt != nil && *rt != ""
	if known {
		a.Ratings = []omdbRating{{Source: "Rotten Tomatoes", Value: *rt}}
	}
	// 7.13 headers: 24 h edge when RT is known, 1 h while it is not.
	edge := time.Hour
	if known {
		edge = 24 * time.Hour
	}
	s.writeOmdb(w, r, a, edge)
	if databaseOnly {
		return
	}
	s.hits.add("omdb/" + id)
	// A live lookup only starts enrichment; the database reservation decides
	// whether the live or backfill bucket still has room.
	if populationEnabled() && s.omdb != nil && s.omdb.key != "" && rtChecked == nil {
		if s.limits.allow(clientIP(r), true) {
			go s.omdb.fetchRT(id, quotaLive)
		}
	}
}

func (s *server) writeOmdb(w http.ResponseWriter, r *http.Request, a omdbAnswer, edge time.Duration) {
	body, err := json.Marshal(a)
	if err != nil {
		http.Error(w, "encode error", http.StatusInternalServerError)
		return
	}
	gz := gzipBytes(body)
	sum := sha256.Sum256(gz)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	h.Set("Cache-Control", fmt.Sprintf("public, max-age=%d, s-maxage=%d",
		int(time.Hour.Seconds()), int(edge.Seconds())))
	if r.Header.Get("Accept-Encoding") != "" && containsToken(r.Header.Get("Accept-Encoding"), "gzip") {
		h.Set("Content-Encoding", "gzip")
		w.Write(gz)
	} else {
		w.Write(body)
	}
}

// fetchRT asks OMDb once per title and stores the answer (7.13: NULL = not
// asked yet; an empty string means OMDb has none). 401/429 stops asking until the next day.
func (o *omdbState) fetchRT(id, bucket string) {
	o.fetchRTComplete(id, bucket)
}

// fetchRTComplete reports whether this attempt reached a terminal result.
// A pre-existing catalog timestamp cannot prove this attempt refreshed it.
func (o *omdbState) fetchRTComplete(id, bucket string) bool {
	if !populationEnabled() || o.key == "" || o.pool == nil {
		return false
	}
	cacheCtx, cacheCancel := context.WithTimeout(context.Background(), 2*time.Second)
	cached, cacheErr := o.negativeCached(cacheCtx, id, o.now())
	cacheCancel()
	if cacheErr != nil {
		o.log.Error("omdb negative-cache lookup failed", "id", id, "err", cacheErr)
		return false
	}
	if cached {
		return true
	}
	value, _, _ := o.sf.Do("omdb:"+id, func() (any, error) {
		quotaCtx, quotaCancel := context.WithTimeout(context.Background(), 5*time.Second)
		reserved, reserveErr := o.reserveQuota(quotaCtx, o.now(), bucket)
		quotaCancel()
		if reserveErr != nil {
			o.log.Error("omdb quota reservation failed", "id", id, "err", reserveErr)
			return false, nil
		}
		if !reserved {
			if bucket == quotaLive {
				if err := o.deferLiveMiss(context.Background(), id); err != nil {
					o.log.Error("omdb deferred-enrichment enqueue failed", "id", id, "err", err)
				}
			}
			return false, nil
		}
		u := o.base + "/?i=" + url.QueryEscape(id) + "&apikey=" + url.QueryEscape(o.key)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return false, nil
		}
		o.totalCalls.Add(1)
		res, err := o.http.Do(req)
		if err != nil {
			o.totalErrs.Add(1)
			o.log.Warn("omdb fetch failed", "id", id, "err", scrub(err.Error()))
			return false, nil
		}
		defer res.Body.Close()
		body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil {
			o.totalErrs.Add(1)
			o.log.Warn("omdb read failed", "id", id, "err", err)
			return false, nil
		}
		switch {
		case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusTooManyRequests:
			o.totalRateLimited.Add(1)
			if err := o.tripCircuit(context.Background(), o.now()); err != nil {
				o.log.Error("omdb circuit update failed", "err", err)
			}
			o.log.Warn("omdb refused; stopping for today", "status", res.StatusCode)
		case res.StatusCode != http.StatusOK:
			o.totalErrs.Add(1)
			o.log.Warn("omdb unexpected status", "id", id, "status", res.StatusCode)
			return false, nil
		default:
			var j struct {
				Response string `json:"Response"`
				Error    string `json:"Error"`
				Ratings  []struct {
					Source string `json:"Source"`
					Value  string `json:"Value"`
				} `json:"Ratings"`
			}
			if err := json.Unmarshal(body, &j); err != nil {
				o.totalErrs.Add(1)
				return false, nil
			}
			if strings.Contains(strings.ToLower(j.Error), "request limit reached") {
				o.totalRateLimited.Add(1)
				if err := o.tripCircuit(context.Background(), o.now()); err != nil {
					o.log.Error("omdb circuit update failed", "err", err)
				}
				o.log.Warn("omdb refused; stopping for today", "status", res.StatusCode)
				return false, nil
			}
			if j.Response == "False" && strings.Contains(strings.ToLower(j.Error), "not found") {
				_, err := o.pool.Exec(context.Background(), `INSERT INTO upstream_negative_cache
					(provider, external_id, reason, expires_at)
					VALUES ('omdb', $1, 'omdb_false', $2)
					ON CONFLICT (provider, external_id) DO UPDATE
					SET reason=EXCLUDED.reason, expires_at=EXCLUDED.expires_at`,
					id, o.now().UTC().Add(30*24*time.Hour))
				if err != nil {
					o.log.Error("omdb negative-cache write failed", "id", id, "err", err)
					return false, nil
				}
				return true, nil
			}
			if j.Response != "True" {
				return false, nil
			}
			if _, err := o.pool.Exec(context.Background(), `DELETE FROM upstream_negative_cache
				WHERE provider='omdb' AND external_id=$1`, id); err != nil {
				o.log.Error("omdb negative-cache clear failed", "id", id, "err", err)
			}
			val := ""
			for _, r := range j.Ratings {
				if r.Source == "Rotten Tomatoes" && r.Value != "" && r.Value != "N/A" {
					val = r.Value
				}
			}
			_, err := o.pool.Exec(context.Background(),
				`UPDATE catalog.ratings SET rt=$2, rt_checked_at=now(), rt_source='omdb', rt_as_of=current_date
				 WHERE imdb_id=$1`, id, val)
			if err != nil {
				o.log.Error("omdb store failed", "id", id, "err", err)
				return false, nil
			}
			if err := syncMediaSearchRatingsForIMDbID(context.Background(), o.pool, id); err != nil {
				o.log.Error("omdb search projection sync failed", "id", id, "err", err)
			}
			return true, nil
		}
		return false, nil
	})
	complete, ok := value.(bool)
	return ok && complete
}

type deferredOmdb struct {
	id     int64
	imdbID string
}

func (s *server) drainDeferredOmdb(ctx context.Context) {
	if !populationEnabled() || s.omdb == nil || s.omdb.key == "" || s.pool == nil {
		return
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		s.log.Error("omdb deferred queue begin failed", "err", err)
		return
	}
	rows, err := tx.Query(ctx, `WITH ready AS (
		SELECT id FROM ingestion_queue
		WHERE provider='omdb' AND next_retry_at <= now()
		  AND (status='pending' OR (status='processing' AND updated_at < now() - interval '30 minutes'))
		ORDER BY priority, next_retry_at, id
		FOR UPDATE SKIP LOCKED LIMIT 10
	)
	UPDATE ingestion_queue AS q
	SET status='processing', attempts=LEAST(q.attempts + 1, 32767), updated_at=now()
	FROM ready WHERE q.id=ready.id
	RETURNING q.id, q.external_id`)
	if err != nil {
		tx.Rollback(ctx)
		s.log.Error("omdb deferred queue claim failed", "err", err)
		return
	}
	var items []deferredOmdb
	for rows.Next() {
		var item deferredOmdb
		if err := rows.Scan(&item.id, &item.imdbID); err != nil {
			rows.Close()
			tx.Rollback(ctx)
			s.log.Error("omdb deferred queue scan failed", "err", err)
			return
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		tx.Rollback(ctx)
		s.log.Error("omdb deferred queue read failed", "err", err)
		return
	}
	rows.Close()
	if err := tx.Commit(ctx); err != nil {
		s.log.Error("omdb deferred queue commit failed", "err", err)
		return
	}
	for _, item := range items {
		if s.omdb.fetchRTComplete(item.imdbID, quotaBackfill) {
			_, err = s.pool.Exec(ctx, `UPDATE ingestion_queue SET status='done', updated_at=now()
				WHERE id=$1`, item.id)
		} else {
			_, err = s.pool.Exec(ctx, `UPDATE ingestion_queue SET status='pending',
				next_retry_at=now() + interval '10 minutes', updated_at=now()
				WHERE id=$1`, item.id)
		}
		if err != nil {
			s.log.Error("omdb deferred queue status update failed", "id", item.imdbID, "err", err)
		}
	}
}

// omdbTopUp: 7.13's daily budget is spent on deferred live misses first, then
// on the most-requested titles that have no current RT score.
func (s *server) omdbTopUp(ctx context.Context) {
	if !populationEnabled() || s.omdb == nil || s.omdb.key == "" {
		return
	}
	s.drainDeferredOmdb(ctx)
	rows, err := s.pool.Query(ctx, `SELECT r.imdb_id FROM catalog.ratings r
		JOIN (SELECT key, sum(hits) AS h FROM daily_hits
		      WHERE day > current_date - 7 AND key LIKE 'omdb/%' GROUP BY key) a
		  ON a.key = 'omdb/'||r.imdb_id
		WHERE r.rt_checked_at IS NULL OR r.rt_checked_at < now() - interval '90 days'
		ORDER BY a.h DESC LIMIT 10`)
	if err != nil {
		s.log.Error("omdb top-up select failed", "err", err)
		return
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		s.log.Error("omdb top-up rows failed", "err", err)
		return
	}
	for _, id := range ids {
		s.omdb.fetchRT(id, quotaBackfill)
	}
}

func commaThousands(n int) string {
	s := strconv.Itoa(n)
	var out []byte
	for i, c := range []byte(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, c)
	}
	return string(out)
}

func containsToken(header, token string) bool {
	for _, part := range splitComma(header) {
		if part == token {
			return true
		}
	}
	return false
}

func splitComma(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}

func syncMediaSearchRatingsForIMDbID(ctx context.Context, pool *pgxpool.Pool, imdbID string) error {
	if pool == nil || imdbID == "" {
		return nil
	}
	var ready bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.media_search_catalog') IS NOT NULL
		AND to_regclass('catalog.ratings') IS NOT NULL
		AND (SELECT count(*) FROM information_schema.columns
		     WHERE table_schema='public' AND table_name='media_search_catalog'
		       AND column_name IN ('imdb_id','imdb_rating','imdb_votes','rt_score','meta_score','updated_at')) = 6
		AND (SELECT count(*) FROM information_schema.columns
		     WHERE table_schema='catalog' AND table_name='ratings'
		       AND column_name IN ('imdb_id','imdb_rating','imdb_votes','rt','metacritic')) = 5`).Scan(&ready); err != nil || !ready {
		return err
	}
	_, err := pool.Exec(ctx, `
WITH src AS (
  SELECT r.imdb_id,
         r.imdb_rating AS next_imdb_rating,
         GREATEST(COALESCE(r.imdb_votes, 0), 0) AS next_imdb_votes,
         CASE WHEN r.rt ~ '^[[:space:]]*[0-9]{1,3}[[:space:]]*(%|/100)?[[:space:]]*$'
              AND substring(r.rt FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::integer BETWEEN 0 AND 100
              THEN substring(r.rt FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::smallint
              ELSE NULL::smallint END AS next_rt_score,
         CASE WHEN r.metacritic ~ '^[[:space:]]*[0-9]{1,3}[[:space:]]*(%|/100)?[[:space:]]*$'
              AND substring(r.metacritic FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::integer BETWEEN 0 AND 100
              THEN substring(r.metacritic FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::smallint
              ELSE NULL::smallint END AS next_meta_score
  FROM catalog.ratings r
  WHERE r.imdb_id = $1
)
UPDATE public.media_search_catalog m
SET imdb_rating = s.next_imdb_rating,
    imdb_votes = s.next_imdb_votes,
    rt_score = s.next_rt_score,
    meta_score = s.next_meta_score,
    updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
FROM src s
WHERE m.imdb_id = s.imdb_id
  AND (
    m.imdb_rating IS DISTINCT FROM s.next_imdb_rating OR
    m.imdb_votes IS DISTINCT FROM s.next_imdb_votes OR
    m.rt_score IS DISTINCT FROM s.next_rt_score OR
    m.meta_score IS DISTINCT FROM s.next_meta_score
  )`, imdbID)
	return err
}
