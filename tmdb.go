package main

// Plan 7.4, 7.7, 7.11: fetch TMDB (singleflight, rate-limited), store the
// row, and for title paths always keep one full row per title per language.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"
)

type tmdbClient struct {
	http                *http.Client
	pool                *pgxpool.Pool
	token               string
	base                string
	shared              *rate.Limiter // combined live + background attempts: 20 req/s, burst 1
	user                *rate.Limiter // live fairness
	bg                  *rate.Limiter // background fairness
	userUse             atomic.Int64  // user fetches started this second
	activeUser          atomic.Int64  // live foreground callers currently waiting
	lastUserNano        atomic.Int64
	cooldownUntil       atomic.Int64
	consecutive429      atomic.Int64
	pruneAttempts       atomic.Int64
	calls, errs, four29 atomic.Int64 // the 7.9 summary counters
	totalCalls          atomic.Int64
	totalErrs           atomic.Int64
	totalFour29         atomic.Int64
	totalLiveCalls      atomic.Int64
	totalBgCalls        atomic.Int64
	authBlocked         atomic.Bool
	log                 *slog.Logger
	sf                  singleflight.Group
}

func newTmdbClient(token, base string, log *slog.Logger, pools ...*pgxpool.Pool) *tmdbClient {
	c := &tmdbClient{
		http:   &http.Client{Timeout: 10 * time.Second},
		token:  token,
		base:   base,
		shared: rate.NewLimiter(20, 1),
		user:   rate.NewLimiter(30, 10),
		bg:     rate.NewLimiter(10, 1),
		log:    log,
	}
	if len(pools) > 0 {
		c.pool = pools[0]
	}
	return c
}

// tickUserUse resets the per-second user-fetch counter; main ticks it every second.
func (c *tmdbClient) tickUserUse() { c.userUse.Store(0) }

func (c *tmdbClient) shouldYieldBackground() bool {
	if c.activeUser.Load() > 0 || c.userUse.Load() > 0 {
		return true
	}
	last := c.lastUserNano.Load()
	return last > 0 && time.Since(time.Unix(0, last)) < 150*time.Millisecond
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	}
}

func (c *tmdbClient) wait(ctx context.Context, background bool) error {
	if !background {
		c.activeUser.Add(1)
		c.lastUserNano.Store(time.Now().UnixNano())
		c.userUse.Add(1)
		defer func() {
			c.lastUserNano.Store(time.Now().UnixNano())
			c.activeUser.Add(-1)
		}()
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if c.pool != nil {
			fingerprint := c.credentialFingerprint()
			var blocked bool
			var blockedFingerprint string
			if err := c.pool.QueryRow(ctx, `SELECT blocked,credential_fingerprint FROM tmdb_provider_auth_status WHERE singleton=true`).Scan(&blocked, &blockedFingerprint); err != nil {
				return err
			}
			if blocked && blockedFingerprint == fingerprint {
				return fmt.Errorf("TMDB authentication blocked: status 401")
			}
			if blocked && blockedFingerprint != fingerprint {
				if _, err := c.pool.Exec(ctx, `UPDATE tmdb_provider_auth_status SET blocked=false,status_code=NULL,blocked_at=NULL,credential_fingerprint=$1,updated_at=now() WHERE singleton=true`, fingerprint); err != nil {
					return err
				}
			}
			var durable time.Time
			if err := c.pool.QueryRow(ctx, `SELECT cooldown_until FROM tmdb_provider_cooldown WHERE singleton=true`).Scan(&durable); err != nil {
				return err
			}
			c.coolDownUntil(durable)
		}
		if c.pool == nil && c.authBlocked.Load() {
			return fmt.Errorf("TMDB authentication blocked: status 401")
		}
		if delay := time.Until(time.Unix(0, c.cooldownUntil.Load())); delay > 0 {
			if err := sleepContext(ctx, delay); err != nil {
				return err
			}
		}
		if background {
			// 7.7: background jobs yield while foreground fetches are active or recent,
			// and wait longer whenever user fetches used > 50% of the per-second budget.
			if c.userUse.Load() > 15 {
				if err := sleepContext(ctx, 200*time.Millisecond); err != nil {
					return err
				}
				continue
			}
			if c.shouldYieldBackground() {
				if err := sleepContext(ctx, 25*time.Millisecond); err != nil {
					return err
				}
				continue
			}
			if err := c.bg.Wait(ctx); err != nil {
				return err
			}
			if c.shouldYieldBackground() {
				if err := sleepContext(ctx, 25*time.Millisecond); err != nil {
					return err
				}
				continue
			}
		} else {
			if err := c.user.Wait(ctx); err != nil {
				return err
			}
		}
		if err := c.shared.Wait(ctx); err != nil {
			return err
		}
		if background && c.shouldYieldBackground() {
			if err := sleepContext(ctx, 25*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		if time.Now().UnixNano() >= c.cooldownUntil.Load() {
			if err := c.reserveSharedAttempt(ctx); err != nil {
				return err
			}
			return nil
		}
	}
}

// reserveSharedAttempt is a fixed one-second database window shared by every
// service instance; the local token bucket smooths requests within each process.
func (c *tmdbClient) reserveSharedAttempt(ctx context.Context) error {
	if c.pool == nil {
		return nil
	}
	if c.pruneAttempts.Add(1)%100 == 0 {
		if _, err := c.pool.Exec(ctx, `DELETE FROM tmdb_http_attempt_windows WHERE attempted_at<now()-interval '1 minute'`); err != nil {
			c.log.Warn("tmdb request window prune failed", "err", err)
		}
	}
	for {
		tx, err := c.pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(749381204)`); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		var attempts int
		var oldest *time.Time
		err = tx.QueryRow(ctx, `SELECT count(*),min(attempted_at) FROM tmdb_http_attempt_windows WHERE attempted_at>clock_timestamp()-interval '1 second'`).Scan(&attempts, &oldest)
		if err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if attempts < 20 {
			if _, err = tx.Exec(ctx, `INSERT INTO tmdb_http_attempt_windows DEFAULT VALUES`); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
			return tx.Commit(ctx)
		}
		_ = tx.Rollback(ctx)
		delay := 25 * time.Millisecond
		if oldest != nil && time.Until(oldest.Add(time.Second)) > delay {
			delay = time.Until(oldest.Add(time.Second))
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func retryAfterDelay(value string, failures int64, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if value != "" {
		if when, err := http.ParseTime(value); err == nil {
			if delay := when.Sub(now); delay > 0 {
				return delay
			}
			return 0
		}
	}
	if failures < 1 {
		failures = 1
	}
	if failures > 8 {
		failures = 8
	}
	base := time.Second * time.Duration(1<<(failures-1))
	return base * time.Duration(75+rand.Intn(51)) / 100
}

func (c *tmdbClient) coolDownUntil(when time.Time) {
	until := when.UnixNano()
	for old := c.cooldownUntil.Load(); old < until; old = c.cooldownUntil.Load() {
		if c.cooldownUntil.CompareAndSwap(old, until) {
			return
		}
	}
}

func (c *tmdbClient) coolDown(ctx context.Context, delay time.Duration) {
	until := time.Now().Add(delay).UnixNano()
	for old := c.cooldownUntil.Load(); old < until; old = c.cooldownUntil.Load() {
		if c.cooldownUntil.CompareAndSwap(old, until) {
			break
		}
	}
	if c.pool != nil {
		_, err := c.pool.Exec(ctx, `INSERT INTO tmdb_provider_cooldown(singleton,cooldown_until,updated_at) VALUES(true,clock_timestamp()+$1::bigint*interval '1 millisecond',now()) ON CONFLICT(singleton) DO UPDATE SET cooldown_until=GREATEST(tmdb_provider_cooldown.cooldown_until,EXCLUDED.cooldown_until),updated_at=now()`, delay.Milliseconds())
		if err != nil {
			c.log.Warn("durable TMDB cooldown update failed", "err", err)
		}
	}
}

type fetched struct {
	status int
	body   []byte // gzip
	etag   string
	kind   string
}

var errUpstream = fmt.Errorf("tmdb upstream failed")
var errPopulationDisabled = fmt.Errorf("background metadata population is disabled")

func populationEnabled() bool { return getenv("POPULATION", "off") == "on" }

func (s *server) tmdbCatalogueEnabled() bool {
	return getenv("TMDB_CATALOGUE_SCHEDULING", "off") == "on" &&
		getenv("TMDB_CATALOGUE_RECONCILIATION", "off") == "on" &&
		getenv("TMDB_CATALOGUE_WRITES", "off") == "on"
}

func validateCatalogueSettings() error {
	values := map[string]string{
		"TMDB_CATALOGUE_SCHEDULING":     getenv("TMDB_CATALOGUE_SCHEDULING", "off"),
		"TMDB_CATALOGUE_RECONCILIATION": getenv("TMDB_CATALOGUE_RECONCILIATION", "off"),
		"TMDB_CATALOGUE_WRITES":         getenv("TMDB_CATALOGUE_WRITES", "off"),
	}
	for name, value := range values {
		if value != "on" && value != "off" {
			return fmt.Errorf("%s must be on or off", name)
		}
	}
	if values["TMDB_CATALOGUE_RECONCILIATION"] == "on" && values["TMDB_CATALOGUE_SCHEDULING"] != "on" {
		return fmt.Errorf("TMDB catalogue reconciliation requires scheduling")
	}
	if values["TMDB_CATALOGUE_WRITES"] == "on" && values["TMDB_CATALOGUE_RECONCILIATION"] != "on" {
		return fmt.Errorf("TMDB catalogue writes require reconciliation")
	}
	return nil
}

// A v3 credential rides in the upstream URL, and Go's transport errors quote
// the whole URL — every error we return or log is scrubbed of it.
var reSecret = regexp.MustCompile(`(?i)(api_key|apikey)=[^&\s]*`)

func scrub(s string) string {
	return reSecret.ReplaceAllString(s, "$1=***")
}

func isTitlePath(path string) bool {
	return reMovie.MatchString(path) || reTv.MatchString(path)
}

// fetchOne performs one upstream call. Title rows (7.11) always ask for the
// full shape; the handler strips extras for requests that wanted fewer.
func (c *tmdbClient) fetchOne(ctx context.Context, key, path string, q url.Values, kind string, background bool) (*fetched, error) {
	if err := c.wait(ctx, background); err != nil {
		return nil, err
	}
	ask := url.Values{}
	for k, vs := range q {
		if k == "api_key" || len(vs) == 0 {
			continue
		}
		v := vs[0]
		if k == "query" {
			v = CleanQuery(v)
		}
		ask.Set(k, v)
	}
	if isTitlePath(path) {
		profile := []string{"external_ids", "credits", "keywords"}
		for _, requested := range strings.Split(q.Get("append_to_response"), ",") {
			if requested == "images" {
				profile = append(profile, "images")
			}
		}
		ask.Set("append_to_response", strings.Join(profile, ","))
	}
	// 7.7 sends the v4 read token as a bearer; a v3-style 32-hex API key works
	// too, as TMDB's ?api_key= (both are read credentials for the same API).
	if c.token != "" && !strings.HasPrefix(c.token, "eyJ") {
		ask.Set("api_key", c.token)
	}
	c.calls.Add(1)
	c.totalCalls.Add(1)
	if background {
		c.totalBgCalls.Add(1)
	} else {
		c.totalLiveCalls.Add(1)
	}
	u := c.base + "/" + path
	if enc := ask.Encode(); enc != "" {
		u += "?" + enc
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", errUpstream, scrub(err.Error()))
	}
	if c.token != "" && strings.HasPrefix(c.token, "eyJ") {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	res, err := c.http.Do(req)
	if err != nil {
		c.errs.Add(1)
		c.totalErrs.Add(1)
		return nil, fmt.Errorf("%w: %s", errUpstream, scrub(err.Error()))
	}
	defer res.Body.Close()
	const maxTMDBBody = 8 << 20
	body, err := io.ReadAll(io.LimitReader(res.Body, maxTMDBBody+1))
	if err != nil {
		c.errs.Add(1)
		c.totalErrs.Add(1)
		return nil, fmt.Errorf("%w: %s", errUpstream, scrub(err.Error()))
	}
	if len(body) > maxTMDBBody {
		c.errs.Add(1)
		c.totalErrs.Add(1)
		return nil, fmt.Errorf("%w: response body exceeds limit", errUpstream)
	}
	switch {
	case res.StatusCode == http.StatusOK:
		c.consecutive429.Store(0)
		gz := gzipBytes(body)
		sum := sha256.Sum256(gz)
		return &fetched{status: 200, body: gz, etag: hex.EncodeToString(sum[:]), kind: kind}, nil
	case res.StatusCode == http.StatusNotFound:
		c.consecutive429.Store(0)
		gz := gzipBytes([]byte(`{}`))
		sum := sha256.Sum256(gz)
		return &fetched{status: 404, body: gz, etag: hex.EncodeToString(sum[:]), kind: kind}, nil
	case res.StatusCode == http.StatusTooManyRequests:
		c.four29.Add(1)
		c.totalFour29.Add(1)
		failures := c.consecutive429.Add(1)
		delay := retryAfterDelay(res.Header.Get("Retry-After"), failures, time.Now())
		c.coolDown(ctx, delay)
		c.log.Warn("tmdb 429; shared live/background cooldown applied", "key", key, "retry_after", res.Header.Get("Retry-After"), "cooldown", delay)
		return nil, errUpstream
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		c.blockAuthentication(ctx, res.StatusCode)
		return nil, fmt.Errorf("%w: status %d", errUpstream, res.StatusCode)
	default:
		return nil, fmt.Errorf("%w: status %d", errUpstream, res.StatusCode)
	}
}

func (c *tmdbClient) credentialFingerprint() string {
	sum := sha256.Sum256([]byte(c.token))
	return hex.EncodeToString(sum[:])
}

func (c *tmdbClient) blockAuthentication(ctx context.Context, status int) {
	c.authBlocked.Store(true)
	if c.pool == nil {
		return
	}
	_, _ = c.pool.Exec(ctx, `INSERT INTO tmdb_provider_auth_status(singleton,blocked,credential_fingerprint,status_code,blocked_at,updated_at) VALUES(true,true,$1,$2,now(),now()) ON CONFLICT(singleton) DO UPDATE SET blocked=true,credential_fingerprint=EXCLUDED.credential_fingerprint,status_code=EXCLUDED.status_code,blocked_at=now(),updated_at=now()`, c.credentialFingerprint(), status)
}

type fetchOptions struct {
	force                  bool
	skipResponseCache      bool
	skipAuthoritativeQueue bool
}

// fetchSingle deduplicates concurrent misses on one key (7.4 step 4:
// 100 users asking at once = 1 TMDB call), stores the row and returns it.
func (s *server) fetchSingle(ctx context.Context, key, path string, q url.Values, kind string, background bool) (*storedResponse, error) {
	return s.fetchSingleWithOptions(ctx, key, path, q, kind, background, fetchOptions{})
}

func (s *server) fetchSingleForce(ctx context.Context, key, path string, q url.Values, kind string, background bool) (*storedResponse, error) {
	return s.fetchSingleWithOptions(ctx, key, path, q, kind, background, fetchOptions{force: true})
}

func (s *server) fetchSingleWithRefresh(ctx context.Context, key, path string, q url.Values, kind string, background, force bool) (*storedResponse, error) {
	return s.fetchSingleWithOptions(ctx, key, path, q, kind, background, fetchOptions{force: force})
}

func (s *server) fetchSingleWithOptions(ctx context.Context, key, path string, q url.Values, kind string, background bool, opts fetchOptions) (*storedResponse, error) {
	if !populationEnabled() && background && !s.tmdbCatalogueEnabled() {
		return nil, errPopulationDisabled
	}
	persistedAuthoritative := false
	v, err, _ := s.tmdb.sf.Do(key, func() (any, error) {
		if !opts.skipResponseCache && !opts.force {
			if existing, found, err := s.loadTMDBAuthoritativeRecord(ctx, path, q); err == nil && found && existing != nil && existing.fresh.After(time.Now()) {
				return existing, nil
			}
			if existing, err := s.store.get(ctx, key); err == nil && existing != nil && existing.fresh.After(time.Now()) {
				return existing, nil // another goroutine refreshed it while we waited
			}
		}
		f, err := s.tmdb.fetchOne(ctx, key, path, q, kind, background)
		if err != nil {
			return nil, err
		}
		fresh := time.Now().Add(freshnessFor(path, kind, f))
		result := &storedResponse{status: f.status, body: f.body, etag: f.etag, fresh: fresh, fetchedAt: time.Now(), kind: f.kind}
		if !populationEnabled() && !s.tmdbCatalogueEnabled() {
			return result, nil
		}
		if opts.skipResponseCache {
			return result, nil
		}
		// Authoritative 200 responses go directly into catalog.tmdb_authoritative_records
		// instead of duplicating into public.responses. Keep 404s and non-authoritative
		// routes (search, discover, trending, genre, find, configuration, etc.) in responses.
		if f.status == http.StatusOK && s.pool != nil {
			if scope, ok := tmdbAuthorityRequestScope(path, q); ok && s.hasAuthoritativeTables(ctx) {
				if err := s.persistTMDBAuthoritativeFromFetch(ctx, scope, result.fetchedAt, gunzipBytes(f.body)); err != nil {
					return nil, err
				}
				persistedAuthoritative = true
				return result, nil
			}
		}
		_, id := pathTmdbID(path)
		if err := s.store.put(ctx, &putRequest{
			key: key, kind: f.kind, tmdbID: id,
			status: f.status, body: f.body, etag: f.etag, fresh: fresh,
		}); err != nil {
			return nil, err
		}
		// Use the timestamp committed with the durable cache row so cache replay
		// hands off the original provider observation time, not a local estimate.
		if _, durable := s.store.(*pgStore); durable {
			if persisted, err := s.store.get(ctx, key); err != nil {
				return nil, err
			} else if persisted != nil {
				result.fetchedAt = persisted.fetchedAt
			}
		}
		return result, nil
	})
	if err != nil {
		return nil, err
	}
	res, _ := v.(*storedResponse)
	if res != nil && !opts.skipAuthoritativeQueue && !persistedAuthoritative {
		if err := s.enqueueTMDBAuthoritativeResponse(ctx, path, q, res); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// freshnessFor: 7.5 title rows read their own dates at write time; everything
// else uses the classify table; 404 rows last 24 h.
func freshnessFor(path, kind string, f *fetched) time.Duration {
	if f.status == 404 {
		return notFoundTTL.db
	}
	switch kind {
	case "movie", "tv", "season":
		if j := decodeBody(gunzipBytes(f.body)); j != nil {
			return titleFresh(kind, j)
		}
		return titleFreshLive
	}
	_, t := classify(path)
	return t.db
}

// refreshKey re-fetches a row (7.4 step 3, 7.8 jobs) from its stored key.
func (s *server) refreshKey(ctx context.Context, key string, background bool) {
	path, q, err := keyToRequest(key)
	if err != nil {
		s.log.Warn("refresh: unparseable key", "key", key, "err", err)
		return
	}
	kind, _ := classify(path)
	if _, err := s.fetchSingle(ctx, key, path, q, kind, background); err != nil && ctx.Err() == nil {
		s.log.Warn("refresh failed", "key", key, "err", err)
	}
}

// keyToRequest splits a canonical key back into path + query for refetching.
func keyToRequest(key string) (string, url.Values, error) {
	parts := strings.SplitN(key, "?", 2)
	if len(parts) < 2 {
		return parts[0], url.Values{}, nil
	}
	q, err := url.ParseQuery(parts[1])
	return parts[0], q, err
}

// 7.11: serving a title request that asked for fewer extras than the stored
// full row: drop the top-level keys not asked for, re-zip, re-hash. A request
// for the full shape serves the stored bytes as they are.
func serveVariant(gz []byte, asked map[string]bool) (body []byte, etag string) {
	if len(asked) == 4 && asked["external_ids"] && asked["credits"] && asked["keywords"] && asked["images"] {
		raw := sha256.Sum256(gz)
		return gz, hex.EncodeToString(raw[:])
	}
	j := decodeBody(gunzipBytes(gz))
	if j == nil {
		raw := sha256.Sum256(gz)
		return gz, hex.EncodeToString(raw[:])
	}
	for _, k := range []string{"external_ids", "credits", "keywords", "images"} {
		if !asked[k] {
			delete(j, k)
		}
	}
	out, err := json.Marshal(j)
	if err != nil {
		raw := sha256.Sum256(gz)
		return gz, hex.EncodeToString(raw[:])
	}
	g := gzipBytes(out)
	raw := sha256.Sum256(g)
	return g, hex.EncodeToString(raw[:])
}

func extrasAsked(q url.Values) map[string]bool {
	m := map[string]bool{}
	for _, k := range strings.Split(q.Get("append_to_response"), ",") {
		if k != "" {
			m[k] = true
		}
	}
	return m
}

func cachedBodyHasKey(gz []byte, key string) bool {
	body := decodeBody(gunzipBytes(gz))
	if body == nil {
		return false
	}
	_, ok := body[key]
	return ok
}

func gzipBytes(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	w.Write(b)
	w.Close()
	return buf.Bytes()
}

func gunzipBytes(b []byte) []byte {
	r, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil
	}
	defer r.Close()
	out, err := io.ReadAll(io.LimitReader(r, 32<<20))
	if err != nil {
		return nil
	}
	return out
}
