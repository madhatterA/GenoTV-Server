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
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"
)

type tmdbClient struct {
	http                *http.Client
	token               string
	base                string
	user                *rate.Limiter // 30 req/s, burst 10
	bg                  *rate.Limiter // 4 req/s, waits while user fetches use > 50%/s
	bgSlow              atomic.Bool   // background limited to 1 req/s for 10 min after a 429
	userUse             atomic.Int64  // user fetches started this second
	calls, errs, four29 atomic.Int64  // the 7.9 summary counters
	log                 *slog.Logger
	sf                  singleflight.Group
}

func newTmdbClient(token, base string, log *slog.Logger) *tmdbClient {
	return &tmdbClient{
		http:  &http.Client{Timeout: 10 * time.Second},
		token: token,
		base:  base,
		user:  rate.NewLimiter(30, 10),
		bg:    rate.NewLimiter(4, 4),
		log:   log,
	}
}

// tickUserUse resets the per-second user-fetch counter; main ticks it every second.
func (c *tmdbClient) tickUserUse() { c.userUse.Store(0) }

func (c *tmdbClient) wait(ctx context.Context, background bool) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if background {
			// 7.7: background jobs wait whenever user fetches used > 50%
			// of the per-second budget (15 of 30) in the last second.
			if c.userUse.Load() > 15 {
				select {
				case <-time.After(200 * time.Millisecond):
					continue
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			lim := c.bg
			if c.bgSlow.Load() {
				lim = rate.NewLimiter(rate.Every(time.Second), 1)
			}
			return lim.Wait(ctx)
		}
		c.userUse.Add(1)
		return c.user.Wait(ctx)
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
		ask.Set("append_to_response", "external_ids,credits,keywords")
	}
	// 7.7 sends the v4 read token as a bearer; a v3-style 32-hex API key works
	// too, as TMDB's ?api_key= (both are read credentials for the same API).
	if c.token != "" && !strings.HasPrefix(c.token, "eyJ") {
		ask.Set("api_key", c.token)
	}
	c.calls.Add(1)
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
		return nil, fmt.Errorf("%w: %s", errUpstream, scrub(err.Error()))
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil {
		c.errs.Add(1)
		return nil, fmt.Errorf("%w: %s", errUpstream, scrub(err.Error()))
	}
	switch {
	case res.StatusCode == http.StatusOK:
		gz := gzipBytes(body)
		sum := sha256.Sum256(gz)
		return &fetched{status: 200, body: gz, etag: hex.EncodeToString(sum[:]), kind: kind}, nil
	case res.StatusCode == http.StatusNotFound:
		gz := gzipBytes([]byte(`{}`))
		sum := sha256.Sum256(gz)
		return &fetched{status: 404, body: gz, etag: hex.EncodeToString(sum[:]), kind: kind}, nil
	case res.StatusCode == http.StatusTooManyRequests:
		c.four29.Add(1)
		c.bgSlow.Store(true)
		time.AfterFunc(10*time.Minute, func() { c.bgSlow.Store(false) })
		c.log.Warn("tmdb 429; background limiter at 1 req/s for 10 min", "key", key,
			"retry_after", res.Header.Get("Retry-After"))
		return nil, errUpstream
	default:
		return nil, fmt.Errorf("%w: status %d", errUpstream, res.StatusCode)
	}
}

// fetchSingle deduplicates concurrent misses on one key (7.4 step 4:
// 100 users asking at once = 1 TMDB call), stores the row and returns it.
func (s *server) fetchSingle(ctx context.Context, key, path string, q url.Values, kind string, background bool) (*storedResponse, error) {
	if !populationEnabled() && background {
		return nil, errPopulationDisabled
	}
	v, err, _ := s.tmdb.sf.Do(key, func() (any, error) {
		if existing, err := s.store.get(ctx, key); err == nil && existing != nil && existing.fresh.After(time.Now()) {
			return existing, nil // another goroutine refreshed it while we waited
		}
		f, err := s.tmdb.fetchOne(ctx, key, path, q, kind, background)
		if err != nil {
			return nil, err
		}
		fresh := time.Now().Add(freshnessFor(path, kind, f))
		result := &storedResponse{status: f.status, body: f.body, etag: f.etag, fresh: fresh, fetchedAt: time.Now(), kind: f.kind}
		if !populationEnabled() {
			return result, nil
		}
		_, id := pathTmdbID(path)
		if err := s.store.put(ctx, &putRequest{
			key: key, kind: f.kind, tmdbID: id,
			status: f.status, body: f.body, etag: f.etag, fresh: fresh,
		}); err != nil {
			return nil, err
		}
		return result, nil
	})
	if err != nil {
		return nil, err
	}
	res, _ := v.(*storedResponse)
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
	if len(asked) == 3 && asked["external_ids"] && asked["credits"] && asked["keywords"] {
		raw := sha256.Sum256(gz)
		return gz, hex.EncodeToString(raw[:])
	}
	j := decodeBody(gunzipBytes(gz))
	if j == nil {
		raw := sha256.Sum256(gz)
		return gz, hex.EncodeToString(raw[:])
	}
	for _, k := range []string{"external_ids", "credits", "keywords"} {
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
		m[k] = true
	}
	return m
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
