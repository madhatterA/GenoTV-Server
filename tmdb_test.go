package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// An in-memory respStore for the request-flow tests (7.12). The SQL behind it
// is covered by store_test.go against a throwaway PostgreSQL.
type fakeStore struct {
	mu              sync.Mutex
	m               map[string]*storedResponse
	titleCountCalls atomic.Int64
	staleKeys       []string
	hotList         []string
	titleCount      int
}

func newFakeStore() *fakeStore { return &fakeStore{m: map[string]*storedResponse{}} }

func (f *fakeStore) get(_ context.Context, key string) (*storedResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.m[key], nil
}

func (f *fakeStore) put(_ context.Context, r *putRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m[r.key] = &storedResponse{status: r.status, body: r.body, etag: r.etag,
		fresh: r.fresh, fetchedAt: time.Now().Add(-time.Second), kind: r.kind}
	return nil
}

func (f *fakeStore) flushHits(context.Context, map[string]int) error        { return nil }
func (f *fakeStore) staleWithHits(context.Context, int) ([]string, error)   { return f.staleKeys, nil }
func (f *fakeStore) hotKeys(context.Context, int, string) ([]string, error) { return f.hotList, nil }
func (f *fakeStore) prune(context.Context) error                            { return nil }
func (f *fakeStore) countTitles(context.Context) (int, error) {
	f.titleCountCalls.Add(1)
	if f.titleCount > 0 {
		return f.titleCount, nil
	}
	return len(f.m), nil
}

func (f *fakeStore) age(key string, stale bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := f.m[key]; r != nil {
		if stale {
			r.fresh = time.Now().Add(-time.Hour)
		} else {
			r.fresh = time.Now().Add(time.Hour)
		}
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newFlowTestServer(t *testing.T, store respStore, upstream *httptest.Server) *httptest.Server {
	t.Helper()
	t.Setenv("POPULATION", "on")
	s := &server{store: store, tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger()}
	s.hits = newHitMap()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		for {
			s.tmdb.tickUserUse()
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	ts := httptest.NewServer(newMux(s))
	return ts
}

type upstreamFake struct {
	hits      atomic.Int64
	status    int
	body      string
	lastQuery url.Values
	lastAuth  atomic.Value // string
}

func (u *upstreamFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	u.hits.Add(1)
	u.lastQuery = r.URL.Query()
	u.lastAuth.Store(r.Header.Get("Authorization"))
	w.WriteHeader(u.status)
	io.WriteString(w, u.body)
}

const fightClub = `{"id":550,"title":"Fight Club","release_date":"1999-10-15","status":"Released",
 "external_ids":{"imdb_id":"tt0137523"},"credits":{"cast":[]},"keywords":{"keywords":[]}}`

func eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not reached in time")
}

func get(t *testing.T, url string) *http.Response {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatalf("get %s: %v", url, err)
	}
	return res
}

// 7.4: missing -> fetch, store, send; second request fresh from the row.
func TestCatalogueServesStoredAnswersAndNeverFetches(t *testing.T) {
	up := &upstreamFake{status: http.StatusOK, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	const title = "/movie/550?language=en-US"
	if res := get(t, ts.URL+"/api/catalogue"+title); res.StatusCode != http.StatusNotFound {
		t.Fatalf("catalogue miss: %d", res.StatusCode)
	}
	if hits := up.hits.Load(); hits != 0 {
		t.Fatalf("catalogue miss fetched upstream: %d", hits)
	}
	if res := get(t, ts.URL+"/3"+title); res.StatusCode != http.StatusOK {
		t.Fatalf("fixture population: %d", res.StatusCode)
	}
	store.age("movie/550?language=en-US", true)
	if res := get(t, ts.URL+"/api/catalogue"+title); res.StatusCode != http.StatusOK {
		t.Fatalf("stored title: %d", res.StatusCode)
	}
	if hits := up.hits.Load(); hits != 1 {
		t.Fatalf("catalogue read fetched upstream: %d", hits)
	}
}

func TestMissingThenFresh(t *testing.T) {
	up := &upstreamFake{status: 200, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	res := get(t, ts.URL+"/3/movie/550?language=en-US")
	if res.StatusCode != 200 {
		t.Fatalf("first: %d", res.StatusCode)
	}
	if res.Header.Get("Cache-Control") == "" || !strings.Contains(res.Header.Get("Cache-Control"), "s-maxage") {
		t.Errorf("no Cache-Control: %q", res.Header.Get("Cache-Control"))
	}
	// a client that does not accept gzip gets plain JSON, no encoding header
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/3/movie/550?language=en-US", nil)
	req.Header.Set("Accept-Encoding", "identity")
	plain, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if plain.Header.Get("Content-Encoding") == "gzip" {
		t.Error("identity client must get uncompressed bytes")
	}
	var probe map[string]any
	if err := json.NewDecoder(plain.Body).Decode(&probe); err != nil || probe["id"].(float64) != 550 {
		t.Errorf("identity body not valid JSON: %v %v", err, probe)
	}
	res2 := get(t, ts.URL+"/3/movie/550?language=en-US")
	if res2.StatusCode != 200 || up.hits.Load() != 1 {
		t.Errorf("second: status %d, upstream hits %d", res2.StatusCode, up.hits.Load())
	}
}

// 7.4 step 3: stale -> stored bytes now, refreshed behind.
func TestStaleServedThenRefreshed(t *testing.T) {
	up := &upstreamFake{status: 200, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	get(t, ts.URL+"/3/movie/550?language=en-US")
	store.age("movie/550?language=en-US", true)
	res := get(t, ts.URL+"/3/movie/550?language=en-US")
	if res.StatusCode != 200 {
		t.Fatalf("stale must serve 200: %d", res.StatusCode)
	}
	eventually(t, 2*time.Second, func() bool { return up.hits.Load() == 2 })
}

// 7.4 step 5: TMDB 404 -> a "not found" row stored for 24 h, answered locally.
func TestNotFoundRowStored(t *testing.T) {
	up := &upstreamFake{status: 404, body: ""}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	res := get(t, ts.URL+"/3/movie/999999?language=en-US")
	if res.StatusCode != 404 {
		t.Fatalf("want 404, got %d", res.StatusCode)
	}
	if !strings.Contains(res.Header.Get("Cache-Control"), "s-maxage=3600") {
		t.Errorf("404 cache header: %q", res.Header.Get("Cache-Control"))
	}
	get(t, ts.URL+"/3/movie/999999?language=en-US")
	if up.hits.Load() != 1 {
		t.Errorf("404 row must stop repeat lookups; upstream hits %d", up.hits.Load())
	}
}

// 7.4 step 6: TMDB down with nothing stored -> 502 no-store; with a stale row -> stale.
func TestUpstreamDown(t *testing.T) {
	up := &upstreamFake{status: 500, body: ""}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	res := get(t, ts.URL+"/3/movie/999999?language=en-US")
	if res.StatusCode != 502 {
		t.Fatalf("want 502, got %d", res.StatusCode)
	}
	if res.Header.Get("Cache-Control") != "no-store" {
		t.Errorf("502 must be no-store: %q", res.Header.Get("Cache-Control"))
	}
	// with a stale row the stored bytes still serve
	store.put(context.Background(), &putRequest{key: "movie/998888?language=en-US",
		kind: "movie", status: 200, body: gzipBytes([]byte(fightClub)),
		etag: "x", fresh: time.Now().Add(-time.Hour)})
	res2 := get(t, ts.URL+"/3/movie/998888?language=en-US")
	if res2.StatusCode != 200 {
		t.Fatalf("stale row must serve: %d", res2.StatusCode)
	}
}

// 7.4 step 4: 100 users asking at once = 1 upstream call.
func TestConcurrentMissesSingleFetch(t *testing.T) {
	up := &upstreamFake{status: 200, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		clientIP := fmt.Sprintf("192.0.2.%d", i+1)
		wg.Add(1)
		go func(clientIP string) {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodGet, ts.URL+"/3/movie/550?language=en-US", nil)
			if err != nil {
				t.Errorf("build request: %v", err)
				return
			}
			req.Header.Set("X-Geno-Client-IP", clientIP)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("concurrent request: %v", err)
				return
			}
			if res.StatusCode != 200 {
				t.Errorf("concurrent: %d", res.StatusCode)
			}
			res.Body.Close()
		}(clientIP)
	}
	wg.Wait()
	if up.hits.Load() != 1 {
		t.Errorf("100 concurrent misses made %d upstream calls", up.hits.Load())
	}
}

// 7.11: plain and full title requests share one stored row and one TMDB call;
// the plain answer drops the extras.
func TestTitleRowOneCallTwoShapes(t *testing.T) {
	up := &upstreamFake{status: 200, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	// plain request
	res := get(t, ts.URL+"/3/movie/550?language=en-US")
	var j map[string]any
	if err := json.NewDecoder(res.Body).Decode(&j); err != nil {
		t.Fatalf("plain decode: %v", err)
	}
	if _, ok := j["credits"]; ok {
		t.Error("plain answer must not carry credits")
	}
	if _, ok := j["external_ids"]; ok {
		t.Error("plain answer must not carry external_ids")
	}
	// the upstream was asked for the full shape once
	eventually(t, time.Second, func() bool { return up.hits.Load() == 1 })
	if got := up.lastQuery.Get("append_to_response"); got != "external_ids,credits,keywords" {
		t.Errorf("upstream asked without full shape: %q", got)
	}
	// full request: same row, no second call
	res2 := get(t, ts.URL+"/3/movie/550?language=en-US&append_to_response=external_ids,credits,keywords")
	var j2 map[string]any
	if err := json.NewDecoder(res2.Body).Decode(&j2); err != nil {
		t.Fatalf("full decode: %v", err)
	}
	if _, ok := j2["credits"]; !ok {
		t.Error("full answer must carry credits")
	}
	if up.hits.Load() != 1 {
		t.Errorf("two shapes must be one stored row; upstream hits %d", up.hits.Load())
	}
}

// 7.2: junk settings are refused before anything is stored or fetched.
func TestBadRequestsNeverReachTmdb(t *testing.T) {
	up := &upstreamFake{status: 200, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	bad := []string{
		"/3/movie/550?x=1",
		"/3/movie/550?page=501",
		"/3/movie/550?include_adult=true",
		"/3/search/multi?query=" + strings.Repeat("a", 101),
		"/3/t/p/w342/foo.jpg",
	}
	for _, u := range bad {
		res := get(t, ts.URL+u)
		if res.StatusCode != 400 && res.StatusCode != 404 {
			t.Errorf("%s: want 400/404, got %d", u, res.StatusCode)
		}
		if res.Header.Get("Cache-Control") != "no-store" {
			t.Errorf("%s: must be no-store", u)
		}
	}
	if up.hits.Load() != 0 {
		t.Errorf("refused requests made %d upstream calls", up.hits.Load())
	}
}

// 7.3 note: the two spellings are different Cloudflare entries but one key,
// so the second is answered from the stored row without a second TMDB call.
func TestSearchCleanUpOneKey(t *testing.T) {
	up := &upstreamFake{status: 200, body: `{"results":[]}`}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	ts := newFlowTestServer(t, store, uts)
	defer ts.Close()

	get(t, ts.URL+"/3/search/multi?query=%20inception%20&page=1&include_adult=false&language=en-US")
	get(t, ts.URL+"/3/search/multi?query=INCEPTION&page=1&include_adult=false&language=en-US")
	if up.hits.Load() != 1 {
		t.Errorf("cleaned searches must share one key; upstream hits %d", up.hits.Load())
	}
}

// V9-style startup: healthz answers only when the database answers.
func TestHealthz(t *testing.T) {
	pool := startTempPG(t)
	s := &server{pool: pool, log: discardLogger()}
	s.hits = newHitMap()
	ts := httptest.NewServer(newMux(s))
	defer ts.Close()
	if res := get(t, ts.URL+"/healthz"); res.StatusCode != 200 {
		t.Fatalf("healthy db must answer 200, got %d", res.StatusCode)
	}
	pool.Close()
	if res := get(t, ts.URL+"/healthz"); res.StatusCode != 503 {
		t.Fatalf("dead db must answer 503, got %d", res.StatusCode)
	}
}

var _ = url.Values{}

// The owner pauses population (SEED env, synced from .env) so the TMDB
// limit is spent gradually. With it off, seeding must touch nothing.
func TestSeedToggle(t *testing.T) {
	st := newFakeStore()
	s := &server{store: st, tmdb: newTmdbClient("sometoken", "http://127.0.0.1:1", discardLogger()),
		log: discardLogger(), preload: []string{"en-US"}}
	s.hits = newHitMap()

	t.Setenv("SEED", "off")
	t.Setenv("POPULATION", "on")
	s.seedIfNeeded(context.Background())
	if st.titleCountCalls.Load() != 0 {
		t.Fatal("SEED=off must stop the seed before any store access; a token is present, so only the toggle can have stopped it")
	}
}

func TestPopulationOffLegacyFetchReturnsWithoutPersisting(t *testing.T) {
	t.Setenv("POPULATION", "off")
	up := &upstreamFake{status: http.StatusOK, body: fightClub}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	s := &server{store: store, tmdb: newTmdbClient("", uts.URL, discardLogger()), log: discardLogger()}
	s.hits = newHitMap()
	tsrv := httptest.NewServer(newMux(s))
	defer tsrv.Close()

	res := get(t, tsrv.URL+"/3/movie/550?language=en-US")
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("legacy fetch status = %d, want 200", res.StatusCode)
	}
	if up.hits.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", up.hits.Load())
	}
	if len(store.m) != 0 {
		t.Fatalf("POPULATION=off persisted %d response rows", len(store.m))
	}
}

func TestPopulationOffStopsBackgroundTMDBRequests(t *testing.T) {
	t.Setenv("POPULATION", "off")
	t.Setenv("SEED", "on")
	up := &upstreamFake{status: http.StatusOK, body: `{"results":[]}`}
	uts := httptest.NewServer(up)
	defer uts.Close()
	store := newFakeStore()
	store.staleKeys = []string{"movie/1?language=en-US"}
	store.hotList = []string{"movie/2?language=en-US"}
	store.titleCount = 1000
	s := &server{store: store, tmdb: newTmdbClient("token", uts.URL, discardLogger()), log: discardLogger(), preload: []string{"en-US"}}
	s.refreshStale(context.Background())
	s.refreshHot(context.Background())
	s.refreshTrending(context.Background())
	s.seedIfNeeded(context.Background())
	if got := up.hits.Load(); got != 0 {
		t.Fatalf("background jobs made %d TMDB calls with POPULATION=off", got)
	}
	if got := store.titleCountCalls.Load(); got != 0 {
		t.Fatalf("seed checked the store %d times with POPULATION=off", got)
	}
}

// A v3 credential rides in the upstream URL; Go's transport errors quote the
// whole URL. Every returned/logged upstream error must have it scrubbed.
func TestUpstreamErrorHasNoKey(t *testing.T) {
	c := newTmdbClient("supersecret123", "http://127.0.0.1:1", discardLogger()) // port 1: refused
	_, err := c.fetchOne(context.Background(), "k", "configuration", url.Values{}, "misc", false)
	if err == nil {
		t.Fatal("expected the connection to fail")
	}
	if strings.Contains(err.Error(), "supersecret123") {
		t.Fatalf("upstream error leaks the credential: %s", err)
	}
}

func TestScrubRedactsTMDBAndOMDbKeys(t *testing.T) {
	got := scrub("/3/movie/1?api_key=tmdb-secret&apikey=omdb-secret")
	if got != "/3/movie/1?api_key=***&apikey=***" {
		t.Fatalf("scrubbed URL = %q", got)
	}
}

// The owner's credential is whichever the TMDB page shows first: a v4 read
// token (eyJ...) goes as the plan's bearer header; a v3 API key goes as
// TMDB's ?api_key=. Both must authenticate upstream calls.
func TestAuthModes(t *testing.T) {
	up := &upstreamFake{status: 200, body: "{}"}
	uts := httptest.NewServer(up)
	defer uts.Close()

	v4 := newTmdbClient("eyJfake.token.value", uts.URL, discardLogger())
	if _, err := v4.fetchOne(context.Background(), "k", "configuration", url.Values{}, "misc", false); err != nil {
		t.Fatal(err)
	}
	if got, _ := up.lastAuth.Load().(string); got != "Bearer eyJfake.token.value" {
		t.Errorf("v4 token must go as bearer: %q", got)
	}

	up.lastAuth.Store("")
	up.lastQuery = nil
	v3 := newTmdbClient("abcdef0123456789abcdef0123456789", uts.URL, discardLogger())
	if _, err := v3.fetchOne(context.Background(), "k", "configuration", url.Values{}, "misc", false); err != nil {
		t.Fatal(err)
	}
	if got, _ := up.lastAuth.Load().(string); got != "" {
		t.Errorf("v3 key must not use a bearer header: %q", got)
	}
	if got := up.lastQuery.Get("api_key"); got != "abcdef0123456789abcdef0123456789" {
		t.Errorf("v3 key must go as api_key: %q", got)
	}
}

func TestTMDB429RetryAfterPausesLiveAndBackground(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "10")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer upstream.Close()
	c := newTmdbClient("", upstream.URL, discardLogger())
	if _, err := c.fetchOne(context.Background(), "k", "configuration", url.Values{}, "misc", false); err == nil {
		t.Fatal("429 must return an upstream error")
	}
	if remaining := time.Until(time.Unix(0, c.cooldownUntil.Load())); remaining < 9*time.Second {
		t.Fatalf("Retry-After not applied: remaining=%s", remaining)
	}
	for _, background := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		err := c.wait(ctx, background)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("background=%t wait err=%v; shared cooldown should block both callers", background, err)
		}
	}
}

func TestRetryAfterSupportsHTTPDateAndBackoff(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	if got := retryAfterDelay("7", 1, now); got != 7*time.Second {
		t.Fatalf("seconds Retry-After=%s", got)
	}
	if got := retryAfterDelay(now.Add(5*time.Second).Format(http.TimeFormat), 1, now); got != 5*time.Second {
		t.Fatalf("date Retry-After=%s", got)
	}
	if got := retryAfterDelay("invalid", 3, now); got < 3*time.Second || got > 5*time.Second {
		t.Fatalf("fallback backoff=%s", got)
	}
}

func TestCatalogueSettingsStayOffAndRequireDependencies(t *testing.T) {
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "off")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "off")
	t.Setenv("TMDB_CATALOGUE_WRITES", "off")
	if err := validateCatalogueSettings(); err != nil {
		t.Fatalf("off defaults should validate: %v", err)
	}
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	if err := validateCatalogueSettings(); err == nil {
		t.Fatal("writes must be rejected without reconciliation and scheduling")
	}
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	if err := validateCatalogueSettings(); err == nil {
		t.Fatal("reconciliation must be rejected without scheduling")
	}
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	if err := validateCatalogueSettings(); err != nil {
		t.Fatalf("fully enabled dependency chain should validate: %v", err)
	}
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "yes")
	if err := validateCatalogueSettings(); err == nil {
		t.Fatal("non-boolean setting must be rejected")
	}
}

func TestTMDBForegroundPriorityOverBackgroundBurst(t *testing.T) {
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":1}`))
	}))
	defer upstream.Close()

	c := newTmdbClient("", upstream.URL, discardLogger())
	tickCtx, tickCancel := context.WithCancel(context.Background())
	t.Cleanup(tickCancel)
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-tickCtx.Done():
				return
			case <-ticker.C:
				c.tickUserUse()
			}
		}
	}()
	bgCtx, bgCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer bgCancel()

	var bgWG sync.WaitGroup
	var bgDone atomic.Int64
	for i := 0; i < 20; i++ {
		bgWG.Add(1)
		go func(idx int) {
			defer bgWG.Done()
			path := fmt.Sprintf("movie/%d", 100+idx)
			q := url.Values{"language": {"en-US"}}
			if _, err := c.fetchOne(bgCtx, path+"?language=en-US", path, q, "movie", true); err == nil {
				bgDone.Add(1)
			}
		}(i)
	}

	// Let background workers begin draining through the background limiter, then fire foreground.
	time.Sleep(30 * time.Millisecond)
	fgStart := time.Now()
	if _, err := c.fetchOne(context.Background(), "movie/550?language=en-US", "movie/550", url.Values{"language": {"en-US"}}, "movie", false); err != nil {
		t.Fatalf("foreground fetch failed: %v", err)
	}
	fgElapsed := time.Since(fgStart)
	completedBeforeFG := bgDone.Load()
	t.Logf("foreground_elapsed=%s completed_before_fg=%d", fgElapsed, completedBeforeFG)

	bgWG.Wait()
	if fgElapsed > 250*time.Millisecond {
		t.Fatalf("foreground fetch queued behind background burst: took %s", fgElapsed)
	}
	if completedBeforeFG >= 20 {
		t.Fatalf("all 20 background calls finished before foreground started (%d)", completedBeforeFG)
	}
	if got := hits.Load(); got != 21 {
		t.Fatalf("upstream calls = %d, want 21", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLegacyTitleUpgradeWhenImagesRequestedAfterPlainCache(t *testing.T) {
	t.Setenv("POPULATION", "on")
	var hits atomic.Int64
	client := newTmdbClient("", "https://tmdb.invalid/3", discardLogger())
	client.http = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		hits.Add(1)
		body := `{"id":550,"title":"Fight Club","external_ids":{"imdb_id":"tt0137523"},"credits":{"cast":[]},"keywords":{"keywords":[]}}`
		if strings.Contains(r.URL.Query().Get("append_to_response"), "images") {
			body = `{"id":550,"title":"Fight Club","external_ids":{"imdb_id":"tt0137523"},"credits":{"cast":[]},"keywords":{"keywords":[]},"images":{"posters":[{"file_path":"/p.jpg"}]}}`
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})}
	s := &server{store: newFakeStore(), tmdb: client, log: discardLogger(), hits: newHitMap()}
	mux := newMux(s)

	// 1. Plain request caches without images.
	w1 := httptest.NewRecorder()
	mux.ServeHTTP(w1, httptest.NewRequest(http.MethodGet, "/3/movie/550?language=en-US", nil))
	if w1.Code != http.StatusOK || hits.Load() != 1 {
		t.Fatalf("first status=%d hits=%d", w1.Code, hits.Load())
	}

	// 2. Request with append_to_response=images must upgrade the cached row and return images.
	w2 := httptest.NewRecorder()
	mux.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/3/movie/550?language=en-US&append_to_response=images", nil))
	if w2.Code != http.StatusOK {
		t.Fatalf("images upgrade status=%d body=%s", w2.Code, w2.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(w2.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["images"]; !ok {
		t.Fatalf("append_to_response=images omitted images from cached title upgrade: %v", got)
	}
	if _, ok := got["credits"]; ok {
		t.Fatalf("unrequested credits leaked into images-only response: %v", got)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 upstream calls (plain then upgrade), got %d", hits.Load())
	}

	// 3. Repeated images request uses upgraded cache without a third upstream call.
	w3 := httptest.NewRecorder()
	mux.ServeHTTP(w3, httptest.NewRequest(http.MethodGet, "/3/movie/550?language=en-US&append_to_response=images", nil))
	if w3.Code != http.StatusOK || hits.Load() != 2 {
		t.Fatalf("cached images status=%d hits=%d", w3.Code, hits.Load())
	}
}
