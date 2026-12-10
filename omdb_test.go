package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The catalog.ratings shape the dump restored onto the server (the columns
// the /omdb/ route and the ratings import read and write).
const catalogRatingsDDL = `DROP TABLE IF EXISTS catalog.ratings; CREATE TABLE catalog.ratings (
  imdb_id        text PRIMARY KEY,
  imdb_rating    real,
  imdb_votes     integer,
  rt             text,
  rt_audience    text,
  metacritic     text,
  rt_source      text,
  rt_as_of       date,
  metacritic_source text,
  metacritic_as_of  date,
  rt_checked_at  timestamptz,
  imdb_as_of     date NOT NULL)`

func setupCatalog(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, catalogRatingsDDL); err != nil {
		t.Fatal(err)
	}
	ins := func(id string, r float32, v int, rt *string) {
		t.Helper()
		_, err := pool.Exec(ctx, `INSERT INTO catalog.ratings (imdb_id, imdb_rating, imdb_votes, rt, imdb_as_of)
			VALUES ($1,$2,$3,$4,current_date)`, id, r, v, rt)
		if err != nil {
			t.Fatal(err)
		}
	}
	rt79 := "79%"
	ins("tt0137523", 8.8, 2400000, &rt79)
	ins("tt0000001", 7.1, 150, nil) // RT never checked
}

func TestOmdbQuotaReservationIsAtomic(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	o := newOmdbState("K", pool, discardLogger())
	o.dailyLimit, o.backfillCap = omdbDailyLimitDefault, omdbBackfillDefault
	now := time.Date(2026, 11, 26, 23, 50, 0, 0, time.UTC)
	o.dailyLimit = 60 // 10 usable tokens after the 50-call safety buffer.
	var wg sync.WaitGroup
	var granted atomic.Int64
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := o.reserveQuota(context.Background(), now, quotaLive)
			if err != nil {
				t.Errorf("reserveQuota: %v", err)
				return
			}
			if ok {
				granted.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := granted.Load(); got != 10 {
		t.Fatalf("granted %d reservations, want 10", got)
	}
	var used int
	if err := pool.QueryRow(context.Background(), `SELECT live_used
		FROM api_quota_ledger WHERE provider='omdb'
		AND quota_date=($1::timestamptz AT TIME ZONE 'UTC')::date`, now).Scan(&used); err != nil {
		t.Fatal(err)
	}
	if used != 10 {
		t.Fatalf("stored %d reservations, want 10", used)
	}
	if err := o.tripCircuit(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	if ok, err := o.reserveQuota(context.Background(), now.Add(10*time.Minute), quotaLive); err != nil || ok {
		t.Fatalf("reservation before circuit expiry = %v, %v; want denied", ok, err)
	}
	if ok, err := o.reserveQuota(context.Background(), now.Add(30*time.Minute), quotaLive); err != nil || !ok {
		t.Fatalf("reservation after UTC reset = %v, %v; want granted", ok, err)
	}
}

func TestOmdbQuotaBackfillCapAndSpilloverFloor(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	o := newOmdbState("K", pool, discardLogger())
	o.dailyLimit, o.backfillCap = omdbDailyLimitDefault, omdbBackfillDefault
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	for i := 0; i < omdbBackfillDefault; i++ {
		ok, err := o.reserveQuota(context.Background(), now, quotaBackfill)
		if err != nil || !ok {
			t.Fatalf("backfill reservation %d = %v, %v", i, ok, err)
		}
	}
	if ok, err := o.reserveQuota(context.Background(), now, quotaBackfill); err != nil || ok {
		t.Fatalf("backfill over cap = %v, %v; want denied", ok, err)
	}
	for i := 0; i < 100; i++ {
		ok, err := o.reserveQuota(context.Background(), now, quotaLive)
		if err != nil || !ok {
			t.Fatalf("live reservation %d = %v, %v", i, ok, err)
		}
	}
	spillover := time.Date(2026, 11, 26, 22, 30, 0, 0, time.UTC)
	for i := 0; i < 350; i++ {
		ok, err := o.reserveQuota(context.Background(), spillover, quotaBackfill)
		if err != nil || !ok {
			t.Fatalf("spillover reservation %d = %v, %v", i, ok, err)
		}
	}
	if ok, err := o.reserveQuota(context.Background(), spillover, quotaBackfill); err != nil || ok {
		t.Fatalf("backfill past live floor = %v, %v; want denied", ok, err)
	}
	if ok, err := o.reserveQuota(context.Background(), spillover.Add(76*time.Minute), quotaBackfill); err != nil || ok {
		t.Fatalf("backfill after spillover window = %v, %v; want denied", ok, err)
	}
	for i := 0; i < omdbLiveFloor; i++ {
		ok, err := o.reserveQuota(context.Background(), spillover, quotaLive)
		if err != nil || !ok {
			t.Fatalf("remaining live reservation %d = %v, %v", i, ok, err)
		}
	}
	if ok, err := o.reserveQuota(context.Background(), spillover, quotaLive); err != nil || ok {
		t.Fatalf("live reservation past safety buffer = %v, %v; want denied", ok, err)
	}
}

func TestOmdbNotFoundUsesPersistentNegativeCache(t *testing.T) {
	t.Setenv("POPULATION", "on")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	var calls atomic.Int64
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"Response":"False","Error":"Movie not found!"}`)
	}))
	defer fake.Close()

	o := newOmdbState("K", pool, discardLogger())
	o.base = fake.URL
	o.now = time.Now
	o.fetchRT("tt0000001", quotaLive)
	o.fetchRT("tt0000001", quotaLive)
	if got := calls.Load(); got != 1 {
		t.Fatalf("OMDb calls = %d, want one cached not-found call", got)
	}
	var reason string
	var expires time.Time
	if err := pool.QueryRow(context.Background(), `SELECT reason, expires_at
		FROM upstream_negative_cache WHERE provider='omdb' AND external_id='tt0000001'`).Scan(&reason, &expires); err != nil {
		t.Fatal(err)
	}
	if reason != "omdb_false" || !expires.After(time.Now().Add(29*24*time.Hour)) {
		t.Fatalf("negative cache = %q expiring %s", reason, expires)
	}
}

func TestLiveOmdbQuotaDefersAndBackfillConsumesQueue(t *testing.T) {
	t.Setenv("POPULATION", "on")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	var calls atomic.Int64
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"Response":"True","Ratings":[{"Source":"Rotten Tomatoes","Value":"79%"}]}`)
	}))
	defer fake.Close()

	o := newOmdbState("K", pool, discardLogger())
	o.dailyLimit, o.backfillCap = 51, 1
	o.base = fake.URL
	day := time.Now().UTC().Truncate(24 * time.Hour)
	if ok, err := o.reserveQuota(context.Background(), day, quotaLive); err != nil || !ok {
		t.Fatalf("initial live reservation = %v, %v", ok, err)
	}
	o.fetchRT("tt0000001", quotaLive)
	var status string
	if err := pool.QueryRow(context.Background(), `SELECT status FROM ingestion_queue
		WHERE provider='omdb' AND external_id='tt0000001'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || calls.Load() != 0 {
		t.Fatalf("deferred item status=%q upstream calls=%d", status, calls.Load())
	}
	o.now = func() time.Time { return day.Add(24 * time.Hour) }
	s := &server{pool: pool, omdb: o, log: discardLogger()}
	s.drainDeferredOmdb(context.Background())
	if err := pool.QueryRow(context.Background(), `SELECT status FROM ingestion_queue
		WHERE provider='omdb' AND external_id='tt0000001'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "done" || calls.Load() != 1 {
		t.Fatalf("consumed item status=%q upstream calls=%d", status, calls.Load())
	}
	var rt string
	if err := pool.QueryRow(context.Background(), `SELECT rt FROM catalog.ratings
		WHERE imdb_id='tt0000001'`).Scan(&rt); err != nil || rt != "79%" {
		t.Fatalf("stored RT score=%q, err=%v", rt, err)
	}
}

func TestDeferredOmdbStaleRatingDoesNotCompleteAfterQuotaDenial(t *testing.T) {
	t.Setenv("POPULATION", "on")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	var calls atomic.Int64
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"Response":"True","Ratings":[{"Source":"Rotten Tomatoes","Value":"90%"}]}`)
	}))
	defer fake.Close()

	ctx := context.Background()
	checkedAt := time.Now().UTC().Add(-100 * 24 * time.Hour).Truncate(time.Microsecond)
	if _, err := pool.Exec(ctx, `UPDATE catalog.ratings SET rt='79%', rt_checked_at=$2 WHERE imdb_id=$1`,
		"tt0000001", checkedAt); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ingestion_queue
		(provider, media_type, external_id, status, next_retry_at)
		VALUES ('omdb','movie','tt0000001','pending',now())`); err != nil {
		t.Fatal(err)
	}
	o := newOmdbState("K", pool, discardLogger())
	o.dailyLimit, o.backfillCap = 51, 1
	o.base = fake.URL
	if ok, err := o.reserveQuota(ctx, time.Now().UTC(), quotaLive); err != nil || !ok {
		t.Fatalf("consume the only available call: granted=%v err=%v", ok, err)
	}
	s := &server{pool: pool, omdb: o, log: discardLogger()}
	s.drainDeferredOmdb(ctx)

	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM ingestion_queue WHERE external_id='tt0000001'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	var gotCheckedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT rt_checked_at FROM catalog.ratings WHERE imdb_id='tt0000001'`).Scan(&gotCheckedAt); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || calls.Load() != 0 || !gotCheckedAt.Equal(checkedAt) {
		t.Fatalf("denied refresh status=%q calls=%d checked_at=%s (want pending, 0, %s)",
			status, calls.Load(), gotCheckedAt, checkedAt)
	}
}

func TestQuotaStatusIsLoopbackOnly(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	o := newOmdbState("K", pool, discardLogger())
	if ok, err := o.reserveQuota(context.Background(), time.Now().UTC(), quotaLive); err != nil || !ok {
		t.Fatalf("quota reservation = %v, %v", ok, err)
	}
	s := &server{pool: pool, omdb: o, log: discardLogger()}
	mux := newMux(s)

	local := httptest.NewRequest(http.MethodGet, "/internal/quota/status", nil)
	local.RemoteAddr = "127.0.0.1:1234"
	localResult := httptest.NewRecorder()
	mux.ServeHTTP(localResult, local)
	if localResult.Code != http.StatusOK || !strings.Contains(localResult.Body.String(), `"live_used":1`) {
		t.Fatalf("loopback status = %d %s", localResult.Code, localResult.Body.String())
	}

	remote := httptest.NewRequest(http.MethodGet, "/internal/quota/status", nil)
	remote.RemoteAddr = "198.51.100.8:1234"
	remote.Header.Set("X-Geno-Client-IP", "127.0.0.1")
	remoteResult := httptest.NewRecorder()
	mux.ServeHTTP(remoteResult, remote)
	if remoteResult.Code != http.StatusNotFound {
		t.Fatalf("remote status = %d, want 404", remoteResult.Code)
	}
}

func newOmdbTestServer(t *testing.T, pool *pgxpool.Pool, omdb *omdbState) *httptest.Server {
	t.Helper()
	s := &server{
		pool:  pool,
		store: newPGStore(pool),
		tmdb:  newTmdbClient("", "http://127.0.0.1:1", discardLogger()),
		omdb:  omdb,
		log:   discardLogger(),
	}
	s.hits = newHitMap()
	s.ratingsURL = "http://127.0.0.1:1/x"
	ts := httptest.NewServer(newMux(s))
	t.Cleanup(ts.Close)
	return ts
}

func omdbGet(t *testing.T, url string, acceptGzip bool) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if acceptGzip {
		req.Header.Set("Accept-Encoding", "gzip")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatalf("gunzip: %v", err)
		}
		body, _ = io.ReadAll(zr)
		zr.Close()
	}
	return res, body
}

// 7.13: the answer is in OMDb's own shape — exactly what omdb_ratings.dart
// reads (Response, imdbRating, Ratings[].Source/Value).
func TestOmdbAnswerShape(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	ts := newOmdbTestServer(t, pool, newOmdbState("", pool, discardLogger()))

	res, body := omdbGet(t, ts.URL+"/omdb/?i=tt0137523", false)
	if res.StatusCode != 200 {
		t.Fatalf("status %d", res.StatusCode)
	}
	var j map[string]any
	if err := json.Unmarshal(body, &j); err != nil {
		t.Fatalf("decode: %v (%s)", err, body)
	}
	if j["Response"] != "True" || j["imdbID"] != "tt0137523" {
		t.Fatalf("shape: %s", body)
	}
	if j["imdbRating"] != "8.8" {
		t.Errorf("imdbRating: %v", j["imdbRating"])
	}
	if j["imdbVotes"] != "2,400,000" {
		t.Errorf("imdbVotes: %v", j["imdbVotes"])
	}
	ratings, _ := j["Ratings"].([]any)
	if len(ratings) != 1 {
		t.Fatalf("Ratings: %v", j["Ratings"])
	}
	r := ratings[0].(map[string]any)
	if r["Source"] != "Rotten Tomatoes" || r["Value"] != "79%" {
		t.Errorf("RT entry: %v", r)
	}
	if !strings.Contains(res.Header.Get("Cache-Control"), "s-maxage=86400") {
		t.Errorf("known rt header: %q", res.Header.Get("Cache-Control"))
	}

	// gzip path (Cloudflare always sends Accept-Encoding: gzip)
	res2, body2 := omdbGet(t, ts.URL+"/omdb/?i=tt0137523", true)
	if res2.Header.Get("Content-Encoding") != "gzip" {
		t.Errorf("gzip client must get gzip: %q", res2.Header.Get("Content-Encoding"))
	}
	var j2 map[string]any
	json.Unmarshal(body2, &j2)
	if j2["Response"] != "True" {
		t.Errorf("gzip body: %s", body2)
	}
}

func TestOmdbUnknownAndNoRT(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	ts := newOmdbTestServer(t, pool, newOmdbState("", pool, discardLogger()))

	// RT never asked: no Ratings entry, 1 h edge so the score shows up soon
	res, body := omdbGet(t, ts.URL+"/omdb/?i=tt0000001", false)
	var j map[string]any
	json.Unmarshal(body, &j)
	if j["Response"] != "True" || j["imdbRating"] != "7.1" {
		t.Fatalf("no-rt row: %s", body)
	}
	if _, ok := j["Ratings"]; ok {
		t.Errorf("unknown rt must omit Ratings: %s", body)
	}
	if !strings.Contains(res.Header.Get("Cache-Control"), "s-maxage=3600") {
		t.Errorf("unknown rt header: %q", res.Header.Get("Cache-Control"))
	}

	// no row at all: OMDb's own refusal shape
	_, body = omdbGet(t, ts.URL+"/omdb/?i=tt9999999", false)
	json.Unmarshal(body, &j)
	if j["Response"] != "False" || j["Error"] != "Not found" {
		t.Fatalf("missing row: %s", body)
	}

	// 7.1: only the `i` setting
	for _, u := range []string{
		ts.URL + "/omdb/",
		ts.URL + "/omdb/?i=550",
		ts.URL + "/omdb/?i=tt0137523&x=1",
	} {
		if res, _ := omdbGet(t, u, false); res.StatusCode != 400 {
			t.Errorf("%s: want 400, got %d", u, res.StatusCode)
		}
	}
}

// Backfill stays within its persistent 400-call daily allocation.
func TestOmdbBudget(t *testing.T) {
	t.Setenv("POPULATION", "on")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	var calls atomic.Int64
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"Response":"True","Ratings":[{"Source":"Rotten Tomatoes","Value":"79%"}]}`)
	}))
	defer fake.Close()

	o := newOmdbState("K", pool, discardLogger())
	o.dailyLimit, o.backfillCap = omdbDailyLimitDefault, omdbBackfillDefault
	o.base = fake.URL
	o.now = func() time.Time { return time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC) }
	for i := 0; i < 1000; i++ {
		o.fetchRT(fmt.Sprintf("tt%07d", i), quotaBackfill)
	}
	if calls.Load() != omdbBackfillDefault {
		t.Errorf("1000 titles made %d OMDb calls; backfill cap is %d", calls.Load(), omdbBackfillDefault)
	}
}

// OMDb down: the IMDb score from the catalog is still answered at once.
func TestOmdbDownScoresStillAnswered(t *testing.T) {
	t.Setenv("POPULATION", "on")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
	}))
	defer fake.Close()
	o := newOmdbState("K", pool, discardLogger())
	o.base = fake.URL
	ts := newOmdbTestServer(t, pool, o)

	res, body := omdbGet(t, ts.URL+"/omdb/?i=tt0137523", false)
	if res.StatusCode != 200 {
		t.Fatalf("status %d", res.StatusCode)
	}
	var j map[string]any
	json.Unmarshal(body, &j)
	if j["imdbRating"] != "8.8" {
		t.Errorf("score missing with OMDb down: %s", body)
	}
}

func TestPopulationOffOmdbSkipsEnrichmentRequests(t *testing.T) {
	t.Setenv("POPULATION", "off")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	var calls atomic.Int64
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"Response":"True","Ratings":[{"Source":"Rotten Tomatoes","Value":"79%"}]}`)
	}))
	defer fake.Close()
	o := newOmdbState("key", pool, discardLogger())
	o.base = fake.URL
	ts := newOmdbTestServer(t, pool, o)
	defer ts.Close()

	res, _ := omdbGet(t, ts.URL+"/omdb/?i=tt0000001", false)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("catalogue-backed OMDb response status = %d", res.StatusCode)
	}
	o.fetchRT("tt0000001", quotaLive)
	svc := &server{pool: pool, omdb: o, log: discardLogger()}
	svc.drainDeferredOmdb(context.Background())
	svc.omdbTopUp(context.Background())
	time.Sleep(50 * time.Millisecond)
	if got := calls.Load(); got != 0 {
		t.Fatalf("POPULATION=off made %d OMDb calls", got)
	}
	var reservations int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM api_quota_ledger WHERE provider='omdb'`).Scan(&reservations); err != nil {
		t.Fatal(err)
	}
	if reservations != 0 {
		t.Fatalf("POPULATION=off reserved quota %d times", reservations)
	}
}

func gzTSV(rows string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Write([]byte(rows))
	zw.Close()
	return buf.Bytes()
}

// 7.13: a short ratings file changes nothing.
func TestRatingsImportShortFile(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(gzTSV("tconst\taverageRating\tnumVotes\ntt0000010\t7.0\t100\n"))
	}))
	defer fake.Close()
	s := &server{pool: pool, store: newPGStore(pool), log: discardLogger(),
		ratingsURL: fake.URL}
	s.importRatings(context.Background())
	var n int
	pool.QueryRow(context.Background(), `SELECT count(*) FROM catalog.ratings`).Scan(&n)
	if n != 2 {
		t.Fatalf("short file must write nothing; rows now %d", n)
	}
}

// A good file: >= 1M rows, >= 98% of the current count; one transaction upsert.
func TestRatingsImportGoodFile(t *testing.T) {
	pool := startTempPG(t)
	setupCatalog(t, pool)
	var b strings.Builder
	b.WriteString("tconst\taverageRating\tnumVotes\n")
	for i := 1; i <= 1_050_000; i++ {
		fmt.Fprintf(&b, "tt%08d\t%d.0\t%d\n", 90000000+i, 1+(i%10), i*10)
	}
	payload := gzTSV(b.String())
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(payload)
	}))
	defer fake.Close()
	s := &server{pool: pool, store: newPGStore(pool), log: discardLogger(),
		ratingsURL: fake.URL}

	done := make(chan struct{})
	go func() { s.importRatings(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(120 * time.Second):
		t.Fatal("import did not finish")
	}
	ctx := context.Background()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.ratings`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1_050_002 {
		t.Fatalf("rows after import: %d", n)
	}
	var r float32
	var v int
	if err := pool.QueryRow(ctx,
		`SELECT imdb_rating, imdb_votes FROM catalog.ratings WHERE imdb_id='tt90000001'`).Scan(&r, &v); err != nil {
		t.Fatal(err)
	}
	if r != 2.0 || v != 10 { // 1+(1%10)=2, 1*10
		t.Errorf("imported values wrong: %v %v", r, v)
	}
	// the existing row keeps its identity and gains nothing but freshness
	var rt *string
	if err := pool.QueryRow(ctx,
		`SELECT rt FROM catalog.ratings WHERE imdb_id='tt0137523'`).Scan(&rt); err != nil {
		t.Fatal(err)
	}
	if rt == nil || *rt != "79%" {
		t.Errorf("existing rt must survive: %v", rt)
	}
}

func TestTMDBAndOMDbAccountingStayStrictlySeparate(t *testing.T) {
	t.Setenv("POPULATION", "on")
	pool := startTempPG(t)
	setupCatalog(t, pool)
	ctx := context.Background()

	tmdbUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer tmdbUp.Close()

	omdbUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"Response":"True","Ratings":[{"Source":"Rotten Tomatoes","Value":"88%"}]}`)
	}))
	defer omdbUp.Close()

	tmdbCli := newTmdbClient("", tmdbUp.URL, discardLogger(), pool)
	omdb := newOmdbState("K", pool, discardLogger())
	omdb.dailyLimit, omdb.backfillCap = 52, 1
	omdb.base = omdbUp.URL
	todayNoon := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	omdb.now = func() time.Time { return todayNoon }

	// 1. Trigger TMDB 429 cooldown and reserve a TMDB attempt window.
	if _, err := tmdbCli.fetchOne(ctx, "movie/550", "movie/550", nil, "movie", false); err == nil {
		t.Fatal("expected TMDB 429 error")
	}
	var quotaRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM api_quota_ledger`).Scan(&quotaRows); err != nil || quotaRows != 0 {
		t.Fatalf("TMDB attempt/429 touched api_quota_ledger: rows=%d err=%v", quotaRows, err)
	}

	// 2. While TMDB is in cooldown, OMDb enrichment and /internal/quota/status still succeed independently.
	if !omdb.fetchRTComplete("tt0000001", quotaLive) {
		t.Fatal("TMDB cooldown blocked OMDb fetchRTComplete")
	}
	// Exhaust OMDb daily cap (52 - 50 safety buffer = 2 usable; 1 used -> 1 left).
	if !omdb.fetchRTComplete("tt0137523", quotaBackfill) {
		t.Fatal("second OMDb reservation failed")
	}
	// 3rd live miss is denied OMDb quota and deferred to ingestion_queue without touching TMDB tables.
	if omdb.fetchRTComplete("tt0000002", quotaLive) {
		t.Fatal("expected OMDb quota denial")
	}
	if err := omdb.tripCircuit(ctx, omdb.now()); err != nil {
		t.Fatal(err)
	}

	var tmdbAttempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_http_attempt_windows`).Scan(&tmdbAttempts); err != nil || tmdbAttempts != 1 {
		t.Fatalf("OMDb operations polluted tmdb_http_attempt_windows: count=%d err=%v", tmdbAttempts, err)
	}
	var queuedOmdb int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ingestion_queue WHERE provider='omdb' AND external_id='tt0000002' AND status='pending'`).Scan(&queuedOmdb); err != nil || queuedOmdb != 1 {
		t.Fatalf("deferred OMDb queue count=%d err=%v", queuedOmdb, err)
	}

	s := &server{pool: pool, omdb: omdb, tmdb: tmdbCli, log: discardLogger()}
	mux := newMux(s)
	req := httptest.NewRequest(http.MethodGet, "/internal/quota/status", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("quota status=%d", rec.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	tmdbObj, _ := payload["tmdb"].(map[string]any)
	omdbObj, _ := payload["omdb"].(map[string]any)
	if tmdbObj["persistent_quota"] != false || omdbObj["live_used"] != float64(1) || omdbObj["backfill_used"] != float64(1) {
		t.Fatalf("unexpected quota status isolation payload: %s", rec.Body.String())
	}
}
