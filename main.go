package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/ssh/terminal"
)

type server struct {
	pool            *pgxpool.Pool
	store           respStore
	tmdb            *tmdbClient
	omdb            *omdbState
	log             *slog.Logger
	hits            hitMap
	stats           stats
	monitor         *monitorMetrics
	admin           *adminAuth
	meili           *MeiliHTTPClient
	preload         []string
	ratingsURL      string
	limits          *clientLimits
	searchLifecycle *searchLifecycle
	titleTablesMu        sync.Mutex
	titleTables          titleAggregateTables
	seasonBackfillMu     sync.Mutex
	seasonBackfillCursor *missingSeasonCursor
}

func newMux(s *server) *http.ServeMux {
	s.limits = newClientLimits()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /favicon.ico", serveFavicon)
	mux.HandleFunc("GET /3/{path...}", s.tmdbHandler)
	meili := s.meili
	if meili == nil {
		var err error
		meili, err = newMeiliHTTPClientFromEnv()
		if err != nil && s.log != nil {
			s.log.Warn("meilisearch disabled", "err", err)
		}
		s.meili = meili
	}
	var cold ColdSearchRepository
	var discoverArchive DiscoverArchive
	var credits *postgresDiscoverRepository
	if s.pool != nil {
		cold = newPostgresSearchRepository(s.pool)
		credits = newPostgresDiscoverRepository(s.pool)
		discoverArchive = credits
	}
	var revProvider discoverRevisionProvider
	if credits != nil {
		revProvider = credits
	}
	discover := NewDiscoverHandler(meili, discoverArchive)
	mux.Handle("GET /api/catalogue/discover/{kind}", withWeakETag(NewCatalogueDiscoverHandler(discover), revProvider))
	mux.HandleFunc("GET /api/catalogue/person/{id}/tv_credits", credits.personCredits(true))
	mux.HandleFunc("GET /api/catalogue/person/{id}/combined_credits", credits.personCredits(false))
	mux.HandleFunc("GET /api/catalogue/{path...}", s.catalogueHandler)
	mux.HandleFunc("GET /api/catalogue/omdb/{$}", s.catalogueRatingsHandler)
	mux.Handle("GET /api/title/{kind}/{id}", withWeakETag(http.HandlerFunc(s.titleAggregateHandler), nil))
	searchH := NewSearchHandlerWithLogger(meili, cold, newColdSearchRateGate(), s.searchLifecycle, s.log)
	if sh, ok := searchH.(*searchHandler); ok && s.monitor != nil {
		sh.onOutcome = s.monitor.recordSearch
	}
	mux.Handle("GET /api/search", withWeakETag(searchH, nil))
	if s.searchLifecycle != nil {
		mux.HandleFunc("POST /api/search/click", s.searchLifecycle.handleClick)
	}
	mux.Handle("GET /api/discover", withWeakETag(discover, revProvider))
	var entityRepository EntityRepository
	if s.pool != nil {
		entityRepository = newPostgresEntityRepository(s.pool)
	}
	entities := withWeakETag(NewEntityHandler(entityRepository), nil)
	mux.Handle("GET /api/person/{id}/filmography", entities)
	for _, entity := range []string{"company", "network", "keyword"} {
		entityName := entity
		mux.HandleFunc("GET /api/"+entityName+"/{name}/media", func(w http.ResponseWriter, r *http.Request) {
			r.SetPathValue("entity", entityName)
			entities.ServeHTTP(w, r)
		})
	}
	mux.Handle("GET /api/collection/{id}", entities)
	mux.HandleFunc("GET /omdb/", s.omdbHandler)
	mux.HandleFunc("GET /healthz", s.healthHandler)
	mux.HandleFunc("GET /version", s.versionHandler)
	mux.HandleFunc("GET /internal/quota/status", s.quotaStatusHandler)
	mux.HandleFunc("GET /t/p/{path...}", imageHandler)
	if s.admin != nil {
		s.admin.routes(mux)
	}
	return mux
}

type hitMap struct {
	mu sync.Mutex
	m  map[string]int
}

func newHitMap() hitMap        { return hitMap{m: map[string]int{}} }
func (h *hitMap) add(k string) { h.mu.Lock(); h.m[k]++; h.mu.Unlock() }
func (h *hitMap) merge(k string, n int) {
	h.mu.Lock()
	h.m[k] += n
	h.mu.Unlock()
}
func (h *hitMap) swap() map[string]int {
	h.mu.Lock()
	old := h.m
	h.m = map[string]int{}
	h.mu.Unlock()
	return old
}

type stats struct {
	requests, servedFresh, servedStale, fetched, limited atomic.Int64
	mu                                                   sync.Mutex
	lat                                                  []time.Duration
}

func (st *stats) observe(d time.Duration) {
	st.mu.Lock()
	if len(st.lat) < 100000 {
		st.lat = append(st.lat, d)
	}
	st.mu.Unlock()
}

// minute returns the 7.9 summary numbers and resets the counters.
func (st *stats) minute() (requests, fresh, stale, fetched, p50, p95 int64) {
	st.mu.Lock()
	lats := st.lat
	st.lat = nil
	st.mu.Unlock()
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	p := func(q float64) int64 {
		if len(lats) == 0 {
			return 0
		}
		return lats[int(q*float64(len(lats)-1))].Milliseconds()
	}
	return st.requests.Swap(0), st.servedFresh.Swap(0), st.servedStale.Swap(0),
		st.fetched.Swap(0), p(0.5), p(0.95)
}

// 7.9: one line per minute is the whole monitoring at launch.
func (s *server) statsLoop(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			req, fresh, stale, fetched, p50, p95 := s.stats.minute()
			s.log.Info("summary",
				"requests", req, "fresh", fresh, "stale", stale, "fetched", fetched,
				"tmdb_calls", s.tmdb.calls.Swap(0), "tmdb_errors", s.tmdb.errs.Swap(0),
				"tmdb_429", s.tmdb.four29.Swap(0),
				"p50_ms", p50, "p95_ms", p95, "429s", s.stats.limited.Swap(0), "addresses_limited", s.limits.limitedCount())
		}
	}
}

// tmdbHandler: the 7.4 request flow. Fresh -> stored bytes; stale -> stored
// bytes now + background refresh; missing -> singleflight TMDB fetch, store,
// send; TMDB 404 -> stored 404 row for 24 h; TMDB down with nothing stored
// -> 502 no-store.
func (s *server) tmdbHandler(w http.ResponseWriter, r *http.Request) {
	s.serveCatalogue(w, r, false)
}

func (s *server) catalogueHandler(w http.ResponseWriter, r *http.Request) {
	s.serveCatalogue(w, r, true)
}

func (s *server) serveCatalogue(w http.ResponseWriter, r *http.Request, databaseOnly bool) {
	start := time.Now()
	s.stats.requests.Add(1)
	ctx := r.Context()
	path := r.PathValue("path")
	q := r.URL.Query()
	if err := validateSettings(path, q); err != nil {
		w.Header().Set("Cache-Control", "no-store")
		if errors.Is(err, errBadPath) {
			if databaseOnly {
				writeCatalogueError(w, http.StatusNotFound, "not found")
			} else {
				http.Error(w, "not found", http.StatusNotFound)
			}
		} else {
			if databaseOnly {
				writeCatalogueError(w, http.StatusBadRequest, err.Error())
			} else {
				http.Error(w, err.Error(), http.StatusBadRequest)
			}
		}
		return
	}
	lang := q.Get("language")
	if lang == "" {
		lang = "en-US"
	}
	kind, _ := classify(path)
	titleKind, titleID, titleKey, titleDetail := titleInfo(path, lang)
	key, err := canonicalKey(path, q)
	if err != nil {
		w.Header().Set("Cache-Control", "no-store")
		if errors.Is(err, errBadPath) {
			http.Error(w, "not found", http.StatusNotFound)
		} else {
			http.Error(w, err.Error(), http.StatusBadRequest)
		}
		return
	}
	// Trending metadata must be refreshed on catalogue requests; title details stay local.
	liveCatalogue := databaseOnly && strings.HasPrefix(path, "trending/")
	if titleDetail {
		kind, key = titleKind, titleKey // 7.11: one row per title per language
	}
	if databaseOnly && !liveCatalogue && s.serveTMDBAuthoritativeRecord(w, r, path) {
		return
	}
	var res *storedResponse
	if !databaseOnly {
		authRes, authFound, authErr := s.loadTMDBAuthoritativeRecord(ctx, path, q)
		if authErr != nil {
			s.log.Error("authoritative read failed", "key", key, "err", authErr)
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "db error", http.StatusInternalServerError)
			return
		}
		if authFound {
			res = authRes
		}
	}
	if res == nil {
		res, err = s.store.get(ctx, key)
		if err != nil {
			s.log.Error("store read failed", "key", key, "err", err)
			w.Header().Set("Cache-Control", "no-store")
			if databaseOnly {
				writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
			} else {
				http.Error(w, "db error", http.StatusInternalServerError)
			}
			return
		}
	}
	switch now := time.Now(); {
	case databaseOnly && !liveCatalogue && res == nil:
		if s.serveCatalogueDatabaseFallback(w, r, path) {
			return
		}
		writeCatalogueError(w, http.StatusNotFound, "not found")
		return
	case liveCatalogue && (res == nil || !res.fresh.After(now)):
		if !s.limits.allow(clientIP(r), true) {
			s.stats.limited.Add(1)
			s.limits.markLimited(clientIP(r))
			rejectLimit(w)
			return
		}
		res, err = s.fetchSingle(ctx, key, path, q, kind, false)
		if err != nil {
			if (reSeason.MatchString(path) || reTv.MatchString(path)) && s.serveCatalogueDatabaseFallback(w, r, path) {
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			if databaseOnly {
				writeCatalogueError(w, http.StatusBadGateway, "upstream unavailable")
			} else {
				http.Error(w, "upstream unavailable", http.StatusBadGateway)
			}
			return
		}
		s.stats.fetched.Add(1)
	case !databaseOnly && res != nil && res.status == http.StatusOK && isTitlePath(path) && extrasAsked(q)["images"] && !cachedBodyHasKey(res.body, "images"):
		if !s.limits.allow(clientIP(r), true) {
			s.stats.limited.Add(1)
			s.limits.markLimited(clientIP(r))
			rejectLimit(w)
			return
		}
		res, err = s.fetchSingleForce(ctx, key, path, q, kind, false)
		if err != nil {
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		s.stats.fetched.Add(1)
	case res != nil && res.fresh.After(now):
		s.stats.servedFresh.Add(1)
	case res != nil:
		s.stats.servedStale.Add(1)
		// detached from the request: the request context dies when the
		// response is written, but the refresh must still finish
		if !databaseOnly && s.limits.allow(clientIP(r), true) {
			go func() {
				bctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				s.refreshKey(bctx, key, true)
			}()
		}
	default:
		if !s.limits.allow(clientIP(r), true) {
			s.stats.limited.Add(1)
			s.limits.markLimited(clientIP(r))
			rejectLimit(w)
			return
		}
		res, err = s.fetchSingle(ctx, key, path, q, kind, false)
		if err != nil {
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		s.stats.fetched.Add(1)
	}
	if liveCatalogue && res.status == http.StatusNotFound &&
		(reSeason.MatchString(path) || reTv.MatchString(path)) &&
		s.serveCatalogueDatabaseFallback(w, r, path) {
		return
	}
	if !databaseOnly {
		s.hits.add(key)
	}
	body, etag := res.body, res.etag
	if res.status == 200 && isTitlePath(path) {
		// 7.11: fewer extras asked -> answer from the full row without them
		body, etag = serveVariant(res.body, extrasAsked(q))
	}
	if res.status == 200 && titleDetail {
		body, etag = withCatalogueIMDbRating(body, s.currentCatalogueIMDbRating(ctx, titleKind, titleID))
	}
	edge, browser := s.serveTTL(path, kind, res)
	writeJSON(w, r, res.status, body, etag, edge, browser)
	s.stats.observe(time.Since(start))
}

// serveTTL: edge and browser Cache-Control times. Title rows derive their
// age class from the stored freshness span (write time already read the JSON,
// 7.5), so the read path parses nothing.
func (s *server) serveTTL(path, kind string, res *storedResponse) (time.Duration, time.Duration) {
	if res.status != 200 {
		return notFoundTTL.edge, notFoundTTL.browser
	}
	if kind == "movie" || kind == "tv" || kind == "season" {
		return titleServeTTL(kind, res.fresh.Sub(res.fetchedAt))
	}
	_, t := classify(path)
	return t.edge, t.browser
}

func titleServeTTL(kind string, span time.Duration) (time.Duration, time.Duration) {
	day := 24 * time.Hour
	switch kind {
	case "movie":
		switch {
		case span <= day+time.Hour:
			return 6 * time.Hour, 10 * time.Minute
		case span <= 7*day+time.Hour:
			return 12 * time.Hour, 10 * time.Minute
		}
	case "tv":
		if span <= day+time.Hour {
			return 6 * time.Hour, 10 * time.Minute
		}
	case "season":
		if span <= 12*time.Hour+time.Minute {
			return 3 * time.Hour, 10 * time.Minute
		}
	}
	return day, 10 * time.Minute
}

func (s *server) healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if err := s.pool.Ping(r.Context()); err != nil {
		http.Error(w, "db down", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("200 ok\n"))
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, gz []byte, etag string, edge, browser time.Duration) {
	cc := fmt.Sprintf("public, max-age=%d, s-maxage=%d",
		int(browser.Seconds()), int(edge.Seconds()))
	writeJSONWithCacheControl(w, r, status, gz, etag, cc)
}

func writeJSONWithCacheControl(w http.ResponseWriter, r *http.Request, status int, gz []byte, etag, cacheControl string) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	formattedETag := ""
	if etag != "" {
		formattedETag = `"` + etag + `"`
		h.Set("ETag", formattedETag)
	}
	if cacheControl != "" {
		h.Set("Cache-Control", cacheControl)
	}
	if status == http.StatusOK && formattedETag != "" && etagMatchesIfNoneMatch(r.Header.Get("If-None-Match"), formattedETag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if containsToken(r.Header.Get("Accept-Encoding"), "gzip") {
		h.Set("Content-Encoding", "gzip")
		w.WriteHeader(status)
		w.Write(gz)
		return
	}
	w.WriteHeader(status)
	w.Write(gunzipBytes(gz))
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "tmdb-catalogue-top250-write-pilot" {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Minute)
		defer cancel()
		if err := runTMDBTop250WritePilotCLI(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "TMDB top-250 write pilot failed")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "tmdb-catalogue-write-pilot" {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
		defer cancel()
		if err := runTMDBCatalogueWritePilot(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "TMDB one-shot write pilot failed")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "hash-password" {
		if err := hashPasswordCLI(); err != nil {
			fmt.Fprintln(os.Stderr, "password hash failed")
			os.Exit(2)
		}
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := validateCatalogueSettings(); err != nil {
		log.Error("invalid TMDB catalogue settings", "err", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := getenv("DATABASE_URL", "postgres:///genometa?host=/var/run/postgresql")
	pool, err := openDB(ctx, dbURL)
	if err != nil {
		log.Error("db open failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := migrate(ctx, pool); err != nil {
		log.Error("migrate failed", "err", err)
		os.Exit(1)
	}

	s := &server{
		pool:  pool,
		store: newPGStore(pool),
		tmdb: newTmdbClient(os.Getenv("TMDB_TOKEN"),
			getenv("TMDB_BASE", "https://api.themoviedb.org/3"), log, pool),
		omdb:       newOmdbState(os.Getenv("OMDB_KEY"), pool, log),
		log:        log,
		preload:    strings.Split(getenv("PRELOAD_LANGS", "en-US,fa-IR"), ","),
		ratingsURL: "https://datasets.imdbws.com/title.ratings.tsv.gz",
	}
	s.hits = newHitMap()
	if meili, meiliErr := newMeiliHTTPClientFromEnv(); meiliErr != nil {
		log.Warn("meilisearch disabled", "err", meiliErr)
	} else {
		s.meili = meili
	}
	if strings.EqualFold(getenv("ADMIN_DASHBOARD_ENABLED", "false"), "true") {
		s.admin, err = newAdminAuthFromEnv(pool, log)
		if err != nil {
			log.Error("admin dashboard disabled: invalid auth configuration", "err", err)
		}
	}
	if monitorMetricsEnabled() {
		s.monitor = newMonitorMetrics(pool, log)
		s.monitor.persist = true
	} else if s.admin != nil {
		s.monitor = newMonitorMetrics(pool, log)
		s.monitor.persist = false
	}
	if s.monitor != nil {
		s.monitor.attachSources(s.tmdb, s.omdb, s.meili)
		if s.admin != nil {
			s.admin.monitor = s.monitor
		}
		go s.monitor.run(ctx)
	}
	s.searchLifecycle, err = newSearchLifecycle(pool, log)
	if err != nil {
		log.Error("search lifecycle disabled", "err", err)
	}
	if s.searchLifecycle != nil {
		go s.searchLifecycle.run(ctx)
	}

	mux := newMux(s)
	var handler http.Handler = s.limited(mux)
	if s.monitor != nil {
		handler = s.monitor.middleware(handler)
	}

	go s.runJobs(ctx)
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
	go s.statsLoop(ctx)

	srv := &http.Server{
		Addr:              getenv("LISTEN_ADDR", "127.0.0.1:8080"),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Error("http shutdown failed", "err", err)
			_ = srv.Close()
		}
	}()
	log.Info("genometa listening",
		"addr", srv.Addr,
		"tmdb_token_set", os.Getenv("TMDB_TOKEN") != "",
		"omdb_key_set", os.Getenv("OMDB_KEY") != "",
		"preload", s.preload)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("listen failed", "err", err)
		os.Exit(1)
	}
	<-shutdownDone
}

func hashPasswordCLI() error {
	fmt.Fprint(os.Stderr, "Password: ")
	password, err := terminal.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	if err != nil {
		return err
	}
	hash, err := makeArgon2idHash(string(password))
	for i := range password {
		password[i] = 0
	}
	if err != nil {
		return err
	}
	fmt.Println(hash)
	return nil
}

func monitorMetricsEnabled() bool {
	return strings.EqualFold(getenv("MONITOR_METRICS_ENABLED", "false"), "true")
}
