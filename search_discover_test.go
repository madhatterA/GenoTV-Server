package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type fakeDiscoverMeili struct {
	calls  int
	query  DiscoverQuery
	result DiscoverResult
	err    error
}

func (f *fakeDiscoverMeili) Discover(_ context.Context, query DiscoverQuery) (DiscoverResult, error) {
	f.calls++
	f.query = query
	return f.result, f.err
}

type fakeDiscoverArchive struct {
	calls  int
	query  DiscoverQuery
	result DiscoverResult
	err    error
}

func (f *fakeDiscoverArchive) Discover(_ context.Context, query DiscoverQuery) (DiscoverResult, error) {
	f.calls++
	f.query = query
	return f.result, f.err
}

func TestParseDiscoverQueryExpandsSciFiAliasAndBoundsPagination(t *testing.T) {
	query, err := parseDiscoverQuery(url.Values{
		"type":       {"movie"},
		"genres":     {"Sci-Fi,Comedy"},
		"genre_mode": {"and"},
		"year_from":  {"1990"},
		"year_to":    {"1999"},
		"decade":     {"1990"},
		"language":   {"en"},
		"min_imdb":   {"7.5"},
		"min_rt":     {"85"},
		"min_meta":   {"70"},
		"sort":       {"imdb"},
		"page":       {"6"},
		"page_size":  {"30"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if query.Type != "movie" || query.GenreMode != "and" || query.Page != 6 || query.PageSize != 30 || len(query.Genres) != 2 {
		t.Fatalf("parsed query = %#v", query)
	}
	if strings.Join(query.Genres[0], ",") != "Science Fiction,Sci-Fi & Fantasy" {
		t.Fatalf("Sci-Fi alias = %#v", query.Genres[0])
	}
	filter, err := buildMeiliDiscoverFilter(query)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(filter, `(genres = "Science Fiction" OR genres = "Sci-Fi & Fantasy") AND (genres = "Comedy")`) {
		t.Fatalf("AND alias grouping lost: %s", filter)
	}
}

func TestDiscoverRejectsInvalidOrRepeatedScalarFilters(t *testing.T) {
	for _, target := range []string{
		"?sort=popular%22%20OR%201%3D1",
		"?type=movie&media_type=tv",
		"?genres=not-a-genre",
		"?page=1&page=2",
		"?genre_mode=xor",
		"?year_from=2030&year_to=1990",
		"?decade=1995",
		"?include_archive=yes",
	} {
		t.Run(target, func(t *testing.T) {
			_, err := parseDiscoverQuery(mustQuery(target))
			if err == nil {
				t.Fatalf("accepted %s", target)
			}
		})
	}
}

func mustQuery(raw string) url.Values {
	parsed, _ := url.Parse(raw)
	return parsed.Query()
}

func TestDiscoverUsesMeiliThenFallsBackWhenSparse(t *testing.T) {
	hot := &fakeDiscoverMeili{result: DiscoverResult{
		Items:  []SearchHit{{ID: "hot-1", Title: "Hot", Tier: "hot"}, {ID: "hot-2", Title: "Hot 2", Tier: "hot"}},
		Total:  40,
		Facets: DiscoverFacets{Genres: map[string]int{"Comedy": 9}},
	}}
	cold := &fakeDiscoverArchive{result: DiscoverResult{
		Items: []SearchHit{{ID: "archive-1", Title: "Archive", Tier: "cold"}}, Total: 1,
	}}
	handler := NewDiscoverHandler(hot, cold)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/discover?sort=newest&page_size=3", nil))
	if w.Code != http.StatusOK || hot.calls != 1 || cold.calls != 1 {
		t.Fatalf("status=%d hot=%d cold=%d body=%s", w.Code, hot.calls, cold.calls, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"source":"postgres"`) || !strings.Contains(w.Body.String(), `"tier":"cold"`) {
		t.Fatalf("archive response missing source/tier: %s", w.Body.String())
	}
}

func TestDiscoverUsesMeiliWhenPageIsFullAndForcesArchiveWhenRequested(t *testing.T) {
	hot := &fakeDiscoverMeili{result: DiscoverResult{Items: []SearchHit{{ID: "hot-1"}, {ID: "hot-2"}}, Total: 12}}
	cold := &fakeDiscoverArchive{result: DiscoverResult{Items: []SearchHit{{ID: "archive"}}, Total: 1}}
	handler := NewDiscoverHandler(hot, cold)
	for _, target := range []string{"/api/discover?sort=newest&page_size=2", "/api/discover?sort=newest&page_size=2&include_archive=true"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s returned %d: %s", target, w.Code, w.Body.String())
		}
	}
	if hot.calls != 1 || cold.calls != 1 {
		t.Fatalf("hot=%d cold=%d; expected fast path then forced archive", hot.calls, cold.calls)
	}
}

func TestDiscoverFallsBackWhenMeiliIsUnavailableAndBoundsErrors(t *testing.T) {
	hot := &fakeDiscoverMeili{err: errors.New("offline")}
	cold := &fakeDiscoverArchive{result: DiscoverResult{Items: []SearchHit{{ID: "archive"}}, Total: 1}}
	handler := NewDiscoverHandler(hot, cold)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/discover?sort=newest", nil))
	if w.Code != http.StatusOK || cold.calls != 1 {
		t.Fatalf("unavailable hot status=%d cold=%d body=%s", w.Code, cold.calls, w.Body.String())
	}
	bad := httptest.NewRecorder()
	handler.ServeHTTP(bad, httptest.NewRequest(http.MethodGet, "/api/discover?sort=imdb%3Bdrop", nil))
	if bad.Code != http.StatusBadRequest || hot.calls != 1 || cold.calls != 1 {
		t.Fatalf("invalid filter status=%d hot=%d cold=%d", bad.Code, hot.calls, cold.calls)
	}
	method := httptest.NewRecorder()
	handler.ServeHTTP(method, httptest.NewRequest(http.MethodPost, "/api/discover", nil))
	if method.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d", method.Code)
	}
}

func TestDiscoverRouteIsRegistered(t *testing.T) {
	mux := newMux(&server{})
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/discover", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("route status = %d, want backend-unavailable response", w.Code)
	}
}

func TestMeiliDiscoverBuildsSafeSearchRequestAndMapsFacets(t *testing.T) {
	var request struct {
		Q      string   `json:"q"`
		Filter string   `json:"filter"`
		Sort   []string `json:"sort"`
		Facets []string `json:"facets"`
		Limit  int      `json:"limit"`
		Offset int      `json:"offset"`
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/indexes/media/search" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"hits":[{"id":"movie_1","media_type":"movie","title":"A","genres":["Comedy"],"_rankingScore":0.8}],"estimatedTotalHits":10,"facetDistribution":{"genres":{"Comedy":8},"decade":{"1990":4},"original_language":{"en":3}}}`))
	}))
	defer upstream.Close()
	client := newMeiliHTTPClient(upstream.URL, "search-key", upstream.Client())
	query := DiscoverQuery{Type: "movie", Genres: [][]string{{"Science Fiction", "Sci-Fi & Fantasy"}}, GenreMode: "and", YearFrom: 1990, YearTo: 1999, MinIMDb: 7.5, Sort: "imdb", Page: 3, PageSize: 10}
	result, err := client.Discover(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	if request.Q != "" || request.Offset != 20 || request.Limit != 10 || len(request.Facets) != 3 || request.Sort[0] != "imdb_rating:desc" {
		t.Fatalf("search request = %#v", request)
	}
	if !strings.Contains(request.Filter, `media_type = "movie"`) || !strings.Contains(request.Filter, `genres = "Science Fiction" OR genres = "Sci-Fi & Fantasy"`) {
		t.Fatalf("filter = %s", request.Filter)
	}
	if len(result.Items) != 1 || result.Items[0].ID != "movie_1" || result.Total != 10 || result.Facets.Genres["Comedy"] != 8 || result.Facets.Decade["1990"] != 4 || result.Facets.OriginalLanguage["en"] != 3 {
		t.Fatalf("result = %#v", result)
	}
}

func TestDiscoverSQLUsesBoundValuesAndKeepsAliasAndGrouping(t *testing.T) {
	query, err := parseDiscoverQuery(url.Values{"genres": {"Sci-Fi,Comedy"}, "genre_mode": {"and"}, "language": {"en"}, "year_from": {"2000"}})
	if err != nil {
		t.Fatal(err)
	}
	where, args, err := buildDiscoverSQLWhere(query)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(where, "Comedy") || strings.Contains(where, "Science Fiction") || !strings.Contains(where, "m.genres && $3::text[] AND m.genres && $4::text[]") {
		t.Fatalf("unsafe or incorrectly grouped where clause: %s", where)
	}
	if len(args) != 4 || args[0] != 2000 || args[1] != "en" {
		t.Fatalf("bound arguments = %#v", args)
	}
	first, ok := args[2].([]string)
	if !ok || strings.Join(first, ",") != "Science Fiction,Sci-Fi & Fantasy" {
		t.Fatalf("first genre binding = %#v", args[2])
	}
	if got := discoverSQLSort(query.Sort); !strings.Contains(got, "tmdb_popularity") || !strings.Contains(got, "tmdb_popularity_observed_at") || strings.Contains(got, "search_rank_score") || strings.Contains(got, "imdb_votes") {
		t.Fatalf("popular sort must use dated tmdb_popularity without search_rank_score or votes: %s", got)
	}
	if got := discoverSQLSort("top_rated"); !strings.Contains(got, "tmdb_rating") || !strings.Contains(got, "tmdb_votes") || strings.Contains(got, "consensus_quality_score") || strings.Contains(got, "search_rank_score") {
		t.Fatalf("top_rated sort must use tmdb_rating + tmdb_votes without consensus or search_rank_score: %s", got)
	}
	if got := discoverSQLSort("imdb"); !strings.Contains(got, "imdb_rating") {
		t.Fatalf("imdb sort must stay separate on imdb_rating: %s", got)
	}
}

func TestKeywordNameDiscoverUsesCatalogTagsBeforePagination(t *testing.T) {
	query, err := parseDiscoverQuery(url.Values{
		"type": {"movie"}, "keyword_name": {" Greek Mythology "},
		"sort": {"popular"}, "page": {"2"}, "page_size": {"1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	where, args, err := buildDiscoverSQLWhere(query)
	if err != nil {
		t.Fatal(err)
	}
	if query.KeywordName != "greek mythology" || !strings.Contains(where, "m.media_type = $1") || !strings.Contains(where, "t.keywords @> ARRAY[$2]::text[]") {
		t.Fatalf("keyword/type query = %#v, where = %s", query, where)
	}
	if len(args) != 2 || args[0] != "movie" || args[1] != "greek mythology" {
		t.Fatalf("bound filters = %#v", args)
	}
	for _, kind := range []string{"movie", "tv"} {
		t.Run(kind, func(t *testing.T) {
			q, err := parseDiscoverQuery(url.Values{"type": {kind}, "keyword_name": {"greek mythology"}})
			if err != nil {
				t.Fatal(err)
			}
			_, bound, err := buildDiscoverSQLWhere(q)
			if err != nil {
				t.Fatal(err)
			}
			if bound[0] != kind {
				t.Fatalf("media type binding = %#v", bound)
			}
		})
	}
}

func TestKeywordNameDiscoverUsesArchiveAndReturnsTaggedPage(t *testing.T) {
	meili := &fakeDiscoverMeili{result: DiscoverResult{Items: []SearchHit{{ID: "movie_1", Title: "The Dark Knight"}}}}
	archive := &fakeDiscoverArchive{result: DiscoverResult{Items: []SearchHit{{ID: "movie_2", Title: "Tagged Myth"}}, Total: 1}}
	handler := NewDiscoverHandler(meili, archive)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&keyword_name=Greek%20Mythology&page=2&page_size=1", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body)
	}
	if meili.calls != 0 || archive.calls != 1 || archive.query.KeywordName != "greek mythology" || archive.query.Type != "movie" || archive.query.Page != 2 || archive.query.PageSize != 1 {
		t.Fatalf("meili=%d archive=%d query=%#v", meili.calls, archive.calls, archive.query)
	}
	var got discoverResponse
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Results) != 1 || got.Results[0].Title != "Tagged Myth" || got.Results[0].Title == "The Dark Knight" {
		t.Fatalf("tagged page = %#v", got.Results)
	}
}

func discoverFixture(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
	CREATE SCHEMA IF NOT EXISTS catalog;
	CREATE TABLE catalog.titles(
		kind text, tmdb_id int, imdb_id text, release_date date,
		origin_countries text[] NOT NULL DEFAULT '{}',
		production_countries text[] NOT NULL DEFAULT '{}',
		keywords text[] NOT NULL DEFAULT '{}',
		popularity real, tmdb_rating real, tmdb_votes int, tmdb_api_fetched_at timestamptz,
		PRIMARY KEY(kind, tmdb_id)
	);
	CREATE TABLE public.media_search_catalog (
		media_uid text PRIMARY KEY,
		media_type text NOT NULL,
		tmdb_id integer NOT NULL,
		imdb_id text,
		title text NOT NULL,
		release_year smallint,
		poster_path text,
		genres text[] NOT NULL DEFAULT '{}',
		original_language text,
		imdb_rating real,
		imdb_votes integer NOT NULL DEFAULT 0,
		rt_score smallint,
		meta_score smallint,
		tmdb_rating real,
		tmdb_votes integer NOT NULL DEFAULT 0,
		tmdb_popularity real,
		consensus_quality_score real,
		search_rank_score real NOT NULL DEFAULT 0,
		in_hot_index boolean NOT NULL DEFAULT false,
		updated_at timestamptz NOT NULL DEFAULT now()
	);
	`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	return pool
}

func TestDiscoverFrozenTimeDistinctGenreOrderingsAndWinnersOutsideHot(t *testing.T) {
	pool := discoverFixture(t)
	ctx := context.Background()
	frozenNow := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fresh2h := frozenNow.Add(-2 * time.Hour)
	freshEdge := frozenNow.Add(-48*time.Hour + time.Minute) // 47h59m ago: inside 48h window
	staleEdge := frozenNow.Add(-48*time.Hour - time.Minute) // 48h01m ago: stale
	older10d := frozenNow.Add(-10 * 24 * time.Hour)

	type seedRow struct {
		uid, kind string
		id        int
		genres    []string
		pop       *float64
		obsAt     *time.Time
		tmdbRate  *float64
		tmdbVotes int
		imdbRate  *float64
		rankScore float64
		inHot     bool
	}
	f := func(v float64) *float64 { return &v }
	ts := func(v time.Time) *time.Time { return &v }
	rows := []seedRow{
		// Movie genre Action (28): 8 in-genre rows + 1 out-of-genre decoy
		// 1. Newly hot low-rated title OUTSIDE Hot (winner for popular #1)
		{uid: "movie_901", kind: "movie", id: 901, genres: []string{"Action"}, pop: f(950), obsAt: ts(fresh2h), tmdbRate: f(4.1), tmdbVotes: 12, imdbRate: f(4.0), rankScore: 5, inHot: false},
		// 2-3. Equal fresh popularity tie (400) -> movie_100 before movie_200; both inside 48h window
		{uid: "movie_200", kind: "movie", id: 200, genres: []string{"Action"}, pop: f(400), obsAt: ts(freshEdge), tmdbRate: f(8.8), tmdbVotes: 200, imdbRate: f(7.0), rankScore: 20, inHot: true},
		{uid: "movie_100", kind: "movie", id: 100, genres: []string{"Action"}, pop: f(400), obsAt: ts(fresh2h), tmdbRate: f(8.8), tmdbVotes: 200, imdbRate: f(7.2), rankScore: 20, inHot: true},
		// 4. Stale high-popularity decoy (48h01m old, pop=9999) -> behind fresh!
		{uid: "movie_301", kind: "movie", id: 301, genres: []string{"Action"}, pop: f(9999), obsAt: ts(staleEdge), tmdbRate: f(8.8), tmdbVotes: 500, imdbRate: f(8.1), rankScore: 95, inHot: true},
		// 5. Older high-rated winner OUTSIDE Hot (tmdb_rating=9.4) -> winner for top_rated #1!
		{uid: "movie_302", kind: "movie", id: 302, genres: []string{"Action"}, pop: f(10), obsAt: ts(older10d), tmdbRate: f(9.4), tmdbVotes: 800, imdbRate: f(6.5), rankScore: 4, inHot: false},
		// 6. Undated popularity (obsAt=NULL, pop=500), unrated (tmdb_rating=0), high IMDb (9.9)
		{uid: "movie_303", kind: "movie", id: 303, genres: []string{"Action"}, pop: f(500), obsAt: nil, tmdbRate: f(0), tmdbVotes: 0, imdbRate: f(9.9), rankScore: 80, inHot: true},
		// 7. Missing/NULL popularity, rated 7.5
		{uid: "movie_304", kind: "movie", id: 304, genres: []string{"Action"}, pop: nil, obsAt: nil, tmdbRate: f(7.5), tmdbVotes: 40, imdbRate: f(6.0), rankScore: 15, inHot: false},
		// 8. Missing/NULL popularity, unrated (tmdb_rating=NULL)
		{uid: "movie_305", kind: "movie", id: 305, genres: []string{"Action"}, pop: nil, obsAt: nil, tmdbRate: nil, tmdbVotes: 0, imdbRate: f(5.0), rankScore: 10, inHot: false},
		// 9. Out-of-genre decoy (Comedy only) -> must never appear in Action!
		{uid: "movie_999", kind: "movie", id: 999, genres: []string{"Comedy"}, pop: f(50000), obsAt: ts(fresh2h), tmdbRate: f(9.9), tmdbVotes: 9999, imdbRate: f(9.9), rankScore: 100, inHot: true},

		// TV genre Drama (18): 8 in-genre rows + 1 out-of-genre decoy
		{uid: "tv_801", kind: "tv", id: 801, genres: []string{"Drama"}, pop: f(850), obsAt: ts(fresh2h), tmdbRate: f(4.5), tmdbVotes: 15, imdbRate: f(4.2), rankScore: 6, inHot: false},
		{uid: "tv_250", kind: "tv", id: 250, genres: []string{"Drama"}, pop: f(300), obsAt: ts(freshEdge), tmdbRate: f(8.6), tmdbVotes: 150, imdbRate: f(7.1), rankScore: 22, inHot: true},
		{uid: "tv_150", kind: "tv", id: 150, genres: []string{"Drama"}, pop: f(300), obsAt: ts(fresh2h), tmdbRate: f(8.6), tmdbVotes: 150, imdbRate: f(7.3), rankScore: 22, inHot: true},
		{uid: "tv_401", kind: "tv", id: 401, genres: []string{"Drama"}, pop: f(8888), obsAt: ts(staleEdge), tmdbRate: f(8.6), tmdbVotes: 400, imdbRate: f(8.0), rankScore: 92, inHot: true},
		{uid: "tv_402", kind: "tv", id: 402, genres: []string{"Drama"}, pop: f(12), obsAt: ts(older10d), tmdbRate: f(9.5), tmdbVotes: 700, imdbRate: f(6.4), rankScore: 3, inHot: false},
		{uid: "tv_403", kind: "tv", id: 403, genres: []string{"Drama"}, pop: f(450), obsAt: nil, tmdbRate: f(0), tmdbVotes: 0, imdbRate: f(9.8), rankScore: 85, inHot: true},
		{uid: "tv_404", kind: "tv", id: 404, genres: []string{"Drama"}, pop: nil, obsAt: nil, tmdbRate: f(7.2), tmdbVotes: 30, imdbRate: f(6.1), rankScore: 14, inHot: false},
		{uid: "tv_405", kind: "tv", id: 405, genres: []string{"Drama"}, pop: nil, obsAt: nil, tmdbRate: nil, tmdbVotes: 0, imdbRate: f(5.1), rankScore: 9, inHot: false},
		{uid: "tv_999", kind: "tv", id: 999, genres: []string{"Comedy"}, pop: f(60000), obsAt: ts(fresh2h), tmdbRate: f(9.9), tmdbVotes: 9999, imdbRate: f(9.9), rankScore: 100, inHot: true},
	}

	for _, r := range rows {
		if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind, tmdb_id, popularity, tmdb_rating, tmdb_votes, tmdb_api_fetched_at) VALUES($1,$2,$3,$4,$5,$6)`,
			r.kind, r.id, r.pop, r.tmdbRate, r.tmdbVotes, r.obsAt); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog
			(media_uid, media_type, tmdb_id, title, genres, tmdb_rating, tmdb_votes, tmdb_popularity, tmdb_popularity_observed_at, imdb_rating, search_rank_score, in_hot_index)
			VALUES($1,$2,$3,$1,$4,$5,$6,$7,$8,$9,$10,$11)`,
			r.uid, r.kind, r.id, r.genres, r.tmdbRate, r.tmdbVotes, r.pop, r.obsAt, r.imdbRate, r.rankScore, r.inHot); err != nil {
			t.Fatal(err)
		}
	}

	// Verify Meilisearch Hot decoy cannot hijack genre browsing: Hot stub returns 4 decoy hits
	// matching pageSize=4, so only catalogue-wide routing ensures winners outside Hot win.
	hotDecoy := &fakeDiscoverMeili{result: DiscoverResult{
		Items: []SearchHit{{TMDBID: 301}, {TMDBID: 303}, {TMDBID: 200}, {TMDBID: 100}},
		Total: 4,
	}}
	repo := newPostgresDiscoverRepository(pool)
	repo.now = func() time.Time { return frozenNow }
	discover := NewDiscoverHandler(hotDecoy, repo)
	catalogue := NewCatalogueDiscoverHandler(discover)

	fetchCatalogueIDs := func(kind, genreID, sortBy string, page int) []int64 {
		// Override page_size=4 via /api/discover directly AND check /api/catalogue/discover/{kind} translation
		q, err := translateCatalogueDiscoverQuery(kind, url.Values{
			"language":      {"en-US"},
			"include_adult": {"false"},
			"with_genres":   {genreID},
			"sort_by":       {sortBy},
			"page":          {string(rune('0' + page))},
		})
		if err != nil {
			t.Fatalf("translate %s %s: %v", kind, sortBy, err)
		}
		q.Set("page_size", "4")
		req := httptest.NewRequest(http.MethodGet, "/api/discover?"+q.Encode(), nil)
		rec := httptest.NewRecorder()
		discover.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("discover %s %s p%d status=%d body=%s", kind, sortBy, page, rec.Code, rec.Body.String())
		}
		var resp discoverResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Source != "postgres" || resp.Tier != "cold" || resp.Total != 8 {
			t.Fatalf("expected catalogue-wide postgres total=8 for %s %s p%d, got source=%s tier=%s total=%d", kind, sortBy, page, resp.Source, resp.Tier, resp.Total)
		}
		ids := make([]int64, len(resp.Results))
		for i, item := range resp.Results {
			ids[i] = item.TMDBID
		}
		return ids
	}

	// Movie Action (28):
	// popular:
	//   Fresh (<=48h): 901 (950, outside Hot!), 100 (400), 200 (400) [movie_100 < movie_200]
	//   Stale/undated: 301 (9999, 48h01m), 303 (500, NULL obsAt)
	//   Missing/NULL:  304, 305 [media_uid ASC]
	//   Wait: 302 (pop=10, 10d old) is ALSO stale! Order: 301(9999), 303(500), 302(10), then missing 304, 305!
	assertIDsEqual(t, "movie popular p1", fetchCatalogueIDs("movie", "28", "popularity.desc", 1), []int64{901, 100, 200, 301})
	assertIDsEqual(t, "movie popular p2", fetchCatalogueIDs("movie", "28", "popularity.desc", 2), []int64{303, 302, 304, 305})

	// top_rated:
	//   302 (9.4, outside Hot!), 301 (8.8, 500 votes), 100 (8.8, 200 votes), 200 (8.8, 200 votes),
	//   304 (7.5), 901 (4.1), unrated 303 (0) & 305 (NULL) [media_uid ASC]
	assertIDsEqual(t, "movie top_rated p1", fetchCatalogueIDs("movie", "28", "vote_average.desc", 1), []int64{302, 301, 100, 200})
	assertIDsEqual(t, "movie top_rated p2", fetchCatalogueIDs("movie", "28", "vote_average.desc", 2), []int64{304, 901, 303, 305})

	// TV Drama (18):
	// popular: fresh 801(850, outside Hot!), 150(300), 250(300), stale 401(8888), 403(450), 402(12), missing 404, 405
	assertIDsEqual(t, "tv popular p1", fetchCatalogueIDs("tv", "18", "popularity.desc", 1), []int64{801, 150, 250, 401})
	assertIDsEqual(t, "tv popular p2", fetchCatalogueIDs("tv", "18", "popularity.desc", 2), []int64{403, 402, 404, 405})

	// top_rated: 402(9.5, outside Hot!), 401(8.6, 400v), 150(8.6, 150v), 250(8.6, 150v), 404(7.2), 801(4.5), unrated 403, 405
	assertIDsEqual(t, "tv top_rated p1", fetchCatalogueIDs("tv", "18", "vote_average.desc", 1), []int64{402, 401, 150, 250})
	assertIDsEqual(t, "tv top_rated p2", fetchCatalogueIDs("tv", "18", "vote_average.desc", 2), []int64{404, 801, 403, 405})

	// Verify /api/catalogue/discover/movie & tv HTTP adapter carries sort, winners outside Hot, and vote_average/popularity/vote_count.
	for _, tc := range []struct {
		kind, genre, sortBy string
		wantFirst           int64
	}{
		{"movie", "28", "popularity.desc", 901},
		{"movie", "28", "vote_average.desc", 302},
		{"tv", "18", "popularity.desc", 801},
		{"tv", "18", "vote_average.desc", 402},
	} {
		req := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/"+tc.kind+"?language=en-US&include_adult=false&with_genres="+tc.genre+"&sort_by="+tc.sortBy+"&page=1", nil)
		req.SetPathValue("kind", tc.kind)
		rec := httptest.NewRecorder()
		catalogue.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("catalogue %s %s status=%d body=%s", tc.kind, tc.sortBy, rec.Code, rec.Body.String())
		}
		var payload struct {
			Results []struct {
				ID int64 `json:"id"`
			} `json:"results"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if len(payload.Results) != 8 || payload.Results[0].ID != tc.wantFirst {
			t.Fatalf("catalogue %s %s got len=%d first=%v wantFirst=%d", tc.kind, tc.sortBy, len(payload.Results), payload.Results, tc.wantFirst)
		}
	}

	// Verify explicit IMDb sort remains separate (movie_303 has imdb_rating=9.9 and tmdb_rating=0).
	imdbRec := httptest.NewRecorder()
	discover.ServeHTTP(imdbRec, httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&genres=Action&sort=imdb&page_size=2", nil))
	var imdbResp discoverResponse
	if err := json.Unmarshal(imdbRec.Body.Bytes(), &imdbResp); err != nil {
		t.Fatal(err)
	}
	if imdbRec.Code != http.StatusOK || len(imdbResp.Results) != 2 || imdbResp.Results[0].TMDBID != 303 {
		t.Fatalf("imdb sort did not stay separate on imdb_rating: %#v", imdbResp.Results)
	}
	if hotDecoy.calls != 0 {
		t.Fatalf("Hot Meili subset must not hijack catalogue-wide genre/rating browse, got %d calls", hotDecoy.calls)
	}

	// Verify filters (min_imdb) are applied BEFORE ordering and paging.
	filteredRec := httptest.NewRecorder()
	discover.ServeHTTP(filteredRec, httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&genres=Action&sort=top_rated&page=1&page_size=2&min_imdb=7.1", nil))
	var filteredResp discoverResponse
	if err := json.Unmarshal(filteredRec.Body.Bytes(), &filteredResp); err != nil {
		t.Fatal(err)
	}
	if filteredRec.Code != http.StatusOK || filteredResp.Total != 3 || len(filteredResp.Results) != 2 || filteredResp.Results[0].TMDBID != 301 || filteredResp.Results[1].TMDBID != 100 {
		t.Fatalf("filters must be applied before ordering/paging: total=%d results=%#v", filteredResp.Total, filteredResp.Results)
	}

	// Verify Meili sort configurations carry distinct sort attributes.
	if s := meiliDiscoverSort("popular"); len(s) == 0 || s[0] != "tmdb_popularity:desc" {
		t.Fatalf("meiliDiscoverSort(popular) = %#v", s)
	}
	if s := meiliDiscoverSort("top_rated"); len(s) < 2 || s[0] != "tmdb_rating:desc" || s[1] != "tmdb_votes:desc" {
		t.Fatalf("meiliDiscoverSort(top_rated) = %#v", s)
	}

	// Phase 3 Fix 9: verify exact count cache hit across pages & automatic revision bump invalidation.
	repo.countMu.Lock()
	cachedCount := len(repo.countCache)
	repo.countMu.Unlock()
	if cachedCount == 0 {
		t.Fatalf("expected populated discover countCache after queries")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog
		(media_uid, media_type, tmdb_id, title, genres, tmdb_rating, tmdb_votes, tmdb_popularity, tmdb_popularity_observed_at, imdb_rating, search_rank_score, in_hot_index)
		VALUES('movie_902', 'movie', 902, 'movie_902', ARRAY['Action'], 6.0, 20, 1.0, $1, 6.0, 1.0, false)`, fresh2h); err != nil {
		t.Fatal(err)
	}
	// Page 1 of movie Action must now report exact Total=9 (not stale cached 8).
	afterReq := httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&genres=Action&sort=popular&page=1&page_size=4", nil)
	afterRec := httptest.NewRecorder()
	discover.ServeHTTP(afterRec, afterReq)
	var afterResp discoverResponse
	if err := json.Unmarshal(afterRec.Body.Bytes(), &afterResp); err != nil {
		t.Fatal(err)
	}
	if afterRec.Code != http.StatusOK || afterResp.Total != 9 {
		t.Fatalf("revision-keyed count cache should invalidate on catalog insert: code=%d total=%d want 9", afterRec.Code, afterResp.Total)
	}

	// Phase 4 Fix 10: verify non-genre sort=popular ALSO routes to archive (not Hot Meili)
	// and wall-clock 48h expiry updates Discover ordering WITHOUT any title edit.
	popularReq := httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&sort=popular&page=1&page_size=7", nil)
	popularRec := httptest.NewRecorder()
	discover.ServeHTTP(popularRec, popularReq)
	var popularResp discoverResponse
	if err := json.Unmarshal(popularRec.Body.Bytes(), &popularResp); err != nil {
		t.Fatal(err)
	}
	if popularRec.Code != http.StatusOK || popularResp.Source != "postgres" || len(popularResp.Results) != 7 {
		t.Fatalf("non-genre popular must use postgres archive: code=%d resp=%+v", popularRec.Code, popularResp)
	}
	// At frozenNow: fresh [999(50000), 901(950), 100(400), 200(400, 47h59m), 902(1)] ahead of stale [301(9999), 303(500)].
	if popularResp.Results[3].TMDBID != 200 || popularResp.Results[4].TMDBID != 902 || popularResp.Results[5].TMDBID != 301 || popularResp.Results[6].TMDBID != 303 {
		t.Fatalf("before 48h wall-clock expiry want [...,200,902,301,303], got %+v", popularResp.Results)
	}
	// Advance wall clock by 2 minutes with ZERO DB writes / title edits: movie_200 (48h01m) expires behind movie_902 (fresh), movie_301 (9999), and movie_303 (500).
	repo.now = func() time.Time { return frozenNow.Add(2 * time.Minute) }
	expiredRec := httptest.NewRecorder()
	discover.ServeHTTP(expiredRec, httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&sort=popular&page=1&page_size=7", nil))
	var expiredResp discoverResponse
	if err := json.Unmarshal(expiredRec.Body.Bytes(), &expiredResp); err != nil {
		t.Fatal(err)
	}
	if expiredRec.Code != http.StatusOK || expiredResp.Results[3].TMDBID != 902 || expiredResp.Results[4].TMDBID != 301 || expiredResp.Results[5].TMDBID != 303 || expiredResp.Results[6].TMDBID != 200 {
		t.Fatalf("after 48h wall-clock expiry without title edit want [...,902,301,303,200], got %+v", expiredResp.Results)
	}
	if hotDecoy.calls != 0 {
		t.Fatalf("popular sort must not bypass 48h freshness window via Hot Meili, got %d calls", hotDecoy.calls)
	}
}

func assertIDsEqual(t *testing.T, label string, got, want []int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", label, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: got %v, want %v", label, got, want)
		}
	}
}

func TestDiscoverCountryAliasesSQLAndAll36Codes(t *testing.T) {
	if len(productionCountryAliases) != 36 {
		t.Fatalf("expected 36 countries, got %d", len(productionCountryAliases))
	}
	for code, wantLabels := range productionCountryAliases {
		mq, err := parseDiscoverQuery(url.Values{"type": {"movie"}, "production_country": {code}})
		if err != nil {
			t.Fatalf("movie parse %s: %v", code, err)
		}
		if mq.ProductionCountry != code {
			t.Fatalf("movie %s canonical ProductionCountry = %q, want %q", code, mq.ProductionCountry, code)
		}
		where, args, err := buildDiscoverSQLWhere(mq)
		if err != nil {
			t.Fatalf("movie where %s: %v", code, err)
		}
		if !strings.Contains(where, "t.kind = 'movie' AND t.production_countries && $2::text[]") {
			t.Fatalf("movie where %s = %q, want GIN overlap predicate", code, where)
		}
		gotLabels, ok := args[1].([]string)
		if !ok || len(gotLabels) != len(wantLabels) {
			t.Fatalf("movie args[1] for %s = %#v, want %#v", code, args[1], wantLabels)
		}

		tq, err := parseDiscoverQuery(url.Values{"type": {"tv"}, "origin_country": {code}})
		if err != nil {
			t.Fatalf("tv parse %s: %v", code, err)
		}
		tWhere, tArgs, err := buildDiscoverSQLWhere(tq)
		if err != nil {
			t.Fatalf("tv where %s: %v", code, err)
		}
		if !strings.Contains(tWhere, "t.kind = 'tv' AND t.origin_countries @> $2::text[]") {
			t.Fatalf("tv where %s = %q, want GIN containment predicate", code, tWhere)
		}
		gotTV, ok := tArgs[1].([]string)
		if !ok || len(gotTV) != 1 || gotTV[0] != code {
			t.Fatalf("tv args[1] for %s = %#v, want [%s]", code, tArgs[1], code)
		}
	}
}

func TestDiscoverCountryMultiAliasMatchingIndexesAndPopularBucketShortCircuit(t *testing.T) {
	pool := discoverFixture(t)
	ctx := context.Background()

	// Verify migration 016 created both partial GIN country indexes.
	for _, idxName := range []string{
		"idx_titles_movie_production_countries_gin",
		"idx_titles_tv_origin_countries_gin",
	} {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_indexes
			WHERE schemaname = 'catalog' AND tablename = 'titles' AND indexname = $1
		)`, idxName).Scan(&exists); err != nil || !exists {
			t.Fatalf("expected index %s to exist: exists=%v err=%v", idxName, exists, err)
		}
	}

	frozenNow := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	fresh := frozenNow.Add(-1 * time.Hour)
	stale := frozenNow.Add(-72 * time.Hour)
	f := func(v float64) *float64 { return &v }
	ts := func(v time.Time) *time.Time { return &v }

	insertTitle := func(kind string, id int, prodCountries, origCountries []string, pop *float64, obsAt *time.Time) {
		t.Helper()
		if prodCountries == nil {
			prodCountries = []string{}
		}
		if origCountries == nil {
			origCountries = []string{}
		}
		if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind, tmdb_id, production_countries, origin_countries, popularity, tmdb_api_fetched_at)
			VALUES($1,$2,$3,$4,$5,$6)`, kind, id, prodCountries, origCountries, pop, obsAt); err != nil {
			t.Fatal(err)
		}
		uid := kind + "_" + strconv.Itoa(id)
		if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog
			(media_uid, media_type, tmdb_id, title, genres, tmdb_popularity, tmdb_popularity_observed_at)
			VALUES($1, $2, $3, $1, ARRAY['Drama'], $4, $5)`,
			uid, kind, id, pop, obsAt); err != nil {
			t.Fatal(err)
		}
	}

	// Seed multi-alias movie entries for KR, US, FR, AR, IR, GB, RU, TW, HK, TR.
	insertTitle("movie", 101, []string{"South Korea"}, nil, f(500), ts(fresh))
	insertTitle("movie", 102, []string{"Republic of Korea"}, nil, f(400), ts(fresh))
	insertTitle("movie", 103, []string{"Korea, Republic of"}, nil, f(300), ts(fresh))
	insertTitle("movie", 104, []string{"KR"}, nil, f(200), ts(fresh))
	insertTitle("movie", 105, []string{"Republic of Korea"}, nil, f(100), ts(fresh))
	insertTitle("movie", 106, []string{"South Korea"}, nil, f(900), ts(stale))
	insertTitle("movie", 107, []string{"KR"}, nil, f(800), ts(stale))
	insertTitle("movie", 108, []string{"South Korea"}, nil, f(700), ts(stale))
	insertTitle("movie", 109, []string{"South Korea"}, nil, nil, nil)
	insertTitle("movie", 110, []string{"KR"}, nil, nil, nil)

	insertTitle("movie", 201, []string{"United States of America"}, nil, f(600), ts(fresh))
	insertTitle("movie", 202, []string{"United States"}, nil, f(500), ts(fresh))
	insertTitle("movie", 203, []string{"USA"}, nil, f(400), ts(fresh))
	insertTitle("movie", 204, []string{"US"}, nil, f(300), ts(fresh))

	insertTitle("movie", 301, []string{"France"}, nil, f(350), ts(stale))
	insertTitle("movie", 302, []string{"FR"}, nil, f(250), ts(stale))
	insertTitle("movie", 303, []string{"FR"}, nil, nil, nil)

	insertTitle("movie", 401, []string{"Argentina"}, nil, f(200), ts(fresh))
	insertTitle("movie", 402, []string{"AR"}, nil, f(150), ts(fresh))

	insertTitle("movie", 501, []string{"Iran"}, nil, f(300), ts(fresh))
	insertTitle("movie", 502, []string{"Iran, Islamic Republic of"}, nil, f(250), ts(fresh))
	insertTitle("movie", 503, []string{"IR"}, nil, f(200), ts(fresh))

	// Seed TV entries with origin_countries.
	insertTitle("tv", 601, nil, []string{"KR"}, f(900), ts(fresh))
	insertTitle("tv", 602, nil, []string{"FR"}, f(800), ts(fresh))
	insertTitle("tv", 603, nil, []string{"AR"}, f(700), ts(fresh))
	insertTitle("tv", 604, nil, []string{"IR"}, f(600), ts(fresh))
	insertTitle("tv", 605, nil, []string{"US"}, f(500), ts(fresh))

	repo := newPostgresDiscoverRepository(pool)
	repo.now = func() time.Time { return frozenNow }

	var queriedBuckets []int
	repo.onPopularBucketQuery = func(bucket int) {
		queriedBuckets = append(queriedBuckets, bucket)
	}

	runMovieCountry := func(code string, page, pageSize int) (DiscoverResult, []int) {
		t.Helper()
		queriedBuckets = nil
		q, err := parseDiscoverQuery(url.Values{
			"type":               {"movie"},
			"production_country": {code},
			"sort":               {"popular"},
			"page":               {strconv.Itoa(page)},
			"page_size":          {strconv.Itoa(pageSize)},
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := repo.Discover(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		return res, append([]int(nil), queriedBuckets...)
	}

	idsOf := func(items []SearchHit) []int64 {
		out := make([]int64, len(items))
		for i, item := range items {
			out[i] = item.TMDBID
		}
		return out
	}

	// 1. US matches all 4 alias forms; page 1 (size 4) fills from Bucket 0 alone -> Buckets 1 & 2 NEVER run!
	usRes, usBuckets := runMovieCountry("US", 1, 4)
	if usRes.Total != 4 {
		t.Fatalf("US total = %d, want 4", usRes.Total)
	}
	assertIDsEqual(t, "US aliases", idsOf(usRes.Items), []int64{201, 202, 203, 204})
	if len(usBuckets) != 1 || usBuckets[0] != 0 {
		t.Fatalf("US page 1 should short-circuit after bucket 0, got buckets %v", usBuckets)
	}

	// 2. KR matches all 10 titles across all 4 aliases and short-circuits buckets accurately across pages:
	// Bucket 0 (fresh): 101, 102, 103, 104, 105
	// Bucket 1 (stale): 106, 107, 108
	// Bucket 2 (missing): 109, 110
	krP1, b1 := runMovieCountry("KR", 1, 4)
	if krP1.Total != 10 {
		t.Fatalf("KR total = %d, want 10", krP1.Total)
	}
	assertIDsEqual(t, "KR p1", idsOf(krP1.Items), []int64{101, 102, 103, 104})
	if len(b1) != 1 || b1[0] != 0 {
		t.Fatalf("KR p1 buckets = %v, want [0]", b1)
	}

	// Page 2 (offset=4, size=4): 1 row from Bucket 0 (105) + 3 rows from Bucket 1 (106, 107, 108) -> Bucket 2 NEVER runs!
	krP2, b2 := runMovieCountry("KR", 2, 4)
	assertIDsEqual(t, "KR p2", idsOf(krP2.Items), []int64{105, 106, 107, 108})
	if len(b2) != 2 || b2[0] != 0 || b2[1] != 1 {
		t.Fatalf("KR p2 buckets = %v, want [0 1]", b2)
	}

	// Page 3 (offset=8, size=4): 2 rows from Bucket 2 (109, 110)
	krP3, b3 := runMovieCountry("KR", 3, 4)
	assertIDsEqual(t, "KR p3", idsOf(krP3.Items), []int64{109, 110})
	if len(b3) != 3 || b3[0] != 0 || b3[1] != 1 || b3[2] != 2 {
		t.Fatalf("KR p3 buckets = %v, want [0 1 2]", b3)
	}

	// Page 4 (offset=12 >= total=10): ZERO bucket queries run!
	krP4, b4 := runMovieCountry("KR", 4, 4)
	if len(krP4.Items) != 0 || len(b4) != 0 {
		t.Fatalf("KR p4 beyond total = items=%d buckets=%v, want empty & no bucket queries", len(krP4.Items), b4)
	}

	// 3. FR has 0 fresh, 2 stale (301, 302), 1 missing (303); page 1 size 2 -> Buckets [0, 1], skips Bucket 2!
	frP1, frB := runMovieCountry("FR", 1, 2)
	if frP1.Total != 3 {
		t.Fatalf("FR total = %d, want 3", frP1.Total)
	}
	assertIDsEqual(t, "FR p1", idsOf(frP1.Items), []int64{301, 302})
	if len(frB) != 2 || frB[0] != 0 || frB[1] != 1 {
		t.Fatalf("FR p1 buckets = %v, want [0 1]", frB)
	}

	// 4. AR and IR multi-alias matching.
	arRes, _ := runMovieCountry("AR", 1, 4)
	assertIDsEqual(t, "AR aliases", idsOf(arRes.Items), []int64{401, 402})
	irRes, _ := runMovieCountry("IR", 1, 4)
	assertIDsEqual(t, "IR aliases", idsOf(irRes.Items), []int64{501, 502, 503})

	// 5. TV origin_country matching across KR, FR, AR, IR, US.
	for code, wantID := range map[string]int64{"KR": 601, "FR": 602, "AR": 603, "IR": 604, "US": 605} {
		queriedBuckets = nil
		tq, err := parseDiscoverQuery(url.Values{"type": {"tv"}, "origin_country": {code}, "sort": {"popular"}, "page": {"1"}, "page_size": {"1"}})
		if err != nil {
			t.Fatal(err)
		}
		res, err := repo.Discover(ctx, tq)
		if err != nil {
			t.Fatal(err)
		}
		if res.Total != 1 || len(res.Items) != 1 || res.Items[0].TMDBID != wantID {
			t.Fatalf("TV %s = total=%d items=%#v, want id=%d", code, res.Total, res.Items, wantID)
		}
		if len(queriedBuckets) != 1 || queriedBuckets[0] != 0 {
			t.Fatalf("TV %s should short-circuit on bucket 0, got %v", code, queriedBuckets)
		}
	}
}
