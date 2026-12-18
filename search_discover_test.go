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
	if !strings.Contains(where, "m.is_active") || !strings.Contains(where, "m.is_released") || !strings.Contains(where, "NOT m.adult") || !strings.Contains(where, "NOT m.softcore") || !strings.Contains(where, "NOT m.is_shadow_duplicate") || !strings.Contains(where, "m.content_class IN ('feature_film', 'scripted_series', 'miniseries')") {
		t.Fatalf("missing default safety/classification predicates: %s", where)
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
	if got := discoverSQLSort(query.Sort); got != "m.discover_score DESC" {
		t.Fatalf("popular sort must use discover_score DESC: %s", got)
	}
	if got := discoverSQLSort("top_rated"); !strings.Contains(got, "(m.tmdb_votes >= 250) DESC") || !strings.Contains(got, "m.consensus_quality_score DESC NULLS LAST") || !strings.Contains(got, "m.tmdb_votes DESC") {
		t.Fatalf("top_rated sort must use vote floor + consensus_quality_score: %s", got)
	}
	if got := discoverSQLSort("imdb"); !strings.Contains(got, "imdb_rating") {
		t.Fatalf("imdb sort must stay separate on imdb_rating: %s", got)
	}
	for _, tvGenre := range []string{"Reality", "Talk", "News"} {
		tvQ, err := parseDiscoverQuery(url.Values{"type": {"tv"}, "genres": {tvGenre}})
		if err != nil {
			t.Fatal(err)
		}
		tvWhere, _, err := buildDiscoverSQLWhere(tvQ)
		if err != nil || !strings.Contains(tvWhere, "reality_talk_news") {
			t.Fatalf("TV %s should allow reality_talk_news, got %s (%v)", tvGenre, tvWhere, err)
		}
	}
	movieQ, err := parseDiscoverQuery(url.Values{"type": {"movie"}, "genres": {"Action"}})
	if err != nil {
		t.Fatal(err)
	}
	movieWhere, _, err := buildDiscoverSQLWhere(movieQ)
	if err != nil || strings.Contains(movieWhere, "reality_talk_news") {
		t.Fatalf("movie browse must not include reality_talk_news, got %s (%v)", movieWhere, err)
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

func TestDiscoverBrowseQualityOrderingsFiltersAndWinnersOutsideHot(t *testing.T) {
	pool := discoverFixture(t)
	ctx := context.Background()
	frozenNow := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fresh2h := frozenNow.Add(-2 * time.Hour)
	older10d := frozenNow.Add(-10 * 24 * time.Hour)

	for _, idxName := range []string{
		"idx_msc_discover_browse_popular",
		"idx_msc_discover_browse_top_rated",
	} {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_indexes
			WHERE schemaname = 'public' AND tablename = 'media_search_catalog' AND indexname = $1
		)`, idxName).Scan(&exists); err != nil || !exists {
			t.Fatalf("expected index %s to exist: exists=%v err=%v", idxName, exists, err)
		}
	}

	type seedRow struct {
		uid, kind    string
		id           int
		genres       []string
		status       string
		contentClass string
		isActive     bool
		adult        bool
		softcore     bool
		shadowDup    bool
		pop          *float64
		obsAt        *time.Time
		tmdbRate     *float64
		tmdbVotes    int
		imdbRate     *float64
		cqs          *float64
		dscore       float64
		rankScore    float64
		inHot        bool
	}
	f := func(v float64) *float64 { return &v }
	ts := func(v time.Time) *time.Time { return &v }
	rows := []seedRow{
		// Movie genre Action (28): 8 eligible feature_film rows ordered by discover_score / consensus_quality_score
		// 1. Highest discover_score OUTSIDE Hot (winner for popular #1 despite stale obsAt / outside Hot)
		{uid: "movie_901", kind: "movie", id: 901, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(950), obsAt: ts(fresh2h), tmdbRate: f(4.1), tmdbVotes: 300, imdbRate: f(4.0), cqs: f(4.1), dscore: 21.0, rankScore: 5, inHot: false},
		// 2-3. Equal discover_score tie (19.5) -> movie_100 before movie_200; both eligible
		{uid: "movie_200", kind: "movie", id: 200, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(400), obsAt: ts(fresh2h), tmdbRate: f(8.8), tmdbVotes: 260, imdbRate: f(7.0), cqs: f(8.8), dscore: 19.5, rankScore: 20, inHot: true},
		{uid: "movie_100", kind: "movie", id: 100, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(400), obsAt: ts(fresh2h), tmdbRate: f(8.8), tmdbVotes: 260, imdbRate: f(7.2), cqs: f(8.8), dscore: 19.5, rankScore: 20, inHot: true},
		// 4. Strong CQS + >=250 votes
		{uid: "movie_301", kind: "movie", id: 301, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(300), obsAt: ts(older10d), tmdbRate: f(8.8), tmdbVotes: 500, imdbRate: f(8.1), cqs: f(8.8), dscore: 18.0, rankScore: 95, inHot: true},
		// 5. Highest CQS winner OUTSIDE Hot (tmdb_votes=800, cqs=9.4) -> winner for top_rated #1!
		{uid: "movie_302", kind: "movie", id: 302, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(10), obsAt: ts(older10d), tmdbRate: f(9.4), tmdbVotes: 800, imdbRate: f(6.5), cqs: f(9.4), dscore: 14.0, rankScore: 4, inHot: false},
		// 6. Obscure 10.0-rated item with ONLY 14 votes (< 250) -> MUST lose to >=250-vote rows on top_rated!
		{uid: "movie_303", kind: "movie", id: 303, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(5), obsAt: nil, tmdbRate: f(10.0), tmdbVotes: 14, imdbRate: f(9.9), cqs: f(9.8), dscore: 12.0, rankScore: 80, inHot: true},
		// 7. 40 votes (< 250), cqs=7.5
		{uid: "movie_304", kind: "movie", id: 304, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: nil, obsAt: nil, tmdbRate: f(7.5), tmdbVotes: 40, imdbRate: f(6.0), cqs: f(7.5), dscore: 8.0, rankScore: 15, inHot: false},
		// 8. NULL CQS, 0 votes
		{uid: "movie_305", kind: "movie", id: 305, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, pop: nil, obsAt: nil, tmdbRate: nil, tmdbVotes: 0, imdbRate: f(5.0), cqs: nil, dscore: 2.0, rankScore: 10, inHot: false},

		// Explicit exclusion decoys in Action (28) with massive scores that MUST NEVER appear:
		{uid: "movie_999", kind: "movie", id: 999, genres: []string{"Comedy"}, status: "Released", contentClass: "feature_film", isActive: true, pop: f(50000), obsAt: ts(fresh2h), tmdbRate: f(9.9), tmdbVotes: 9999, imdbRate: f(9.9), cqs: f(9.9), dscore: 999.0, rankScore: 100, inHot: true},
		{uid: "movie_991", kind: "movie", id: 991, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, adult: true, pop: f(9999), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 999.0, rankScore: 100, inHot: false},
		{uid: "movie_992", kind: "movie", id: 992, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, softcore: true, pop: f(9999), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 998.0, rankScore: 100, inHot: false},
		{uid: "movie_993", kind: "movie", id: 993, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: true, shadowDup: true, pop: f(9999), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 997.0, rankScore: 100, inHot: false},
		{uid: "movie_994", kind: "movie", id: 994, genres: []string{"Action"}, status: "Released", contentClass: "feature_film", isActive: false, pop: f(9999), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 996.0, rankScore: 100, inHot: false},
		{uid: "movie_995", kind: "movie", id: 995, genres: []string{"Action"}, status: "In Production", contentClass: "feature_film", isActive: true, pop: f(9999), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 995.0, rankScore: 100, inHot: false},
		{uid: "movie_996", kind: "movie", id: 996, genres: []string{"Action"}, status: "Released", contentClass: "short_film", isActive: true, pop: f(9999), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 994.0, rankScore: 100, inHot: false},

		// TV genre Drama (18): 8 eligible scripted_series/miniseries rows
		{uid: "tv_801", kind: "tv", id: 801, genres: []string{"Drama"}, status: "Returning Series", contentClass: "scripted_series", isActive: true, pop: f(850), obsAt: ts(fresh2h), tmdbRate: f(4.5), tmdbVotes: 300, imdbRate: f(4.2), cqs: f(4.5), dscore: 22.0, rankScore: 6, inHot: false},
		{uid: "tv_250", kind: "tv", id: 250, genres: []string{"Drama"}, status: "Ended", contentClass: "scripted_series", isActive: true, pop: f(300), obsAt: ts(fresh2h), tmdbRate: f(8.6), tmdbVotes: 260, imdbRate: f(7.1), cqs: f(8.6), dscore: 20.5, rankScore: 22, inHot: true},
		{uid: "tv_150", kind: "tv", id: 150, genres: []string{"Drama"}, status: "Ended", contentClass: "miniseries", isActive: true, pop: f(300), obsAt: ts(fresh2h), tmdbRate: f(8.6), tmdbVotes: 260, imdbRate: f(7.3), cqs: f(8.6), dscore: 20.5, rankScore: 22, inHot: true},
		{uid: "tv_401", kind: "tv", id: 401, genres: []string{"Drama"}, status: "Ended", contentClass: "scripted_series", isActive: true, pop: f(8888), obsAt: ts(older10d), tmdbRate: f(8.6), tmdbVotes: 400, imdbRate: f(8.0), cqs: f(8.6), dscore: 19.0, rankScore: 92, inHot: true},
		{uid: "tv_402", kind: "tv", id: 402, genres: []string{"Drama"}, status: "Ended", contentClass: "miniseries", isActive: true, pop: f(12), obsAt: ts(older10d), tmdbRate: f(9.5), tmdbVotes: 700, imdbRate: f(6.4), cqs: f(9.5), dscore: 15.0, rankScore: 3, inHot: false},
		{uid: "tv_403", kind: "tv", id: 403, genres: []string{"Drama"}, status: "Ended", contentClass: "scripted_series", isActive: true, pop: f(450), obsAt: nil, tmdbRate: f(10.0), tmdbVotes: 12, imdbRate: f(9.8), cqs: f(9.6), dscore: 13.0, rankScore: 85, inHot: true},
		{uid: "tv_404", kind: "tv", id: 404, genres: []string{"Drama"}, status: "Ended", contentClass: "scripted_series", isActive: true, pop: nil, obsAt: nil, tmdbRate: f(7.2), tmdbVotes: 30, imdbRate: f(6.1), cqs: f(7.2), dscore: 9.0, rankScore: 14, inHot: false},
		{uid: "tv_405", kind: "tv", id: 405, genres: []string{"Drama"}, status: "Ended", contentClass: "scripted_series", isActive: true, pop: nil, obsAt: nil, tmdbRate: nil, tmdbVotes: 0, imdbRate: f(5.1), cqs: nil, dscore: 1.0, rankScore: 9, inHot: false},
		// Out-of-genre + non-scripted TV decoys:
		{uid: "tv_999", kind: "tv", id: 999, genres: []string{"Comedy"}, status: "Returning Series", contentClass: "scripted_series", isActive: true, pop: f(60000), obsAt: ts(fresh2h), tmdbRate: f(9.9), tmdbVotes: 9999, imdbRate: f(9.9), cqs: f(9.9), dscore: 999.0, rankScore: 100, inHot: true},
		{uid: "tv_990", kind: "tv", id: 990, genres: []string{"Drama", "Reality"}, status: "Returning Series", contentClass: "reality_talk_news", isActive: true, pop: f(9000), obsAt: ts(fresh2h), tmdbRate: f(9.9), tmdbVotes: 9999, cqs: f(9.9), dscore: 500.0, rankScore: 99, inHot: true},
	}

	for _, r := range rows {
		if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind, tmdb_id, popularity, tmdb_rating, tmdb_votes, tmdb_api_fetched_at) VALUES($1,$2,$3,$4,$5,$6)`,
			r.kind, r.id, r.pop, r.tmdbRate, r.tmdbVotes, r.obsAt); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog
			(media_uid, media_type, tmdb_id, title, genres, status, content_class, is_active, adult, softcore, is_shadow_duplicate, tmdb_rating, tmdb_votes, tmdb_popularity, tmdb_popularity_observed_at, imdb_rating, consensus_quality_score, discover_score, search_rank_score, in_hot_index)
			VALUES($1,$2,$3,$1,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`,
			r.uid, r.kind, r.id, r.genres, r.status, r.contentClass, r.isActive, r.adult, r.softcore, r.shadowDup, r.tmdbRate, r.tmdbVotes, r.pop, r.obsAt, r.imdbRate, r.cqs, r.dscore, r.rankScore, r.inHot); err != nil {
			t.Fatal(err)
		}
	}

	hotDecoy := &fakeDiscoverMeili{result: DiscoverResult{
		Items: []SearchHit{{TMDBID: 301}, {TMDBID: 303}, {TMDBID: 200}, {TMDBID: 100}},
		Total: 4,
	}}
	repo := newPostgresDiscoverRepository(pool)
	discover := NewDiscoverHandler(hotDecoy, repo)
	catalogue := NewCatalogueDiscoverHandler(discover)

	fetchCatalogueIDs := func(kind, genreID, sortBy string, page int) []int64 {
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
			t.Fatalf("expected catalogue-wide postgres total=8 for %s %s p%d, got source=%s tier=%s total=%d results=%#v", kind, sortBy, page, resp.Source, resp.Tier, resp.Total, resp.Results)
		}
		ids := make([]int64, len(resp.Results))
		for i, item := range resp.Results {
			ids[i] = item.TMDBID
		}
		return ids
	}

	// Movie Action (28):
	// popular: discover_score DESC, media_uid ASC -> 901(21.0, outside Hot!), 100(19.5), 200(19.5), 301(18.0) | 302(14.0), 303(12.0), 304(8.0), 305(2.0)
	assertIDsEqual(t, "movie popular p1", fetchCatalogueIDs("movie", "28", "popularity.desc", 1), []int64{901, 100, 200, 301})
	assertIDsEqual(t, "movie popular p2", fetchCatalogueIDs("movie", "28", "popularity.desc", 2), []int64{302, 303, 304, 305})

	// top_rated: (tmdb_votes >= 250) DESC, cqs DESC NULLS LAST, tmdb_votes DESC, media_uid ASC
	// 302 (9.4, 800v, outside Hot!), 301 (8.8, 500v), 100 (8.8, 260v), 200 (8.8, 260v) | 901 (4.1, 300v), 303 (14v <250!), 304 (40v), 305 (NULL)
	assertIDsEqual(t, "movie top_rated p1", fetchCatalogueIDs("movie", "28", "vote_average.desc", 1), []int64{302, 301, 100, 200})
	assertIDsEqual(t, "movie top_rated p2", fetchCatalogueIDs("movie", "28", "vote_average.desc", 2), []int64{901, 303, 304, 305})

	// TV Drama (18) — reality_talk_news row 990 is excluded from Drama browse:
	assertIDsEqual(t, "tv popular p1", fetchCatalogueIDs("tv", "18", "popularity.desc", 1), []int64{801, 150, 250, 401})
	assertIDsEqual(t, "tv popular p2", fetchCatalogueIDs("tv", "18", "popularity.desc", 2), []int64{402, 403, 404, 405})
	assertIDsEqual(t, "tv top_rated p1", fetchCatalogueIDs("tv", "18", "vote_average.desc", 1), []int64{402, 401, 150, 250})
	assertIDsEqual(t, "tv top_rated p2", fetchCatalogueIDs("tv", "18", "vote_average.desc", 2), []int64{801, 403, 404, 405})

	// Explicit TV Reality (10764) browse DOES return tv_990 (reality_talk_news), while unfiltered TV browse excludes it:
	realityReq := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/tv?with_genres=10764&sort_by=popularity.desc", nil)
	realityReq.SetPathValue("kind", "tv")
	realityRec := httptest.NewRecorder()
	catalogue.ServeHTTP(realityRec, realityReq)
	if realityRec.Code != http.StatusOK || !strings.Contains(realityRec.Body.String(), `"id":990`) {
		t.Fatalf("expected TV Reality browse to include reality_talk_news tv_990, got code=%d body=%s", realityRec.Code, realityRec.Body.String())
	}

	unfilteredTVReq := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/tv?sort_by=popularity.desc", nil)
	unfilteredTVReq.SetPathValue("kind", "tv")
	unfilteredTVRec := httptest.NewRecorder()
	catalogue.ServeHTTP(unfilteredTVRec, unfilteredTVReq)
	if unfilteredTVRec.Code != http.StatusOK || strings.Contains(unfilteredTVRec.Body.String(), `"id":990`) {
		t.Fatalf("default unfiltered TV browse must exclude reality_talk_news tv_990, got %s", unfilteredTVRec.Body.String())
	}

	// Verify /api/catalogue/discover/movie & tv HTTP adapter returns expected #1 outside Hot.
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

	// Verify explicit IMDb sort remains separate (movie_303 has imdb_rating=9.9 and tmdb_votes=14).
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

	// Verify exact count cache hit across pages & automatic revision bump invalidation.
	repo.countMu.Lock()
	cachedCount := len(repo.countCache)
	repo.countMu.Unlock()
	if cachedCount == 0 {
		t.Fatalf("expected populated discover countCache after queries")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog
		(media_uid, media_type, tmdb_id, title, genres, status, content_class, tmdb_rating, tmdb_votes, tmdb_popularity, tmdb_popularity_observed_at, imdb_rating, consensus_quality_score, discover_score, search_rank_score, in_hot_index)
		VALUES('movie_902', 'movie', 902, 'movie_902', ARRAY['Action'], 'Released', 'feature_film', 6.0, 20, 1.0, $1, 6.0, 6.0, 1.0, 1.0, false)`, fresh2h); err != nil {
		t.Fatal(err)
	}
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

	// Verify unfiltered movie popular browse orders by discover_score DESC across released feature films without Hot Meili hijacking.
	popularReq := httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&sort=popular&page=1&page_size=4", nil)
	popularRec := httptest.NewRecorder()
	discover.ServeHTTP(popularRec, popularReq)
	var popularResp discoverResponse
	if err := json.Unmarshal(popularRec.Body.Bytes(), &popularResp); err != nil {
		t.Fatal(err)
	}
	if popularRec.Code != http.StatusOK || popularResp.Source != "postgres" || len(popularResp.Results) != 4 {
		t.Fatalf("non-genre popular must use postgres archive: code=%d resp=%+v", popularRec.Code, popularResp)
	}
	assertIDsEqual(t, "unfiltered movie popular p1", []int64{
		popularResp.Results[0].TMDBID,
		popularResp.Results[1].TMDBID,
		popularResp.Results[2].TMDBID,
		popularResp.Results[3].TMDBID,
	}, []int64{999, 901, 100, 200})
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

func TestDiscoverCountryMultiAliasMatchingIndexesAndBrowseOrder(t *testing.T) {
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

	insertTitle := func(kind string, id int, prodCountries, origCountries []string, pop *float64, obsAt *time.Time, dscore float64) {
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
		status := "Released"
		contentClass := "feature_film"
		if kind == "tv" {
			status = "Returning Series"
			contentClass = "scripted_series"
		}
		if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog
			(media_uid, media_type, tmdb_id, title, genres, status, content_class, tmdb_popularity, tmdb_popularity_observed_at, discover_score)
			VALUES($1, $2, $3, $1, ARRAY['Drama'], $4, $5, $6, $7, $8)`,
			uid, kind, id, status, contentClass, pop, obsAt, dscore); err != nil {
			t.Fatal(err)
		}
	}

	// Seed multi-alias movie entries for KR, US, FR, AR, IR, and TV entries for KR, FR, AR, IR, US.
	insertTitle("movie", 101, []string{"South Korea"}, nil, f(500), ts(fresh), 20.0)
	insertTitle("movie", 102, []string{"Republic of Korea"}, nil, f(400), ts(fresh), 19.0)
	insertTitle("movie", 103, []string{"Korea, Republic of"}, nil, f(300), ts(fresh), 18.0)
	insertTitle("movie", 104, []string{"KR"}, nil, f(200), ts(fresh), 17.0)
	insertTitle("movie", 105, []string{"Republic of Korea"}, nil, f(100), ts(fresh), 16.0)
	insertTitle("movie", 106, []string{"South Korea"}, nil, f(900), ts(stale), 15.0)
	insertTitle("movie", 107, []string{"KR"}, nil, f(800), ts(stale), 14.0)
	insertTitle("movie", 108, []string{"South Korea"}, nil, f(700), ts(stale), 13.0)
	insertTitle("movie", 109, []string{"South Korea"}, nil, nil, nil, 2.0)
	insertTitle("movie", 110, []string{"KR"}, nil, nil, nil, 1.0)

	insertTitle("movie", 201, []string{"United States of America"}, nil, f(600), ts(fresh), 20.0)
	insertTitle("movie", 202, []string{"United States"}, nil, f(500), ts(fresh), 19.0)
	insertTitle("movie", 203, []string{"USA"}, nil, f(400), ts(fresh), 18.0)
	insertTitle("movie", 204, []string{"US"}, nil, f(300), ts(fresh), 17.0)

	insertTitle("movie", 301, []string{"France"}, nil, f(350), ts(stale), 15.0)
	insertTitle("movie", 302, []string{"FR"}, nil, f(250), ts(stale), 14.0)
	insertTitle("movie", 303, []string{"FR"}, nil, nil, nil, 1.0)

	insertTitle("movie", 401, []string{"Argentina"}, nil, f(200), ts(fresh), 15.0)
	insertTitle("movie", 402, []string{"AR"}, nil, f(150), ts(fresh), 14.0)

	insertTitle("movie", 501, []string{"Iran"}, nil, f(300), ts(fresh), 16.0)
	insertTitle("movie", 502, []string{"Iran, Islamic Republic of"}, nil, f(250), ts(fresh), 15.0)
	insertTitle("movie", 503, []string{"IR"}, nil, f(200), ts(fresh), 14.0)

	insertTitle("tv", 601, nil, []string{"KR"}, f(900), ts(fresh), 20.0)
	insertTitle("tv", 602, nil, []string{"FR"}, f(800), ts(fresh), 20.0)
	insertTitle("tv", 603, nil, []string{"AR"}, f(700), ts(fresh), 20.0)
	insertTitle("tv", 604, nil, []string{"IR"}, f(600), ts(fresh), 20.0)
	insertTitle("tv", 605, nil, []string{"US"}, f(500), ts(fresh), 20.0)

	repo := newPostgresDiscoverRepository(pool)

	runMovieCountry := func(code string, page, pageSize int) DiscoverResult {
		t.Helper()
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
		return res
	}

	idsOf := func(items []SearchHit) []int64 {
		out := make([]int64, len(items))
		for i, item := range items {
			out[i] = item.TMDBID
		}
		return out
	}

	usRes := runMovieCountry("US", 1, 4)
	if usRes.Total != 4 {
		t.Fatalf("US total = %d, want 4", usRes.Total)
	}
	assertIDsEqual(t, "US aliases", idsOf(usRes.Items), []int64{201, 202, 203, 204})

	krP1 := runMovieCountry("KR", 1, 4)
	if krP1.Total != 10 {
		t.Fatalf("KR total = %d, want 10", krP1.Total)
	}
	assertIDsEqual(t, "KR p1", idsOf(krP1.Items), []int64{101, 102, 103, 104})

	krP2 := runMovieCountry("KR", 2, 4)
	assertIDsEqual(t, "KR p2", idsOf(krP2.Items), []int64{105, 106, 107, 108})

	krP3 := runMovieCountry("KR", 3, 4)
	assertIDsEqual(t, "KR p3", idsOf(krP3.Items), []int64{109, 110})

	krP4 := runMovieCountry("KR", 4, 4)
	if len(krP4.Items) != 0 {
		t.Fatalf("KR p4 beyond total = items=%d, want empty", len(krP4.Items))
	}

	frP1 := runMovieCountry("FR", 1, 2)
	if frP1.Total != 3 {
		t.Fatalf("FR total = %d, want 3", frP1.Total)
	}
	assertIDsEqual(t, "FR p1", idsOf(frP1.Items), []int64{301, 302})

	arRes := runMovieCountry("AR", 1, 4)
	assertIDsEqual(t, "AR aliases", idsOf(arRes.Items), []int64{401, 402})
	irRes := runMovieCountry("IR", 1, 4)
	assertIDsEqual(t, "IR aliases", idsOf(irRes.Items), []int64{501, 502, 503})

	for code, wantID := range map[string]int64{"KR": 601, "FR": 602, "AR": 603, "IR": 604, "US": 605} {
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
	}
}
