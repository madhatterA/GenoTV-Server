package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

type catalogueDiscoverStub struct {
	http.Handler
	dateKind string
	dateIDs  []int64
	dates    map[int64]string
}

func (s *catalogueDiscoverStub) LookupDiscoverDates(_ context.Context, kind string, ids []int64) (map[int64]string, error) {
	s.dateKind, s.dateIDs = kind, append([]int64(nil), ids...)
	return s.dates, nil
}

func TestTranslateCatalogueDiscoverQueryPreservesSupportedFilters(t *testing.T) {
	input := url.Values{
		"include_adult": {"false"}, "language": {"en-US"}, "page": {"3"},
		"with_genres": {"28,18"}, "primary_release_date.gte": {"2000-01-01"},
		"primary_release_date.lte": {"2009-12-31"}, "sort_by": {"popularity.desc"},
	}
	got, err := translateCatalogueDiscoverQuery("movie", input)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"type": "movie", "page": "3", "genres": "action", "year_from": "2000",
		"year_to": "2009", "sort": "popular", "genre_mode": "and",
	} {
		if got.Get(key) != want {
			t.Errorf("%s = %q, want %q", key, got.Get(key), want)
		}
	}
	if got.Get("genres") == "" || len(got["genres"]) != 2 {
		t.Fatalf("genre IDs were not preserved: %#v", got["genres"])
	}
}

func TestCatalogueGenreIDsStayInKindAndPreserveCanonicalGenreIDs(t *testing.T) {
	parsed, err := parseDiscoverQuery(url.Values{"type": {"tv"}, "genres": {"action & adventure"}, "genre_mode": {"and"}})
	if err != nil || parsed.Type != "tv" || len(parsed.Genres) != 1 || parsed.Genres[0][0] != "Action & Adventure" {
		t.Fatalf("TV genre query was not preserved: %#v, %v", parsed, err)
	}
	if got := catalogueGenreIDs([]string{"Action & Adventure"}, "tv"); len(got) != 1 || got[0] != 10759 {
		t.Fatalf("TV genre IDs = %v, want [10759]", got)
	}
	if got := catalogueGenreIDs([]string{"Action & Adventure"}, "movie"); len(got) != 0 {
		t.Fatalf("movie genre IDs = %v, want no TV category", got)
	}
	if got := catalogueGenreIDs([]string{"Science Fiction"}, "movie"); len(got) != 1 || got[0] != 878 {
		t.Fatalf("movie sci-fi IDs = %v, want [878]", got)
	}
	if got := catalogueGenreIDs([]string{"Sci-Fi & Fantasy"}, "tv"); len(got) != 1 || got[0] != 10765 {
		t.Fatalf("TV sci-fi IDs = %v, want [10765]", got)
	}
	if _, err := translateCatalogueDiscoverQuery("movie", url.Values{"with_genres": {"10759"}}); err == nil {
		t.Fatal("movie Discover accepted a TV-only genre")
	}
	if _, err := translateCatalogueDiscoverQuery("tv", url.Values{"with_genres": {"10770"}}); err == nil {
		t.Fatal("TV Discover accepted the movie-only TV Movie genre")
	}
}

func TestTranslateCatalogueDiscoverKeywordNameIsExplicitAndValidated(t *testing.T) {
	got, err := translateCatalogueDiscoverQuery("movie", url.Values{
		"keyword_name": {"Greek Mythology"}, "page": {"2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Get("keyword_name") != "greek mythology" || got.Get("page") != "2" || got.Get("type") != "movie" {
		t.Fatalf("translated keyword query = %#v", got)
	}
	for _, values := range []url.Values{
		{"keyword_name": {" "}},
		{"keyword_name": {strings.Repeat("a", entityMaxNameRunes+1)}},
		{"with_keywords": {"2036"}},
	} {
		if _, err := translateCatalogueDiscoverQuery("movie", values); err == nil {
			t.Errorf("accepted unsupported keyword filter: %#v", values)
		}
	}
}

func TestCatalogueDiscoverPassesKeywordNameToSearch(t *testing.T) {
	var got url.Values
	discover := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[],"total":0,"page":1,"page_size":20}`))
	})
	handler := NewCatalogueDiscoverHandler(discover)
	r := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/movie?keyword_name=Greek%20Mythology", nil)
	r.SetPathValue("kind", "movie")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusOK || got.Get("keyword_name") != "greek mythology" || got.Get("type") != "movie" {
		t.Fatalf("status=%d forwarded=%#v body=%s", w.Code, got, w.Body.String())
	}
	var response struct {
		Results      []json.RawMessage `json:"results"`
		TotalPages   int               `json:"total_pages"`
		TotalResults int64             `json:"total_results"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Results == nil || len(response.Results) != 0 || response.TotalPages != 0 || response.TotalResults != 0 {
		t.Fatalf("unexpected empty catalogue response envelope: %#v", response)
	}
}

func TestCatalogueDiscoverSeparatesCountrySemantics(t *testing.T) {
	origin, err := translateCatalogueDiscoverQuery("tv", url.Values{"with_origin_country": {"IR"}})
	if err != nil || origin.Get("origin_country") != "IR" || origin.Get("include_archive") != "true" {
		t.Fatalf("TV origin country was not preserved: %#v, %v", origin, err)
	}
	production, err := translateCatalogueDiscoverQuery("movie", url.Values{"with_production_country": {"US"}})
	if err != nil || production.Get("production_country") != "US" || production.Get("include_archive") != "true" {
		t.Fatalf("movie production country was not preserved: %#v, %v", production, err)
	}
	if _, err := translateCatalogueDiscoverQuery("tv", url.Values{"with_production_country": {"US"}}); err == nil {
		t.Fatal("TV origin country must not be treated as production country")
	}
}

func TestDiscoverCountryFiltersAreTypedAndBacked(t *testing.T) {
	for _, values := range []url.Values{
		{"type": {"tv"}, "origin_country": {"US"}},
		{"type": {"movie"}, "production_country": {"US"}},
	} {
		if _, err := parseDiscoverQuery(values); err != nil {
			t.Errorf("supported country filter rejected: %v", err)
		}
	}
	for _, values := range []url.Values{
		{"type": {"movie"}, "origin_country": {"US"}},
		{"type": {"tv"}, "production_country": {"US"}},
		{"type": {"movie"}, "production_country": {"ZZ"}},
	} {
		if _, err := parseDiscoverQuery(values); err == nil {
			t.Errorf("unsupported country semantics accepted: %v", values)
		}
	}
}

func TestProductionCountryNamesMatchKaggleLabelsExactly(t *testing.T) {
	if len(productionCountryAliases) != 36 {
		t.Fatalf("productionCountryAliases len = %d, want 36", len(productionCountryAliases))
	}
	if got, ok := productionCountryCanonicalLabel("GB"); !ok || got != "United Kingdom" {
		t.Fatalf("GB canonical label = %q (%v), want United Kingdom", got, ok)
	}
	if got, ok := productionCountryCanonicalLabel("US"); !ok || got != "United States of America" {
		t.Fatalf("US canonical label = %q (%v), want United States of America", got, ok)
	}

	wantRequiredAliases := map[string][]string{
		"US": {"United States of America", "United States", "USA", "US"},
		"KR": {"South Korea", "Republic of Korea", "Korea, Republic of", "KR"},
		"GB": {"United Kingdom", "UK", "GB"},
		"RU": {"Russia", "Russian Federation", "RU"},
		"IR": {"Iran", "Iran, Islamic Republic of", "IR"},
		"TW": {"Taiwan", "Taiwan, Province of China", "TW"},
		"HK": {"Hong Kong", "Hong Kong SAR China", "HK"},
		"TR": {"Turkey", "Türkiye", "TR"},
		"FR": {"France", "FR"},
		"AR": {"Argentina", "AR"},
	}
	for code, want := range wantRequiredAliases {
		got, ok := productionCountryAliases[code]
		if !ok {
			t.Fatalf("missing country code %s", code)
		}
		if len(got) != len(want) {
			t.Fatalf("%s aliases = %#v, want %#v", code, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s alias[%d] = %q, want %q", code, i, got[i], want[i])
			}
		}
	}

	// Every one of the 36 countries must include its canonical name and ISO-2 code
	// and round-trip cleanly through translateCatalogueDiscoverQuery + parseDiscoverQuery.
	for code, aliases := range productionCountryAliases {
		hasISO := false
		for _, alias := range aliases {
			if alias == code {
				hasISO = true
			}
			details := productionCountryDetails([]string{alias})
			if len(details) != 1 || details[0]["iso_3166_1"] != code || details[0]["name"] != aliases[0] {
				t.Fatalf("alias %q for %s mapped to %#v, want iso=%s name=%s", alias, code, details, code, aliases[0])
			}
		}
		if !hasISO {
			t.Fatalf("country %s aliases missing ISO-2 code: %#v", code, aliases)
		}

		movieQ, err := translateCatalogueDiscoverQuery("movie", url.Values{"with_production_country": {code}})
		if err != nil || movieQ.Get("production_country") != code || movieQ.Get("include_archive") != "true" {
			t.Fatalf("movie translate %s = %#v, %v", code, movieQ, err)
		}
		parsedMovie, err := parseDiscoverQuery(movieQ)
		if err != nil || parsedMovie.ProductionCountry != code || len(parsedMovie.ProductionCountryLabels) != len(aliases) {
			t.Fatalf("movie parse %s = %#v, %v", code, parsedMovie, err)
		}

		tvQ, err := translateCatalogueDiscoverQuery("tv", url.Values{"with_origin_country": {code}})
		if err != nil || tvQ.Get("origin_country") != code || tvQ.Get("include_archive") != "true" {
			t.Fatalf("tv translate %s = %#v, %v", code, tvQ, err)
		}
		parsedTV, err := parseDiscoverQuery(tvQ)
		if err != nil || parsedTV.OriginCountry != code {
			t.Fatalf("tv parse %s = %#v, %v", code, parsedTV, err)
		}
	}

	// Duplicate aliases for the same country deduplicate to canonical code + display name; unknown labels are skipped.
	details := productionCountryDetails([]string{
		"United Kingdom", "UK", "United States of America", "USA",
		"Republic of Korea", "Korea, Republic of", "FR", "Iran, Islamic Republic of",
		"Türkiye", "Atlantis",
	})
	wantDetails := []struct{ code, name string }{
		{"GB", "United Kingdom"},
		{"US", "United States of America"},
		{"KR", "South Korea"},
		{"FR", "France"},
		{"IR", "Iran"},
		{"TR", "Turkey"},
	}
	if len(details) != len(wantDetails) {
		t.Fatalf("details = %#v, want %d entries", details, len(wantDetails))
	}
	for i, w := range wantDetails {
		if details[i]["iso_3166_1"] != w.code || details[i]["name"] != w.name {
			t.Fatalf("details[%d] = %#v, want iso=%s name=%s", i, details[i], w.code, w.name)
		}
	}
}

func TestCatalogueDiscoverHandlerReturnsTMDBPageShape(t *testing.T) {
	var forwarded url.Values
	discover := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded = r.URL.Query()
		if r.URL.Query().Get("type") != "tv" {
			t.Errorf("type = %q, want tv", r.URL.Query().Get("type"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"tmdb_id":60735,"title":"Example","release_year":2010,"poster_path":"/poster.jpg","tmdb_rating":8.2,"genres":["Drama"]},{"tmdb_id":60499,"title":"No date","release_year":2010}],"total":25,"page":2,"page_size":20}`))
	})
	dateLookup := &catalogueDiscoverStub{Handler: discover, dates: map[int64]string{60735: "2010-03-14"}}
	handler := NewCatalogueDiscoverHandler(dateLookup)
	r := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/tv?page=2&with_genres=10759", nil)
	r.SetPathValue("kind", "tv")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var got struct {
		Page       int              `json:"page"`
		Results    []map[string]any `json:"results"`
		TotalPages int              `json:"total_pages"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Page != 2 || forwarded.Get("page") != "2" || forwarded.Get("genres") != "action & adventure" {
		t.Fatalf("page or canonical TV genre was not forwarded: envelope=%#v query=%#v", got, forwarded)
	}
	if got.TotalPages != 2 || len(got.Results) != 2 || got.Results[0]["name"] != "Example" || got.Results[0]["first_air_date"] != "2010-03-14" {
		t.Fatalf("unexpected TMDB-shaped response: %#v", got)
	}
	if _, exists := got.Results[1]["first_air_date"]; exists {
		t.Fatalf("missing source date must remain absent: %#v", got.Results[1])
	}
	if dateLookup.dateKind != "tv" || len(dateLookup.dateIDs) != 2 || dateLookup.dateIDs[0] != 60735 || dateLookup.dateIDs[1] != 60499 {
		t.Fatalf("date lookup was not batched by kind and page IDs: kind=%q ids=%v", dateLookup.dateKind, dateLookup.dateIDs)
	}
}

func TestCatalogueMovieDiscoverUsesStoredReleaseDate(t *testing.T) {
	discover := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"tmdb_id":550,"title":"Fight Club","release_year":1999}],"total":1,"page":1,"page_size":20}`))
	})
	stub := &catalogueDiscoverStub{Handler: discover, dates: map[int64]string{550: "1999-10-15"}}
	r := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/movie", nil)
	r.SetPathValue("kind", "movie")
	w := httptest.NewRecorder()
	NewCatalogueDiscoverHandler(stub).ServeHTTP(w, r)
	var response struct {
		Results []map[string]any `json:"results"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || len(response.Results) != 1 || response.Results[0]["release_date"] != "1999-10-15" {
		t.Fatalf("movie release date response: status=%d results=%#v body=%s", w.Code, response.Results, w.Body.String())
	}
	if _, exists := response.Results[0]["first_air_date"]; exists || stub.dateKind != "movie" {
		t.Fatalf("movie date lookup used TV semantics: kind=%q result=%#v", stub.dateKind, response.Results[0])
	}
}

func TestCatalogueEpisodeFallbackUsesOnlyStoredEpisodeFields(t *testing.T) {
	name := "Pilot"
	runtime := 42
	episode := catalogueEpisodeResponse(1, 1, &name, &runtime)
	if episode["season_number"] != 1 || episode["episode_number"] != 1 || episode["name"] != "Pilot" || episode["runtime"] != 42 {
		t.Fatalf("unexpected episode fields: %#v", episode)
	}
	for _, unavailable := range []string{"id", "still_path", "air_date", "overview"} {
		if _, ok := episode[unavailable]; ok {
			t.Errorf("fallback fabricated unavailable field %q", unavailable)
		}
	}
	withoutRuntime := catalogueEpisodeResponse(2, 3, nil, nil)
	if _, ok := withoutRuntime["runtime"]; ok {
		t.Fatalf("missing runtime should remain absent: %#v", withoutRuntime)
	}
}

func TestTranslateCatalogueDiscoverQueryAcceptsTMDBDefaults(t *testing.T) {
	input := url.Values{
		"include_adult":     {"false"},
		"language":          {"en-US"},
		"page":              {"1"},
		"sort_by":           {"title.asc"},
		"with_release_type": {"4|5"},
		"release_date.lte":  {"2026-11-26"},
		"vote_count.gte":    {"20"},
	}
	got, err := translateCatalogueDiscoverQuery("movie", input)
	if err != nil {
		t.Fatal(err)
	}
	if got.Get("year_to") != "2026" || got.Get("sort") != "popular" {
		t.Fatalf("unexpected translated query: %#v", got)
	}
	tvGot, err := translateCatalogueDiscoverQuery("tv", url.Values{
		"sort_by":            {"name.asc"},
		"first_air_date.gte": {"2021-05-10"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if tvGot.Get("year_from") != "2021" || tvGot.Get("sort") != "popular" {
		t.Fatalf("unexpected TV query: %#v", tvGot)
	}
}

func TestCatalogueGenreIDsSupportsIMDbSciFiAndStructuredErrors(t *testing.T) {
	if got := catalogueGenreIDs([]string{"Sci-Fi"}, "movie"); len(got) != 1 || got[0] != 878 {
		t.Fatalf("movie IMDb Sci-Fi genre IDs = %v, want [878]", got)
	}
	if got := catalogueGenreIDs([]string{"Sci-Fi"}, "tv"); len(got) != 1 || got[0] != 10765 {
		t.Fatalf("tv IMDb Sci-Fi genre IDs = %v, want [10765]", got)
	}
	h := NewCatalogueDiscoverHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	for _, target := range []struct {
		url    string
		kind   string
		status int
		code   float64
	}{
		{"/api/catalogue/discover/movie?with_keywords=2036", "movie", http.StatusBadRequest, 6},
		{"/api/catalogue/discover/movie?with_genres=999999", "movie", http.StatusBadRequest, 6},
		{"/api/catalogue/discover/invalid", "invalid", http.StatusNotFound, 34},
	} {
		r := httptest.NewRequest(http.MethodGet, target.url, nil)
		r.SetPathValue("kind", target.kind)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s did not return JSON error: %v (%s)", target.url, err, w.Body.String())
		}
		if w.Code != target.status || body["success"] != false || body["status_code"] != target.code {
			t.Fatalf("%s: status=%d body=%v", target.url, w.Code, body)
		}
	}
}

func TestCataloguePersonFilter(t *testing.T) {
	for _, raw := range []string{"with_cast=", "with_cast=1&with_cast=2", "with_cast=1&with_crew=2", "with_crew=-2", "with_cast=0", "with_cast=1.5", "with_cast=9223372036854775808", "with_crew=%2B1"} {
		input, _ := url.ParseQuery(raw)
		if _, err := translateCatalogueDiscoverQuery("movie", input); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, key := range []string{"with_cast", "with_crew"} {
		got, err := translateCatalogueDiscoverQuery("movie", url.Values{key: {"101"}, "page": {"2"}})
		if err != nil || got.Get(key) != "101" {
			t.Fatalf("filter lost: %v %v", got, err)
		}
		q, err := parseDiscoverQuery(got)
		if err != nil {
			t.Fatal(err)
		}
		where, args, err := buildDiscoverSQLWhere(q)
		if err != nil || !strings.Contains(where, "person_id") || len(args) != 3 || args[1] != strings.TrimPrefix(key, "with_") || args[2] != int64(101) || q.Page != 2 {
			t.Fatalf("bad predicate %s %v", where, args)
		}
	}
}

func TestCatalogueDiscoverCacheHeadersAndWeakETag(t *testing.T) {
	discover := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"tmdb_id":550,"title":"Fight Club","release_year":1999}],"total":1,"page":1,"page_size":20}`))
	})
	handler := withWeakETag(NewCatalogueDiscoverHandler(discover), nil)
	const wantCache = "public, max-age=300, s-maxage=1800, stale-while-revalidate=3600"

	// Public 200 OK GET emits edge Cache-Control, Vary: Accept-Encoding, and weak ETag.
	req := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/movie?page=1&include_adult=false", nil)
	req.SetPathValue("kind", "movie")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Cache-Control"); got != wantCache {
		t.Fatalf("Cache-Control = %q, want %q", got, wantCache)
	}
	if got := rec.Header().Get("Vary"); got != "Accept-Encoding" {
		t.Fatalf("Vary = %q, want Accept-Encoding", got)
	}
	etag := rec.Header().Get("ETag")
	if !strings.HasPrefix(etag, `W/"`) {
		t.Fatalf("ETag = %q, want weak ETag", etag)
	}

	// Conditional request with matching If-None-Match returns 304 Not Modified.
	cond := httptest.NewRequest(http.MethodGet, "/api/catalogue/discover/movie?page=1&include_adult=false", nil)
	cond.SetPathValue("kind", "movie")
	cond.Header.Set("If-None-Match", etag)
	condRec := httptest.NewRecorder()
	handler.ServeHTTP(condRec, cond)
	if condRec.Code != http.StatusNotModified {
		t.Fatalf("conditional status = %d, want 304", condRec.Code)
	}
	if got := condRec.Header().Get("Cache-Control"); got != wantCache {
		t.Fatalf("304 Cache-Control = %q, want %q", got, wantCache)
	}
	if got := condRec.Header().Get("ETag"); got != etag {
		t.Fatalf("304 ETag = %q, want %q", got, etag)
	}

	// Public HEAD request also emits edge Cache-Control.
	headReq := httptest.NewRequest(http.MethodHead, "/api/catalogue/discover/movie?page=1", nil)
	headReq.SetPathValue("kind", "movie")
	headRec := httptest.NewRecorder()
	handler.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusOK || headRec.Header().Get("Cache-Control") != wantCache {
		t.Fatalf("HEAD status=%d Cache-Control=%q", headRec.Code, headRec.Header().Get("Cache-Control"))
	}

	// Adult, softcore, authenticated, and cookie-bearing requests must stay no-store.
	for _, tc := range []struct {
		name    string
		target  string
		headers map[string]string
	}{
		{"adult", "/api/catalogue/discover/movie?include_adult=true", nil},
		{"softcore", "/api/catalogue/discover/movie?include_softcore=true", nil},
		{"authorization", "/api/catalogue/discover/movie?page=1", map[string]string{"Authorization": "Bearer token"}},
		{"cookie", "/api/catalogue/discover/movie?page=1", map[string]string{"Cookie": "session=abc"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, tc.target, nil)
			r.SetPathValue("kind", "movie")
			for k, v := range tc.headers {
				r.Header.Set(k, v)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", w.Code)
			}
			if got := w.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
		})
	}

	// Error paths (400, 404, upstream 503) must stay no-store.
	errHandler := withWeakETag(NewCatalogueDiscoverHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"down"}`))
	})), nil)
	for _, tc := range []struct {
		name       string
		target     string
		kind       string
		wantStatus int
	}{
		{"bad_request", "/api/catalogue/discover/movie?with_genres=999999", "movie", http.StatusBadRequest},
		{"not_found", "/api/catalogue/discover/invalid", "invalid", http.StatusNotFound},
		{"upstream_503", "/api/catalogue/discover/movie?page=1", "movie", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, tc.target, nil)
			r.SetPathValue("kind", tc.kind)
			w := httptest.NewRecorder()
			errHandler.ServeHTTP(w, r)
			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", w.Code, tc.wantStatus)
			}
			if got := w.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
		})
	}
}
