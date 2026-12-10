package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMeiliHTTPMultiSearchMapsPhase2Documents(t *testing.T) {
	var gotAuthorization string
	var request struct {
		Queries []struct {
			IndexUID              string  `json:"indexUid"`
			Q                     string  `json:"q"`
			Limit                 int     `json:"limit"`
			ShowRankingScore      bool    `json:"showRankingScore"`
			RankingScoreThreshold float64 `json:"rankingScoreThreshold"`
			Filter                string  `json:"filter"`
		} `json:"queries"`
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/multi-search" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		gotAuthorization = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"hits":[{"id":"movie_27205","tmdb_id":27205,"imdb_id":"tt1375666","media_type":"movie","title":"Inception","release_year":2010,"genres":["Sci-Fi"],"imdb_rating":8.8,"rt_score":87,"meta_score":74,"_rankingScore":0.93}]},{"hits":[{"id":"nm0000138","name":"Leonardo DiCaprio","known_for_department":"Acting","known_for_titles":["Inception"],"search_rank_score":44.0,"_rankingScore":0.82}]}]}`))
	}))
	defer upstream.Close()

	client := newMeiliHTTPClient(upstream.URL, "search-only-secret", upstream.Client())
	result, err := client.MultiSearch(context.Background(), []MeiliQuery{
		{Target: "media", Query: "incep", Type: SearchTypeMovie, Year: 2010, Limit: 12, ShowScore: true, ScoreThreshold: .65},
		{Target: "people", Query: "incep", Type: SearchTypePerson, Limit: 5, ShowScore: true, ScoreThreshold: .70},
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotAuthorization != "Bearer search-only-secret" {
		t.Fatalf("authorization = %q", gotAuthorization)
	}
	if len(request.Queries) != 2 || request.Queries[0].IndexUID != "media" || request.Queries[1].IndexUID != "people" {
		t.Fatalf("queries = %#v", request.Queries)
	}
	if request.Queries[0].Filter != `media_type = "movie" AND release_year = 2010` || request.Queries[0].RankingScoreThreshold != .65 || request.Queries[1].RankingScoreThreshold != .70 {
		t.Fatalf("query filters/scores = %#v", request.Queries)
	}
	if len(result.Media) != 1 || result.Media[0].ID != "movie_27205" || result.Media[0].IMDbID != "tt1375666" || result.Media[0].Score != .93 || len(result.Media[0].Genres) != 1 || result.Media[0].IMDBRating != 8.8 || result.Media[0].RTScore != 87 || result.Media[0].MetaScore != 74 {
		t.Fatalf("media result = %#v", result.Media)
	}
	if len(result.People) != 1 || result.People[0].ID != "nm0000138" || result.People[0].IMDbID != "nm0000138" || result.People[0].Title != "Leonardo DiCaprio" || result.People[0].Tier != "hot" || result.People[0].Score != .82 {
		t.Fatalf("people result = %#v", result.People)
	}
}

func TestMeiliHTTPRejectsUnsafeFiltersBeforeRequest(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls++ }))
	defer upstream.Close()
	client := newMeiliHTTPClient(upstream.URL, "key", upstream.Client())
	for _, query := range []MeiliQuery{
		{Target: "media; DROP INDEX", Query: "x", Limit: 1},
		{Target: "media", Query: "x", Type: SearchType("person\" OR true"), Limit: 1},
		{Target: "media", Query: "x", Year: 2040, Limit: 1},
		{Target: "media", Query: "x", Limit: 51},
	} {
		if _, err := client.MultiSearch(context.Background(), []MeiliQuery{query}); err == nil {
			t.Errorf("accepted unsafe query: %#v", query)
		}
	}
	if calls != 0 {
		t.Fatalf("sent %d invalid requests", calls)
	}
}

func TestMeiliHTTPBoundsAndRedactsUpstreamErrors(t *testing.T) {
	secret := "do-not-echo-this-key"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, secret, http.StatusUnauthorized)
	}))
	defer upstream.Close()
	client := newMeiliHTTPClient(upstream.URL, secret, upstream.Client())
	_, err := client.MultiSearch(context.Background(), []MeiliQuery{{Target: "media", Query: "x", Limit: 1}})
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("upstream error was missing or leaked key: %v", err)
	}

	large := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat("x", meiliMaxResponseBytes+1)))
	}))
	defer large.Close()
	client = newMeiliHTTPClient(large.URL, "", large.Client())
	if _, err := client.MultiSearch(context.Background(), []MeiliQuery{{Target: "media", Query: "x", Limit: 1}}); err == nil {
		t.Fatal("accepted oversized response")
	}
}

func TestMeiliURLConfigurationRequiresLoopbackAndSearchKey(t *testing.T) {
	if got, err := newMeiliHTTPClientFromConfig("http://127.0.0.1:7700", "search-key"); err != nil || got == nil {
		t.Fatalf("valid config = %v, %v", got, err)
	}
	for _, config := range []struct{ url, key string }{
		{"https://127.0.0.1:7700", "key"},
		{"http://192.0.2.1:7700", "key"},
		{"http://localhost:7700", "key"},
		{"http://127.0.0.1:7700", ""},
		{"http://user:pass@127.0.0.1:7700", "key"},
	} {
		if client, err := newMeiliHTTPClientFromConfig(config.url, config.key); err == nil || client != nil {
			t.Errorf("accepted URL=%q key-set=%t", config.url, config.key != "")
		}
	}
}

func TestColdSearchRateGateIsPerClientAndExpires(t *testing.T) {
	gate := newColdSearchRateGate()
	now := time.Unix(100, 0)
	gate.now = func() time.Time { return now }
	for i := 0; i < 5; i++ {
		if !gate.AllowCold("192.0.2.1") {
			t.Fatalf("request %d denied below limit", i+1)
		}
	}
	if gate.AllowCold("192.0.2.1") {
		t.Fatal("sixth cold request was allowed")
	}
	if !gate.AllowCold("192.0.2.2") {
		t.Fatal("separate client was throttled")
	}
	now = now.Add(time.Second)
	if !gate.AllowCold("192.0.2.1") {
		t.Fatal("cold request did not recover after rate window")
	}
}

func TestSearchColdGateUsesTrustedClientAddress(t *testing.T) {
	gate := newColdSearchRateGate()
	meili := &fakeSearchClient{err: errors.New("offline")}
	repo := &fakeSearchRepository{}
	handler := NewSearchHandler(meili, repo, gate)
	for i := 0; i < 6; i++ {
		r := httptest.NewRequest(http.MethodGet, "/api/search?q=rare", nil)
		r.RemoteAddr = "198.51.100.8:1234"
		r.Header.Set("X-Geno-Client-IP", "192.0.2.50")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		want := http.StatusOK
		if i == 5 {
			want = http.StatusServiceUnavailable
		}
		if w.Code != want {
			t.Fatalf("request %d status = %d, want %d", i+1, w.Code, want)
		}
	}
	if repo.mediaCalls != 5 {
		t.Fatalf("cold requests = %d, want 5", repo.mediaCalls)
	}
}

func TestNewMuxRegistersSearchRoute(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/multi-search" {
			t.Errorf("path = %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"results":[{"hits":[]},{"hits":[]}]}`))
	}))
	defer upstream.Close()
	t.Setenv("MEILI_URL", upstream.URL)
	t.Setenv("MEILI_SEARCH_KEY", "search-key")

	w := httptest.NewRecorder()
	newMux(&server{}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=test", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"can_deep_search":true`) {
		t.Fatalf("search route status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestMeiliHTTPMultiSearchParsesScoreDetailsAndMatchesPosition(t *testing.T) {
	var request struct {
		Queries []struct {
			ShowRankingScoreDetails bool `json:"showRankingScoreDetails"`
			ShowMatchesPosition     bool `json:"showMatchesPosition"`
		} `json:"queries"`
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"hits":[{"id":"movie_980431","tmdb_id":980431,"imdb_id":"tt18259538","media_type":"movie","title":"Avatar Aang: The Last Airbender","original_title":"Avatar Aang: The Last Airbender","release_year":2026,"search_rank_score":37.6,"_rankingScore":0.99,"_rankingScoreDetails":{"words":{"matchingWords":2,"maxMatchingWords":2},"typo":{"typoCount":0}},"_matchesPosition":{"alt_titles":[{"start":0,"length":6}]}}]}]}`))
	}))
	defer upstream.Close()
	client := newMeiliHTTPClient(upstream.URL, "search-key", upstream.Client())
	res, err := client.MultiSearch(context.Background(), []MeiliQuery{{Target: "media", Query: "avatar aang", Limit: 10, ShowScore: true, ShowScoreDetails: true}})
	if err != nil {
		t.Fatal(err)
	}
	if !request.Queries[0].ShowRankingScoreDetails || !request.Queries[0].ShowMatchesPosition {
		t.Fatalf("expected score details & match positions enabled: %#v", request.Queries[0])
	}
	h := res.Media[0]
	if h.MatchedWords != 2 || h.MaxQueryWords != 2 || h.TypoCount != 0 || !h.HasMatchInfo || !h.MatchedInTitle || !h.MatchedInAlias || h.RankScore != 37.6 {
		t.Fatalf("parsed hit metadata mismatch: %#v", h)
	}
}

func TestMeiliHTTPMultiSearchPreservesTimeoutAndCancelWithoutLeakingURL(t *testing.T) {
	const secret = "meili-secret-key"
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer upstream.Close()
	defer close(release)

	// 1. Timeout via http.Client.Timeout / context deadline must satisfy errors.Is(err, context.DeadlineExceeded)
	timeoutClient := newMeiliHTTPClient(upstream.URL, secret, &http.Client{Timeout: 30 * time.Millisecond})
	_, err := timeoutClient.MultiSearch(context.Background(), []MeiliQuery{{Target: "media", Query: "matrix", Limit: 1}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout error = %v, want errors.Is(context.DeadlineExceeded)", err)
	}
	if strings.Contains(err.Error(), "127.0.0.1") || strings.Contains(err.Error(), secret) {
		t.Fatalf("timeout error leaked address or key: %v", err)
	}

	// 2. Caller cancel must satisfy errors.Is(err, context.Canceled)
	cancelClient := newMeiliHTTPClient(upstream.URL, secret, &http.Client{Timeout: 2 * time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_, err = cancelClient.MultiSearch(ctx, []MeiliQuery{{Target: "media", Query: "matrix", Limit: 1}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled error = %v, want errors.Is(context.Canceled)", err)
	}
	if strings.Contains(err.Error(), "127.0.0.1") || strings.Contains(err.Error(), secret) {
		t.Fatalf("canceled error leaked address or key: %v", err)
	}
}

func TestNewMeiliHTTPClientConfiguresIdleConnectionPool(t *testing.T) {
	client, err := newMeiliHTTPClientFromConfig("http://127.0.0.1:7700", "search-key")
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := client.http.Transport.(*http.Transport)
	if !ok || transport == nil {
		t.Fatalf("expected dedicated *http.Transport, got %T", client.http.Transport)
	}
	if transport.MaxIdleConnsPerHost < 32 {
		t.Fatalf("MaxIdleConnsPerHost = %d, want >= 32", transport.MaxIdleConnsPerHost)
	}
}
