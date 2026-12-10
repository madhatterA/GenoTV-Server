package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fakeSearchClient struct {
	calls        int
	queries      []MeiliQuery
	queryHistory [][]MeiliQuery
	result       MeiliResult
	err          error
	sequence     []MeiliResult
}

func (f *fakeSearchClient) MultiSearch(_ context.Context, queries []MeiliQuery) (MeiliResult, error) {
	f.calls++
	f.queries = append(f.queries[:0], queries...)
	f.queryHistory = append(f.queryHistory, append([]MeiliQuery(nil), queries...))
	if f.err != nil {
		return MeiliResult{}, f.err
	}
	if f.calls <= len(f.sequence) {
		return f.sequence[f.calls-1], nil
	}
	return f.result, nil
}

type fakeSearchRepository struct {
	idCalls     int
	mediaCalls  int
	peopleCalls int
	lastID      SearchID
	media       []SearchHit
	people      []SearchHit
	mediaErr    error
	peopleErr   error
}

func (f *fakeSearchRepository) LookupID(_ context.Context, id SearchID) ([]SearchHit, error) {
	f.idCalls++
	f.lastID = id
	return f.media, nil
}
func (f *fakeSearchRepository) SearchMedia(_ context.Context, _ SearchSpec) ([]SearchHit, error) {
	f.mediaCalls++
	return f.media, f.mediaErr
}
func (f *fakeSearchRepository) SearchPeople(_ context.Context, _ SearchSpec) ([]SearchHit, error) {
	f.peopleCalls++
	return f.people, f.peopleErr
}

func TestSearchBackendFailureLogsCorrelatedOutcomesWithoutQueryOrRawErrors(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	meili := &fakeSearchClient{err: errors.New("private Meilisearch details")}
	repo := &fakeSearchRepository{mediaErr: errors.New("private PostgreSQL details")}
	handler := NewSearchHandlerWithLogger(meili, repo, allowCold(true), nil, logger)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("GET", "/api/search?q=matrix&mode=full&type=movie", nil))
	if response.Code != 503 {
		t.Fatalf("status = %d, want 503", response.Code)
	}
	line := output.String()
	for _, value := range []string{`"msg":"search backend failure"`, `"request_id":"`, `"hot_outcome":"backend_error"`, `"cold_outcome":"backend_error"`, `"hot_latency_ms":`, `"cold_latency_ms":`} {
		if !strings.Contains(line, value) {
			t.Errorf("diagnostic missing %q: %s", value, line)
		}
	}
	if strings.Contains(line, "matrix") || strings.Contains(line, "private Meilisearch details") || strings.Contains(line, "private PostgreSQL details") {
		t.Fatalf("diagnostic contains query or raw backend error: %s", line)
	}
}

type concurrentColdRepository struct {
	fakeSearchRepository
	mediaStarted  chan struct{}
	peopleStarted chan struct{}
}

type contextStallingMeili struct{ canceled chan struct{} }

func (m *contextStallingMeili) MultiSearch(ctx context.Context, _ []MeiliQuery) (MeiliResult, error) {
	<-ctx.Done()
	close(m.canceled)
	return MeiliResult{}, ctx.Err()
}

type timeoutColdRepository struct {
	started chan struct{}
	done    chan struct{}
}

func (r *timeoutColdRepository) LookupID(context.Context, SearchID) ([]SearchHit, error) {
	return nil, nil
}
func (r *timeoutColdRepository) SearchMedia(ctx context.Context, _ SearchSpec) ([]SearchHit, error) {
	select {
	case <-r.started:
	default:
		close(r.started)
	}
	<-ctx.Done()
	select {
	case <-r.done:
	default:
		close(r.done)
	}
	return nil, ctx.Err()
}
func (r *timeoutColdRepository) SearchPeople(context.Context, SearchSpec) ([]SearchHit, error) {
	return nil, nil
}

type usefulHotMeili struct{}

func (usefulHotMeili) MultiSearch(context.Context, []MeiliQuery) (MeiliResult, error) {
	return MeiliResult{Media: []SearchHit{{ID: "hot-useful", Title: "Hot match", MediaType: "movie", Score: .92}}}, nil
}

type delayedColdRepository struct{ delay time.Duration }

func (r delayedColdRepository) LookupID(context.Context, SearchID) ([]SearchHit, error) {
	return nil, nil
}
func (r delayedColdRepository) SearchMedia(ctx context.Context, _ SearchSpec) ([]SearchHit, error) {
	timer := time.NewTimer(r.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return []SearchHit{{ID: "cold-useful", Title: "Cold match", MediaType: "movie"}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (delayedColdRepository) SearchPeople(context.Context, SearchSpec) ([]SearchHit, error) {
	return nil, nil
}

func TestSlowHotFallsBackToUsefulColdResults(t *testing.T) {
	meili := &contextStallingMeili{canceled: make(chan struct{})}
	repo := &fakeSearchRepository{media: []SearchHit{{ID: "cold-useful", Title: "Cold match", MediaType: "movie"}}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	started := time.Now()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=rare&type=movie", nil))
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || !response.ColdSearched || len(response.Media) != 1 || response.Media[0].ID != "cold-useful" {
		t.Fatalf("slow Hot should fall back to Cold: status=%d response=%#v body=%s", w.Code, response, w.Body.String())
	}
	select {
	case <-meili.canceled:
	default:
		t.Fatal("Hot request context was not canceled at its deadline")
	}
	if elapsed := time.Since(started); elapsed < searchMeiliTimeout || elapsed > time.Second {
		t.Fatalf("Hot timeout was not bounded: %s", elapsed)
	}
}

func TestDelayedOptionalColdKeepsHotFirstAndMergesCold(t *testing.T) {
	const delay = 40 * time.Millisecond
	h := NewSearchHandler(usefulHotMeili{}, delayedColdRepository{delay: delay}, allowCold(true))
	started := time.Now()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=rare&type=movie&mode=full&include_cold=true", nil))
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || !response.ColdSearched || len(response.Media) != 2 || response.Media[0].ID != "hot-useful" || response.Media[1].ID != "cold-useful" {
		t.Fatalf("delayed Cold should merge after Hot: status=%d response=%#v body=%s", w.Code, response, w.Body.String())
	}
	if elapsed := time.Since(started); elapsed < delay {
		t.Fatalf("response returned before delayed Cold completed: %s", elapsed)
	}
}

func TestTimedOutOptionalColdKeepsHotAndConcurrentSearchCompletes(t *testing.T) {
	repo := &timeoutColdRepository{started: make(chan struct{}), done: make(chan struct{})}
	h := NewSearchHandler(usefulHotMeili{}, repo, allowCold(true))
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=rare&type=movie&mode=full&include_cold=true", nil))
		firstDone <- w
	}()
	select {
	case <-repo.started:
	case <-time.After(time.Second):
		t.Fatal("optional Cold lookup did not start")
	}
	quick := httptest.NewRecorder()
	h.ServeHTTP(quick, httptest.NewRequest(http.MethodGet, "/api/search?q=quick", nil))
	if quick.Code != http.StatusOK {
		t.Fatalf("unrelated request was blocked by Cold lookup: %d %s", quick.Code, quick.Body.String())
	}
	select {
	case first := <-firstDone:
		var response SearchResponse
		if err := json.Unmarshal(first.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if first.Code != http.StatusOK || !response.ColdSearched || response.CanDeepSearch != true || len(response.Media) != 1 || response.Media[0].ID != "hot-useful" {
			t.Fatalf("timed-out optional Cold should preserve Hot: status=%d response=%#v body=%s", first.Code, response, first.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("optional Cold request exceeded its deadline")
	}
	select {
	case <-repo.done:
	default:
		t.Fatal("Cold repository did not observe deadline cancellation")
	}
}

func TestCanceledRequestDoesNotStartUnboundedFallback(t *testing.T) {
	meili := &contextStallingMeili{canceled: make(chan struct{})}
	repo := &timeoutColdRepository{started: make(chan struct{}), done: make(chan struct{})}
	h := NewSearchHandler(meili, repo, allowCold(true))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=rare&type=movie", nil).WithContext(ctx))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled request should report unavailable after bounded fallback: status=%d body=%s", w.Code, w.Body.String())
	}
	select {
	case <-meili.canceled:
	default:
		t.Fatal("Hot backend did not observe request cancellation")
	}
	select {
	case <-repo.started:
		select {
		case <-repo.done:
		default:
			t.Fatal("Cold backend did not observe request cancellation")
		}
	default:
		// Short-circuited before starting Cold work when context was already canceled.
	}
}

func (r *concurrentColdRepository) SearchMedia(ctx context.Context, _ SearchSpec) ([]SearchHit, error) {
	close(r.mediaStarted)
	select {
	case <-r.peopleStarted:
		return []SearchHit{{ID: "movie_1"}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *concurrentColdRepository) SearchPeople(ctx context.Context, _ SearchSpec) ([]SearchHit, error) {
	close(r.peopleStarted)
	select {
	case <-r.mediaStarted:
		return []SearchHit{{ID: "nm0000001"}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestCombinedColdSearchRunsBothLookupsWithinOneDeadline(t *testing.T) {
	repo := &concurrentColdRepository{mediaStarted: make(chan struct{}), peopleStarted: make(chan struct{})}
	handler := NewSearchHandler(&fakeSearchClient{}, repo, allowCold(true))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("GET", "/api/search?q=rare&mode=full&include_cold=true", nil))
	var result SearchResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if response.Code != 200 || !result.ColdSearched || len(result.Media) != 1 || len(result.People) != 1 {
		t.Fatalf("expected both Cold lookups in one request, got HTTP %d: %s", response.Code, response.Body)
	}
}

type allowCold bool

func (a allowCold) AllowCold(string) bool { return bool(a) }

func TestParseSearchQuery(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		wantQuery string
		wantKind  SearchIDKind
		wantYear  int
	}{
		{name: "spaces and year", query: "  Dune   (1984) ", wantQuery: "Dune", wantYear: 1984},
		{name: "out of range year stays literal", query: "Blade Runner 2049", wantQuery: "Blade Runner 2049"},
		{name: "numeric title stays literal", query: "1917", wantQuery: "1917"},
		{name: "IMDb id", query: "tt123456", wantKind: SearchIDIMDb},
		{name: "TMDB id", query: "tmdb:27205", wantKind: SearchIDTMDB},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseSearchQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			if got.Query != tt.wantQuery || got.ID.Kind != tt.wantKind || got.Year != tt.wantYear {
				t.Fatalf("ParseSearchQuery(%q) = %#v", tt.query, got)
			}
		})
	}
}

func TestParseSearchQueryCapsByRune(t *testing.T) {
	got, err := ParseSearchQuery(strings.Repeat("界", 125))
	if err != nil {
		t.Fatal(err)
	}
	if n := len([]rune(got.Raw)); n != 120 {
		t.Fatalf("raw query rune length = %d, want 120", n)
	}
}

func TestSearchHandlerValidatesOptions(t *testing.T) {
	h := NewSearchHandler(nil, nil, nil)
	for _, target := range []string{"/api/search?mode=fast", "/api/search?type=director", "/api/search?include_cold=maybe", "/api/search?limit=0"} {
		r := httptest.NewRequest("GET", target, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 400 {
			t.Errorf("%s status = %d, want 400", target, w.Code)
		}
	}
}

func TestInstantSearchUsesMeiliOnly(t *testing.T) {
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{{ID: "movie:1", Title: "Inception", Score: .92}}}}
	repo := &fakeSearchRepository{}
	h := NewSearchHandler(meili, repo, allowCold(false))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=incep", nil))
	if w.Code != 200 || meili.calls != 1 || repo.mediaCalls+repo.peopleCalls+repo.idCalls != 0 {
		t.Fatalf("status=%d meili calls=%d repo=%#v", w.Code, meili.calls, repo)
	}
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.ColdSearched || !response.CanDeepSearch || response.Media[0].Title != "Inception" {
		t.Fatalf("response = %#v", response)
	}
}

func TestFullSearchColdFallbackKeepsHotFirst(t *testing.T) {
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{{ID: "hot", Title: "Hot", Score: .9}}}}
	repo := &fakeSearchRepository{media: []SearchHit{{ID: "cold", Title: "Cold"}}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=rare&mode=full&include_cold=true", nil))
	if w.Code != 200 || repo.mediaCalls != 1 {
		t.Fatalf("status=%d repo=%#v body=%s", w.Code, repo, w.Body.String())
	}
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Media) != 2 || response.Media[0].ID != "hot" || response.Media[1].ID != "cold" || !response.ColdSearched {
		t.Fatalf("response = %#v", response)
	}
}

func TestFullSearchLowConfidenceFallbackPrefersColdResults(t *testing.T) {
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{
		{ID: "weak-hot-1", MediaType: "movie", Score: .66}, {ID: "weak-hot-2", MediaType: "movie", Score: .65}, {ID: "weak-hot-3", MediaType: "movie", Score: .64},
	}}}
	repo := &fakeSearchRepository{media: []SearchHit{{ID: "cold-match", Title: "Rare Title", MediaType: "movie", Tier: "cold"}}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=rare&mode=full&type=movie", nil))
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || repo.mediaCalls != 1 || !response.ColdSearched {
		t.Fatalf("status=%d repo=%#v response=%#v body=%s", w.Code, repo, response, w.Body.String())
	}
	if len(response.Media) != 4 || response.Media[0].ID != "cold-match" {
		t.Fatalf("low-confidence Cold results should rank ahead of weak Hot hits: %#v", response.Media)
	}
}

func TestFullSearchKeepsConfidentHotResults(t *testing.T) {
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{{ID: "hot", Title: "Fight Club", MediaType: "movie", Score: .84}}}}
	repo := &fakeSearchRepository{media: []SearchHit{{ID: "cold", Title: "Cold match"}}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=fincher%20pitt&mode=full&type=movie", nil))
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || repo.mediaCalls != 0 || response.ColdSearched || len(response.Media) != 1 || response.Media[0].ID != "hot" {
		t.Fatalf("confident Hot result should avoid Cold fallback: status=%d repo=%#v response=%#v", w.Code, repo, response)
	}
}

func TestColdEmptyResultsKeepResponseArrays(t *testing.T) {
	h := NewSearchHandler(&fakeSearchClient{}, &fakeSearchRepository{}, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=zzqxjkv99&mode=full", nil))
	var body map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"media", "people"} {
		var values []SearchHit
		if err := json.Unmarshal(body[key], &values); err != nil || values == nil {
			t.Errorf("%s should be an empty array, got %s (err=%v)", key, body[key], err)
		}
	}
}

func TestMeiliFailureUsesRateGatedColdFallback(t *testing.T) {
	meili := &fakeSearchClient{err: errors.New("unavailable")}
	repo := &fakeSearchRepository{media: []SearchHit{{ID: "cold"}}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=rare", nil))
	if w.Code != 200 || repo.mediaCalls != 1 {
		t.Fatalf("status=%d repo=%#v body=%s", w.Code, repo, w.Body.String())
	}
}

func TestYearFilteredSearchRetriesRawQuery(t *testing.T) {
	meili := &fakeSearchClient{sequence: []MeiliResult{{}, {Media: []SearchHit{{ID: "dune", Title: "Dune", MediaType: "movie", ReleaseYear: 1984}}}}}
	h := NewSearchHandler(meili, &fakeSearchRepository{}, allowCold(false))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=Dune%20%281984%29&type=movie", nil))
	if w.Code != 200 || meili.calls != 2 {
		t.Fatalf("status=%d calls=%d body=%s", w.Code, meili.calls, w.Body.String())
	}
	first, second := meili.queryHistory[0][0], meili.queryHistory[1][0]
	if first.Query != "Dune" || first.Year != 1984 || first.Type != SearchTypeMovie {
		t.Fatalf("filtered query = %#v", first)
	}
	if second.Query != "Dune (1984)" || second.Year != 0 {
		t.Fatalf("raw retry query = %#v", second)
	}
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || len(response.Media) != 1 || response.Media[0].ID != "dune" {
		t.Fatalf("retry response = %#v, err=%v", response, err)
	}
}

func TestPersonSearchNeverQueriesColdMedia(t *testing.T) {
	meili := &fakeSearchClient{}
	repo := &fakeSearchRepository{media: []SearchHit{{ID: "wrong-type", Title: "Media"}}, people: []SearchHit{{ID: "person", Title: "Person"}}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=actor&type=person&mode=full", nil))
	if w.Code != 200 || repo.mediaCalls != 0 || repo.peopleCalls != 1 || len(meili.queries) != 1 || meili.queries[0].Target != "people" {
		t.Fatalf("status=%d repo=%#v queries=%#v", w.Code, repo, meili.queries)
	}
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Media) != 0 || len(response.People) != 1 || response.People[0].ID != "person" {
		t.Fatalf("response = %#v", response)
	}
}

func TestColdGateDenialLeavesDeepSearchAvailable(t *testing.T) {
	meili := &fakeSearchClient{}
	repo := &fakeSearchRepository{}
	h := NewSearchHandler(meili, repo, allowCold(false))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?q=rare&mode=full", nil))
	if w.Code != 200 || repo.mediaCalls+repo.peopleCalls != 0 {
		t.Fatalf("status=%d repo=%#v", w.Code, repo)
	}
	var response SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.ColdSearched || !response.CanDeepSearch {
		t.Fatalf("response = %#v", response)
	}
}

func TestSearchHandlerAcceptsTypedTMDBEntityIDs(t *testing.T) {
	repo := &fakeSearchRepository{media: []SearchHit{
		{ID: "tv_1668", MediaType: "tv", TMDBID: 1668, Title: "Friends", TMDBRating: 8.403},
	}}
	h := NewSearchHandler(&fakeSearchClient{}, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=tmdb:tv:1668&mode=full", nil))
	if w.Code != http.StatusOK || repo.idCalls != 1 {
		t.Fatalf("status=%d idCalls=%d body=%s", w.Code, repo.idCalls, w.Body.String())
	}
	if repo.lastID.Kind != SearchIDTMDB || repo.lastID.TMDB != 1668 || repo.lastID.MediaType != "tv" {
		t.Fatalf("parsed typed TMDB ID = %#v, want tv:1668", repo.lastID)
	}
	var resp SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.ColdSearched || resp.CanDeepSearch || len(resp.Media) != 1 || resp.Media[0].TMDBRating != 8.403 {
		t.Fatalf("unexpected typed TMDB search response: %#v", resp)
	}

	// Conflicting ?type=movie with tmdb:tv:1668 returns legitimately empty media array.
	wConflict := httptest.NewRecorder()
	h.ServeHTTP(wConflict, httptest.NewRequest(http.MethodGet, "/api/search?q=tmdb:tv:1668&type=movie", nil))
	var conflictResp SearchResponse
	if err := json.Unmarshal(wConflict.Body.Bytes(), &conflictResp); err != nil {
		t.Fatal(err)
	}
	if wConflict.Code != http.StatusOK || len(conflictResp.Media) != 0 {
		t.Fatalf("conflicting type filter should return empty media: status=%d resp=%#v", wConflict.Code, conflictResp)
	}
}

func TestSearchColdFallbackOnWeakMultiTokenAndCastOnlyHotHits(t *testing.T) {
	// Hot only has a 1-token franchise decoy, an alt_titles-only decoy, and a cast-only decoy,
	// while the intended multi-token match is Cold-only.
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{
		{
			ID: "movie_1061661", MediaType: "movie", TMDBID: 1061661,
			Title: "Apanhador de Almas", ReleaseYear: 2025, Score: 0.96, RankScore: 11.7,
			MatchedWords: 2, MaxQueryWords: 2, HasMatchInfo: true, MatchedInTitle: false, AttributeRank: 0.111,
		},
		{
			ID: "movie_10196", MediaType: "movie", TMDBID: 10196,
			Title: "The Last Airbender", ReleaseYear: 2010, Score: 0.85, RankScore: 46.8,
			MatchedWords: 2, MaxQueryWords: 2, HasMatchInfo: true, MatchedInTitle: false, AttributeRank: 0.556,
		},
		{
			ID: "movie_19995", MediaType: "movie", TMDBID: 19995,
			Title: "Avatar", ReleaseYear: 2009, Score: 0.85, RankScore: 55.0,
			MatchedWords: 1, MaxQueryWords: 2, HasMatchInfo: true, MatchedInTitle: true, AttributeRank: 1.0,
		},
	}}}
	repo := &fakeSearchRepository{media: []SearchHit{
		{
			ID: "movie_980431", MediaType: "movie", TMDBID: 980431, IMDbID: "tt18259538",
			Title: "Avatar Aang: The Last Airbender", ReleaseYear: 2026, Score: 37.6, RankScore: 37.6,
		},
	}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=avatar+aang&mode=full", nil))
	var resp SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || !resp.ColdSearched || repo.mediaCalls != 1 {
		t.Fatalf("expected Cold fallback on weak Hot evidence: status=%d cold=%t calls=%d", w.Code, resp.ColdSearched, repo.mediaCalls)
	}
	if len(resp.Media) != 4 || resp.Media[0].ID != "movie_980431" {
		t.Fatalf("expected full-coverage Cold movie #1, got %#v", resp.Media)
	}
}

func TestSearchDeduplicatesByTypedOwnerAndRanksAliasAndYear(t *testing.T) {
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{
		{
			ID: "tv_246", MediaType: "tv", TMDBID: 246, IMDbID: "tt0417299",
			Title: "Avatar: The Last Airbender", ReleaseYear: 2005, Score: 0.90, RankScore: 51.6,
			MatchedWords: 4, MaxQueryWords: 7, HasMatchInfo: true, MatchedInTitle: true,
		},
		{
			ID: "movie_980431", MediaType: "movie", TMDBID: 980431, IMDbID: "tt18259538",
			Title: "Avatar Aang: The Last Airbender", ReleaseYear: 2026, Score: 0.99, RankScore: 37.6,
			MatchedWords: 7, MaxQueryWords: 7, HasMatchInfo: true, MatchedInTitle: true, MatchedInAlias: true,
		},
	}}}
	repo := &fakeSearchRepository{media: []SearchHit{
		{
			ID: "movie_980431", MediaType: "movie", TMDBID: 980431, IMDbID: "tt18259538",
			Title: "Avatar Aang: The Last Airbender", ReleaseYear: 2026, Score: 37.6, RankScore: 37.6,
			AltTitles: []string{"The Legend of Aang: The Last Airbender"},
		},
		{
			ID: "movie_246", MediaType: "movie", TMDBID: 246,
			Title: "Zatoichi", ReleaseYear: 2003, Score: 20.0, RankScore: 20.0,
		},
	}}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=The+Legend+of+Aang:+The+Last+Airbender&mode=full&include_cold=true", nil))
	var resp SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || len(resp.Media) != 3 {
		t.Fatalf("expected deduplicated 3 hits (movie_980431, tv_246, movie_246), got %d: %#v", len(resp.Media), resp.Media)
	}
	if resp.Media[0].ID != "movie_980431" || resp.Media[0].Title != "Avatar Aang: The Last Airbender" {
		t.Fatalf("expected canonical title on alias match #1, got %#v", resp.Media[0])
	}

	// Year discriminator: 2026 must rank ahead of 2025 even with lower popularity.
	yearMeili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{
		{
			ID: "movie_9001", MediaType: "movie", TMDBID: 9001,
			Title: "Avatar Aang", ReleaseYear: 2025, Score: 0.95, RankScore: 60.0,
			MatchedWords: 2, MaxQueryWords: 2, HasMatchInfo: true, MatchedInTitle: true,
		},
	}}}
	yearRepo := &fakeSearchRepository{media: []SearchHit{
		{
			ID: "movie_980431", MediaType: "movie", TMDBID: 980431, IMDbID: "tt18259538",
			Title: "Avatar Aang: The Last Airbender", ReleaseYear: 2026, Score: 37.6, RankScore: 37.6,
		},
	}}
	yh := NewSearchHandler(yearMeili, yearRepo, allowCold(true))
	yw := httptest.NewRecorder()
	yh.ServeHTTP(yw, httptest.NewRequest(http.MethodGet, "/api/search?q=avatar+aang+2026&mode=full", nil))
	var yresp SearchResponse
	if err := json.Unmarshal(yw.Body.Bytes(), &yresp); err != nil {
		t.Fatal(err)
	}
	if !yresp.ColdSearched || len(yresp.Media) != 2 || yresp.Media[0].ID != "movie_980431" {
		t.Fatalf("year discriminator failed: %#v", yresp)
	}

	// Cross-field Hot alias partial match (tv_246 matching "Aang" in alt_titles + rest in title)
	// must still trigger Cold fallback when a Cold-only movie is an exact title match.
	crossMeili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{
		{
			ID: "tv_246", MediaType: "tv", TMDBID: 246, IMDbID: "tt0417299",
			Title: "Avatar: The Last Airbender", ReleaseYear: 2005, Score: 0.993, RankScore: 51.6,
			MatchedWords: 5, MaxQueryWords: 5, HasMatchInfo: true, MatchedInTitle: true, MatchedInAlias: true,
		},
	}}}
	crossRepo := &fakeSearchRepository{media: []SearchHit{
		{
			ID: "movie_980431", MediaType: "movie", TMDBID: 980431, IMDbID: "tt18259538",
			Title: "Avatar Aang: The Last Airbender", ReleaseYear: 2026, Score: 42.5, RankScore: 42.5,
		},
	}}
	ch := NewSearchHandler(crossMeili, crossRepo, allowCold(true))
	cw := httptest.NewRecorder()
	ch.ServeHTTP(cw, httptest.NewRequest(http.MethodGet, "/api/search?q=Avatar+Aang:+The+Last+Airbender&mode=full", nil))
	var cresp SearchResponse
	if err := json.Unmarshal(cw.Body.Bytes(), &cresp); err != nil {
		t.Fatal(err)
	}
	if !cresp.ColdSearched || crossRepo.mediaCalls != 1 || len(cresp.Media) != 2 || cresp.Media[0].ID != "movie_980431" {
		t.Fatalf("cross-field Hot decoy suppressed Cold exact match: %#v", cresp)
	}
}

func TestPhase3StrongHotMediaSkipsColdPeopleOnAllSearch(t *testing.T) {
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{
		{
			ID: "movie_603", MediaType: "movie", TMDBID: 603, IMDbID: "tt0133093",
			Title: "The Matrix", ReleaseYear: 1999, Score: 0.99, RankScore: 95,
			MatchedWords: 2, MaxQueryWords: 2, HasMatchInfo: true, MatchedInTitle: true,
		},
	}}}
	repo := &fakeSearchRepository{
		people: []SearchHit{{ID: "nm0000001", Title: "Should Not Be Fetched"}},
	}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=the+matrix&mode=full&type=all", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var resp SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ColdSearched || repo.mediaCalls != 0 || repo.peopleCalls != 0 {
		t.Fatalf("expected strong Hot media on type=all to skip Cold media & people: cold=%t media=%d people=%d", resp.ColdSearched, repo.mediaCalls, repo.peopleCalls)
	}
	if len(resp.Media) != 1 || resp.Media[0].ID != "movie_603" {
		t.Fatalf("unexpected media hits: %#v", resp.Media)
	}

	// Explicit type=person still searches Cold people when Hot people are empty.
	pw := httptest.NewRecorder()
	h.ServeHTTP(pw, httptest.NewRequest(http.MethodGet, "/api/search?q=the+matrix&mode=full&type=person", nil))
	if pw.Code != http.StatusOK || repo.peopleCalls != 1 {
		t.Fatalf("explicit type=person should call Cold people: status=%d peopleCalls=%d", pw.Code, repo.peopleCalls)
	}
}

func TestPhase3PreservesPartialColdResultsWhenOtherBranchFails(t *testing.T) {
	meili := &fakeSearchClient{}
	repo := &fakeSearchRepository{
		media: []SearchHit{
			{ID: "movie_980431", MediaType: "movie", TMDBID: 980431, IMDbID: "tt18259538", Title: "Avatar Aang: The Last Airbender", ReleaseYear: 2026},
		},
		peopleErr: errors.New("cold people timeout"),
	}
	h := NewSearchHandler(meili, repo, allowCold(true))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=Avatar+Aang&mode=full&type=all", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("partial Cold failure must still return 200 OK with media hits, got %d: %s", w.Code, w.Body.String())
	}
	var resp SearchResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Media) != 1 || resp.Media[0].ID != "movie_980431" {
		t.Fatalf("expected preserved Cold media hits, got %#v", resp.Media)
	}
}

func TestSearchRouterLogsHotTimeoutOutcomeFromRealMeiliClient(t *testing.T) {
	release := make(chan struct{})
	stallingMeili := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer stallingMeili.Close()
	defer close(release)

	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	meili := newMeiliHTTPClient(stallingMeili.URL, "search-key", &http.Client{Timeout: 30 * time.Millisecond})
	repo := &fakeSearchRepository{mediaErr: errors.New("cold offline")}
	h := NewSearchHandlerWithLogger(meili, repo, allowCold(true), nil, logger)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/search?q=matrix&mode=full&type=movie", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", w.Code)
	}
	line := output.String()
	if !strings.Contains(line, `"hot_outcome":"timeout"`) {
		t.Fatalf("expected hot_outcome=timeout in diagnostic log, got: %s", line)
	}
}
