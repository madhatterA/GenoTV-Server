package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	searchMeiliTimeout    = 400 * time.Millisecond
	searchColdTimeout     = 400 * time.Millisecond
	searchColdTextTimeout = 1500 * time.Millisecond
	searchDefaultLimit    = 12
	searchMaxLimit        = 50
)

type SearchMode string

type SearchType string

const (
	SearchModeInstant SearchMode = "instant"
	SearchModeFull    SearchMode = "full"
	SearchTypeAll     SearchType = "all"
	SearchTypeMovie   SearchType = "movie"
	SearchTypeTV      SearchType = "tv"
	SearchTypePerson  SearchType = "person"
)

type SearchHit struct {
	ID                    string   `json:"id"`
	Kind                  string   `json:"kind,omitempty"`
	TMDBID                int64    `json:"tmdb_id,omitempty"`
	IMDbID                string   `json:"imdb_id,omitempty"`
	MediaType             string   `json:"media_type,omitempty"`
	Title                 string   `json:"title"`
	ReleaseYear           int      `json:"release_year,omitempty"`
	PosterPath            string   `json:"poster_path,omitempty"`
	Genres                []string `json:"genres,omitempty"`
	OriginalLanguage      string   `json:"original_language,omitempty"`
	IMDBRating            float64  `json:"imdb_rating,omitempty"`
	RTScore               int      `json:"rt_score,omitempty"`
	MetaScore             int      `json:"meta_score,omitempty"`
	TMDBRating            float64  `json:"tmdb_rating,omitempty"`
	ConsensusQualityScore float64  `json:"consensus_quality_score,omitempty"`
	Score                 float64  `json:"_rankingScore,omitempty"`
	Tier                  string   `json:"tier,omitempty"`
	ClickToken            string   `json:"click_token,omitempty"`
}

type SearchResponse struct {
	Media         []SearchHit `json:"media"`
	People        []SearchHit `json:"people"`
	ColdSearched  bool        `json:"cold_searched"`
	CanDeepSearch bool        `json:"can_deep_search"`
}

type MeiliQuery struct {
	Target         string
	Query          string
	Type           SearchType
	Year           int
	Limit          int
	ShowScore      bool
	ScoreThreshold float64
}

type MeiliResult struct {
	Media  []SearchHit
	People []SearchHit
}

type SearchSpec struct {
	Query string
	Year  int
	Type  SearchType
	Limit int
}

type MeiliMultiSearcher interface {
	MultiSearch(context.Context, []MeiliQuery) (MeiliResult, error)
}

type ColdSearchRepository interface {
	LookupID(context.Context, SearchID) ([]SearchHit, error)
	SearchMedia(context.Context, SearchSpec) ([]SearchHit, error)
	SearchPeople(context.Context, SearchSpec) ([]SearchHit, error)
}

type ColdSearchGate interface {
	AllowCold(clientKey string) bool
}

// NewSearchHandler creates the GET /api/search handler. Callers own route wiring.
func NewSearchHandler(meili MeiliMultiSearcher, cold ColdSearchRepository, gate ColdSearchGate, lifecycle ...*searchLifecycle) http.Handler {
	var current *searchLifecycle
	if len(lifecycle) > 0 {
		current = lifecycle[0]
	}
	return newSearchHandler(meili, cold, gate, current, nil)
}

func NewSearchHandlerWithLogger(meili MeiliMultiSearcher, cold ColdSearchRepository, gate ColdSearchGate, lifecycle *searchLifecycle, logger *slog.Logger) http.Handler {
	return newSearchHandler(meili, cold, gate, lifecycle, logger)
}

func newSearchHandler(meili MeiliMultiSearcher, cold ColdSearchRepository, gate ColdSearchGate, lifecycle *searchLifecycle, logger *slog.Logger) *searchHandler {
	return &searchHandler{meili: meili, cold: cold, gate: gate, lifecycle: lifecycle, log: logger}
}

type searchHandler struct {
	meili     MeiliMultiSearcher
	cold      ColdSearchRepository
	gate      ColdSearchGate
	lifecycle *searchLifecycle
	log       *slog.Logger
}

type searchOptions struct {
	mode        SearchMode
	typeFilter  SearchType
	includeCold bool
	limit       int
}

func (h *searchHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if r.Method != http.MethodGet {
		searchError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	query, err := ParseSearchQuery(r.URL.Query().Get("q"))
	if err != nil || query.Raw == "" {
		searchError(w, http.StatusBadRequest, "q is required and must be valid")
		return
	}
	options, err := parseSearchOptions(r)
	if err != nil {
		searchError(w, http.StatusBadRequest, err.Error())
		return
	}
	response := SearchResponse{Media: []SearchHit{}, People: []SearchHit{}, CanDeepSearch: true}
	queryID, _ := randomSearchID()
	hotCount := 0
	var topScore *float64
	tierUsed := "hot"
	coldSucceeded := false
	if query.ID.Kind != SearchIDNone {
		tierUsed = "id_shortcut"
	}
	writeSuccess := func() {
		if h.lifecycle != nil && queryID != "" {
			if tierUsed != "id_shortcut" && coldSucceeded {
				tierUsed = "cold"
			}
			for i := range response.Media {
				token, tokenErr := h.lifecycle.signer.issue(queryID, response.Media[i].ID, response.Media[i].Tier, time.Now())
				if tokenErr == nil {
					response.Media[i].ClickToken = token
				}
			}
			normalized := query.Query
			if query.ID.Kind != SearchIDNone {
				normalized = ""
			}
			event := searchTelemetry{ID: queryID, QueryNorm: normalized, Mode: options.mode, TierUsed: tierUsed,
				HotHitCount: hotCount, ResultCount: len(response.Media) + len(response.People), TopScore: topScore,
				LatencyMS: time.Since(started).Milliseconds()}
			h.lifecycle.enqueue(lifecycleEvent{telemetry: &event})
		}
		writeSearchJSON(w, http.StatusOK, response)
	}
	if query.ID.Kind != SearchIDNone {
		if !h.canSearchCold(r) {
			writeSuccess()
			return
		}
		response.ColdSearched = true
		if h.cold == nil {
			h.logFailure(queryID, "not_attempted", 0, "unavailable", 0)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), searchColdTimeout)
		coldStarted := time.Now()
		hits, err := h.cold.LookupID(ctx, query.ID)
		coldLatency := time.Since(coldStarted)
		cancel()
		if err != nil {
			h.logFailure(queryID, "not_attempted", 0, searchOutcome(err), coldLatency)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		response.Media = markTier(filterMedia(hits, options.typeFilter), "cold", "media")
		response.CanDeepSearch = false
		writeSuccess()
		return
	}

	hotStarted := time.Now()
	meiliResult, meiliErr := h.searchMeili(r.Context(), query, options)
	hotLatency := time.Since(hotStarted)
	hotOutcome := searchOutcome(meiliErr)
	if meiliErr != nil {
		if !h.canSearchCold(r) {
			coldOutcome := "rate_limited"
			if h.cold == nil || h.gate == nil {
				coldOutcome = "unavailable"
			}
			h.logFailure(queryID, hotOutcome, hotLatency, coldOutcome, 0)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		response.ColdSearched = true
		coldStarted := time.Now()
		coldErr := h.fillCold(r.Context(), query, options, &response)
		coldLatency := time.Since(coldStarted)
		if coldErr != nil {
			h.logFailure(queryID, hotOutcome, hotLatency, searchOutcome(coldErr), coldLatency)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		writeSearchJSON(w, http.StatusOK, response)
		return
	}
	response.Media = markTier(filterMedia(meiliResult.Media, options.typeFilter), "hot", "media")
	response.People = markTier(meiliResult.People, "hot", "person")
	hotCount = len(response.Media) + len(response.People)
	for _, hits := range [][]SearchHit{response.Media, response.People} {
		for _, hit := range hits {
			if topScore == nil || hit.Score > *topScore {
				score := hit.Score
				topScore = &score
			}
		}
	}

	if options.mode == SearchModeInstant && !options.includeCold {
		writeSuccess()
		return
	}
	if !shouldSearchCold(options, response) || !h.canSearchCold(r) {
		writeSuccess()
		return
	}
	response.ColdSearched = true
	coldStarted := time.Now()
	coldErr := h.fillCold(r.Context(), query, options, &response)
	coldLatency := time.Since(coldStarted)
	if coldErr != nil {
		h.logFailure(queryID, "ok", hotLatency, searchOutcome(coldErr), coldLatency)
		if len(response.Media)+len(response.People) > 0 {
			writeSuccess()
			return
		}
		searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
		return
	}
	coldSucceeded = true
	writeSuccess()
}

func searchOutcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "backend_error"
	}
}

func (h *searchHandler) logFailure(requestID, hotOutcome string, hotLatency time.Duration, coldOutcome string, coldLatency time.Duration) {
	if h.log == nil {
		return
	}
	h.log.Warn("search backend failure", "request_id", requestID,
		"hot_outcome", hotOutcome, "hot_latency_ms", hotLatency.Milliseconds(),
		"cold_outcome", coldOutcome, "cold_latency_ms", coldLatency.Milliseconds())
}

func parseSearchOptions(r *http.Request) (searchOptions, error) {
	q := r.URL.Query()
	o := searchOptions{mode: SearchModeInstant, typeFilter: SearchTypeAll, limit: searchDefaultLimit}
	if value := q.Get("mode"); value != "" {
		o.mode = SearchMode(value)
	}
	if o.mode != SearchModeInstant && o.mode != SearchModeFull {
		return o, errors.New("mode must be instant or full")
	}
	if value := q.Get("type"); value != "" {
		o.typeFilter = SearchType(value)
	}
	if o.typeFilter != SearchTypeAll && o.typeFilter != SearchTypeMovie && o.typeFilter != SearchTypeTV && o.typeFilter != SearchTypePerson {
		return o, errors.New("type must be all, movie, tv, or person")
	}
	if value := q.Get("include_cold"); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return o, errors.New("include_cold must be a boolean")
		}
		o.includeCold = parsed
	}
	if value := q.Get("limit"); value != "" {
		limit, err := strconv.Atoi(value)
		if err != nil || limit < 1 || limit > searchMaxLimit {
			return o, errors.New("limit must be between 1 and 50")
		}
		o.limit = limit
	}
	return o, nil
}

func (h *searchHandler) searchMeili(parent context.Context, parsed ParsedSearchQuery, options searchOptions) (MeiliResult, error) {
	if h.meili == nil {
		return MeiliResult{}, errors.New("meilisearch unavailable")
	}
	query := parsed.Query
	year := parsed.Year
	result, err := h.runMeili(parent, makeMeiliQueries(query, year, options))
	if err != nil || year == 0 || options.typeFilter == SearchTypePerson || len(result.Media) != 0 {
		return result, err
	}
	return h.runMeili(parent, makeMeiliQueries(parsed.Raw, 0, options))
}

func (h *searchHandler) runMeili(parent context.Context, queries []MeiliQuery) (MeiliResult, error) {
	ctx, cancel := context.WithTimeout(parent, searchMeiliTimeout)
	defer cancel()
	return h.meili.MultiSearch(ctx, queries)
}

func makeMeiliQueries(query string, year int, options searchOptions) []MeiliQuery {
	queries := make([]MeiliQuery, 0, 2)
	if options.typeFilter != SearchTypePerson {
		mediaType := options.typeFilter
		if mediaType == SearchTypeAll {
			mediaType = ""
		}
		queries = append(queries, MeiliQuery{Target: "media", Query: query, Type: mediaType, Year: year, Limit: options.limit, ShowScore: true, ScoreThreshold: .65})
	}
	if options.typeFilter == SearchTypeAll || options.typeFilter == SearchTypePerson {
		queries = append(queries, MeiliQuery{Target: "people", Query: query, Type: SearchTypePerson, Limit: 5, ShowScore: true, ScoreThreshold: .70})
	}
	return queries
}

func shouldSearchCold(options searchOptions, response SearchResponse) bool {
	return shouldSearchColdMedia(options, response) || shouldSearchColdPeople(options, response)
}

func shouldSearchColdMedia(options searchOptions, response SearchResponse) bool {
	if options.includeCold {
		return options.typeFilter != SearchTypePerson
	}
	if options.typeFilter == SearchTypePerson {
		return false
	}
	top := 0.0
	if len(response.Media) > 0 {
		top = response.Media[0].Score
	}
	return len(response.Media) == 0 || top < .78
}

func shouldSearchColdPeople(options searchOptions, response SearchResponse) bool {
	return (options.includeCold || len(response.People) < 2) &&
		(options.typeFilter == SearchTypeAll || options.typeFilter == SearchTypePerson)
}

func (h *searchHandler) canSearchCold(r *http.Request) bool {
	return h.cold != nil && h.gate != nil && h.gate.AllowCold(clientIP(r))
}

func (h *searchHandler) fillCold(parent context.Context, parsed ParsedSearchQuery, options searchOptions, response *SearchResponse) error {
	if h.cold == nil {
		return errors.New("cold search unavailable")
	}
	ctx, cancel := context.WithTimeout(parent, searchColdTextTimeout)
	defer cancel()
	lookups, lookupCtx := errgroup.WithContext(ctx)
	needMedia := shouldSearchColdMedia(options, *response)
	needPeople := shouldSearchColdPeople(options, *response)
	var coldMedia, coldPeople []SearchHit
	if needMedia {
		lookups.Go(func() error {
			spec := SearchSpec{Query: parsed.Query, Year: parsed.Year, Type: options.typeFilter, Limit: options.limit}
			hits, err := h.cold.SearchMedia(lookupCtx, spec)
			if err != nil {
				return err
			}
			if parsed.Year != 0 && len(hits) == 0 {
				spec.Query, spec.Year = parsed.Raw, 0
				hits, err = h.cold.SearchMedia(lookupCtx, spec)
			}
			coldMedia = hits
			return err
		})
	}
	if needPeople {
		lookups.Go(func() error {
			var err error
			coldPeople, err = h.cold.SearchPeople(lookupCtx, SearchSpec{Query: parsed.Query, Limit: 5, Type: SearchTypePerson})
			return err
		})
	}
	if err := lookups.Wait(); err != nil {
		return err
	}
	if needMedia {
		coldHits := markTier(filterMedia(coldMedia, options.typeFilter), "cold", "media")
		if options.includeCold {
			response.Media = mergeHotFirst(response.Media, coldHits)
		} else {
			response.Media = mergeHotFirst(coldHits, response.Media)
		}
	}
	if needPeople {
		response.People = mergeHotFirst(response.People, markTier(coldPeople, "cold", "person"))
	}
	response.CanDeepSearch = false
	return nil
}

func filterMedia(hits []SearchHit, typeFilter SearchType) []SearchHit {
	if typeFilter == SearchTypePerson {
		return []SearchHit{}
	}
	filtered := make([]SearchHit, 0, len(hits))
	for _, hit := range hits {
		if typeFilter == SearchTypeMovie || typeFilter == SearchTypeTV {
			if !strings.EqualFold(hit.MediaType, string(typeFilter)) {
				continue
			}
		}
		filtered = append(filtered, hit)
	}
	return filtered
}

func markTier(hits []SearchHit, tier, kind string) []SearchHit {
	marked := make([]SearchHit, len(hits))
	for i, hit := range hits {
		hit.Tier = tier
		if hit.Kind == "" {
			hit.Kind = kind
		}
		marked[i] = hit
	}
	return marked
}

func mergeHotFirst(hot, cold []SearchHit) []SearchHit {
	merged := make([]SearchHit, 0, len(hot)+len(cold))
	merged = append(merged, hot...)
	seen := make(map[string]struct{}, len(hot)+len(cold))
	for _, hit := range hot {
		if hit.ID != "" {
			seen[hit.ID] = struct{}{}
		}
	}
	for _, hit := range cold {
		if hit.ID != "" {
			if _, exists := seen[hit.ID]; exists {
				continue
			}
			seen[hit.ID] = struct{}{}
		}
		merged = append(merged, hit)
	}
	return merged
}

func searchError(w http.ResponseWriter, status int, message string) {
	writeSearchJSON(w, status, map[string]string{"error": message})
}

func writeSearchJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
