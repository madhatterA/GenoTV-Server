package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"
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
	ID                       string     `json:"id"`
	Kind                     string     `json:"kind,omitempty"`
	TMDBID                   int64      `json:"tmdb_id,omitempty"`
	IMDbID                   string     `json:"imdb_id,omitempty"`
	MediaType                string     `json:"media_type,omitempty"`
	Title                    string     `json:"title"`
	ReleaseYear              int        `json:"release_year,omitempty"`
	PosterPath               string     `json:"poster_path,omitempty"`
	BackdropPath             string     `json:"backdrop_path,omitempty"`
	ProfilePath              string     `json:"profile_path,omitempty"`
	Genres                   []string   `json:"genres,omitempty"`
	Tags                     []string   `json:"tags,omitempty"`
	ContentClass             string     `json:"content_class,omitempty"`
	CollectionID             int64      `json:"collection_id,omitempty"`
	CollectionName           string     `json:"collection_name,omitempty"`
	Adult                    bool       `json:"adult,omitempty"`
	Softcore                 bool       `json:"softcore,omitempty"`
	OriginalLanguage         string     `json:"original_language,omitempty"`
	IMDBRating               float64    `json:"imdb_rating,omitempty"`
	RTScore                  int        `json:"rt_score,omitempty"`
	MetaScore                int        `json:"meta_score,omitempty"`
	TMDBRating               float64    `json:"tmdb_rating,omitempty"`
	TMDBVotes                int        `json:"tmdb_votes,omitempty"`
	TMDBPopularity           float64    `json:"tmdb_popularity,omitempty"`
	TMDBPopularityObservedAt *time.Time `json:"tmdb_popularity_observed_at,omitempty"`
	ConsensusQualityScore    float64    `json:"consensus_quality_score,omitempty"`
	Score                    float64    `json:"_rankingScore,omitempty"`
	Tier                     string     `json:"tier,omitempty"`
	ClickToken               string     `json:"click_token,omitempty"`
	OriginalTitle            string     `json:"-"`
	AltTitles                []string   `json:"-"`
	RankScore                float64    `json:"-"`
	MatchedWords             int        `json:"-"`
	MaxQueryWords            int        `json:"-"`
	TypoCount                int        `json:"-"`
	HasMatchInfo             bool       `json:"-"`
	MatchedInTitle           bool       `json:"-"`
	MatchedInAlias           bool       `json:"-"`
	AttributeRank            float64    `json:"-"`
}

type SearchResponse struct {
	Media         []SearchHit `json:"media"`
	People        []SearchHit `json:"people"`
	ColdSearched  bool        `json:"cold_searched"`
	CanDeepSearch bool        `json:"can_deep_search"`
}

type MeiliQuery struct {
	Target           string
	Query            string
	Type             SearchType
	Year             int
	Limit            int
	ShowScore        bool
	ShowScoreDetails bool
	ScoreThreshold   float64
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
	onOutcome func(tier string, zeroResults bool)
}

type searchOptions struct {
	mode            SearchMode
	typeFilter      SearchType
	includeCold     bool
	includeAdult    bool
	includeSoftcore bool
	limit           int
}

func (h *searchHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if r.Method != http.MethodGet {
		searchError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rawQ := r.URL.Query().Get("q")
	query, err := ParseSearchQuery(rawQ)
	if err != nil {
		searchError(w, http.StatusBadRequest, "q is required and must be valid")
		return
	}
	if query.Raw == "" {
		// Literally missing/blank q returns 400; non-empty input (e.g. long
		// diacritics/ZWNJ string) that normalizes to empty returns 200 OK empty hits.
		if strings.TrimSpace(rawQ) == "" {
			searchError(w, http.StatusBadRequest, "q is required and must be valid")
			return
		}
		writeSearchJSON(w, http.StatusOK, SearchResponse{Media: []SearchHit{}, People: []SearchHit{}, CanDeepSearch: false})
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
		if (!options.includeAdult || !options.includeSoftcore) && len(response.Media) > 0 {
			filtered := response.Media[:0]
			for _, hit := range response.Media {
				if hit.Adult && !options.includeAdult {
					continue
				}
				if hit.Softcore && !options.includeSoftcore {
					continue
				}
				filtered = append(filtered, hit)
			}
			response.Media = filtered
		}
		if tierUsed != "id_shortcut" && coldSucceeded {
			tierUsed = "cold"
		}
		if h.onOutcome != nil {
			zeroResults := options.mode == SearchModeFull && len(response.Media) == 0 && len(response.People) == 0
			h.onOutcome(tierUsed, zeroResults)
		}
		if h.lifecycle != nil && queryID != "" {
			for i := range response.Media {
				token, tokenErr := h.lifecycle.signer.issue(queryID, response.Media[i].ID, response.Media[i].Tier, time.Now())
				if tokenErr == nil {
					response.Media[i].ClickToken = token
				}
			}
			normalized := strings.TrimSpace(query.Query)
			if query.ID.Kind != SearchIDNone {
				normalized = ""
			}
			if normalized != "" {
				event := searchTelemetry{ID: queryID, QueryNorm: normalized, Mode: options.mode, TierUsed: tierUsed,
					HotHitCount: hotCount, ResultCount: len(response.Media) + len(response.People), TopScore: topScore,
					LatencyMS: time.Since(started).Milliseconds()}
				h.lifecycle.enqueue(lifecycleEvent{telemetry: &event})
			}
		}
		writeSearchJSON(w, http.StatusOK, response)
	}
	if query.ID.Kind != SearchIDNone {
		if r.Context().Err() != nil {
			h.logFailure(queryID, "not_attempted", 0, "canceled", 0)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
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
		if r.Context().Err() != nil {
			h.logFailure(queryID, hotOutcome, hotLatency, "canceled", 0)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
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
		coldErr, coldComplete := h.fillCold(r.Context(), query, options, &response)
		coldLatency := time.Since(coldStarted)
		if coldErr != nil && len(response.Media)+len(response.People) == 0 {
			h.logFailure(queryID, hotOutcome, hotLatency, searchOutcome(coldErr), coldLatency)
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		if coldErr != nil {
			h.logFailure(queryID, hotOutcome, hotLatency, searchOutcome(coldErr), coldLatency)
		}
		coldSucceeded = coldComplete
		writeSuccess()
		return
	}
	response.Media = rankMediaHits(query, markTier(filterMedia(meiliResult.Media, options.typeFilter), "hot", "media"), false)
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
	if r.Context().Err() != nil {
		h.logFailure(queryID, "ok", hotLatency, "canceled", 0)
		searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
		return
	}
	if !shouldSearchCold(query, options, response) || !h.canSearchCold(r) {
		writeSuccess()
		return
	}
	response.ColdSearched = true
	coldStarted := time.Now()
	coldErr, coldComplete := h.fillCold(r.Context(), query, options, &response)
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
	coldSucceeded = coldComplete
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
	if value := q.Get("include_adult"); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return o, errors.New("include_adult must be a boolean")
		}
		o.includeAdult = parsed
	}
	if value := q.Get("include_softcore"); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return o, errors.New("include_softcore must be a boolean")
		}
		o.includeSoftcore = parsed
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
		showDetails := options.mode == SearchModeFull && len(distinctiveSearchTokens(query)) >= 2
		queries = append(queries, MeiliQuery{Target: "media", Query: query, Type: mediaType, Year: year, Limit: options.limit, ShowScore: true, ShowScoreDetails: showDetails, ScoreThreshold: .65})
	}
	if options.typeFilter == SearchTypeAll || options.typeFilter == SearchTypePerson {
		queries = append(queries, MeiliQuery{Target: "people", Query: query, Type: SearchTypePerson, Limit: 5, ShowScore: true, ScoreThreshold: .70})
	}
	return queries
}

func shouldSearchCold(parsed ParsedSearchQuery, options searchOptions, response SearchResponse) bool {
	needMedia := shouldSearchColdMedia(parsed, options, response)
	return needMedia || shouldSearchColdPeople(options, response, needMedia)
}

func shouldSearchColdMedia(parsed ParsedSearchQuery, options searchOptions, response SearchResponse) bool {
	if options.includeCold {
		return options.typeFilter != SearchTypePerson
	}
	if options.typeFilter == SearchTypePerson {
		return false
	}
	if len(response.Media) == 0 {
		return true
	}
	top := response.Media[0]
	if top.Score < .78 {
		return true
	}
	if parsed.Year > 0 && !anyMediaMatchesYear(parsed.Year, response.Media) {
		return true
	}
	tokens := distinctiveSearchTokens(parsed.Query)
	if len(tokens) >= 2 && hasWeakMultiTokenHotEvidence(tokens, response.Media) {
		return true
	}
	return false
}

func anyMediaMatchesYear(year int, hits []SearchHit) bool {
	yearStr := strconv.Itoa(year)
	for _, hit := range hits {
		if hit.ReleaseYear == year {
			return true
		}
		if strings.Contains(hit.Title, yearStr) || strings.Contains(hit.OriginalTitle, yearStr) {
			return true
		}
	}
	return false
}

func hasWeakMultiTokenHotEvidence(tokens []string, hits []SearchHit) bool {
	anyScoreMeta := false
	anyStrongHit := false
	minTitleTokens := len(tokens)
	if len(tokens) >= 3 && hasShortNumeralToken(tokens) {
		minTitleTokens = len(tokens) - 1
	}
	for _, hit := range hits {
		if hit.MaxQueryWords > 0 {
			anyScoreMeta = true
		}
		allWords := hit.MaxQueryWords == 0 ||
			hit.MatchedWords >= hit.MaxQueryWords ||
			(hit.MaxQueryWords >= 3 && hit.MatchedWords == hit.MaxQueryWords-1 && hasShortNumeralToken(tokens))
		if !allWords {
			continue
		}
		if !hit.HasMatchInfo {
			anyStrongHit = true
			break
		}
		if hit.MatchedInTitle || hit.AttributeRank >= 0.45 {
			titleTokens := countMatchedTokens(tokens, []string{
				normalizeSearchPhrase(hit.Title),
				normalizeSearchPhrase(hit.OriginalTitle),
			})
			if titleTokens >= minTitleTokens {
				anyStrongHit = true
				break
			}
		} else if hit.RankScore >= 25 {
			anyStrongHit = true
			break
		}
	}
	if anyScoreMeta && !anyStrongHit {
		return true
	}
	if !anyScoreMeta && len(hits) > 0 && hits[0].HasMatchInfo && !hits[0].MatchedInTitle && (len(hits) < 3 || hits[0].RankScore < 25) {
		return true
	}
	return false
}

func hasShortNumeralToken(tokens []string) bool {
	for _, tok := range tokens {
		if len(tok) == 1 && tok[0] >= '0' && tok[0] <= '9' {
			return true
		}
		if tok == "ii" || tok == "iii" || tok == "iv" {
			return true
		}
	}
	return false
}

func shouldSearchColdPeople(options searchOptions, response SearchResponse, needColdMedia bool) bool {
	if options.typeFilter == SearchTypePerson {
		return options.includeCold || len(response.People) < 2
	}
	if options.typeFilter != SearchTypeAll {
		return false
	}
	if options.includeCold {
		return true
	}
	// Reuse adequate Hot media results for type=all queries instead of forcing a Cold people scan.
	return len(response.People) < 2 && (needColdMedia || len(response.Media) == 0)
}

func (h *searchHandler) canSearchCold(r *http.Request) bool {
	return h.cold != nil && h.gate != nil && h.gate.AllowCold(clientIP(r))
}

func (h *searchHandler) fillCold(parent context.Context, parsed ParsedSearchQuery, options searchOptions, response *SearchResponse) (error, bool) {
	if h.cold == nil {
		return errors.New("cold search unavailable"), false
	}
	if err := parent.Err(); err != nil {
		return err, false
	}
	ctx, cancel := context.WithTimeout(parent, searchColdTextTimeout)
	defer cancel()
	needMedia := shouldSearchColdMedia(parsed, options, *response)
	needPeople := shouldSearchColdPeople(options, *response, needMedia)
	var coldMedia, coldPeople []SearchHit
	var mediaErr, peopleErr error
	var wg sync.WaitGroup
	if needMedia {
		wg.Add(1)
		go func() {
			defer wg.Done()
			spec := SearchSpec{Query: parsed.Query, Year: parsed.Year, Type: options.typeFilter, Limit: options.limit}
			hits, err := h.cold.SearchMedia(ctx, spec)
			if err != nil {
				mediaErr = err
				return
			}
			if parsed.Year != 0 && len(hits) == 0 && ctx.Err() == nil {
				spec.Year = 0
				hits, err = h.cold.SearchMedia(ctx, spec)
				if err != nil {
					mediaErr = err
					return
				}
				if len(hits) == 0 && parsed.Raw != parsed.Query && ctx.Err() == nil {
					spec.Query = parsed.Raw
					hits, err = h.cold.SearchMedia(ctx, spec)
				}
			}
			coldMedia = hits
			mediaErr = err
		}()
	}
	if needPeople {
		wg.Add(1)
		go func() {
			defer wg.Done()
			coldPeople, peopleErr = h.cold.SearchPeople(ctx, SearchSpec{Query: parsed.Query, Limit: 5, Type: SearchTypePerson})
		}()
	}
	wg.Wait()
	if err := parent.Err(); err != nil {
		return err, false
	}
	if needMedia && mediaErr == nil {
		coldHits := markTier(filterMedia(coldMedia, options.typeFilter), "cold", "media")
		if options.includeCold {
			response.Media = mergeMediaHits(response.Media, coldHits)
		} else {
			response.Media = mergeMediaHits(coldHits, response.Media)
		}
		response.Media = rankMediaHits(parsed, response.Media, true)
	}
	if needPeople && peopleErr == nil {
		response.People = mergeHotFirst(response.People, markTier(coldPeople, "cold", "person"))
	}
	complete := (!needMedia || mediaErr == nil) && (!needPeople || peopleErr == nil)
	if complete {
		response.CanDeepSearch = false
		return nil, true
	}
	firstErr := mediaErr
	if firstErr == nil {
		firstErr = peopleErr
	}
	// Preserve any useful partial Cold branch results when the client is still connected.
	if (needMedia && mediaErr == nil && len(coldMedia) > 0) || (needPeople && peopleErr == nil && len(coldPeople) > 0) {
		return nil, false
	}
	return firstErr, false
}

func filterMedia(hits []SearchHit, typeFilter SearchType) []SearchHit {
	if typeFilter == SearchTypePerson {
		return []SearchHit{}
	}
	filtered := make([]SearchHit, 0, len(hits))
	seen := make(map[string]struct{}, len(hits))
	for _, hit := range hits {
		if typeFilter == SearchTypeMovie || typeFilter == SearchTypeTV {
			if !strings.EqualFold(hit.MediaType, string(typeFilter)) {
				continue
			}
		}
		key := mediaOwnerKey(hit)
		if key != "" {
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
		}
		filtered = append(filtered, hit)
	}
	return filtered
}

func mediaOwnerKey(hit SearchHit) string {
	if hit.TMDBID > 0 && hit.MediaType != "" {
		return strings.ToLower(hit.MediaType) + ":" + strconv.FormatInt(hit.TMDBID, 10)
	}
	return hit.ID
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

func mergeMediaHits(primary, secondary []SearchHit) []SearchHit {
	merged := make([]SearchHit, 0, len(primary)+len(secondary))
	indexByKey := make(map[string]int, len(primary)+len(secondary))
	appendOrMerge := func(hit SearchHit) {
		key := mediaOwnerKey(hit)
		if key != "" {
			if idx, exists := indexByKey[key]; exists {
				existing := &merged[idx]
				if existing.OriginalTitle == "" && hit.OriginalTitle != "" {
					existing.OriginalTitle = hit.OriginalTitle
				}
				if len(existing.AltTitles) == 0 && len(hit.AltTitles) > 0 {
					existing.AltTitles = hit.AltTitles
				}
				if existing.RankScore == 0 && hit.RankScore > 0 {
					existing.RankScore = hit.RankScore
				}
				if existing.MaxQueryWords == 0 && hit.MaxQueryWords > 0 {
					existing.MatchedWords = hit.MatchedWords
					existing.MaxQueryWords = hit.MaxQueryWords
					existing.TypoCount = hit.TypoCount
				}
				if !existing.HasMatchInfo && hit.HasMatchInfo {
					existing.HasMatchInfo = true
					existing.MatchedInTitle = hit.MatchedInTitle
					existing.MatchedInAlias = hit.MatchedInAlias
				}
				return
			}
			indexByKey[key] = len(merged)
		}
		merged = append(merged, hit)
	}
	for _, hit := range primary {
		appendOrMerge(hit)
	}
	for _, hit := range secondary {
		appendOrMerge(hit)
	}
	return merged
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

type rankedMediaCandidate struct {
	hit             SearchHit
	origIdx         int
	exactTitle      bool
	exactAlias      bool
	yearBucket      int
	titlePhrase     bool
	aliasPhrase     bool
	tokenMatchCount int
	fullMeiliWords  bool
	titleMatched    bool
	effectiveRank   float64
}

func rankMediaHits(parsed ParsedSearchQuery, hits []SearchHit, coldMediaRan bool) []SearchHit {
	if len(hits) <= 1 {
		return hits
	}
	normQ := normalizeSearchPhrase(parsed.Query)
	if normQ == "" {
		return hits
	}
	qTokens := distinctiveSearchTokens(parsed.Query)
	allTokens := strings.Fields(normQ)
	yearStr := ""
	if parsed.Year > 0 {
		yearStr = strconv.Itoa(parsed.Year)
	}
	scored := make([]rankedMediaCandidate, len(hits))
	for i, hit := range hits {
		cand := rankedMediaCandidate{
			hit:          hit,
			origIdx:      i,
			titleMatched: !hit.HasMatchInfo || hit.MatchedInTitle,
			fullMeiliWords: hit.MaxQueryWords > 0 &&
				hit.MatchedWords >= hit.MaxQueryWords &&
				hit.TypoCount == 0,
			effectiveRank: hit.RankScore,
		}
		if cand.effectiveRank == 0 {
			cand.effectiveRank = hit.Score
		}
		normTitle := normalizeSearchPhrase(hit.Title)
		normOrig := normalizeSearchPhrase(hit.OriginalTitle)
		if normTitle == normQ || (normOrig != "" && normOrig == normQ) {
			cand.exactTitle = true
		}
		var normCandidates []string
		if normTitle != "" {
			normCandidates = append(normCandidates, normTitle)
		}
		if normOrig != "" && normOrig != normTitle {
			normCandidates = append(normCandidates, normOrig)
		}
		for _, alias := range hit.AltTitles {
			na := normalizeSearchPhrase(alias)
			if na == "" {
				continue
			}
			if na == normQ {
				cand.exactAlias = true
			}
			normCandidates = append(normCandidates, na)
		}
		if yearStr != "" {
			if hit.ReleaseYear == parsed.Year {
				cand.yearBucket = 2
			} else if strings.Contains(normTitle, yearStr) || strings.Contains(normOrig, yearStr) {
				cand.yearBucket = 1
			}
		}
		if cand.titleMatched {
			paddedQ := " " + normQ + " "
			if (normTitle != "" && strings.Contains(" "+normTitle+" ", paddedQ)) ||
				(normOrig != "" && strings.Contains(" "+normOrig+" ", paddedQ)) {
				cand.titlePhrase = true
			}
			for _, nc := range normCandidates {
				if strings.Contains(" "+nc+" ", paddedQ) {
					cand.aliasPhrase = true
					break
				}
			}
			cand.tokenMatchCount = countMatchedTokens(qTokens, normCandidates)
			if cand.tokenMatchCount == 0 && len(allTokens) != len(qTokens) {
				cand.tokenMatchCount = countMatchedTokens(allTokens, normCandidates)
			}
		}
		scored[i] = cand
	}
	sort.SliceStable(scored, func(i, j int) bool {
		a, b := scored[i], scored[j]
		if parsed.Year > 0 && a.yearBucket != b.yearBucket {
			aRelevant := a.exactTitle || a.exactAlias || a.titlePhrase || a.aliasPhrase || a.tokenMatchCount > 0 || a.fullMeiliWords
			bRelevant := b.exactTitle || b.exactAlias || b.titlePhrase || b.aliasPhrase || b.tokenMatchCount > 0 || b.fullMeiliWords
			if aRelevant && bRelevant {
				return a.yearBucket > b.yearBucket
			}
		}
		if a.exactTitle != b.exactTitle {
			return a.exactTitle
		}
		if a.exactAlias != b.exactAlias {
			return a.exactAlias
		}
		if parsed.Year > 0 && a.yearBucket != b.yearBucket {
			return a.yearBucket > b.yearBucket
		}
		if a.titlePhrase != b.titlePhrase {
			return a.titlePhrase
		}
		if a.aliasPhrase != b.aliasPhrase {
			return a.aliasPhrase
		}
		aAllTokens := len(qTokens) > 0 && a.tokenMatchCount >= len(qTokens)
		bAllTokens := len(qTokens) > 0 && b.tokenMatchCount >= len(qTokens)
		if aAllTokens != bAllTokens {
			return aAllTokens
		}
		if a.fullMeiliWords != b.fullMeiliWords {
			return a.fullMeiliWords
		}
		if a.tokenMatchCount != b.tokenMatchCount {
			return a.tokenMatchCount > b.tokenMatchCount
		}
		if a.titleMatched != b.titleMatched {
			return a.titleMatched
		}
		if coldMediaRan {
			if a.effectiveRank != b.effectiveRank {
				return a.effectiveRank > b.effectiveRank
			}
			if a.hit.ReleaseYear != b.hit.ReleaseYear {
				return a.hit.ReleaseYear > b.hit.ReleaseYear
			}
		}
		return a.origIdx < b.origIdx
	})
	out := make([]SearchHit, len(scored))
	for i, c := range scored {
		out[i] = c.hit
	}
	return out
}

func countMatchedTokens(tokens []string, candidates []string) int {
	if len(tokens) == 0 || len(candidates) == 0 {
		return 0
	}
	best := 0
	for _, cand := range candidates {
		candTokens := strings.Fields(cand)
		candSet := make(map[string]struct{}, len(candTokens))
		for _, ct := range candTokens {
			candSet[ct] = struct{}{}
		}
		compactCand := strings.ReplaceAll(cand, " ", "")
		matched := 0
		for _, tok := range tokens {
			if _, ok := candSet[tok]; ok {
				matched++
			} else if len(tok) >= 4 && strings.Contains(compactCand, tok) {
				matched++
			}
		}
		if matched > best {
			best = matched
		}
	}
	return best
}

var searchStopwords = map[string]struct{}{
	"the": {}, "of": {}, "and": {}, "a": {}, "an": {}, "in": {}, "on": {}, "at": {}, "to": {}, "for": {},
}

func distinctiveSearchTokens(query string) []string {
	all := strings.Fields(normalizeSearchPhrase(query))
	if len(all) <= 1 {
		return all
	}
	out := make([]string, 0, len(all))
	for _, tok := range all {
		if _, stop := searchStopwords[tok]; !stop {
			out = append(out, tok)
		}
	}
	if len(out) == 0 {
		return all
	}
	return out
}

func normalizeSearchPhrase(input string) string {
	decomposed := norm.NFD.String(strings.TrimSpace(normalizePersianArabic(input)))
	var b strings.Builder
	b.Grow(len(decomposed))
	space := false
	for _, r := range decomposed {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToLower(r))
			space = false
		} else if !space && b.Len() > 0 {
			b.WriteByte(' ')
			space = true
		}
	}
	return strings.TrimSpace(b.String())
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
