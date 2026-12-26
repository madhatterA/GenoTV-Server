package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const discoverDefaultPageSize = 24
const discoverMaxPageSize = 50
const discoverMaxPage = 10000

var discoverLanguagePattern = regexp.MustCompile(`^[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{2,8})?$`)
var discoverCountryPattern = regexp.MustCompile(`^[A-Z]{2}$`)

type DiscoverQuery struct {
	PersonID                int64
	PersonRole              string
	Type                    string
	KeywordName             string
	OriginCountry           string
	ProductionCountry       string
	ProductionCountryLabels []string
	Genres                  [][]string
	GenreMode               string
	YearFrom                int
	YearTo                  int
	Decade                  int
	Language                string
	MinIMDb                 float64
	MinRT                   int
	MinMeta                 int
	Sort                    string
	Page                    int
	PageSize                int
	IncludeArchive          bool
	ContentClass            string
	Released                *bool
	IncludeAdult            bool
	IncludeSoftcore         bool
	Tag                     string
}

type DiscoverFacets struct {
	Genres           map[string]int `json:"genres,omitempty"`
	Decade           map[string]int `json:"decade,omitempty"`
	OriginalLanguage map[string]int `json:"original_language,omitempty"`
}

type DiscoverResult struct {
	Items  []SearchHit
	Total  int64
	Facets DiscoverFacets
}

type DiscoverSearcher interface {
	Discover(context.Context, DiscoverQuery) (DiscoverResult, error)
}

type DiscoverArchive interface {
	Discover(context.Context, DiscoverQuery) (DiscoverResult, error)
}

type DiscoverDateLookup interface {
	LookupDiscoverDates(context.Context, string, []int64) (map[int64]string, error)
}

type discoverResponse struct {
	Results  []SearchHit     `json:"results"`
	Total    int64           `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"page_size"`
	Source   string          `json:"source"`
	Tier     string          `json:"tier"`
	Facets   *DiscoverFacets `json:"facets,omitempty"`
}

// NewDiscoverHandler builds the shared hot/archive Discover endpoint.
func NewDiscoverHandler(meili DiscoverSearcher, archive DiscoverArchive) http.Handler {
	return &discoverHandler{meili: meili, archive: archive}
}

type discoverHandler struct {
	meili   DiscoverSearcher
	archive DiscoverArchive
}

func (h *discoverHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		searchError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		searchError(w, http.StatusBadRequest, "invalid query")
		return
	}
	query, err := parseDiscoverQuery(values)
	if err != nil {
		searchError(w, http.StatusBadRequest, err.Error())
		return
	}
	useArchive := query.PersonID != 0 || query.IncludeArchive || query.KeywordName != "" || query.Page > 5 || h.meili == nil ||
		query.OriginCountry != "" || query.ProductionCountry != "" || len(query.ProductionCountryLabels) > 0 ||
		len(query.Genres) > 0 || query.Sort == "popular" || query.Sort == "top_rated" ||
		query.ContentClass != "" || query.Released != nil || query.IncludeAdult || query.IncludeSoftcore || query.Tag != ""
	var result DiscoverResult
	source := "meili"
	if !useArchive {
		ctx, cancel := context.WithTimeout(r.Context(), searchMeiliTimeout)
		result, err = h.meili.Discover(ctx, query)
		cancel()
		useArchive = err != nil || len(result.Items) < query.PageSize
	}
	if useArchive {
		if r.Context().Err() != nil {
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		if h.archive == nil {
			searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
			return
		}
		// Archive pages can scan the full catalog for an exact total before fetching results.
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		result, err = h.archive.Discover(ctx, query)
		cancel()
		source = "postgres"
	}
	if err != nil {
		searchError(w, http.StatusServiceUnavailable, "search backend unavailable")
		return
	}
	tier := "hot"
	if source == "postgres" {
		tier = "cold"
	}
	for i := range result.Items {
		result.Items[i].Tier = tier
		result.Items[i].Kind = "media"
	}
	if result.Items == nil {
		result.Items = []SearchHit{}
	}
	var facets *DiscoverFacets
	if result.Facets.Genres != nil || result.Facets.Decade != nil || result.Facets.OriginalLanguage != nil {
		facets = &result.Facets
	}
	writeSearchJSON(w, http.StatusOK, discoverResponse{
		Results: result.Items, Total: result.Total, Page: query.Page, PageSize: query.PageSize,
		Source: source, Tier: tier, Facets: facets,
	})
}

func (h *discoverHandler) LookupDiscoverDates(ctx context.Context, kind string, ids []int64) (map[int64]string, error) {
	lookup, ok := h.archive.(DiscoverDateLookup)
	if !ok {
		return nil, errors.New("discover date lookup unavailable")
	}
	return lookup.LookupDiscoverDates(ctx, kind, ids)
}

func parseDiscoverQuery(values url.Values) (DiscoverQuery, error) {
	allowed := map[string]bool{
		"with_cast": true, "with_crew": true, "type": true, "media_type": true, "genres": true, "genre_mode": true, "year_from": true, "year_to": true,
		"decade": true, "language": true, "min_imdb": true, "min_rt": true, "min_meta": true,
		"sort": true, "page": true, "page_size": true, "include_archive": true,
		"origin_country": true, "production_country": true, "keyword_name": true,
		"content_class": true, "released": true, "include_adult": true, "include_softcore": true, "tag": true,
	}
	for key := range values {
		if !allowed[key] {
			return DiscoverQuery{}, errors.New("unsupported filter")
		}
	}
	if len(values["type"]) > 0 && len(values["media_type"]) > 0 {
		return DiscoverQuery{}, errors.New("use either type or media_type")
	}
	query := DiscoverQuery{Type: "all", GenreMode: "or", Sort: "popular", Page: 1, PageSize: discoverDefaultPageSize}
	var err error
	if _, ok := values["keyword_name"]; ok {
		value, err := discoverScalar(values, "keyword_name")
		if err != nil || !validEntityName(value) {
			return query, errors.New("keyword_name must be valid UTF-8, non-empty, and at most 200 characters")
		}
		query.KeywordName = strings.ToLower(strings.TrimSpace(value))
	}
	if value, err := discoverScalar(values, "type"); err != nil {
		return query, err
	} else if value == "" {
		value, err = discoverScalar(values, "media_type")
		if err != nil {
			return query, err
		}
		if value != "" {
			query.Type = value
		}
	} else {
		query.Type = value
	}
	if query.Type != "all" && query.Type != "movie" && query.Type != "tv" {
		return query, errors.New("type must be all, movie, or tv")
	}
	if query.OriginCountry, err = discoverScalar(values, "origin_country"); err != nil {
		return query, err
	}
	if query.ProductionCountry, err = discoverScalar(values, "production_country"); err != nil {
		return query, err
	}
	if query.OriginCountry != "" && (query.Type != "tv" || !discoverCountryPattern.MatchString(query.OriginCountry)) {
		return query, errors.New("origin_country must be a two-letter TV country code")
	}
	if query.ProductionCountry != "" {
		if query.Type != "movie" {
			return query, errors.New("production_country requires movie type")
		}
		aliases, ok := productionCountryAliases[query.ProductionCountry]
		if !ok || len(aliases) == 0 {
			return query, errors.New("unsupported production_country")
		}
		query.ProductionCountryLabels = append([]string(nil), aliases...)
	}
	if query.OriginCountry != "" && query.ProductionCountry != "" {
		return query, errors.New("use one country filter")
	}
	mode, err := discoverScalar(values, "genre_mode")
	if err != nil {
		return query, err
	}
	if mode != "" {
		query.GenreMode = strings.ToLower(mode)
	}
	if query.GenreMode != "and" && query.GenreMode != "or" {
		return query, errors.New("genre_mode must be and or or")
	}
	genreGroups, err := discoverGenres(values["genres"])
	if err != nil {
		return query, err
	}
	query.Genres = genreGroups
	if query.YearFrom, err = discoverInt(values, "year_from", 0, 1870, 2039); err != nil {
		return query, err
	}
	if query.YearTo, err = discoverInt(values, "year_to", 0, 1870, 2039); err != nil {
		return query, err
	}
	if query.YearFrom > 0 && query.YearTo > 0 && query.YearFrom > query.YearTo {
		return query, errors.New("year_from must not exceed year_to")
	}
	if query.Decade, err = discoverInt(values, "decade", 0, 1880, 2030); err != nil {
		return query, err
	}
	if query.Decade != 0 && query.Decade%10 != 0 {
		return query, errors.New("decade must be a decade start year")
	}
	if query.Decade > 0 {
		from, to := query.Decade, query.Decade+9
		if (query.YearFrom > 0 && query.YearFrom > to) || (query.YearTo > 0 && query.YearTo < from) {
			return query, errors.New("decade does not overlap year range")
		}
		if query.YearFrom == 0 || query.YearFrom < from {
			query.YearFrom = from
		}
		if query.YearTo == 0 || query.YearTo > to {
			query.YearTo = to
		}
	}
	if query.Language, err = discoverScalar(values, "language"); err != nil {
		return query, err
	}
	query.Language = strings.ToLower(query.Language)
	if query.Language != "" && (len(query.Language) > 10 || !discoverLanguagePattern.MatchString(query.Language)) {
		return query, errors.New("language is invalid")
	}
	if query.MinIMDb, err = discoverFloat(values, "min_imdb", 0, 10); err != nil {
		return query, err
	}
	if query.MinRT, err = discoverInt(values, "min_rt", 0, 0, 100); err != nil {
		return query, err
	}
	if query.MinMeta, err = discoverInt(values, "min_meta", 0, 0, 100); err != nil {
		return query, err
	}
	if value, err := discoverScalar(values, "sort"); err != nil {
		return query, err
	} else if value != "" {
		query.Sort = strings.ToLower(value)
	}
	if query.Sort != "popular" && query.Sort != "top_rated" && query.Sort != "newest" && query.Sort != "imdb" {
		return query, errors.New("sort must be popular, top_rated, newest, or imdb")
	}
	if query.Page, err = discoverInt(values, "page", 1, 1, discoverMaxPage); err != nil {
		return query, err
	}
	if query.PageSize, err = discoverInt(values, "page_size", discoverDefaultPageSize, 1, discoverMaxPageSize); err != nil {
		return query, err
	}
	if _, err = discoverScalar(values, "include_archive"); err != nil {
		return query, err
	}
	if raw := values.Get("include_archive"); raw != "" {
		query.IncludeArchive, err = strconv.ParseBool(raw)
		if err != nil {
			return query, errors.New("include_archive must be true or false")
		}
	}
	if raw, err := discoverScalar(values, "content_class"); err != nil {
		return query, err
	} else if raw != "" {
		switch raw {
		case "feature_film", "scripted_series", "miniseries", "short_film", "compilation_video", "tv_special_or_episode", "reality_talk_news":
			query.ContentClass = raw
		default:
			return query, errors.New("unsupported content_class")
		}
	}
	if raw, err := discoverScalar(values, "released"); err != nil {
		return query, err
	} else if raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return query, errors.New("released must be true or false")
		}
		query.Released = &parsed
	}
	if raw, err := discoverScalar(values, "include_adult"); err != nil {
		return query, err
	} else if raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return query, errors.New("include_adult must be true or false")
		}
		query.IncludeAdult = parsed
	}
	if raw, err := discoverScalar(values, "include_softcore"); err != nil {
		return query, err
	} else if raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return query, errors.New("include_softcore must be true or false")
		}
		query.IncludeSoftcore = parsed
	}
	if _, ok := values["tag"]; ok {
		raw, err := discoverScalar(values, "tag")
		if err != nil || !validEntityName(raw) {
			return query, errors.New("tag must be valid UTF-8, non-empty, and at most 200 characters")
		}
		query.Tag = strings.TrimSpace(raw)
	}
	if int64(query.Page-1)*int64(query.PageSize) > math.MaxInt32 {
		return query, errors.New("page offset is too large")
	}
	query.PersonRole, query.PersonID, err = discoverPerson(values, query.Type)
	return query, err
}

func discoverPerson(values url.Values, kind string) (string, int64, error) {
	for _, role := range []string{"cast", "crew"} {
		ids, ok := values["with_"+role]
		if !ok {
			continue
		}
		if kind != "movie" || len(ids) != 1 || (values.Has("with_crew") && values.Has("with_cast")) {
			return "", 0, errors.New("expected a single movie person filter")
		}
		id, err := strconv.ParseUint(ids[0], 10, 63)
		if err != nil || id == 0 {
			return "", 0, errors.New("invalid person id")
		}
		return role, int64(id), nil
	}
	return "", 0, nil
}

func discoverScalar(values url.Values, key string) (string, error) {
	items := values[key]
	if len(items) > 1 {
		return "", fmt.Errorf("%s must be provided once", key)
	}
	if len(items) == 0 {
		return "", nil
	}
	return strings.TrimSpace(items[0]), nil
}

func discoverInt(values url.Values, key string, fallback, min, max int) (int, error) {
	raw, err := discoverScalar(values, key)
	if err != nil || raw == "" {
		return fallback, err
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < min || value > max {
		return fallback, fmt.Errorf("%s must be between %d and %d", key, min, max)
	}
	return value, nil
}

func discoverFloat(values url.Values, key string, min, max float64) (float64, error) {
	raw, err := discoverScalar(values, key)
	if err != nil || raw == "" {
		return 0, err
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < min || value > max {
		return 0, fmt.Errorf("%s must be between %s and %s", key, strconv.FormatFloat(min, 'f', -1, 64), strconv.FormatFloat(max, 'f', -1, 64))
	}
	return value, nil
}

var discoverGenreAliases = map[string][]string{
	"action": {"Action"}, "adventure": {"Adventure"}, "animation": {"Animation"}, "comedy": {"Comedy"}, "crime": {"Crime"},
	"action & adventure": {"Action & Adventure"}, "kids": {"Kids"}, "news": {"News"}, "reality": {"Reality"},
	"soap": {"Soap"}, "talk": {"Talk"}, "war & politics": {"War & Politics"},
	"documentary": {"Documentary"}, "drama": {"Drama"}, "family": {"Family"}, "fantasy": {"Fantasy"}, "history": {"History"},
	"horror": {"Horror"}, "music": {"Music"}, "mystery": {"Mystery"}, "romance": {"Romance"}, "sci-fi": {"Science Fiction", "Sci-Fi & Fantasy"},
	"science fiction": {"Science Fiction", "Sci-Fi & Fantasy"}, "sci-fi & fantasy": {"Science Fiction", "Sci-Fi & Fantasy"},
	"tv movie": {"TV Movie"}, "thriller": {"Thriller"}, "war": {"War"}, "western": {"Western"},
}

func discoverGenres(values []string) ([][]string, error) {
	groups := make([][]string, 0, len(values))
	seen := map[string]bool{}
	for _, raw := range values {
		for _, part := range strings.Split(raw, ",") {
			name := strings.TrimSpace(part)
			if name == "" {
				continue
			}
			key := strings.ToLower(name)
			aliases, ok := discoverGenreAliases[key]
			if !ok {
				return nil, errors.New("unsupported genre")
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			groups = append(groups, append([]string(nil), aliases...))
		}
	}
	if len(groups) > 8 {
		return nil, errors.New("at most 8 genres may be selected")
	}
	return groups, nil
}

func buildMeiliDiscoverFilter(query DiscoverQuery) (string, error) {
	if query.KeywordName != "" {
		return "", errors.New("keyword name filter requires catalog search")
	}
	parts := make([]string, 0, 10+len(query.Genres))
	if query.Type == "movie" || query.Type == "tv" {
		parts = append(parts, `media_type = "`+query.Type+`"`)
	}
	if query.YearFrom > 0 {
		parts = append(parts, fmt.Sprintf("release_year >= %d", query.YearFrom))
	}
	if query.YearTo > 0 {
		parts = append(parts, fmt.Sprintf("release_year <= %d", query.YearTo))
	}
	if query.Language != "" {
		parts = append(parts, `original_language = "`+query.Language+`"`)
	}
	if query.MinIMDb > 0 {
		parts = append(parts, "imdb_rating >= "+strconv.FormatFloat(query.MinIMDb, 'f', -1, 64))
	}
	if query.MinRT > 0 {
		parts = append(parts, fmt.Sprintf("rt_score >= %d", query.MinRT))
	}
	if query.MinMeta > 0 {
		parts = append(parts, fmt.Sprintf("meta_score >= %d", query.MinMeta))
	}
	groups := query.Genres
	if query.GenreMode == "or" && len(groups) > 0 {
		merged := make([]string, 0)
		seen := map[string]bool{}
		for _, group := range groups {
			for _, value := range group {
				if !seen[value] {
					seen[value] = true
					merged = append(merged, value)
				}
			}
		}
		groups = [][]string{merged}
	}
	for _, group := range groups {
		if len(group) == 0 {
			return "", errors.New("genre alias group is empty")
		}
		terms := make([]string, 0, len(group))
		for _, genre := range group {
			if !isCanonicalDiscoverGenre(genre) {
				return "", errors.New("invalid canonical genre")
			}
			terms = append(terms, `genres = "`+genre+`"`)
		}
		parts = append(parts, "("+strings.Join(terms, " OR ")+")")
	}
	return strings.Join(parts, " AND "), nil
}

func isCanonicalDiscoverGenre(value string) bool {
	for _, aliases := range discoverGenreAliases {
		for _, alias := range aliases {
			if alias == value {
				return true
			}
		}
	}
	return false
}

func meiliDiscoverSort(sortBy string) []string {
	switch sortBy {
	case "top_rated":
		return []string{"tmdb_rating:desc", "tmdb_votes:desc", "search_rank_score:desc"}
	case "newest":
		return []string{"release_year:desc", "search_rank_score:desc"}
	case "imdb":
		return []string{"imdb_rating:desc", "search_rank_score:desc"}
	default:
		return []string{"tmdb_popularity:desc", "search_rank_score:desc"}
	}
}

func (c *MeiliHTTPClient) Discover(ctx context.Context, query DiscoverQuery) (DiscoverResult, error) {
	if c == nil || c.http == nil || c.baseURL == "" || strings.TrimSpace(c.apiKey) == "" {
		return DiscoverResult{}, errors.New("meilisearch unavailable")
	}
	filter, err := buildMeiliDiscoverFilter(query)
	if err != nil {
		return DiscoverResult{}, err
	}
	body := struct {
		Q      string   `json:"q"`
		Filter string   `json:"filter,omitempty"`
		Sort   []string `json:"sort"`
		Facets []string `json:"facets"`
		Limit  int      `json:"limit"`
		Offset int      `json:"offset"`
	}{Q: "", Filter: filter, Sort: meiliDiscoverSort(query.Sort), Facets: []string{"genres", "decade", "original_language"}, Limit: query.PageSize, Offset: (query.Page - 1) * query.PageSize}
	encoded, err := json.Marshal(body)
	if err != nil {
		return DiscoverResult{}, errors.New("meilisearch request could not be encoded")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/indexes/media/search", strings.NewReader(string(encoded)))
	if err != nil {
		return DiscoverResult{}, errors.New("meilisearch request could not be created")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return DiscoverResult{}, errors.New("meilisearch request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DiscoverResult{}, fmt.Errorf("meilisearch returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, meiliMaxResponseBytes+1))
	if err != nil || len(data) > meiliMaxResponseBytes {
		return DiscoverResult{}, errors.New("meilisearch response could not be read")
	}
	var decoded struct {
		Hits   []meiliHit                `json:"hits"`
		Total  int64                     `json:"estimatedTotalHits"`
		Facets map[string]map[string]int `json:"facetDistribution"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return DiscoverResult{}, errors.New("meilisearch response was invalid")
	}
	items := mapMeiliHits(decoded.Hits, false)
	return DiscoverResult{Items: items, Total: decoded.Total, Facets: DiscoverFacets{Genres: decoded.Facets["genres"], Decade: decoded.Facets["decade"], OriginalLanguage: decoded.Facets["original_language"]}}, nil
}

const maxDiscoverCountCacheEntries = 2048

type postgresDiscoverRepository struct {
	pool        *pgxpool.Pool
	workSem     chan struct{}
	revMu       sync.Mutex
	revChecked  bool
	hasRevTable bool
	countMu     sync.Mutex
	cachedRev   int64
	countCache     map[string]int64
	colsMu         sync.Mutex
	colsChecked    bool
	hasExtraCols   bool
}

func newPostgresDiscoverRepository(pool *pgxpool.Pool) *postgresDiscoverRepository {
	return newPostgresDiscoverRepositoryWithConcurrency(pool, defaultColdDBConcurrency)
}

func newPostgresDiscoverRepositoryWithConcurrency(pool *pgxpool.Pool, maxConcurrent int) *postgresDiscoverRepository {
	if maxConcurrent <= 0 {
		maxConcurrent = defaultColdDBConcurrency
	}
	return &postgresDiscoverRepository{
		pool:       pool,
		workSem:    make(chan struct{}, maxConcurrent),
		countCache: make(map[string]int64),
	}
}

func (p *postgresDiscoverRepository) detectRevisionTable(ctx context.Context) bool {
	p.revMu.Lock()
	if p.revChecked {
		has := p.hasRevTable
		p.revMu.Unlock()
		return has
	}
	p.revMu.Unlock()

	if p.pool == nil || ctx.Err() != nil {
		return false
	}
	var has bool
	if err := p.pool.QueryRow(ctx, `SELECT to_regclass('public.discover_catalog_revision') IS NOT NULL`).Scan(&has); err != nil {
		return false
	}
	p.revMu.Lock()
	p.hasRevTable = has
	p.revChecked = true
	p.revMu.Unlock()
	return has
}

func discoverCountCacheKey(from, where string, args []any) string {
	var b strings.Builder
	b.Grow(len(from) + len(where) + 32)
	b.WriteString(from)
	b.WriteByte('|')
	b.WriteString(where)
	for _, arg := range args {
		b.WriteByte('|')
		switch v := arg.(type) {
		case string:
			b.WriteByte('s')
			b.WriteString(strconv.Itoa(len(v)))
			b.WriteByte(':')
			b.WriteString(v)
		case int:
			b.WriteByte('i')
			b.WriteString(strconv.Itoa(v))
		case float64:
			b.WriteByte('f')
			b.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
		case []string:
			b.WriteByte('[')
			for i, item := range v {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(strconv.Itoa(len(item)))
				b.WriteByte(':')
				b.WriteString(item)
			}
			b.WriteByte(']')
		default:
			b.WriteString(fmt.Sprintf("%T:%v", arg, arg))
		}
	}
	return b.String()
}

func (p *postgresDiscoverRepository) resolveTotal(ctx context.Context, from, where string, args []any) (int64, error) {
	if !p.detectRevisionTable(ctx) {
		var total int64
		if err := p.pool.QueryRow(ctx, "SELECT count(*) FROM "+from+" WHERE "+where, args...).Scan(&total); err != nil {
			return 0, err
		}
		return total, nil
	}
	var rev int64
	err := p.pool.QueryRow(ctx, `SELECT rev FROM public.discover_catalog_revision WHERE id = 1`).Scan(&rev)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			var total int64
			if qerr := p.pool.QueryRow(ctx, "SELECT count(*) FROM "+from+" WHERE "+where, args...).Scan(&total); qerr != nil {
				return 0, qerr
			}
			return total, nil
		}
		return 0, err
	}
	key := discoverCountCacheKey(from, where, args)
	p.countMu.Lock()
	if p.cachedRev == rev {
		if total, ok := p.countCache[key]; ok {
			p.countMu.Unlock()
			return total, nil
		}
	}
	p.countMu.Unlock()

	var snapRev, total int64
	if err := p.pool.QueryRow(ctx, "SELECT COALESCE((SELECT rev FROM public.discover_catalog_revision WHERE id = 1), 0), count(*) FROM "+from+" WHERE "+where, args...).Scan(&snapRev, &total); err != nil {
		return 0, err
	}
	if snapRev > 0 {
		p.countMu.Lock()
		if p.cachedRev != snapRev {
			p.countCache = make(map[string]int64)
			p.cachedRev = snapRev
		} else if len(p.countCache) >= maxDiscoverCountCacheEntries {
			p.countCache = make(map[string]int64)
		}
		p.countCache[key] = total
		p.countMu.Unlock()
	}
	return total, nil
}

func (p *postgresDiscoverRepository) detectExtraCols(ctx context.Context) bool {
	p.colsMu.Lock()
	if p.colsChecked {
		has := p.hasExtraCols
		p.colsMu.Unlock()
		return has
	}
	p.colsMu.Unlock()
	if p.pool == nil || ctx.Err() != nil {
		return false
	}
	var count int
	if err := p.pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema='public' AND table_name='media_search_catalog'
		  AND column_name IN ('backdrop_path','tags','collection_id','collection_name')`).Scan(&count); err != nil {
		return false
	}
	has := count == 4
	p.colsMu.Lock()
	p.hasExtraCols = has
	p.colsChecked = true
	p.colsMu.Unlock()
	return has
}

func (p *postgresDiscoverRepository) CurrentRevision(ctx context.Context) int64 {
	if !p.detectRevisionTable(ctx) {
		return 0
	}
	var rev int64
	if err := p.pool.QueryRow(ctx, `SELECT rev FROM public.discover_catalog_revision WHERE id = 1`).Scan(&rev); err != nil {
		return 0
	}
	return rev
}

func (p *postgresDiscoverRepository) Discover(ctx context.Context, query DiscoverQuery) (DiscoverResult, error) {
	where, args, err := buildDiscoverSQLWhere(query)
	if err != nil {
		return DiscoverResult{}, err
	}
	release, err := acquireDBSlot(ctx, p.workSem)
	if err != nil {
		return DiscoverResult{}, err
	}
	defer release()
	hasTitleJoin := query.OriginCountry != "" || query.ProductionCountry != "" || len(query.ProductionCountryLabels) > 0 || query.KeywordName != ""
	from := "public.media_search_catalog m"
	if hasTitleJoin {
		from += " JOIN catalog.titles t ON t.kind=m.media_type AND t.tmdb_id=m.tmdb_id"
	}
	var total int64
	if query.PersonID != 0 {
		// Never reuse a count across credit snapshots. A known person may
		// have no titles for this role, but unknown coverage is unavailable.
		if err := p.requireCredits(ctx, query.PersonID); err != nil {
			return DiscoverResult{}, err
		}
		err = p.pool.QueryRow(ctx, "SELECT count(*) FROM "+from+" WHERE "+where, args...).Scan(&total)
	} else {
		total, err = p.resolveTotal(ctx, from, where, args)
	}
	if err != nil {
		return DiscoverResult{}, err
	}
	offset := (query.Page - 1) * query.PageSize
	if total == 0 || int64(offset) >= total {
		return DiscoverResult{Items: []SearchHit{}, Total: total}, nil
	}
	hasExtra := p.detectExtraCols(ctx)
	selectCols := `m.media_uid, m.media_type, m.tmdb_id, COALESCE(m.imdb_id,'') AS imdb_id, m.title, COALESCE(m.release_year,0) AS release_year, COALESCE(m.poster_path,'') AS poster_path, COALESCE(m.genres,'{}') AS genres, COALESCE(m.original_language,'') AS original_language, COALESCE(m.imdb_rating,0) AS imdb_rating, COALESCE(m.rt_score,0) AS rt_score, COALESCE(m.meta_score,0) AS meta_score, COALESCE(m.tmdb_rating,0) AS tmdb_rating, COALESCE(m.tmdb_votes,0) AS tmdb_votes, COALESCE(m.tmdb_popularity,0) AS tmdb_popularity, m.tmdb_popularity_observed_at, COALESCE(m.consensus_quality_score,0) AS consensus_quality_score, m.search_rank_score, COALESCE(m.content_class,'') AS content_class, m.adult, m.softcore`
	if hasExtra {
		selectCols += `, COALESCE(m.backdrop_path,'') AS backdrop_path, COALESCE(m.tags,'{}') AS tags, COALESCE(m.collection_id,0) AS collection_id, COALESCE(m.collection_name,'') AS collection_name`
	}
	orderBy := discoverSQLSort(query.Sort) + ", m.media_uid ASC"
	if query.Sort == "popular" && hasTitleJoin && total > 0 && total <= 45000 {
		// Prevent Postgres from choosing a full-table index scan on
		// idx_msc_discover_browse_popular when catalog.titles GIN filters
		// already narrow the candidate set to <=45K rows.
		orderBy = "(m.discover_score + 0::real) DESC, (m.media_uid || '') ASC"
	}
	pageArgs := append(append([]any(nil), args...), query.PageSize, offset)
	limitPos, offsetPos := len(args)+1, len(args)+2
	sql := fmt.Sprintf(`SELECT %s
		FROM %s WHERE %s ORDER BY %s LIMIT $%d OFFSET $%d`, selectCols, from, where, orderBy, limitPos, offsetPos)
	rows, err := p.pool.Query(ctx, sql, pageArgs...)
	if err != nil {
		return DiscoverResult{}, err
	}
	defer rows.Close()
	items, err := scanDiscoverHits(rows, query.PageSize, hasExtra)
	if err != nil {
		return DiscoverResult{}, err
	}
	return DiscoverResult{Items: items, Total: total}, nil
}

func scanDiscoverHits(rows pgx.Rows, capHint int, hasExtra bool) ([]SearchHit, error) {
	items := make([]SearchHit, 0, capHint)
	for rows.Next() {
		var hit SearchHit
		dest := []any{
			&hit.ID, &hit.MediaType, &hit.TMDBID, &hit.IMDbID, &hit.Title, &hit.ReleaseYear, &hit.PosterPath, &hit.Genres, &hit.OriginalLanguage, &hit.IMDBRating, &hit.RTScore, &hit.MetaScore, &hit.TMDBRating, &hit.TMDBVotes, &hit.TMDBPopularity, &hit.TMDBPopularityObservedAt, &hit.ConsensusQualityScore, &hit.Score, &hit.ContentClass, &hit.Adult, &hit.Softcore,
		}
		if hasExtra {
			dest = append(dest, &hit.BackdropPath, &hit.Tags, &hit.CollectionID, &hit.CollectionName)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		hit.Kind, hit.Tier = "media", "cold"
		items = append(items, hit)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func (p *postgresDiscoverRepository) LookupDiscoverDates(ctx context.Context, kind string, ids []int64) (map[int64]string, error) {
	dates := make(map[int64]string, len(ids))
	if len(ids) == 0 {
		return dates, nil
	}
	titleIDs := make([]int32, 0, len(ids))
	for _, id := range ids {
		if id > 0 && id <= math.MaxInt32 {
			titleIDs = append(titleIDs, int32(id))
		}
	}
	if len(titleIDs) == 0 {
		return dates, nil
	}
	rows, err := p.pool.Query(ctx, `SELECT tmdb_id, to_char(release_date, 'YYYY-MM-DD')
		FROM catalog.titles WHERE kind = $1 AND tmdb_id = ANY($2::integer[]) AND release_date IS NOT NULL`, kind, titleIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var date string
		if err := rows.Scan(&id, &date); err != nil {
			return nil, err
		}
		dates[id] = date
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return dates, nil
}

func discoverWantsNonScriptedTV(query DiscoverQuery) bool {
	if query.Type == "movie" {
		return false
	}
	for _, group := range query.Genres {
		for _, genre := range group {
			if genre == "Reality" || genre == "Talk" || genre == "News" {
				return true
			}
		}
	}
	return false
}

func buildDiscoverSQLWhere(query DiscoverQuery) (string, []any, error) {
	parts := []string{
		"m.is_active",
	}
	if !query.IncludeAdult {
		parts = append(parts, "NOT m.adult")
	}
	if !query.IncludeSoftcore {
		parts = append(parts, "NOT m.softcore")
	}
	parts = append(parts, "NOT m.is_shadow_duplicate")
	if query.PersonID == 0 {
		if query.Released != nil {
			if *query.Released {
				parts = append(parts, "m.is_released")
			} else {
				parts = append(parts, "NOT COALESCE(m.is_released, false)")
			}
		} else {
			parts = append(parts, "m.is_released")
		}
		if query.ContentClass != "" {
			// Handled with parameterized arg below.
		} else if discoverWantsNonScriptedTV(query) {
			parts = append(parts, "m.content_class IN ('feature_film', 'scripted_series', 'miniseries', 'reality_talk_news')")
		} else {
			parts = append(parts, "m.content_class IN ('feature_film', 'scripted_series', 'miniseries')")
		}
	}
	args := make([]any, 0, 14)
	add := func(clause string, value any) {
		args = append(args, value)
		parts = append(parts, fmt.Sprintf(clause, len(args)))
	}
	if query.ContentClass != "" {
		add("m.content_class = $%d", query.ContentClass)
	}
	if query.Tag != "" {
		add("m.tags @> ARRAY[$%d]::text[]", query.Tag)
	}
	if query.Type == "movie" || query.Type == "tv" {
		add("m.media_type = $%d", query.Type)
	}
	if query.PersonID != 0 {
		args = append(args, query.PersonRole, query.PersonID)
		parts = append(parts, fmt.Sprintf("EXISTS (SELECT 1 FROM catalog.person_credits pc WHERE pc.media_type=m.media_type AND pc.title_id=m.tmdb_id AND pc.role=$%d AND pc.person_id=$%d)", len(args)-1, len(args)))
	}
	if query.OriginCountry != "" {
		if query.Type == "tv" {
			add("t.kind = 'tv' AND t.origin_countries @> $%d::text[]", []string{query.OriginCountry})
		} else {
			add("t.origin_countries @> $%d::text[]", []string{query.OriginCountry})
		}
	}
	if query.ProductionCountry != "" || len(query.ProductionCountryLabels) > 0 {
		labels := query.ProductionCountryLabels
		if len(labels) == 0 {
			if aliases, ok := productionCountryAliases[query.ProductionCountry]; ok {
				labels = aliases
			} else {
				labels = []string{query.ProductionCountry}
			}
		}
		if query.Type == "movie" {
			add("t.kind = 'movie' AND t.production_countries && $%d::text[]", labels)
		} else {
			add("t.production_countries && $%d::text[]", labels)
		}
	}
	if query.KeywordName != "" {
		add("t.keywords @> ARRAY[$%d]::text[]", query.KeywordName)
	}
	if query.YearFrom > 0 {
		add("m.release_year >= $%d", query.YearFrom)
	}
	if query.YearTo > 0 {
		add("m.release_year <= $%d", query.YearTo)
	}
	if query.Language != "" {
		add("m.original_language = $%d", query.Language)
	}
	if query.MinIMDb > 0 {
		add("m.imdb_rating >= $%d", query.MinIMDb)
	}
	if query.MinRT > 0 {
		add("m.rt_score >= $%d", query.MinRT)
	}
	if query.MinMeta > 0 {
		add("m.meta_score >= $%d", query.MinMeta)
	}
	groups := query.Genres
	if query.GenreMode == "or" && len(groups) > 0 {
		merged := make([]string, 0)
		seen := map[string]bool{}
		for _, group := range groups {
			for _, genre := range group {
				if !seen[genre] {
					seen[genre] = true
					merged = append(merged, genre)
				}
			}
		}
		groups = [][]string{merged}
	}
	for _, group := range groups {
		if len(group) == 0 {
			return "", nil, errors.New("genre alias group is empty")
		}
		for _, genre := range group {
			if !isCanonicalDiscoverGenre(genre) {
				return "", nil, errors.New("invalid canonical genre")
			}
		}
		add("m.genres && $%d::text[]", group)
	}
	return strings.Join(parts, " AND "), args, nil
}

func discoverSQLSort(sortBy string) string {
	switch sortBy {
	case "top_rated":
		return "(m.tmdb_votes >= 250) DESC, m.consensus_quality_score DESC NULLS LAST, m.tmdb_votes DESC"
	case "newest":
		return "m.release_year DESC NULLS LAST, m.search_rank_score DESC"
	case "imdb":
		return "m.imdb_rating DESC NULLS LAST, m.search_rank_score DESC"
	default:
		return "m.discover_score DESC"
	}
}
