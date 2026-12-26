package main

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

var catalogueGenreNames = map[int]string{
	12: "adventure", 14: "fantasy", 16: "animation", 18: "drama", 27: "horror",
	28: "action", 35: "comedy", 36: "history", 37: "western", 53: "thriller",
	80: "crime", 99: "documentary", 878: "sci-fi", 9648: "mystery", 10402: "music",
	10749: "romance", 10751: "family", 10752: "war", 10765: "sci-fi",
	10759: "action & adventure", 10762: "kids", 10763: "news", 10764: "reality",
	10766: "soap", 10767: "talk", 10768: "war & politics", 10770: "tv movie",
}

// NewCatalogueDiscoverHandler adapts the supported v0.4 catalogue query and
// response shape to the first-party Discover API without discarding filters.
func NewCatalogueDiscoverHandler(discover http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		kind := r.PathValue("kind")
		if kind != "movie" && kind != "tv" {
			writeCatalogueError(w, http.StatusNotFound, "not found")
			return
		}
		values, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			writeCatalogueError(w, http.StatusBadRequest, "invalid query")
			return
		}
		query, err := translateCatalogueDiscoverQuery(kind, values)
		if err != nil {
			writeCatalogueError(w, http.StatusBadRequest, err.Error())
			return
		}
		request := httptest.NewRequest(http.MethodGet, "/api/discover?"+query.Encode(), nil).WithContext(r.Context())
		recorder := httptest.NewRecorder()
		discover.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			var upstreamErr struct {
				Error string `json:"error"`
			}
			msg := "catalogue discover unavailable"
			if json.Unmarshal(recorder.Body.Bytes(), &upstreamErr) == nil && upstreamErr.Error != "" {
				msg = upstreamErr.Error
			}
			writeCatalogueError(w, recorder.Code, msg)
			return
		}
		var response discoverResponse
		if json.Unmarshal(recorder.Body.Bytes(), &response) != nil {
			writeCatalogueError(w, http.StatusBadGateway, "invalid discover response")
			return
		}
		dates := map[int64]string(nil)
		if lookup, ok := discover.(DiscoverDateLookup); ok {
			if r.Context().Err() != nil {
				writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue dates unavailable")
				return
			}
			ids := make([]int64, 0, len(response.Results))
			for _, hit := range response.Results {
				if hit.TMDBID > 0 {
					ids = append(ids, hit.TMDBID)
				}
			}
			var err error
			dates, err = lookup.LookupDiscoverDates(r.Context(), kind, ids)
			if err != nil {
				writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue dates unavailable")
				return
			}
		}
		results := make([]map[string]any, 0, len(response.Results))
		for _, hit := range response.Results {
			row := map[string]any{"id": hit.TMDBID, "poster_path": hit.PosterPath, "genre_ids": catalogueGenreIDs(hit.Genres, kind)}
			if hit.BackdropPath != "" {
				row["backdrop_path"] = hit.BackdropPath
			}
			if hit.ContentClass != "" {
				row["content_class"] = hit.ContentClass
			}
			if len(hit.Tags) > 0 {
				row["tags"] = hit.Tags
			}
			if hit.CollectionID > 0 {
				row["collection_id"] = hit.CollectionID
			}
			if hit.CollectionName != "" {
				row["collection_name"] = hit.CollectionName
			}
			if hit.Adult {
				row["adult"] = true
			}
			if hit.Softcore {
				row["softcore"] = true
			}
			dateKey := "release_date"
			if kind == "tv" {
				dateKey = "first_air_date"
			}
			if date := dates[hit.TMDBID]; date != "" {
				row[dateKey] = date
			}
			if hit.OriginalLanguage != "" {
				row["original_language"] = hit.OriginalLanguage
			}
			if hit.TMDBRating > 0 {
				row["vote_average"] = hit.TMDBRating
			}
			if hit.TMDBVotes > 0 {
				row["vote_count"] = hit.TMDBVotes
			}
			if hit.TMDBPopularity > 0 {
				row["popularity"] = hit.TMDBPopularity
			}
			if kind == "tv" {
				row["name"] = hit.Title
			} else {
				row["title"] = hit.Title
			}
			results = append(results, row)
		}
		pages := int(math.Ceil(float64(response.Total) / float64(response.PageSize)))
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		setDiscoverCacheHeaders(w, r, query)
		body := map[string]any{"page": response.Page, "results": results, "total_pages": pages, "total_results": response.Total}
		if role, id, _ := discoverPerson(query, kind); id != 0 {
			body["person_filter"] = map[string]any{"role": role, "id": id}
		}
		_ = json.NewEncoder(w).Encode(body)
	})
}

const discoverEdgeCacheControl = "public, max-age=300, s-maxage=1800, stale-while-revalidate=3600"

func setDiscoverCacheHeaders(w http.ResponseWriter, r *http.Request, query url.Values) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Cache-Control", "no-store")
		return
	}
	if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
		w.Header().Set("Cache-Control", "no-store")
		return
	}
	if query.Get("include_adult") == "true" || query.Get("include_softcore") == "true" {
		w.Header().Set("Cache-Control", "no-store")
		return
	}
	w.Header().Set("Cache-Control", discoverEdgeCacheControl)
	if w.Header().Get("Vary") == "" {
		w.Header().Set("Vary", "Accept-Encoding")
	}
}

func translateCatalogueDiscoverQuery(kind string, input url.Values) (url.Values, error) {
	for key, values := range input {
		if len(values) != 1 {
			return nil, fmt.Errorf("duplicate %s", key)
		}
	}
	for key := range input {
		switch key {
		case "language":
			if input.Get(key) != "en-US" {
				return nil, fmt.Errorf("unsupported language")
			}
		case "include_adult", "include_softcore", "released":
			v := strings.ToLower(strings.TrimSpace(input.Get(key)))
			if v != "true" && v != "false" {
				return nil, fmt.Errorf("invalid %s", key)
			}
		case "content_class", "tag":
		case "page", "with_genres", "sort_by", "with_origin_country", "with_production_country", "primary_release_date.gte", "primary_release_date.lte", "first_air_date.gte", "first_air_date.lte", "release_date.lte", "keyword_name":
		case "with_cast", "with_crew":
		case "with_release_type", "vote_count.gte":
			// Standard TMDB discover params not backed by separate GenoMeta columns are ignored gracefully.
		default:
			return nil, fmt.Errorf("unsupported filter %s", key)
		}
	}
	query := url.Values{"type": {kind}, "page_size": {"20"}}
	role, id, err := discoverPerson(input, kind)
	if err != nil {
		return nil, err
	}
	if id != 0 {
		query.Set("with_"+role, strconv.FormatInt(id, 10))
	}
	if _, ok := input["keyword_name"]; ok {
		name := input.Get("keyword_name")
		if !validEntityName(name) {
			return nil, fmt.Errorf("invalid keyword name")
		}
		query.Set("keyword_name", strings.ToLower(strings.TrimSpace(name)))
	}
	if country := input.Get("with_origin_country"); country != "" {
		if kind != "tv" {
			return nil, fmt.Errorf("origin country is only supported for TV")
		}
		query.Set("origin_country", country)
		query.Set("include_archive", "true")
	}
	if country := input.Get("with_production_country"); country != "" {
		if kind != "movie" {
			return nil, fmt.Errorf("production country is only supported for movies")
		}
		query.Set("production_country", country)
		query.Set("include_archive", "true")
	}
	if page := input.Get("page"); page != "" {
		query.Set("page", page)
	}
	if raw := input.Get("with_genres"); raw != "" {
		ids := strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == '|' })
		for _, rawID := range ids {
			id, err := strconv.Atoi(rawID)
			name, ok := catalogueGenreNames[id]
			if err != nil || !ok || !catalogueGenreAllowed(kind, id) {
				return nil, fmt.Errorf("unsupported genre %s", rawID)
			}
			for _, part := range strings.Split(name, ",") {
				query.Add("genres", part)
			}
		}
		query.Set("genre_mode", "and")
	}
	for _, dateKey := range []string{"primary_release_date.gte", "first_air_date.gte"} {
		if value := input.Get(dateKey); value != "" {
			year, err := catalogueDiscoverYear(value)
			if err != nil || year < 1870 || year > 2039 {
				return nil, fmt.Errorf("invalid date")
			}
			query.Set("year_from", strconv.Itoa(year))
		}
	}
	for _, dateKey := range []string{"primary_release_date.lte", "first_air_date.lte", "release_date.lte"} {
		if value := input.Get(dateKey); value != "" {
			year, err := catalogueDiscoverYear(value)
			if err != nil || year < 1870 || year > 2039 {
				return nil, fmt.Errorf("invalid date")
			}
			query.Set("year_to", strconv.Itoa(year))
		}
	}
	if sort := input.Get("sort_by"); sort != "" {
		mapped := map[string]string{
			"popularity.desc":           "popular",
			"vote_average.desc":         "top_rated",
			"primary_release_date.desc": "newest",
			"first_air_date.desc":       "newest",
			"title.asc":                 "popular",
			"name.asc":                  "popular",
		}[sort]
		if mapped == "" {
			return nil, fmt.Errorf("unsupported sort %s", sort)
		}
		query.Set("sort", mapped)
	}
	if v := strings.ToLower(strings.TrimSpace(input.Get("include_adult"))); v != "" {
		query.Set("include_adult", v)
	}
	if v := strings.ToLower(strings.TrimSpace(input.Get("include_softcore"))); v != "" {
		query.Set("include_softcore", v)
	}
	if v := strings.TrimSpace(input.Get("content_class")); v != "" {
		query.Set("content_class", v)
	}
	if v := strings.ToLower(strings.TrimSpace(input.Get("released"))); v != "" {
		query.Set("released", v)
	}
	if v := strings.TrimSpace(input.Get("tag")); v != "" {
		query.Set("tag", v)
	}
	return query, nil
}

func catalogueDiscoverYear(value string) (int, error) {
	if len(value) != 10 || value[4] != '-' || value[7] != '-' {
		return 0, fmt.Errorf("invalid date")
	}
	return strconv.Atoi(value[:4])
}

func catalogueGenreIDs(genres []string, kind string) []int {
	ids := make([]int, 0, len(genres))
	for id, name := range catalogueGenreNames {
		if strings.Contains(name, ",") || !catalogueGenreAllowed(kind, id) {
			continue
		}
		for _, genre := range genres {
			matched := strings.EqualFold(genre, name)
			if kind == "movie" && id == 878 {
				matched = strings.EqualFold(genre, "Science Fiction") || strings.EqualFold(genre, "Sci-Fi")
			}
			if kind == "tv" && id == 10765 {
				matched = strings.EqualFold(genre, "Sci-Fi & Fantasy") || strings.EqualFold(genre, "Sci-Fi")
			}
			if matched {
				ids = append(ids, id)
				break
			}
		}
	}
	sort.Ints(ids)
	return ids
}

func catalogueGenreAllowed(kind string, id int) bool {
	tvOnly := map[int]bool{10759: true, 10762: true, 10763: true, 10764: true, 10765: true, 10766: true, 10767: true, 10768: true}
	movieOnly := map[int]bool{12: true, 14: true, 27: true, 28: true, 36: true, 37: true, 53: true, 878: true, 10402: true, 10752: true, 10770: true}
	if kind == "tv" {
		return !movieOnly[id]
	}
	return !tvOnly[id]
}
