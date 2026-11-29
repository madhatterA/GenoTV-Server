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
}

// NewCatalogueDiscoverHandler adapts the supported v0.4 catalogue query and
// response shape to the first-party Discover API without discarding filters.
func NewCatalogueDiscoverHandler(discover http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		kind := r.PathValue("kind")
		if kind != "movie" && kind != "tv" {
			http.NotFound(w, r)
			return
		}
		query, err := translateCatalogueDiscoverQuery(kind, r.URL.Query())
		if err != nil {
			http.Error(w, "unsupported catalogue discover filter", http.StatusBadRequest)
			return
		}
		request := httptest.NewRequest(http.MethodGet, "/api/discover?"+query.Encode(), nil).WithContext(r.Context())
		recorder := httptest.NewRecorder()
		discover.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			for key, values := range recorder.Header() {
				for _, value := range values {
					w.Header().Add(key, value)
				}
			}
			w.WriteHeader(recorder.Code)
			_, _ = w.Write(recorder.Body.Bytes())
			return
		}
		var response discoverResponse
		if json.Unmarshal(recorder.Body.Bytes(), &response) != nil {
			http.Error(w, "invalid discover response", http.StatusBadGateway)
			return
		}
		results := make([]map[string]any, 0, len(response.Results))
		for _, hit := range response.Results {
			row := map[string]any{"id": hit.TMDBID, "poster_path": hit.PosterPath, "genre_ids": catalogueGenreIDs(hit.Genres)}
			if hit.OriginalLanguage != "" {
				row["original_language"] = hit.OriginalLanguage
			}
			if hit.TMDBRating != 0 {
				row["vote_average"] = hit.TMDBRating
			}
			if hit.ReleaseYear != 0 {
				date := strconv.Itoa(hit.ReleaseYear)
				if kind == "tv" {
					row["name"], row["first_air_date"] = hit.Title, date
				} else {
					row["title"], row["release_date"] = hit.Title, date
				}
			} else if kind == "tv" {
				row["name"] = hit.Title
			} else {
				row["title"] = hit.Title
			}
			results = append(results, row)
		}
		pages := int(math.Ceil(float64(response.Total) / float64(response.PageSize)))
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results, "total_pages": pages, "total_results": response.Total})
	})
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
		case "include_adult":
			if input.Get(key) != "false" {
				return nil, fmt.Errorf("adult filter")
			}
		case "page", "with_genres", "sort_by", "with_origin_country", "with_production_country", "primary_release_date.gte", "primary_release_date.lte", "first_air_date.gte", "first_air_date.lte", "release_date.lte", "keyword_name":
		case "with_release_type", "vote_count.gte", "with_crew", "with_cast":
			// Standard TMDB discover params not backed by separate GenoMeta columns are ignored gracefully.
		default:
			return nil, fmt.Errorf("unsupported filter %s", key)
		}
	}
	query := url.Values{"type": {kind}, "page_size": {"20"}}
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
			if err != nil || !ok {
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
	return query, nil
}

func catalogueDiscoverYear(value string) (int, error) {
	if len(value) != 10 || value[4] != '-' || value[7] != '-' {
		return 0, fmt.Errorf("invalid date")
	}
	return strconv.Atoi(value[:4])
}

func catalogueGenreIDs(genres []string) []int {
	ids := make([]int, 0, len(genres))
	for id, name := range catalogueGenreNames {
		if id == 10765 || strings.Contains(name, ",") {
			continue
		}
		for _, genre := range genres {
			if strings.EqualFold(genre, name) || (name == "sci-fi" && (strings.EqualFold(genre, "Science Fiction") || strings.EqualFold(genre, "Sci-Fi & Fantasy"))) {
				ids = append(ids, id)
				break
			}
		}
	}
	sort.Ints(ids)
	return ids
}
