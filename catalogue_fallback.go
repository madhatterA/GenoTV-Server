package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

var catalogueSeasonPath = regexp.MustCompile(`^tv/(\d+)/season/(\d+)$`)
var catalogueTitlePath = regexp.MustCompile(`^(movie|tv)/(\d+)$`)

// serveCatalogueDatabaseFallback serves only fields already present in the
// first-party title and IMDb episode tables. Missing TMDB-only fields stay absent.
func (s *server) serveCatalogueDatabaseFallback(w http.ResponseWriter, r *http.Request, path string) bool {
	if s.pool == nil {
		return false
	}
	if match := catalogueSeasonPath.FindStringSubmatch(path); match != nil {
		return s.serveCatalogueSeason(w, r, match[1], match[2])
	}
	if match := catalogueTitlePath.FindStringSubmatch(path); match != nil {
		return s.serveCatalogueTitle(w, r, match[1], match[2])
	}
	return false
}

func (s *server) serveCatalogueTitle(w http.ResponseWriter, r *http.Request, kind, rawID string) bool {
	id, err := strconv.Atoi(rawID)
	if err != nil {
		return false
	}
	var title, originalTitle, language, overview, imdbID string
	var releaseDate, posterPath *string
	var genres, productionCountries, originCountries []string
	var popularity, rating *float64
	var runtime, seasons *int
	err = s.pool.QueryRow(r.Context(), `SELECT COALESCE(t.title,''), COALESCE(t.original_title,''),
		COALESCE(t.original_language,''), COALESCE(t.overview,''), COALESCE(t.imdb_id,''),
		t.release_date::text, COALESCE(t.genres,'{}'), m.poster_path, t.popularity,
		t.tmdb_rating, t.runtime, t.number_of_seasons,
		COALESCE(t.production_countries,'{}'), COALESCE(t.origin_countries,'{}')
		FROM catalog.titles t LEFT JOIN public.media_search_catalog m
		ON m.media_type=t.kind AND m.tmdb_id=t.tmdb_id
		WHERE t.kind=$1 AND t.tmdb_id=$2`, kind, id).Scan(
		&title, &originalTitle, &language, &overview, &imdbID, &releaseDate,
		&genres, &posterPath, &popularity, &rating, &runtime, &seasons,
		&productionCountries, &originCountries,
	)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) && s.log != nil {
			s.log.Error("catalogue title fallback query failed", "kind", kind, "id", id, "err", err)
		}
		return false
	}
	body := map[string]any{
		"id": id, "original_title": originalTitle, "original_language": language,
		"overview": overview, "genres": genreNames(genres),
		"external_ids":         map[string]any{"imdb_id": imdbID},
		"production_countries": productionCountryDetails(productionCountries),
	}
	if kind == "tv" {
		body["name"] = title
		body["first_air_date"] = valueOrEmpty(releaseDate)
		body["origin_country"] = originCountries
		if runtime != nil {
			body["episode_run_time"] = []int{*runtime}
		}
		if seasons != nil {
			body["number_of_seasons"] = *seasons
		}
		if details, ok := s.catalogueSeasonSummaries(r, imdbID); ok {
			body["seasons"] = details
		}
	} else {
		body["title"] = title
		body["release_date"] = valueOrEmpty(releaseDate)
		if runtime != nil {
			body["runtime"] = *runtime
		}
	}
	if posterPath != nil {
		body["poster_path"] = *posterPath
	}
	if popularity != nil {
		body["popularity"] = *popularity
	}
	if rating != nil {
		body["vote_average"] = *rating
	}
	writeCatalogueFallback(w, body)
	return true
}

func (s *server) catalogueSeasonSummaries(r *http.Request, seriesIMDbID string) ([]map[string]any, bool) {
	if seriesIMDbID == "" {
		return nil, false
	}
	rows, err := s.pool.Query(r.Context(), `SELECT season, count(*) FROM catalog.episodes
		WHERE series_imdb_id=$1 AND season IS NOT NULL GROUP BY season ORDER BY season`, seriesIMDbID)
	if err != nil {
		if s.log != nil {
			s.log.Error("catalogue season summary query failed", "series_imdb_id", seriesIMDbID, "err", err)
		}
		return nil, false
	}
	defer rows.Close()
	result := make([]map[string]any, 0)
	for rows.Next() {
		var number, count int
		if err := rows.Scan(&number, &count); err != nil {
			if s.log != nil {
				s.log.Error("catalogue season summary scan failed", "series_imdb_id", seriesIMDbID, "err", err)
			}
			return nil, false
		}
		result = append(result, map[string]any{
			"season_number": number, "name": seasonName(number), "episode_count": count,
		})
	}
	if err := rows.Err(); err != nil {
		if s.log != nil {
			s.log.Error("catalogue season summary rows failed", "series_imdb_id", seriesIMDbID, "err", err)
		}
		return nil, false
	}
	return result, true
}

func (s *server) serveCatalogueSeason(w http.ResponseWriter, r *http.Request, rawID, rawSeason string) bool {
	id, err := strconv.Atoi(rawID)
	if err != nil {
		return false
	}
	season, err := strconv.Atoi(rawSeason)
	if err != nil {
		return false
	}
	var imdbID string
	if err := s.pool.QueryRow(r.Context(), `SELECT COALESCE(imdb_id,'') FROM catalog.titles
		WHERE kind='tv' AND tmdb_id=$1`, id).Scan(&imdbID); err != nil {
		if !errors.Is(err, pgx.ErrNoRows) && s.log != nil {
			s.log.Error("catalogue season title lookup failed", "id", id, "err", err)
		}
		return false
	}
	if imdbID == "" {
		return false
	}
	rows, err := s.pool.Query(r.Context(), `SELECT episode, title, runtime FROM catalog.episodes
		WHERE series_imdb_id=$1 AND season=$2 AND episode IS NOT NULL ORDER BY episode`, imdbID, season)
	if err != nil {
		if s.log != nil {
			s.log.Error("catalogue season fallback query failed", "id", id, "season", season, "err", err)
		}
		return false
	}
	defer rows.Close()
	episodes := make([]map[string]any, 0)
	for rows.Next() {
		var number int
		var name *string
		var runtime *int
		if err := rows.Scan(&number, &name, &runtime); err != nil {
			if s.log != nil {
				s.log.Error("catalogue season fallback scan failed", "id", id, "season", season, "err", err)
			}
			return false
		}
		episodes = append(episodes, catalogueEpisodeResponse(season, number, name, runtime))
	}
	if err := rows.Err(); err != nil {
		if s.log != nil {
			s.log.Error("catalogue season fallback rows failed", "id", id, "season", season, "err", err)
		}
		return false
	}
	if len(episodes) == 0 {
		return false
	}
	writeCatalogueFallback(w, map[string]any{
		"season_number": season, "name": seasonName(season), "episodes": episodes,
	})
	return true
}

func catalogueEpisodeResponse(season, number int, name *string, runtime *int) map[string]any {
	episode := map[string]any{
		"season_number": season, "episode_number": number, "name": valueOrEmpty(name),
	}
	if runtime != nil {
		episode["runtime"] = *runtime
	}
	return episode
}

func genreNames(genres []string) []map[string]any {
	result := make([]map[string]any, 0, len(genres))
	for _, name := range genres {
		if strings.TrimSpace(name) != "" {
			result = append(result, map[string]any{"name": name})
		}
	}
	return result
}

func seasonName(number int) string {
	if number == 0 {
		return "Specials"
	}
	return "Season " + strconv.Itoa(number)
}

func valueOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func writeCatalogueFallback(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}
