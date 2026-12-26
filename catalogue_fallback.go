package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

var catalogueSeasonPath = regexp.MustCompile(`^tv/(\d+)/season/(\d+)$`)
var catalogueEpisodePath = regexp.MustCompile(`^tv/(\d+)/season/(\d+)/episode/(\d+)$`)
var catalogueTitlePath = regexp.MustCompile(`^(movie|tv)/(\d+)$`)
var catalogueGenreListPath = regexp.MustCompile(`^genre/(movie|tv)/list$`)

func (s *server) currentCatalogueIMDbRating(ctx context.Context, kind string, id int) *float64 {
	if s.pool == nil {
		return nil
	}
	var rating *float64
	err := s.pool.QueryRow(ctx, `SELECT round(m.imdb_rating::numeric,1)::double precision
		FROM catalog.titles t JOIN public.media_search_catalog m
		ON m.media_type=t.kind AND m.tmdb_id=t.tmdb_id
		AND m.media_uid=t.kind||'_'||t.tmdb_id
		AND m.imdb_id IS NOT DISTINCT FROM t.imdb_id
		WHERE t.kind=$1 AND t.tmdb_id=$2`, kind, id).Scan(&rating)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) && s.log != nil {
		s.log.Warn("catalogue IMDb rating projection lookup failed", "kind", kind, "id", id, "err", err)
	}
	return rating
}

func withCatalogueIMDbRating(gz []byte, rating *float64) ([]byte, string) {
	body := decodeBody(gunzipBytes(gz))
	if body == nil {
		sum := sha256.Sum256(gz)
		return gz, hex.EncodeToString(sum[:])
	}
	if rating == nil {
		delete(body, "imdb_rating")
	} else {
		body["imdb_rating"] = *rating
	}
	raw, err := json.Marshal(body)
	if err != nil {
		sum := sha256.Sum256(gz)
		return gz, hex.EncodeToString(sum[:])
	}
	updated := gzipBytes(raw)
	sum := sha256.Sum256(updated)
	return updated, hex.EncodeToString(sum[:])
}

// serveCatalogueDatabaseFallback serves only fields already present in the
// first-party title and IMDb episode tables. Missing TMDB-only fields stay absent.
func (s *server) serveCatalogueDatabaseFallback(w http.ResponseWriter, r *http.Request, path string) bool {
	if lang := r.URL.Query().Get("language"); lang != "" && lang != "en-US" {
		return false
	}
	if match := catalogueEpisodePath.FindStringSubmatch(path); match != nil {
		return s.serveCatalogueEpisode(w, r, match[1], match[2], match[3])
	}
	if match := catalogueSeasonPath.FindStringSubmatch(path); match != nil {
		return s.serveCatalogueSeason(w, r, match[1], match[2])
	}
	if match := catalogueGenreListPath.FindStringSubmatch(path); match != nil {
		return s.serveCatalogueGenreList(w, r, match[1])
	}
	if s.pool == nil {
		return false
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
	var tvdbID *int
	var status, typeName, tagline, homepage *string
	var releaseDate, lastAirDate, posterPath, backdropPath *string
	var genres, keywords, productionCompanies, productionCountries, spokenLanguages []string
	var networks, creators, directors, writers, castNames []string
	var originCountriesJSON []byte
	var budget, revenue *int64
	var popularity, rating *float64
	var imdbRating *float64
	var votes, runtime, seasons, episodes *int
	var inProduction, adult *bool
	err = s.pool.QueryRow(r.Context(), `SELECT COALESCE(t.title,''), COALESCE(t.original_title,''),
		COALESCE(t.original_language,''), COALESCE(t.overview,''), COALESCE(t.imdb_id,''), t.tvdb_id,
		t.release_date::text, t.last_air_date::text, COALESCE(t.genres,'{}'),
		COALESCE(t.keywords,'{}'), COALESCE(t.production_companies,'{}'),
		COALESCE(t.production_countries,'{}'), COALESCE(t.spoken_languages,'{}'),
		COALESCE(t.networks,'{}'), COALESCE(t.created_by,'{}'),
		COALESCE(t.directors,'{}'), COALESCE(t.writers,'{}'), COALESCE(t.cast_names,'{}'), t.status, t.type,
		t.tagline, t.homepage, t.budget, t.revenue, t.adult, t.in_production,
		t.number_of_episodes, t.tmdb_votes,
		COALESCE(
			m.poster_path,
			(SELECT a.path FROM catalog.tmdb_artwork_paths a
			 WHERE a.entity_kind=t.kind AND a.tmdb_id=t.tmdb_id
			   AND a.season_number=-1 AND a.episode_number=-1
			   AND a.role='poster' AND a.preferred=true
			 ORDER BY a.observed_at DESC LIMIT 1)
		),
		COALESCE(
			NULLIF(to_jsonb(m)->>'backdrop_path', ''),
			(SELECT a.path FROM catalog.tmdb_artwork_paths a
			 WHERE a.entity_kind=t.kind AND a.tmdb_id=t.tmdb_id
			   AND a.season_number=-1 AND a.episode_number=-1
			   AND a.role='backdrop' AND a.preferred=true
			 ORDER BY a.observed_at DESC LIMIT 1)
		), t.popularity, t.tmdb_rating,
		t.runtime, t.number_of_seasons, round(m.imdb_rating::numeric,1)::double precision,
		COALESCE(to_jsonb(t)->'origin_countries', '[]'::jsonb)
		FROM catalog.titles t LEFT JOIN public.media_search_catalog m
		ON m.media_type=t.kind AND m.tmdb_id=t.tmdb_id
		AND m.media_uid=t.kind||'_'||t.tmdb_id
		AND m.imdb_id IS NOT DISTINCT FROM t.imdb_id
		WHERE t.kind=$1 AND t.tmdb_id=$2`, kind, id).Scan(
		&title, &originalTitle, &language, &overview, &imdbID, &tvdbID, &releaseDate,
		&lastAirDate, &genres, &keywords, &productionCompanies, &productionCountries,
		&spokenLanguages, &networks, &creators, &directors, &writers, &castNames,
		&status, &typeName, &tagline, &homepage,
		&budget, &revenue, &adult, &inProduction, &episodes, &votes, &posterPath,
		&backdropPath, &popularity, &rating, &runtime, &seasons, &imdbRating, &originCountriesJSON,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false
		}
		if s.log != nil {
			s.log.Error("catalogue title fallback query failed", "kind", kind, "id", id, "err", err)
		}
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	body := map[string]any{
		"id": id, "original_language": language,
		"overview": overview, "genres": catalogueGenreDetails(genres, kind),
		"production_countries": productionCountryDetails(productionCountries),
	}
	if imdbRating != nil {
		body["imdb_rating"] = *imdbRating
	}
	externalIDs := map[string]any{}
	if imdbID != "" {
		externalIDs["imdb_id"] = imdbID
	}
	if kind == "tv" && tvdbID != nil {
		externalIDs["tvdb_id"] = *tvdbID
	}
	if len(externalIDs) > 0 {
		body["external_ids"] = externalIDs
	}
	if credits, ok := s.catalogueCredits(r, imdbID, directors, writers, castNames); ok {
		body["credits"] = credits
	}
	if status != nil {
		body["status"] = *status
	}
	if typeName != nil {
		body["type"] = *typeName
	}
	if tagline != nil {
		body["tagline"] = *tagline
	}
	if homepage != nil {
		body["homepage"] = *homepage
	}
	if lastAirDate != nil {
		body["last_air_date"] = *lastAirDate
	}
	if adult != nil {
		body["adult"] = *adult
	}
	if inProduction != nil {
		body["in_production"] = *inProduction
	}
	if votes != nil {
		body["vote_count"] = *votes
	}
	if budget != nil {
		body["budget"] = *budget
	}
	if revenue != nil {
		body["revenue"] = *revenue
	}
	if backdropPath != nil {
		body["backdrop_path"] = *backdropPath
	}
	body["production_companies"] = namedValues(productionCompanies)
	body["spoken_languages"] = namedValues(spokenLanguages)
	if len(keywords) != 0 {
		key := "keywords"
		if kind == "tv" {
			key = "results"
		}
		body["keywords"] = map[string]any{key: namedValues(keywords)}
	}
	if kind == "tv" {
		body["name"] = title
		body["original_name"] = originalTitle
		body["first_air_date"] = valueOrEmpty(releaseDate)
		body["networks"] = namedValues(networks)
		body["created_by"] = namedValues(creators)
		var originCountries []string
		if json.Unmarshal(originCountriesJSON, &originCountries) == nil && len(originCountries) > 0 {
			body["origin_country"] = originCountries
		}
		if runtime != nil {
			body["episode_run_time"] = []int{*runtime}
		}
		if details, ok := s.catalogueSeasonSummaries(r, imdbID); ok {
			body["seasons"] = details
			localEpisodes, localSeasons := catalogueSummaryCounts(details)
			if episodes != nil && *episodes > localEpisodes {
				localEpisodes = *episodes
			}
			if localEpisodes > 0 {
				body["number_of_episodes"] = localEpisodes
			}
			if seasons != nil && *seasons > localSeasons {
				localSeasons = *seasons
			}
			if localSeasons > 0 {
				body["number_of_seasons"] = localSeasons
			}
		} else {
			if episodes != nil && *episodes > 0 {
				body["number_of_episodes"] = *episodes
			}
			if seasons != nil && *seasons > 0 {
				body["number_of_seasons"] = *seasons
			}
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
	if kind == "movie" {
		body["original_title"] = originalTitle
	}
	filterCatalogueFallbackExtras(body, r.URL.Query().Get("append_to_response"))
	writeCatalogueFallback(w, body)
	return true
}

func filterCatalogueFallbackExtras(body map[string]any, appendToResponse string) map[string]any {
	if appendToResponse == "" || body == nil {
		return body
	}
	asked := map[string]bool{}
	for _, k := range strings.Split(appendToResponse, ",") {
		if k != "" {
			asked[k] = true
		}
	}
	for _, k := range []string{"external_ids", "credits", "keywords", "images"} {
		if !asked[k] {
			delete(body, k)
		}
	}
	return body
}

func (s *server) catalogueCredits(r *http.Request, imdbID string, directors, writers, castNames []string) (map[string]any, bool) {
	cast := make([]map[string]any, 0)
	crew := make([]map[string]any, 0)
	if imdbID != "" {
		rows, err := s.pool.Query(r.Context(), `SELECT c.category, c.job, c.characters,
		COALESCE(p.name,''), c.ordering FROM catalog.credits c
		LEFT JOIN catalog.people p ON p.person_id=c.person_id
		WHERE c.imdb_id=$1 AND p.name IS NOT NULL ORDER BY c.ordering LIMIT 200`, imdbID)
		if err != nil {
			if s.log != nil {
				s.log.Error("catalogue credits fallback query failed", "imdb_id", imdbID, "err", err)
			}
		} else {
			defer rows.Close()
			for rows.Next() {
				var category, name string
				var job *string
				var characters []string
				var order int
				if err := rows.Scan(&category, &job, &characters, &name, &order); err != nil {
					if s.log != nil {
						s.log.Error("catalogue credits fallback scan failed", "imdb_id", imdbID, "err", err)
					}
					return nil, false
				}
				if category == "actor" || category == "actress" {
					credit := map[string]any{"name": name, "order": order}
					if len(characters) != 0 {
						credit["character"] = strings.Join(characters, ", ")
					}
					cast = append(cast, credit)
				} else {
					jobName := ""
					if job != nil {
						jobName = *job
					}
					if jobName == "" {
						jobName = category
						if jobName == "" {
							jobName = "Crew"
						} else {
							jobName = strings.ToUpper(jobName[:1]) + jobName[1:]
						}
					}
					crew = append(crew, map[string]any{"name": name, "job": jobName})
				}
			}
			if err := rows.Err(); err != nil {
				if s.log != nil {
					s.log.Error("catalogue credits fallback rows failed", "imdb_id", imdbID, "err", err)
				}
				return nil, false
			}
		}
	}
	if len(cast) == 0 {
		for i, name := range castNames {
			cast = append(cast, map[string]any{"name": name, "order": i})
		}
	}
	if len(crew) == 0 {
		for _, name := range directors {
			crew = append(crew, map[string]any{"name": name, "job": "Director"})
		}
		for _, name := range writers {
			crew = append(crew, map[string]any{"name": name, "job": "Writer"})
		}
	}
	return map[string]any{"cast": cast, "crew": crew}, true
}

func catalogueGenreDetails(genres []string, kind string) []map[string]any {
	result := make([]map[string]any, 0, len(genres))
	for _, name := range genres {
		if strings.TrimSpace(name) == "" {
			continue
		}
		ids := catalogueGenreIDs([]string{name}, kind)
		if len(ids) == 0 {
			result = append(result, map[string]any{"name": name})
			continue
		}
		result = append(result, map[string]any{"id": ids[0], "name": name})
	}
	return result
}

func namedValues(values []string) []map[string]any {
	result := make([]map[string]any, 0, len(values))
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			result = append(result, map[string]any{"name": value})
		}
	}
	return result
}

func (s *server) serveCatalogueEpisode(w http.ResponseWriter, r *http.Request, rawID, rawSeason, rawEpisode string) bool {
	unavailable := func() bool {
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	if s.pool == nil {
		return unavailable()
	}
	id, err := strconv.Atoi(rawID)
	if err != nil {
		return false
	}
	season, err := strconv.Atoi(rawSeason)
	if err != nil {
		return false
	}
	episode, err := strconv.Atoi(rawEpisode)
	if err != nil {
		return false
	}
	var imdbID string
	if err := s.pool.QueryRow(r.Context(), `SELECT COALESCE(imdb_id,'') FROM catalog.titles
		WHERE kind='tv' AND tmdb_id=$1`, id).Scan(&imdbID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false
		}
		if s.log != nil {
			s.log.Error("catalogue episode title lookup failed", "id", id, "err", err)
		}
		return unavailable()
	}
	if imdbID == "" {
		return unavailable()
	}
	var name string
	var runtime *int
	if err := s.pool.QueryRow(r.Context(), `SELECT COALESCE(title,''), runtime FROM catalog.episodes
		WHERE series_imdb_id=$1 AND season=$2 AND episode=$3`, imdbID, season, episode).Scan(&name, &runtime); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false
		}
		if s.log != nil {
			s.log.Error("catalogue episode fallback query failed", "id", id, "season", season, "episode", episode, "err", err)
		}
		return unavailable()
	}
	body := map[string]any{"season_number": season, "episode_number": episode, "name": name}
	if runtime != nil {
		body["runtime"] = *runtime
	}
	if stills := s.catalogueEpisodeStills(r.Context(), id, season, []int32{int32(episode)}); stills[episode] != "" {
		body["still_path"] = stills[episode]
	}
	writeCatalogueFallback(w, body)
	return true
}

func (s *server) serveCatalogueGenreList(w http.ResponseWriter, r *http.Request, kind string) bool {
	if s.pool == nil {
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	rows, err := s.pool.Query(r.Context(), `SELECT DISTINCT unnest(genres) FROM catalog.titles
		WHERE kind=$1 AND cardinality(genres)>0 ORDER BY 1`, kind)
	if err != nil {
		if s.log != nil {
			s.log.Error("catalogue genre list query failed", "kind", kind, "err", err)
		}
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	defer rows.Close()
	genres := make([]map[string]any, 0)
	seen := make(map[int]struct{})
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
			return true
		}
		for _, id := range catalogueGenreIDs([]string{name}, kind) {
			if _, ok := seen[id]; !ok {
				genres = append(genres, map[string]any{"id": id, "name": canonicalGenreDisplayName(kind, id, name)})
				seen[id] = struct{}{}
			}
		}
	}
	if err := rows.Err(); err != nil || len(genres) == 0 {
		if err != nil && s.log != nil {
			s.log.Error("catalogue genre list rows failed", "kind", kind, "err", err)
		}
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	sort.Slice(genres, func(i, j int) bool {
		return genres[i]["id"].(int) < genres[j]["id"].(int)
	})
	writeCatalogueFallback(w, map[string]any{"genres": genres})
	return true
}

func canonicalGenreDisplayName(kind string, id int, raw string) string {
	if kind == "movie" && id == 878 {
		return "Science Fiction"
	}
	if kind == "tv" && id == 10765 {
		return "Sci-Fi & Fantasy"
	}
	return raw
}

func (s *server) catalogueSeasonSummaries(r *http.Request, seriesIMDbID string) ([]map[string]any, bool) {
	if seriesIMDbID == "" {
		return nil, false
	}
	rows, err := s.pool.Query(r.Context(), `SELECT season, count(DISTINCT episode) FROM catalog.episodes
		WHERE series_imdb_id=$1 AND season IS NOT NULL AND episode IS NOT NULL
		GROUP BY season ORDER BY season`, seriesIMDbID)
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

func catalogueSummaryCounts(seasons []map[string]any) (episodeCount, seasonCount int) {
	for _, season := range seasons {
		episodes, _ := season["episode_count"].(int)
		number, _ := season["season_number"].(int)
		episodeCount += episodes
		if number > 0 {
			seasonCount++
		}
	}
	return episodeCount, seasonCount
}

func (s *server) serveCatalogueSeason(w http.ResponseWriter, r *http.Request, rawID, rawSeason string) bool {
	unavailable := func() bool {
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	if s.pool == nil {
		return unavailable()
	}
	id, err := strconv.Atoi(rawID)
	if err != nil {
		return false
	}
	season, err := strconv.Atoi(rawSeason)
	if err != nil {
		return false
	}
	var imdbID string
	var numberOfSeasons *int
	if err := s.pool.QueryRow(r.Context(), `SELECT COALESCE(imdb_id,''), number_of_seasons FROM catalog.titles
		WHERE kind='tv' AND tmdb_id=$1`, id).Scan(&imdbID, &numberOfSeasons); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false
		}
		if s.log != nil {
			s.log.Error("catalogue season title lookup failed", "id", id, "err", err)
		}
		return unavailable()
	}
	if imdbID == "" {
		return unavailable()
	}
	rows, err := s.pool.Query(r.Context(), `SELECT episode, title, runtime FROM catalog.episodes
		WHERE series_imdb_id=$1 AND season=$2 AND episode IS NOT NULL ORDER BY episode`, imdbID, season)
	if err != nil {
		if s.log != nil {
			s.log.Error("catalogue season fallback query failed", "id", id, "season", season, "err", err)
		}
		return unavailable()
	}
	defer rows.Close()
	episodes := make([]map[string]any, 0)
	epNumbers := make([]int32, 0)
	for rows.Next() {
		var number int
		var name *string
		var runtime *int
		if err := rows.Scan(&number, &name, &runtime); err != nil {
			if s.log != nil {
				s.log.Error("catalogue season fallback scan failed", "id", id, "season", season, "err", err)
			}
			return unavailable()
		}
		if number >= 0 {
			epNumbers = append(epNumbers, int32(number))
		}
		episodes = append(episodes, catalogueEpisodeResponse(season, number, name, runtime))
	}
	if err := rows.Err(); err != nil {
		if s.log != nil {
			s.log.Error("catalogue season fallback rows failed", "id", id, "season", season, "err", err)
		}
		return unavailable()
	}
	if len(episodes) == 0 {
		if numberOfSeasons != nil && (season < 1 || season > *numberOfSeasons) {
			return false
		}
		return unavailable()
	}
	if stills := s.catalogueEpisodeStills(r.Context(), id, season, epNumbers); len(stills) > 0 {
		for _, ep := range episodes {
			if en, ok := ep["episode_number"].(int); ok {
				if path := stills[en]; path != "" {
					ep["still_path"] = path
				}
			}
		}
	}
	writeCatalogueFallback(w, map[string]any{
		"season_number": season, "name": seasonName(season), "episodes": episodes,
	})
	return true
}

func (s *server) catalogueEpisodeStills(ctx context.Context, tmdbID, season int, epNumbers []int32) map[int]string {
	if s.pool == nil || len(epNumbers) == 0 || season < 0 {
		return nil
	}
	sRows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (episode_number) episode_number,path FROM catalog.tmdb_artwork_paths
		WHERE entity_kind='episode' AND tmdb_id=$1 AND season_number=$2 AND episode_number=ANY($3::integer[]) AND role='still' AND preferred
		ORDER BY episode_number,observed_at DESC,path`, tmdbID, season, epNumbers)
	if err != nil {
		if s.log != nil {
			s.log.Error("catalogue episode stills lookup failed", "id", tmdbID, "season", season, "err", err)
		}
		return nil
	}
	defer sRows.Close()
	stills := make(map[int]string)
	for sRows.Next() {
		var en int
		var path string
		if err := sRows.Scan(&en, &path); err != nil {
			if s.log != nil {
				s.log.Error("catalogue episode stills scan failed", "id", tmdbID, "season", season, "err", err)
			}
			return stills
		}
		if path != "" {
			stills[en] = path
		}
	}
	if err := sRows.Err(); err != nil {
		if s.log != nil {
			s.log.Error("catalogue episode stills rows failed", "id", tmdbID, "season", season, "err", err)
		}
	}
	return stills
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
	w.Header().Set("Cache-Control", catalogueTitleCacheControl)
	if w.Header().Get("Vary") == "" {
		w.Header().Set("Vary", "Accept-Encoding")
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}

func writeCatalogueError(w http.ResponseWriter, status int, message string) {
	code := 11
	if status == http.StatusNotFound {
		code = 34
	} else if status == http.StatusBadRequest {
		code = 6
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": false, "status_code": code, "status_message": message,
	})
}
