package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	entityDefaultPageSize = 24
	entityMaxPageSize     = 50
	entityMaxPage         = 10000
	entityMaxNameRunes    = 200
)

var imdbPersonIDPattern = regexp.MustCompile(`^nm[0-9]{7,10}$`)
var errEntityNotFound = errors.New("entity not found")

type EntityPage struct {
	ID           int64                  `json:"id,omitempty"`
	Name         string                 `json:"name,omitempty"`
	PosterPath   string                 `json:"poster_path,omitempty"`
	BackdropPath string                 `json:"backdrop_path,omitempty"`
	Results      []SearchHit            `json:"results"`
	Groups       map[string][]SearchHit `json:"groups,omitempty"`
	Total        int64                  `json:"total"`
}

type EntityRepository interface {
	Filmography(context.Context, string, string, int, int) (EntityPage, error)
	Media(context.Context, string, string, string, int, int) (EntityPage, error)
	Collection(context.Context, int64, int, int) (EntityPage, error)
}

type entityResponse struct {
	ID           int64                  `json:"id,omitempty"`
	Entity       string                 `json:"entity"`
	Name         string                 `json:"name"`
	PosterPath   string                 `json:"poster_path,omitempty"`
	BackdropPath string                 `json:"backdrop_path,omitempty"`
	Results      []SearchHit            `json:"results,omitempty"`
	Items        []SearchHit            `json:"items,omitempty"`
	Groups       map[string][]SearchHit `json:"groups,omitempty"`
	Total        int64                  `json:"total"`
	Page         int                    `json:"page"`
	PageSize     int                    `json:"page_size"`
}

type entityError struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type entityHandler struct{ repo EntityRepository }

func NewEntityHandler(repo EntityRepository) http.Handler { return &entityHandler{repo: repo} }

func (h *entityHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeEntityError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if strings.HasPrefix(r.URL.Path, "/api/collection/") && r.PathValue("entity") == "" {
		rawID := r.PathValue("id")
		if !allDigits(rawID) || strings.Trim(rawID, "0") == "" {
			writeEntityError(w, http.StatusBadRequest, "invalid_collection_id", "collection id must be a positive integer")
			return
		}
		collectionID, convErr := strconv.ParseInt(rawID, 10, 64)
		if convErr != nil || collectionID <= 0 {
			writeEntityError(w, http.StatusBadRequest, "invalid_collection_id", "collection id must be a positive integer")
			return
		}
		page, pageSize, _, optErr := parseEntityOptions(r)
		if optErr != nil {
			writeEntityError(w, http.StatusBadRequest, optErr.code, optErr.message)
			return
		}
		if h.repo == nil {
			writeEntityError(w, http.StatusServiceUnavailable, "entity_backend_unavailable", "entity search backend unavailable")
			return
		}
		result, repoErr := h.repo.Collection(r.Context(), collectionID, page, pageSize)
		if repoErr != nil {
			if errors.Is(repoErr, errEntityNotFound) {
				writeEntityError(w, http.StatusNotFound, "entity_not_found", "collection id not found in catalog")
				return
			}
			writeEntityError(w, http.StatusServiceUnavailable, "entity_backend_unavailable", "entity search backend unavailable")
			return
		}
		if result.Results == nil {
			result.Results = []SearchHit{}
		}
		name := result.Name
		if name == "" {
			name = rawID
		}
		writeEntityJSON(w, http.StatusOK, entityResponse{
			ID:           collectionID,
			Entity:       "collection",
			Name:         name,
			PosterPath:   result.PosterPath,
			BackdropPath: result.BackdropPath,
			Results:      result.Results,
			Items:        result.Results,
			Total:        result.Total,
			Page:         page,
			PageSize:     pageSize,
		})
		return
	}
	page, pageSize, sort, err := parseEntityOptions(r)
	if err != nil {
		writeEntityError(w, http.StatusBadRequest, err.code, err.message)
		return
	}
	if h.repo == nil {
		writeEntityError(w, http.StatusServiceUnavailable, "entity_backend_unavailable", "entity search backend unavailable")
		return
	}
	var result EntityPage
	var entity, name string
	var repoErr error
	if strings.HasSuffix(r.URL.Path, "/filmography") {
		entity, name = "person", r.PathValue("id")
		if !imdbPersonIDPattern.MatchString(name) {
			writeEntityError(w, http.StatusBadRequest, "invalid_person_id", "person id must be an IMDb nm identifier")
			return
		}
		result, repoErr = h.repo.Filmography(r.Context(), name, sort, page, pageSize)
	} else {
		entity, name = r.PathValue("entity"), r.PathValue("name")
		if entity != "company" && entity != "network" && entity != "keyword" {
			writeEntityError(w, http.StatusNotFound, "entity_not_found", "entity endpoint not found")
			return
		}
		if !validEntityName(name) {
			writeEntityError(w, http.StatusBadRequest, "invalid_entity_name", "entity name must be valid UTF-8, non-empty, and at most 200 characters")
			return
		}
		label := name
		if entity == "keyword" {
			label = strings.ToLower(label)
		}
		result, repoErr = h.repo.Media(r.Context(), entity, label, sort, page, pageSize)
	}
	if repoErr != nil {
		if errors.Is(repoErr, errEntityNotFound) {
			writeEntityError(w, http.StatusNotFound, "entity_not_found", "person id not found in catalog")
			return
		}
		writeEntityError(w, http.StatusServiceUnavailable, "entity_backend_unavailable", "entity search backend unavailable")
		return
	}
	if result.Results == nil {
		result.Results = []SearchHit{}
	}
	writeEntityJSON(w, http.StatusOK, entityResponse{Entity: entity, Name: name, Results: result.Results, Groups: result.Groups, Total: result.Total, Page: page, PageSize: pageSize})
}

type entityOptionError struct{ code, message string }

func parseEntityOptions(r *http.Request) (int, int, string, *entityOptionError) {
	page, err := entityPositiveInt(r.URL.Query().Get("page"), 1, entityMaxPage)
	if err != nil {
		return 0, 0, "", &entityOptionError{"invalid_pagination", "page must be between 1 and 10000"}
	}
	pageSize, err := entityPositiveInt(r.URL.Query().Get("page_size"), entityDefaultPageSize, entityMaxPageSize)
	if err != nil {
		return 0, 0, "", &entityOptionError{"invalid_pagination", "page_size must be between 1 and 50"}
	}
	sort := r.URL.Query().Get("sort")
	if sort == "" {
		sort = "popular"
	}
	if sort != "popular" && sort != "year" {
		return 0, 0, "", &entityOptionError{"invalid_sort", "sort must be popular or year"}
	}
	return page, pageSize, sort, nil
}

func entityPositiveInt(value string, fallback, max int) (int, *entityOptionError) {
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 1 || parsed > max {
		return 0, &entityOptionError{"invalid_pagination", "value is out of range"}
	}
	return parsed, nil
}

func validEntityName(name string) bool {
	return utf8.ValidString(name) && strings.TrimSpace(name) != "" && utf8.RuneCountInString(name) <= entityMaxNameRunes
}

func allDigits(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func writeEntityJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeEntityError(w http.ResponseWriter, status int, code, message string) {
	var response entityError
	response.Error.Code, response.Error.Message = code, message
	writeEntityJSON(w, status, response)
}

type postgresEntityRepository struct{ pool *pgxpool.Pool }

func newPostgresEntityRepository(pool *pgxpool.Pool) *postgresEntityRepository {
	return &postgresEntityRepository{pool: pool}
}

func (p *postgresEntityRepository) Filmography(ctx context.Context, personID, sort string, page, pageSize int) (EntityPage, error) {
	var exists bool
	if err := p.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM catalog.people WHERE person_id=$1)`, personID).Scan(&exists); err != nil {
		return EntityPage{}, err
	}
	if !exists {
		return EntityPage{}, errEntityNotFound
	}
	const countQuery = `WITH credits AS (
		SELECT DISTINCT m.media_uid, CASE
			WHEN c.category IN ('actor','actress','self') THEN 'Acting'
			WHEN c.category = 'director' THEN 'Directing'
			WHEN c.category IN ('writer','writing') THEN 'Writing'
		END AS department
		FROM catalog.credits c JOIN public.media_search_catalog m ON m.imdb_id=c.imdb_id
		WHERE c.person_id=$1 AND c.category IN ('actor','actress','self','director','writer','writing')
	) SELECT count(*) FROM credits`
	var total int64
	if err := p.pool.QueryRow(ctx, countQuery, personID).Scan(&total); err != nil {
		return EntityPage{}, err
	}
	order := entitySQLOrder(sort)
	query := fmt.Sprintf(`WITH credits AS (
		SELECT DISTINCT m.media_uid, CASE
			WHEN c.category IN ('actor','actress','self') THEN 'Acting'
			WHEN c.category = 'director' THEN 'Directing'
			WHEN c.category IN ('writer','writing') THEN 'Writing'
		END AS department
		FROM catalog.credits c JOIN public.media_search_catalog m ON m.imdb_id=c.imdb_id
		WHERE c.person_id=$1 AND c.category IN ('actor','actress','self','director','writer','writing')
	)
	SELECT c.department, m.media_uid, m.media_type, m.tmdb_id, COALESCE(m.imdb_id,''), m.title,
		COALESCE(m.release_year,0), COALESCE(m.poster_path,''), COALESCE(m.genres,'{}'),
		COALESCE(m.original_language,''), COALESCE(m.imdb_rating,0), COALESCE(m.rt_score,0),
		COALESCE(m.meta_score,0), COALESCE(m.tmdb_rating,0), COALESCE(m.consensus_quality_score,0), m.search_rank_score
	FROM credits c JOIN public.media_search_catalog m USING(media_uid)
	ORDER BY %s, m.media_uid, c.department LIMIT $2 OFFSET $3`, order)
	rows, err := p.pool.Query(ctx, query, personID, pageSize, (page-1)*pageSize)
	if err != nil {
		return EntityPage{}, err
	}
	defer rows.Close()
	groups := map[string][]SearchHit{"Acting": {}, "Directing": {}, "Writing": {}}
	for rows.Next() {
		var department string
		var hit SearchHit
		if err := rows.Scan(&department, &hit.ID, &hit.MediaType, &hit.TMDBID, &hit.IMDbID, &hit.Title, &hit.ReleaseYear, &hit.PosterPath, &hit.Genres, &hit.OriginalLanguage, &hit.IMDBRating, &hit.RTScore, &hit.MetaScore, &hit.TMDBRating, &hit.ConsensusQualityScore, &hit.Score); err != nil {
			return EntityPage{}, err
		}
		hit.Kind, hit.Tier = "media", "cold"
		groups[department] = append(groups[department], hit)
	}
	if err := rows.Err(); err != nil {
		return EntityPage{}, err
	}
	return EntityPage{Groups: groups, Total: total}, nil
}

func (p *postgresEntityRepository) Media(ctx context.Context, entity, label, sort string, page, pageSize int) (EntityPage, error) {
	column, ok := entityLabelColumn(entity)
	if !ok {
		return EntityPage{}, errors.New("unsupported entity")
	}
	where := fmt.Sprintf("t.%s @> ARRAY[$1]::text[]", column)
	var total int64
	countQuery := `SELECT count(*) FROM catalog.titles t JOIN public.media_search_catalog m ON m.media_type=t.kind AND m.tmdb_id=t.tmdb_id WHERE ` + where
	if err := p.pool.QueryRow(ctx, countQuery, label).Scan(&total); err != nil {
		return EntityPage{}, err
	}
	query := fmt.Sprintf(`SELECT m.media_uid, m.media_type, m.tmdb_id, COALESCE(m.imdb_id,''), m.title,
		COALESCE(m.release_year,0), COALESCE(m.poster_path,''), COALESCE(m.genres,'{}'),
		COALESCE(m.original_language,''), COALESCE(m.imdb_rating,0), COALESCE(m.rt_score,0),
		COALESCE(m.meta_score,0), COALESCE(m.tmdb_rating,0), COALESCE(m.consensus_quality_score,0), m.search_rank_score
		FROM catalog.titles t JOIN public.media_search_catalog m ON m.media_type=t.kind AND m.tmdb_id=t.tmdb_id
		WHERE %s ORDER BY %s, m.media_uid LIMIT $2 OFFSET $3`, where, entitySQLOrder(sort))
	rows, err := p.pool.Query(ctx, query, label, pageSize, (page-1)*pageSize)
	if err != nil {
		return EntityPage{}, err
	}
	defer rows.Close()
	items := make([]SearchHit, 0, pageSize)
	for rows.Next() {
		var hit SearchHit
		if err := rows.Scan(&hit.ID, &hit.MediaType, &hit.TMDBID, &hit.IMDbID, &hit.Title, &hit.ReleaseYear, &hit.PosterPath, &hit.Genres, &hit.OriginalLanguage, &hit.IMDBRating, &hit.RTScore, &hit.MetaScore, &hit.TMDBRating, &hit.ConsensusQualityScore, &hit.Score); err != nil {
			return EntityPage{}, err
		}
		hit.Kind, hit.Tier = "media", "cold"
		items = append(items, hit)
	}
	if err := rows.Err(); err != nil {
		return EntityPage{}, err
	}
	return EntityPage{Results: items, Total: total}, nil
}

func (p *postgresEntityRepository) Collection(ctx context.Context, collectionID int64, page, pageSize int) (EntityPage, error) {
	var total int64
	var collectionName string
	err := p.pool.QueryRow(ctx, `SELECT count(*), COALESCE(max(NULLIF(collection_name, '')), '')
		FROM public.media_search_catalog
		WHERE collection_id = $1 AND is_active AND NOT is_shadow_duplicate`, collectionID).Scan(&total, &collectionName)
	if err != nil {
		return EntityPage{}, err
	}
	if total == 0 {
		return EntityPage{}, errEntityNotFound
	}
	var posterPath, backdropPath string
	var hasArt bool
	if err := p.pool.QueryRow(ctx, `SELECT to_regclass('catalog.tmdb_artwork_paths') IS NOT NULL`).Scan(&hasArt); err == nil && hasArt {
		_ = p.pool.QueryRow(ctx, `SELECT
			COALESCE((SELECT path FROM catalog.tmdb_artwork_paths WHERE entity_kind='collection' AND tmdb_id=$1 AND season_number=-1 AND episode_number=-1 AND role='poster' AND preferred=true ORDER BY observed_at DESC LIMIT 1), ''),
			COALESCE((SELECT path FROM catalog.tmdb_artwork_paths WHERE entity_kind='collection' AND tmdb_id=$1 AND season_number=-1 AND episode_number=-1 AND role='backdrop' AND preferred=true ORDER BY observed_at DESC LIMIT 1), '')`, collectionID).Scan(&posterPath, &backdropPath)
	}
	rows, err := p.pool.Query(ctx, `SELECT m.media_uid, m.media_type, m.tmdb_id, COALESCE(m.imdb_id,''), m.title,
		COALESCE(m.release_year,0), COALESCE(m.poster_path,''), COALESCE(m.backdrop_path,''), COALESCE(m.genres,'{}'),
		COALESCE(m.original_language,''), COALESCE(m.imdb_rating,0), COALESCE(m.rt_score,0),
		COALESCE(m.meta_score,0), COALESCE(m.tmdb_rating,0), COALESCE(m.consensus_quality_score,0),
		m.search_rank_score, COALESCE(m.content_class,''), COALESCE(m.tags,'{}'),
		COALESCE(m.collection_id,0), COALESCE(m.collection_name,'')
		FROM public.media_search_catalog m
		WHERE m.collection_id = $1 AND m.is_active AND NOT m.is_shadow_duplicate
		ORDER BY m.release_year ASC NULLS LAST, m.release_date ASC NULLS LAST, m.media_uid ASC
		LIMIT $2 OFFSET $3`, collectionID, pageSize, (page-1)*pageSize)
	if err != nil {
		return EntityPage{}, err
	}
	defer rows.Close()
	items := make([]SearchHit, 0, pageSize)
	for rows.Next() {
		var hit SearchHit
		if err := rows.Scan(
			&hit.ID, &hit.MediaType, &hit.TMDBID, &hit.IMDbID, &hit.Title,
			&hit.ReleaseYear, &hit.PosterPath, &hit.BackdropPath, &hit.Genres,
			&hit.OriginalLanguage, &hit.IMDBRating, &hit.RTScore,
			&hit.MetaScore, &hit.TMDBRating, &hit.ConsensusQualityScore,
			&hit.Score, &hit.ContentClass, &hit.Tags,
			&hit.CollectionID, &hit.CollectionName,
		); err != nil {
			return EntityPage{}, err
		}
		hit.Kind, hit.Tier = "media", "cold"
		items = append(items, hit)
	}
	if err := rows.Err(); err != nil {
		return EntityPage{}, err
	}
	return EntityPage{
		ID:           collectionID,
		Name:         collectionName,
		PosterPath:   posterPath,
		BackdropPath: backdropPath,
		Results:      items,
		Total:        total,
	}, nil
}

func entityLabelColumn(entity string) (string, bool) {
	switch entity {
	case "company":
		return "production_companies", true
	case "network":
		return "networks", true
	case "keyword":
		return "keywords", true
	default:
		return "", false
	}
}

func entitySQLOrder(sort string) string {
	if sort == "year" {
		return "m.release_year DESC NULLS LAST"
	}
	return "m.tmdb_popularity DESC, m.search_rank_score DESC"
}
