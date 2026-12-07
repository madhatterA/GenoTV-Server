package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// postgresSearchRepository serves the Phase 1 cold catalog.
type postgresSearchRepository struct{ pool *pgxpool.Pool }

func newPostgresSearchRepository(pool *pgxpool.Pool) *postgresSearchRepository {
	return &postgresSearchRepository{pool: pool}
}

func (p *postgresSearchRepository) LookupID(ctx context.Context, id SearchID) ([]SearchHit, error) {
	rows, err := p.pool.Query(ctx, `SELECT media_uid, media_type, tmdb_id, imdb_id, title, release_year, poster_path, search_rank_score, round(imdb_rating::numeric,1)::double precision
		FROM public.media_search_catalog
		WHERE ($1 = 'imdb' AND imdb_id = $2) OR ($1 = 'tmdb' AND tmdb_id = $3)
		ORDER BY media_type, media_uid LIMIT 2`, string(id.Kind), id.IMDb, id.TMDB)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaHits(rows)
}

func (p *postgresSearchRepository) SearchMedia(ctx context.Context, spec SearchSpec) ([]SearchHit, error) {
	query := strings.TrimSpace(spec.Query)
	if query == "" {
		return []SearchHit{}, nil
	}
	if len([]rune(query)) > maxSearchQueryRunes {
		return nil, fmt.Errorf("search query exceeds %d characters", maxSearchQueryRunes)
	}
	typ := ""
	if spec.Type == SearchTypeMovie || spec.Type == SearchTypeTV {
		typ = string(spec.Type)
	}
	var year any
	if spec.Year > 0 {
		year = spec.Year
	}
	rows, err := p.pool.Query(ctx, `SELECT c.media_uid, c.media_type, c.tmdb_id, c.imdb_id, c.title, c.release_year, c.poster_path, c.search_rank_score, round(m.imdb_rating::numeric,1)::double precision
		FROM public.search_media_catalog_typed($1, $2, $3, $4) c
		JOIN public.media_search_catalog m USING (media_uid)`, query, year, nullableSearchType(typ), boundedSearchLimit(spec.Limit, searchDefaultLimit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaHits(rows)
}

func (p *postgresSearchRepository) SearchPeople(ctx context.Context, spec SearchSpec) ([]SearchHit, error) {
	query := strings.TrimSpace(spec.Query)
	if query == "" {
		return []SearchHit{}, nil
	}
	if len([]rune(query)) > maxSearchQueryRunes {
		return nil, fmt.Errorf("search query exceeds %d characters", maxSearchQueryRunes)
	}
	rows, err := p.pool.Query(ctx, `SELECT person_id, name FROM public.search_people_catalog($1, $2)`, query, boundedSearchLimit(spec.Limit, 5))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	hits := make([]SearchHit, 0, boundedSearchLimit(spec.Limit, 5))
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		hits = append(hits, SearchHit{ID: id, Kind: "person", IMDbID: id, Title: name, Score: 0.7, Tier: "cold"})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

func nullableSearchType(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func boundedSearchLimit(value, fallback int) int {
	if value < 1 {
		return fallback
	}
	if value > searchMaxLimit {
		return searchMaxLimit
	}
	return value
}

type mediaSearchRows interface {
	Next() bool
	Scan(...any) error
	Err() error
}

func scanMediaHits(rows mediaSearchRows) ([]SearchHit, error) {
	hits := make([]SearchHit, 0)
	for rows.Next() {
		var hit SearchHit
		var imdbID, posterPath *string
		var releaseYear *int
		var imdbRating *float64
		if err := rows.Scan(&hit.ID, &hit.MediaType, &hit.TMDBID, &imdbID, &hit.Title, &releaseYear, &posterPath, &hit.Score, &imdbRating); err != nil {
			return nil, err
		}
		if imdbID != nil {
			hit.IMDbID = *imdbID
		}
		if posterPath != nil {
			hit.PosterPath = *posterPath
		}
		if releaseYear != nil {
			hit.ReleaseYear = *releaseYear
		}
		if imdbRating != nil {
			hit.IMDBRating = *imdbRating
		}
		hit.Kind = "media"
		hit.Tier = "cold"
		hits = append(hits, hit)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}
