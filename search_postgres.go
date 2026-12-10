package main

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

const defaultColdDBConcurrency = 6

// postgresSearchRepository serves the Phase 1 cold catalog.
type postgresSearchRepository struct {
	pool         *pgxpool.Pool
	aliasMu      sync.Mutex
	aliasChecked bool
	hasAliasCols bool
	hasFormerCol bool
	coldSem      chan struct{}
}

func newPostgresSearchRepository(pool *pgxpool.Pool) *postgresSearchRepository {
	return newPostgresSearchRepositoryWithConcurrency(pool, defaultColdDBConcurrency)
}

func newPostgresSearchRepositoryWithConcurrency(pool *pgxpool.Pool, maxConcurrent int) *postgresSearchRepository {
	if maxConcurrent <= 0 {
		maxConcurrent = defaultColdDBConcurrency
	}
	return &postgresSearchRepository{
		pool:    pool,
		coldSem: make(chan struct{}, maxConcurrent),
	}
}

func acquireDBSlot(ctx context.Context, sem chan struct{}) (func(), error) {
	if sem == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *postgresSearchRepository) detectAliasColumns(ctx context.Context) (bool, bool) {
	p.aliasMu.Lock()
	if p.aliasChecked {
		hasOrigAlt, hasFormer := p.hasAliasCols, p.hasFormerCol
		p.aliasMu.Unlock()
		return hasOrigAlt, hasFormer
	}
	p.aliasMu.Unlock()

	if p.pool == nil || ctx.Err() != nil {
		return false, false
	}
	var hasOrig, hasAlt, hasFormer bool
	err := p.pool.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='original_title'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='alt_titles'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='former_titles')`).Scan(&hasOrig, &hasAlt, &hasFormer)
	if err != nil {
		return false, false
	}
	p.aliasMu.Lock()
	p.hasAliasCols = hasOrig && hasAlt
	p.hasFormerCol = hasFormer
	p.aliasChecked = true
	p.aliasMu.Unlock()
	return hasOrig && hasAlt, hasFormer
}

func (p *postgresSearchRepository) LookupID(ctx context.Context, id SearchID) ([]SearchHit, error) {
	hasAliases, hasFormer := p.detectAliasColumns(ctx)
	if !hasAliases {
		rows, err := p.pool.Query(ctx, `SELECT media_uid, media_type, tmdb_id, imdb_id, title, release_year, poster_path, search_rank_score,
			round(imdb_rating::numeric,1)::double precision, COALESCE(genres, '{}'), COALESCE(original_language, ''),
			rt_score, meta_score, round(tmdb_rating::numeric,3)::double precision, round(consensus_quality_score::numeric,3)::double precision
			FROM public.media_search_catalog
			WHERE ($1 = 'imdb' AND imdb_id = $2) OR ($1 = 'tmdb' AND tmdb_id = $3 AND ($4 = '' OR media_type = $4))
			ORDER BY media_type, media_uid LIMIT 2`, string(id.Kind), id.IMDb, id.TMDB, id.MediaType)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanMediaHits(rows)
	}
	aliasExpr := `COALESCE(alt_titles, '{}')`
	if hasFormer {
		aliasExpr = `COALESCE(alt_titles, '{}') || COALESCE(former_titles, '{}')`
	}
	rows, err := p.pool.Query(ctx, `SELECT media_uid, media_type, tmdb_id, imdb_id, title, release_year, poster_path, search_rank_score,
		round(imdb_rating::numeric,1)::double precision, COALESCE(genres, '{}'), COALESCE(original_language, ''),
		rt_score, meta_score, round(tmdb_rating::numeric,3)::double precision, round(consensus_quality_score::numeric,3)::double precision,
		COALESCE(original_title, ''), `+aliasExpr+`
		FROM public.media_search_catalog
		WHERE ($1 = 'imdb' AND imdb_id = $2) OR ($1 = 'tmdb' AND tmdb_id = $3 AND ($4 = '' OR media_type = $4))
		ORDER BY media_type, media_uid LIMIT 2`, string(id.Kind), id.IMDb, id.TMDB, id.MediaType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaHitsWithAliases(rows)
}

func (p *postgresSearchRepository) SearchMedia(ctx context.Context, spec SearchSpec) ([]SearchHit, error) {
	query := strings.TrimSpace(spec.Query)
	if query == "" {
		return []SearchHit{}, nil
	}
	if len([]rune(query)) > maxSearchQueryRunes {
		return nil, fmt.Errorf("search query exceeds %d characters", maxSearchQueryRunes)
	}
	release, err := acquireDBSlot(ctx, p.coldSem)
	if err != nil {
		return nil, err
	}
	defer release()
	typ := ""
	if spec.Type == SearchTypeMovie || spec.Type == SearchTypeTV {
		typ = string(spec.Type)
	}
	var year any
	if spec.Year > 0 {
		year = spec.Year
	}
	hasAliases, hasFormer := p.detectAliasColumns(ctx)
	if !hasAliases {
		rows, err := p.pool.Query(ctx, `SELECT c.media_uid, c.media_type, c.tmdb_id, c.imdb_id, c.title, c.release_year, c.poster_path, c.search_rank_score,
			round(m.imdb_rating::numeric,1)::double precision, COALESCE(m.genres, '{}'), COALESCE(m.original_language, ''),
			m.rt_score, m.meta_score, round(m.tmdb_rating::numeric,3)::double precision, round(m.consensus_quality_score::numeric,3)::double precision
			FROM public.search_media_catalog_typed($1, $2, $3, $4) c
			JOIN public.media_search_catalog m USING (media_uid)`, query, year, nullableSearchType(typ), boundedSearchLimit(spec.Limit, searchDefaultLimit))
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanMediaHits(rows)
	}
	aliasExpr := `COALESCE(m.alt_titles, '{}')`
	if hasFormer {
		aliasExpr = `COALESCE(m.alt_titles, '{}') || COALESCE(m.former_titles, '{}')`
	}
	rows, err := p.pool.Query(ctx, `SELECT c.media_uid, c.media_type, c.tmdb_id, c.imdb_id, c.title, c.release_year, c.poster_path, c.search_rank_score,
		round(m.imdb_rating::numeric,1)::double precision, COALESCE(m.genres, '{}'), COALESCE(m.original_language, ''),
		m.rt_score, m.meta_score, round(m.tmdb_rating::numeric,3)::double precision, round(m.consensus_quality_score::numeric,3)::double precision,
		COALESCE(m.original_title, ''), `+aliasExpr+`
		FROM public.search_media_catalog_typed($1, $2, $3, $4) c
		JOIN public.media_search_catalog m USING (media_uid)`, query, year, nullableSearchType(typ), boundedSearchLimit(spec.Limit, searchDefaultLimit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaHitsWithAliases(rows)
}

func (p *postgresSearchRepository) SearchPeople(ctx context.Context, spec SearchSpec) ([]SearchHit, error) {
	query := strings.TrimSpace(spec.Query)
	if query == "" {
		return []SearchHit{}, nil
	}
	if len([]rune(query)) > maxSearchQueryRunes {
		return nil, fmt.Errorf("search query exceeds %d characters", maxSearchQueryRunes)
	}
	release, err := acquireDBSlot(ctx, p.coldSem)
	if err != nil {
		return nil, err
	}
	defer release()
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
	return scanMediaHitsInternal(rows, false)
}

func scanMediaHitsWithAliases(rows mediaSearchRows) ([]SearchHit, error) {
	return scanMediaHitsInternal(rows, true)
}

func scanMediaHitsInternal(rows mediaSearchRows, withAliases bool) ([]SearchHit, error) {
	hits := make([]SearchHit, 0)
	for rows.Next() {
		var hit SearchHit
		var imdbID, posterPath *string
		var releaseYear, rtScore, metaScore *int
		var imdbRating, tmdbRating, consensusScore *float64
		dest := []any{
			&hit.ID, &hit.MediaType, &hit.TMDBID, &imdbID, &hit.Title, &releaseYear, &posterPath, &hit.Score,
			&imdbRating, &hit.Genres, &hit.OriginalLanguage, &rtScore, &metaScore, &tmdbRating, &consensusScore,
		}
		if withAliases {
			dest = append(dest, &hit.OriginalTitle, &hit.AltTitles)
		}
		if err := rows.Scan(dest...); err != nil {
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
		if rtScore != nil {
			hit.RTScore = *rtScore
		}
		if metaScore != nil {
			hit.MetaScore = *metaScore
		}
		if tmdbRating != nil {
			hit.TMDBRating = *tmdbRating
		}
		if consensusScore != nil {
			hit.ConsensusQualityScore = *consensusScore
		}
		hit.RankScore = hit.Score
		hit.Kind = "media"
		hit.Tier = "cold"
		hits = append(hits, hit)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}
