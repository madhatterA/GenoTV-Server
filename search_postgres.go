package main

import (
	"context"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

const defaultColdDBConcurrency = 6

// postgresSearchRepository serves the Phase 1 cold catalog.
type postgresSearchRepository struct {
	pool             *pgxpool.Pool
	aliasMu          sync.Mutex
	aliasChecked     bool
	hasAliasCols     bool
	hasFormerCol     bool
	hasBackdropCol   bool
	hasExtendedCols  bool
	hasPeopleProfile bool
	coldSem          chan struct{}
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

func (p *postgresSearchRepository) detectSchemaCols(ctx context.Context) (hasOrigAlt, hasFormer, hasBackdrop, hasExtended, hasPeopleProfile bool) {
	p.aliasMu.Lock()
	if p.aliasChecked {
		hasOrigAlt, hasFormer, hasBackdrop, hasExtended, hasPeopleProfile = p.hasAliasCols, p.hasFormerCol, p.hasBackdropCol, p.hasExtendedCols, p.hasPeopleProfile
		p.aliasMu.Unlock()
		return
	}
	p.aliasMu.Unlock()

	if p.pool == nil || ctx.Err() != nil {
		return false, false, false, false, false
	}
	var hasOrig, hasAlt, hasFormerCol, hasBackdropCol, hasTags, hasContentClass, hasCollID, hasCollName, hasAdult, hasSoftcore, hasProfile bool
	err := p.pool.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='original_title'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='alt_titles'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='former_titles'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='backdrop_path'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='tags'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='content_class'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='collection_id'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='collection_name'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='adult'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='softcore'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='people_search_catalog' AND column_name='profile_path')`).Scan(
		&hasOrig, &hasAlt, &hasFormerCol, &hasBackdropCol, &hasTags, &hasContentClass, &hasCollID, &hasCollName, &hasAdult, &hasSoftcore, &hasProfile)
	if err != nil {
		return false, false, false, false, false
	}
	hasOrigAlt = hasOrig && hasAlt
	hasExtended = hasBackdropCol && hasTags && hasContentClass && hasCollID && hasCollName && hasAdult && hasSoftcore
	p.aliasMu.Lock()
	p.hasAliasCols = hasOrigAlt
	p.hasFormerCol = hasFormerCol
	p.hasBackdropCol = hasBackdropCol
	p.hasExtendedCols = hasExtended
	p.hasPeopleProfile = hasProfile
	p.aliasChecked = true
	p.aliasMu.Unlock()
	return hasOrigAlt, hasFormerCol, hasBackdropCol, hasExtended, hasProfile
}

func (p *postgresSearchRepository) LookupID(ctx context.Context, id SearchID) ([]SearchHit, error) {
	hasAliases, hasFormer, hasBackdrop, hasExtended, _ := p.detectSchemaCols(ctx)
	extraSelect := ``
	if hasExtended {
		extraSelect = `, COALESCE(backdrop_path, ''), COALESCE(content_class, ''), COALESCE(tags, '{}'), COALESCE(collection_id, 0), COALESCE(collection_name, ''), COALESCE(adult, false), COALESCE(softcore, false)`
	} else if hasBackdrop {
		extraSelect = `, COALESCE(backdrop_path, '')`
	}
	if !hasAliases {
		rows, err := p.pool.Query(ctx, `SELECT media_uid, media_type, tmdb_id, imdb_id, title, release_year, poster_path, search_rank_score,
			round(imdb_rating::numeric,1)::double precision, COALESCE(genres, '{}'), COALESCE(original_language, ''),
			rt_score, meta_score, round(tmdb_rating::numeric,3)::double precision, round(consensus_quality_score::numeric,3)::double precision`+extraSelect+`
			FROM public.media_search_catalog
			WHERE ($1 = 'imdb' AND imdb_id = $2) OR ($1 = 'tmdb' AND tmdb_id = $3 AND ($4 = '' OR media_type = $4))
			ORDER BY media_type, media_uid LIMIT 2`, string(id.Kind), id.IMDb, id.TMDB, id.MediaType)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanMediaHitsInternal(rows, false, hasBackdrop, hasExtended)
	}
	aliasExpr := `COALESCE(alt_titles, '{}')`
	if hasFormer {
		aliasExpr = `COALESCE(alt_titles, '{}') || COALESCE(former_titles, '{}')`
	}
	rows, err := p.pool.Query(ctx, `SELECT media_uid, media_type, tmdb_id, imdb_id, title, release_year, poster_path, search_rank_score,
		round(imdb_rating::numeric,1)::double precision, COALESCE(genres, '{}'), COALESCE(original_language, ''),
		rt_score, meta_score, round(tmdb_rating::numeric,3)::double precision, round(consensus_quality_score::numeric,3)::double precision,
		COALESCE(original_title, ''), `+aliasExpr+extraSelect+`
		FROM public.media_search_catalog
		WHERE ($1 = 'imdb' AND imdb_id = $2) OR ($1 = 'tmdb' AND tmdb_id = $3 AND ($4 = '' OR media_type = $4))
		ORDER BY media_type, media_uid LIMIT 2`, string(id.Kind), id.IMDb, id.TMDB, id.MediaType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaHitsInternal(rows, true, hasBackdrop, hasExtended)
}

func (p *postgresSearchRepository) SearchMedia(ctx context.Context, spec SearchSpec) ([]SearchHit, error) {
	query := clampUTF8Runes(strings.TrimSpace(spec.Query), maxSearchQueryRunes)
	if query == "" {
		return []SearchHit{}, nil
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
	hasAliases, hasFormer, hasBackdrop, hasExtended, _ := p.detectSchemaCols(ctx)
	extraSelect := ``
	if hasExtended {
		extraSelect = `, COALESCE(m.backdrop_path, ''), COALESCE(m.content_class, ''), COALESCE(m.tags, '{}'), COALESCE(m.collection_id, 0), COALESCE(m.collection_name, ''), COALESCE(m.adult, false), COALESCE(m.softcore, false)`
	} else if hasBackdrop {
		extraSelect = `, COALESCE(m.backdrop_path, '')`
	}
	if !hasAliases {
		rows, err := p.pool.Query(ctx, `SELECT c.media_uid, c.media_type, c.tmdb_id, c.imdb_id, c.title, c.release_year, c.poster_path, c.search_rank_score,
			round(m.imdb_rating::numeric,1)::double precision, COALESCE(m.genres, '{}'), COALESCE(m.original_language, ''),
			m.rt_score, m.meta_score, round(m.tmdb_rating::numeric,3)::double precision, round(m.consensus_quality_score::numeric,3)::double precision`+extraSelect+`
			FROM public.search_media_catalog_typed($1, $2, $3, $4) c
			JOIN public.media_search_catalog m USING (media_uid)`, query, year, nullableSearchType(typ), boundedSearchLimit(spec.Limit, searchDefaultLimit))
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanMediaHitsInternal(rows, false, hasBackdrop, hasExtended)
	}
	aliasExpr := `COALESCE(m.alt_titles, '{}')`
	if hasFormer {
		aliasExpr = `COALESCE(m.alt_titles, '{}') || COALESCE(m.former_titles, '{}')`
	}
	rows, err := p.pool.Query(ctx, `SELECT c.media_uid, c.media_type, c.tmdb_id, c.imdb_id, c.title, c.release_year, c.poster_path, c.search_rank_score,
		round(m.imdb_rating::numeric,1)::double precision, COALESCE(m.genres, '{}'), COALESCE(m.original_language, ''),
		m.rt_score, m.meta_score, round(m.tmdb_rating::numeric,3)::double precision, round(m.consensus_quality_score::numeric,3)::double precision,
		COALESCE(m.original_title, ''), `+aliasExpr+extraSelect+`
		FROM public.search_media_catalog_typed($1, $2, $3, $4) c
		JOIN public.media_search_catalog m USING (media_uid)`, query, year, nullableSearchType(typ), boundedSearchLimit(spec.Limit, searchDefaultLimit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaHitsInternal(rows, true, hasBackdrop, hasExtended)
}

func (p *postgresSearchRepository) SearchPeople(ctx context.Context, spec SearchSpec) ([]SearchHit, error) {
	query := clampUTF8Runes(strings.TrimSpace(spec.Query), maxSearchQueryRunes)
	if query == "" {
		return []SearchHit{}, nil
	}
	release, err := acquireDBSlot(ctx, p.coldSem)
	if err != nil {
		return nil, err
	}
	defer release()
	_, _, _, _, hasPeopleProfile := p.detectSchemaCols(ctx)
	sqlQuery := `SELECT person_id, name, ''::text FROM public.search_people_catalog($1, $2)`
	if hasPeopleProfile {
		sqlQuery = `SELECT p.person_id, p.name, COALESCE(psc.profile_path, '')
			FROM public.search_people_catalog($1, $2) p
			LEFT JOIN public.people_search_catalog psc ON psc.id = p.person_id`
	}
	rows, err := p.pool.Query(ctx, sqlQuery, query, boundedSearchLimit(spec.Limit, 5))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	hits := make([]SearchHit, 0, boundedSearchLimit(spec.Limit, 5))
	for rows.Next() {
		var id, name, profilePath string
		if err := rows.Scan(&id, &name, &profilePath); err != nil {
			return nil, err
		}
		hits = append(hits, SearchHit{ID: id, Kind: "person", IMDbID: id, Title: name, ProfilePath: profilePath, Score: 0.7, Tier: "cold"})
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
	return scanMediaHitsInternal(rows, false, false, false)
}

func scanMediaHitsWithAliases(rows mediaSearchRows) ([]SearchHit, error) {
	return scanMediaHitsInternal(rows, true, false, false)
}

func scanMediaHitsInternal(rows mediaSearchRows, withAliases, withBackdrop, withExtended bool) ([]SearchHit, error) {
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
		if withExtended {
			dest = append(dest, &hit.BackdropPath, &hit.ContentClass, &hit.Tags, &hit.CollectionID, &hit.CollectionName, &hit.Adult, &hit.Softcore)
		} else if withBackdrop {
			dest = append(dest, &hit.BackdropPath)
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
