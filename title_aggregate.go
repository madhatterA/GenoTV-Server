package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

type TitleAggregateRatings struct {
	TMDBRating            *float64 `json:"tmdb_rating,omitempty"`
	TMDBVotes             int      `json:"tmdb_votes,omitempty"`
	IMDbRating            *float64 `json:"imdb_rating,omitempty"`
	IMDbVotes             int      `json:"imdb_votes,omitempty"`
	RottenTomatoes        string   `json:"rt,omitempty"`
	RTScore               *int     `json:"rt_score,omitempty"`
	Metacritic            string   `json:"metacritic,omitempty"`
	MetaScore             *int     `json:"meta_score,omitempty"`
	ConsensusQualityScore *float64 `json:"consensus_quality_score,omitempty"`
	DiscoverScore         *float64 `json:"discover_score,omitempty"`
}

type TitleAggregateCollection struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type TitleAggregateCredit struct {
	IMDbID       string `json:"imdb_id,omitempty"`
	TMDBPersonID int64  `json:"tmdb_person_id,omitempty"`
	Name         string `json:"name"`
	Character    string `json:"character,omitempty"`
	Job          string `json:"job,omitempty"`
	Department   string `json:"department,omitempty"`
	ProfilePath  string `json:"profile_path,omitempty"`
	Order        int    `json:"order,omitempty"`
}

type TitleAggregateCredits struct {
	Cast      []TitleAggregateCredit `json:"cast"`
	Directors []TitleAggregateCredit `json:"directors"`
}

type TitleAggregateResponse struct {
	Kind                string                    `json:"kind"`
	MediaType           string                    `json:"media_type"`
	TMDBID              int64                     `json:"tmdb_id"`
	IMDbID              string                    `json:"imdb_id,omitempty"`
	TVDBID              *int                      `json:"tvdb_id,omitempty"`
	Title               string                    `json:"title"`
	OriginalTitle       string                    `json:"original_title,omitempty"`
	LocalizedTitle      string                    `json:"localized_title,omitempty"`
	OriginalLanguage    string                    `json:"original_language,omitempty"`
	Overview            string                    `json:"overview,omitempty"`
	OverviewLang        string                    `json:"overview_lang,omitempty"`
	LocalizedOverview   string                    `json:"localized_overview,omitempty"`
	Tagline             string                    `json:"tagline,omitempty"`
	Status              string                    `json:"status,omitempty"`
	Type                string                    `json:"type,omitempty"`
	ContentClass        string                    `json:"content_class,omitempty"`
	ReleaseDate         string                    `json:"release_date,omitempty"`
	LastAirDate         string                    `json:"last_air_date,omitempty"`
	Year                int                       `json:"year,omitempty"`
	Runtime             *int                      `json:"runtime,omitempty"`
	NumberOfSeasons     *int                      `json:"number_of_seasons,omitempty"`
	NumberOfEpisodes    *int                      `json:"number_of_episodes,omitempty"`
	InProduction        *bool                     `json:"in_production,omitempty"`
	Adult               bool                      `json:"adult"`
	Softcore            bool                      `json:"softcore"`
	PosterPath          string                    `json:"poster_path,omitempty"`
	BackdropPath        string                    `json:"backdrop_path,omitempty"`
	LocalizedPosterPath string                    `json:"localized_poster_path,omitempty"`
	Genres              []string                  `json:"genres"`
	Tags                []string                  `json:"tags"`
	OriginCountries     []string                  `json:"origin_countries,omitempty"`
	ProductionCountries []string                  `json:"production_countries,omitempty"`
	ProductionCompanies []string                  `json:"production_companies,omitempty"`
	Networks            []string                  `json:"networks,omitempty"`
	SpokenLanguages     []string                  `json:"spoken_languages,omitempty"`
	Homepage            string                    `json:"homepage,omitempty"`
	Budget              *int64                    `json:"budget,omitempty"`
	Revenue             *int64                    `json:"revenue,omitempty"`
	Popularity          *float64                  `json:"popularity,omitempty"`
	CollectionID        *int64                    `json:"collection_id,omitempty"`
	CollectionName      string                    `json:"collection_name,omitempty"`
	Collection          *TitleAggregateCollection `json:"collection,omitempty"`
	Ratings             TitleAggregateRatings     `json:"ratings"`
	Credits             TitleAggregateCredits     `json:"credits"`
	Source              string                    `json:"source"`
}

func parseAggregateTitleID(raw string) (tmdbID int64, imdbID string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, "", errors.New("title id is required")
	}
	lower := strings.ToLower(trimmed)
	if searchIMDbIDRE.MatchString(lower) {
		return 0, lower, nil
	}
	if strings.HasPrefix(lower, "tmdb:") {
		trimmed = strings.TrimSpace(trimmed[5:])
	}
	id, convErr := strconv.ParseInt(trimmed, 10, 64)
	if convErr != nil || id <= 0 {
		return 0, "", errors.New("title id must be a positive integer, tmdb:<id>, or tt<digits>")
	}
	return id, "", nil
}

func normalizeTitleLang(raw string) (shortLang string, tmdbLocale string, err error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", "en", "en-us":
		return "en", "en-US", nil
	case "fa", "fa-ir":
		return "fa", "fa-IR", nil
	default:
		return "", "", errors.New("lang must be en or fa")
	}
}

const catalogueTitleCacheControl = "public, max-age=300, s-maxage=3600, stale-while-revalidate=600"

type titleAggregateTables struct {
	checked      bool
	hasRatings   bool
	hasMSC       bool
	hasArt       bool
	hasAuth      bool
	hasCredits   bool
	hasPeople    bool
	hasPeopleCat bool
}

func (s *server) getTitleAggregateTables(ctx context.Context) (titleAggregateTables, error) {
	s.titleTablesMu.Lock()
	defer s.titleTablesMu.Unlock()
	if s.titleTables.checked {
		return s.titleTables, nil
	}
	var tables titleAggregateTables
	if err := s.pool.QueryRow(ctx, `SELECT
		to_regclass('catalog.ratings') IS NOT NULL,
		to_regclass('public.media_search_catalog') IS NOT NULL,
		to_regclass('catalog.tmdb_artwork_paths') IS NOT NULL,
		to_regclass('catalog.tmdb_authoritative_records') IS NOT NULL,
		to_regclass('catalog.credits') IS NOT NULL,
		to_regclass('catalog.people') IS NOT NULL,
		to_regclass('public.people_search_catalog') IS NOT NULL`).Scan(
		&tables.hasRatings, &tables.hasMSC, &tables.hasArt, &tables.hasAuth,
		&tables.hasCredits, &tables.hasPeople, &tables.hasPeopleCat,
	); err != nil {
		return titleAggregateTables{}, err
	}
	tables.checked = true
	s.titleTables = tables
	return tables, nil
}

func (s *server) titleAggregateHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeCatalogueError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	kind := strings.ToLower(strings.TrimSpace(r.PathValue("kind")))
	if kind != "movie" && kind != "tv" {
		writeCatalogueError(w, http.StatusBadRequest, "kind must be movie or tv")
		return
	}
	tmdbID, imdbID, err := parseAggregateTitleID(r.PathValue("id"))
	if err != nil {
		writeCatalogueError(w, http.StatusBadRequest, err.Error())
		return
	}
	rawLang := r.URL.Query().Get("lang")
	if rawLang == "" {
		rawLang = r.URL.Query().Get("language")
	}
	shortLang, tmdbLocale, err := normalizeTitleLang(rawLang)
	if err != nil {
		writeCatalogueError(w, http.StatusBadRequest, err.Error())
		return
	}

	var resp *TitleAggregateResponse
	var projectedSHA string
	if s.pool != nil {
		resp, projectedSHA, err = s.loadTitleAggregateFromDB(r.Context(), kind, tmdbID, imdbID, shortLang, tmdbLocale)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			if s.log != nil {
				s.log.Error("title aggregate query failed", "kind", kind, "tmdb_id", tmdbID, "imdb_id", imdbID, "err", err)
			}
			writeCatalogueError(w, http.StatusServiceUnavailable, "title aggregate unavailable")
			return
		}
	}

	if resp == nil && tmdbID > 0 && s.tmdb != nil && s.tmdb.token != "" {
		liveResp, liveErr := s.fetchTitleAggregateFromTMDB(r.Context(), kind, tmdbID, shortLang, tmdbLocale)
		if liveErr == nil && liveResp != nil {
			resp = liveResp
		}
	}

	if resp == nil {
		writeCatalogueError(w, http.StatusNotFound, "title not found")
		return
	}

	payload, err := json.Marshal(resp)
	if err != nil {
		writeCatalogueError(w, http.StatusInternalServerError, "failed to encode title")
		return
	}

	var etag string
	if projectedSHA != "" {
		etag = fmt.Sprintf(`W/"%s-%s"`, projectedSHA, shortLang)
	} else {
		sum := sha256.Sum256(append([]byte(shortLang+"|"), payload...))
		etag = fmt.Sprintf(`W/"%s"`, hex.EncodeToString(sum[:12]))
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", catalogueTitleCacheControl)
	w.Header().Set("Vary", "Accept-Encoding")
	w.Header().Set("ETag", etag)
	if etagMatchesIfNoneMatch(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(payload)
	}
}

func (s *server) loadTitleAggregateFromDB(
	ctx context.Context,
	kind string,
	tmdbID int64,
	imdbID string,
	shortLang string,
	tmdbLocale string,
) (*TitleAggregateResponse, string, error) {
	// Single database round trip joining titles, ratings, search projection,
	// repaired artwork paths, localized authoritative record, and top cast/directors.
	tables, err := s.getTitleAggregateTables(ctx)
	if err != nil {
		return nil, "", err
	}
	hasRatings := tables.hasRatings
	hasMSC := tables.hasMSC
	hasArt := tables.hasArt
	hasAuth := tables.hasAuth
	hasCredits := tables.hasCredits
	hasPeople := tables.hasPeople
	hasPeopleCat := tables.hasPeopleCat

	ratingsJoin := `LEFT JOIN LATERAL (SELECT NULL::double precision AS imdb_rating, 0 AS imdb_votes, ''::text AS rt, ''::text AS metacritic) rat ON TRUE`
	if hasRatings {
		ratingsJoin = `LEFT JOIN LATERAL (
			SELECT r.imdb_rating::double precision AS imdb_rating,
			       COALESCE(r.imdb_votes, 0) AS imdb_votes,
			       COALESCE(to_jsonb(r)->>'rt', '') AS rt,
			       COALESCE(to_jsonb(r)->>'metacritic', '') AS metacritic
			FROM catalog.ratings r
			WHERE t.imdb_id IS NOT NULL AND r.imdb_id = t.imdb_id
			LIMIT 1
		) rat ON TRUE`
	}

	mscJoin := `LEFT JOIN LATERAL (
		SELECT ''::text AS poster_path, ''::text AS backdrop_path,
		       NULL::int AS rt_score, NULL::int AS meta_score,
		       NULL::double precision AS consensus_quality_score, NULL::double precision AS discover_score,
		       NULL::bigint AS collection_id, ''::text AS collection_name
	) msc ON TRUE`
	if hasMSC {
		mscJoin = `LEFT JOIN LATERAL (
			SELECT COALESCE(m.poster_path, '') AS poster_path,
			       COALESCE(to_jsonb(m)->>'backdrop_path', '') AS backdrop_path,
			       NULLIF(to_jsonb(m)->>'rt_score', '')::int AS rt_score,
			       NULLIF(to_jsonb(m)->>'meta_score', '')::int AS meta_score,
			       NULLIF(to_jsonb(m)->>'consensus_quality_score', '')::double precision AS consensus_quality_score,
			       NULLIF(to_jsonb(m)->>'discover_score', '')::double precision AS discover_score,
			       NULLIF(to_jsonb(m)->>'collection_id', '')::bigint AS collection_id,
			       COALESCE(to_jsonb(m)->>'collection_name', '') AS collection_name
			FROM public.media_search_catalog m
			WHERE m.media_type = t.kind AND m.tmdb_id = t.tmdb_id
			LIMIT 1
		) msc ON TRUE`
	}

	artJoin := `LEFT JOIN LATERAL (SELECT ''::text AS poster_path, ''::text AS backdrop_path, ''::text AS fa_poster_path) art ON TRUE`
	if hasArt {
		artJoin = `LEFT JOIN LATERAL (
			SELECT COALESCE((SELECT a.path FROM catalog.tmdb_artwork_paths a
				WHERE a.entity_kind = t.kind AND a.tmdb_id = t.tmdb_id AND a.season_number = -1 AND a.episode_number = -1
				  AND a.role = 'poster' AND a.preferred = true ORDER BY a.observed_at DESC LIMIT 1), '') AS poster_path,
			       COALESCE((SELECT a.path FROM catalog.tmdb_artwork_paths a
				WHERE a.entity_kind = t.kind AND a.tmdb_id = t.tmdb_id AND a.season_number = -1 AND a.episode_number = -1
				  AND a.role = 'backdrop' AND a.preferred = true ORDER BY a.observed_at DESC LIMIT 1), '') AS backdrop_path,
			       COALESCE((SELECT a.path FROM catalog.tmdb_artwork_paths a
				WHERE a.entity_kind = t.kind AND a.tmdb_id = t.tmdb_id AND a.season_number = -1 AND a.episode_number = -1
				  AND a.role = 'poster' AND a.language = 'fa' ORDER BY a.preferred DESC, a.observed_at DESC LIMIT 1), '') AS fa_poster_path
		) art ON TRUE`
	}

	locJoin := `LEFT JOIN LATERAL (SELECT ''::text AS loc_title, ''::text AS loc_overview) loc ON TRUE`
	if hasAuth && shortLang != "en" {
		locJoin = `LEFT JOIN LATERAL (
			SELECT COALESCE(
				(SELECT COALESCE(NULLIF(r.response->>'title', ''), NULLIF(r.response->>'name', ''))
				 FROM catalog.tmdb_authoritative_records r
				 WHERE r.entity_kind = t.kind AND r.tmdb_id = t.tmdb_id AND r.season_number = -1 AND r.episode_number = -1
				   AND r.endpoint = t.kind AND r.locale = $4
				 ORDER BY r.fetched_at DESC LIMIT 1),
				(SELECT COALESCE(NULLIF(tr->'data'->>'title', ''), NULLIF(tr->'data'->>'name', ''))
				 FROM catalog.tmdb_authoritative_records r,
				      jsonb_array_elements(COALESCE(r.response->'translations'->'translations', '[]'::jsonb)) tr
				 WHERE r.entity_kind = t.kind AND r.tmdb_id = t.tmdb_id AND r.season_number = -1 AND r.episode_number = -1
				   AND r.endpoint = t.kind AND r.locale = 'en-US'
				   AND tr->>'iso_639_1' = $3
				 LIMIT 1),
				''
			) AS loc_title,
			COALESCE(
				(SELECT NULLIF(btrim(r.response->>'overview'), '')
				 FROM catalog.tmdb_authoritative_records r
				 WHERE r.entity_kind = t.kind AND r.tmdb_id = t.tmdb_id AND r.season_number = -1 AND r.episode_number = -1
				   AND r.endpoint = t.kind AND r.locale = $4
				 ORDER BY r.fetched_at DESC LIMIT 1),
				(SELECT NULLIF(btrim(tr->'data'->>'overview'), '')
				 FROM catalog.tmdb_authoritative_records r,
				      jsonb_array_elements(COALESCE(r.response->'translations'->'translations', '[]'::jsonb)) tr
				 WHERE r.entity_kind = t.kind AND r.tmdb_id = t.tmdb_id AND r.season_number = -1 AND r.episode_number = -1
				   AND r.endpoint = t.kind AND r.locale = 'en-US'
				   AND tr->>'iso_639_1' = $3
				 LIMIT 1),
				''
			) AS loc_overview
		) loc ON TRUE`
	}

	creditsJoin := `LEFT JOIN LATERAL (SELECT '[]'::jsonb AS cast_json, '[]'::jsonb AS directors_json) cred ON TRUE`
	if hasCredits && hasPeople {
		pscProfileJoin := ``
		pscTMDBSelect := `0::bigint AS tmdb_person_id`
		pscProfileSelect := `''::text AS profile_path`
		if hasPeopleCat {
			pscProfileJoin = `LEFT JOIN public.people_search_catalog psc ON psc.id = c.person_id`
			pscTMDBSelect = `COALESCE(MAX(COALESCE(NULLIF(to_jsonb(psc)->>'tmdb_person_id', '')::bigint, 0)), 0) AS tmdb_person_id`
			pscProfileSelect = `COALESCE(MAX(NULLIF(to_jsonb(psc)->>'profile_path', '')), '') AS profile_path`
		}
		creditsJoin = `LEFT JOIN LATERAL (
			SELECT
				COALESCE((
					SELECT jsonb_agg(jsonb_build_object(
						'imdb_id', row_cast.person_id,
						'tmdb_person_id', row_cast.tmdb_person_id,
						'name', row_cast.name,
						'character', row_cast.character,
						'department', 'Acting',
						'profile_path', row_cast.profile_path,
						'order', row_cast.ordering
					) ORDER BY row_cast.ordering, row_cast.person_id)
					FROM (
						SELECT c.person_id, p.name,
							COALESCE(string_agg(DISTINCT NULLIF(btrim(ch.val), ''), ', '), '') AS character,
							MIN(c.ordering) AS ordering,
							` + pscTMDBSelect + `,
							` + pscProfileSelect + `
						FROM catalog.credits c
						JOIN catalog.people p ON p.person_id = c.person_id
						LEFT JOIN LATERAL unnest(COALESCE(c.characters, ARRAY[]::text[])) AS ch(val) ON TRUE
						` + pscProfileJoin + `
						WHERE t.imdb_id IS NOT NULL AND c.imdb_id = t.imdb_id AND c.category IN ('actor', 'actress', 'self')
						GROUP BY c.person_id, p.name
						ORDER BY MIN(c.ordering), c.person_id LIMIT 15
					) row_cast
				), '[]'::jsonb) AS cast_json,
				COALESCE((
					SELECT jsonb_agg(jsonb_build_object(
						'imdb_id', row_dir.person_id,
						'tmdb_person_id', row_dir.tmdb_person_id,
						'name', row_dir.name,
						'job', COALESCE(NULLIF(row_dir.job, ''), 'Director'),
						'department', 'Directing',
						'profile_path', row_dir.profile_path,
						'order', row_dir.ordering
					) ORDER BY row_dir.ordering, row_dir.person_id)
					FROM (
						SELECT c.person_id, p.name,
							COALESCE(MAX(NULLIF(btrim(c.job), '')), '') AS job,
							MIN(c.ordering) AS ordering,
							` + pscTMDBSelect + `,
							` + pscProfileSelect + `
						FROM catalog.credits c
						JOIN catalog.people p ON p.person_id = c.person_id
						` + pscProfileJoin + `
						WHERE t.imdb_id IS NOT NULL AND c.imdb_id = t.imdb_id AND c.category = 'director'
						GROUP BY c.person_id, p.name
						ORDER BY MIN(c.ordering), c.person_id LIMIT 10
					) row_dir
				), '[]'::jsonb) AS directors_json
		) cred ON TRUE`
	}

	authCreditsJoin := `LEFT JOIN LATERAL (SELECT '[]'::jsonb AS cast_json, '[]'::jsonb AS crew_json, '[]'::jsonb AS created_by_json) auth_cred ON TRUE`
	if hasAuth {
		authCreditsJoin = `LEFT JOIN LATERAL (
			SELECT
				CASE WHEN jsonb_typeof(r.response->'credits'->'cast') = 'array' THEN r.response->'credits'->'cast' ELSE '[]'::jsonb END AS cast_json,
				CASE WHEN jsonb_typeof(r.response->'credits'->'crew') = 'array' THEN r.response->'credits'->'crew' ELSE '[]'::jsonb END AS crew_json,
				CASE WHEN jsonb_typeof(r.response->'created_by') = 'array' THEN r.response->'created_by' ELSE '[]'::jsonb END AS created_by_json
			FROM catalog.tmdb_authoritative_records r
			WHERE r.entity_kind = t.kind AND r.tmdb_id = t.tmdb_id AND r.season_number = -1 AND r.episode_number = -1
			  AND r.endpoint = t.kind AND r.locale = 'en-US'
			ORDER BY r.fetched_at DESC LIMIT 1
		) auth_cred ON TRUE`
	}

	whereClause := `t.kind = $1 AND t.tmdb_id = $2`
	args := []any{kind, tmdbID}
	if imdbID != "" {
		whereClause = `t.kind = $1 AND t.imdb_id = $2`
		args = []any{kind, imdbID}
	}
	if hasAuth && shortLang != "en" {
		args = append(args, shortLang, tmdbLocale)
	}

	query := `SELECT
		t.tmdb_id,
		COALESCE(t.imdb_id, ''),
		t.tvdb_id,
		COALESCE(t.title, ''),
		COALESCE(t.original_title, ''),
		COALESCE(t.original_language, ''),
		COALESCE(t.overview, ''),
		COALESCE(t.tagline, ''),
		COALESCE(t.status, ''),
		COALESCE(t.type, ''),
		COALESCE(to_jsonb(t)->>'content_class', 'feature_film'),
		COALESCE(t.release_date::text, ''),
		COALESCE(t.last_air_date::text, ''),
		COALESCE(t.year, 0),
		t.runtime,
		t.number_of_seasons,
		t.number_of_episodes,
		t.in_production,
		COALESCE(t.adult, false),
		COALESCE((to_jsonb(t)->>'softcore')::boolean, false),
		COALESCE(t.genres, '{}'::text[]),
		COALESCE(to_jsonb(t)->'tags', '[]'::jsonb),
		COALESCE(to_jsonb(t)->'origin_countries', '[]'::jsonb),
		COALESCE(t.production_countries, '{}'::text[]),
		COALESCE(t.production_companies, '{}'::text[]),
		COALESCE(t.networks, '{}'::text[]),
		COALESCE(t.spoken_languages, '{}'::text[]),
		COALESCE(t.homepage, ''),
		t.budget,
		t.revenue,
		t.popularity::double precision,
		t.tmdb_rating::double precision,
		COALESCE(t.tmdb_votes, 0),
		COALESCE(t.directors, '{}'::text[]),
		COALESCE(t.cast_names, '{}'::text[]),
		COALESCE(to_jsonb(t)->>'projected_sha256', ''),
		rat.imdb_rating,
		COALESCE(rat.imdb_votes, 0),
		COALESCE(rat.rt, ''),
		COALESCE(rat.metacritic, ''),
		COALESCE(NULLIF(art.poster_path, ''), msc.poster_path),
		COALESCE(NULLIF(art.backdrop_path, ''), msc.backdrop_path),
		art.fa_poster_path,
		msc.rt_score,
		msc.meta_score,
		msc.consensus_quality_score,
		msc.discover_score,
		msc.collection_id,
		msc.collection_name,
		loc.loc_title,
		loc.loc_overview,
		cred.cast_json,
		cred.directors_json,
		COALESCE(auth_cred.cast_json, '[]'::jsonb),
		COALESCE(auth_cred.crew_json, '[]'::jsonb),
		COALESCE(auth_cred.created_by_json, '[]'::jsonb)
	FROM catalog.titles t
	` + ratingsJoin + `
	` + mscJoin + `
	` + artJoin + `
	` + locJoin + `
	` + creditsJoin + `
	` + authCreditsJoin + `
	WHERE ` + whereClause + `
	LIMIT 1`

	var (
		res               TitleAggregateResponse
		tagsJSON          []byte
		originJSON        []byte
		directorsText     []string
		castText          []string
		projectedSHA      string
		faPosterPath      string
		locTitle          string
		locOverview       string
		castJSON          []byte
		directorsJSON     []byte
		authCastJSON      []byte
		authCrewJSON      []byte
		authCreatedByJSON []byte
	)
	res.Kind = kind
	res.MediaType = kind
	res.Source = "database"

	err = s.pool.QueryRow(ctx, query, args...).Scan(
		&res.TMDBID,
		&res.IMDbID,
		&res.TVDBID,
		&res.Title,
		&res.OriginalTitle,
		&res.OriginalLanguage,
		&res.Overview,
		&res.Tagline,
		&res.Status,
		&res.Type,
		&res.ContentClass,
		&res.ReleaseDate,
		&res.LastAirDate,
		&res.Year,
		&res.Runtime,
		&res.NumberOfSeasons,
		&res.NumberOfEpisodes,
		&res.InProduction,
		&res.Adult,
		&res.Softcore,
		&res.Genres,
		&tagsJSON,
		&originJSON,
		&res.ProductionCountries,
		&res.ProductionCompanies,
		&res.Networks,
		&res.SpokenLanguages,
		&res.Homepage,
		&res.Budget,
		&res.Revenue,
		&res.Popularity,
		&res.Ratings.TMDBRating,
		&res.Ratings.TMDBVotes,
		&directorsText,
		&castText,
		&projectedSHA,
		&res.Ratings.IMDbRating,
		&res.Ratings.IMDbVotes,
		&res.Ratings.RottenTomatoes,
		&res.Ratings.Metacritic,
		&res.PosterPath,
		&res.BackdropPath,
		&faPosterPath,
		&res.Ratings.RTScore,
		&res.Ratings.MetaScore,
		&res.Ratings.ConsensusQualityScore,
		&res.Ratings.DiscoverScore,
		&res.CollectionID,
		&res.CollectionName,
		&locTitle,
		&locOverview,
		&castJSON,
		&directorsJSON,
		&authCastJSON,
		&authCrewJSON,
		&authCreatedByJSON,
	)
	if err != nil {
		return nil, "", err
	}

	if res.Genres == nil {
		res.Genres = []string{}
	}
	_ = json.Unmarshal(tagsJSON, &res.Tags)
	if res.Tags == nil {
		res.Tags = []string{}
	}
	_ = json.Unmarshal(originJSON, &res.OriginCountries)

	res.OverviewLang = "en"
	if shortLang == "fa" {
		if locTitle != "" {
			res.LocalizedTitle = locTitle
		}
		if locOverview != "" {
			res.LocalizedOverview = locOverview
			res.Overview = locOverview
			res.OverviewLang = "fa"
		}
		if faPosterPath != "" {
			res.LocalizedPosterPath = faPosterPath
		}
	}

	if res.CollectionID != nil && *res.CollectionID > 0 {
		res.Collection = &TitleAggregateCollection{ID: *res.CollectionID, Name: res.CollectionName}
	}

	_ = json.Unmarshal(castJSON, &res.Credits.Cast)
	_ = json.Unmarshal(directorsJSON, &res.Credits.Directors)
	s.enrichTitleAggregateCredits(ctx, kind, &res, authCastJSON, authCrewJSON, authCreatedByJSON, hasArt)
	if len(res.Credits.Cast) == 0 && len(castText) > 0 {
		res.Credits.Cast = make([]TitleAggregateCredit, 0, len(castText))
		for i, name := range castText {
			if strings.TrimSpace(name) != "" {
				res.Credits.Cast = append(res.Credits.Cast, TitleAggregateCredit{Name: name, Department: "Acting", Order: i + 1})
			}
		}
	}
	if len(res.Credits.Directors) == 0 && len(directorsText) > 0 {
		res.Credits.Directors = make([]TitleAggregateCredit, 0, len(directorsText))
		for i, name := range directorsText {
			if strings.TrimSpace(name) != "" {
				res.Credits.Directors = append(res.Credits.Directors, TitleAggregateCredit{Name: name, Job: "Director", Department: "Directing", Order: i + 1})
			}
		}
	}
	if res.Credits.Cast == nil {
		res.Credits.Cast = []TitleAggregateCredit{}
	}
	if res.Credits.Directors == nil {
		res.Credits.Directors = []TitleAggregateCredit{}
	}

	return &res, projectedSHA, nil
}

type authRawCredit struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Character   string `json:"character"`
	Job         string `json:"job"`
	Department  string `json:"department"`
	ProfilePath string `json:"profile_path"`
	Order       int    `json:"order"`
}

// enrichTitleAggregateCredits hydrates missing tmdb_person_id and profile_path
// values from catalog.tmdb_authoritative_records (already fetched in the main
// query) and falls back to a single batched lookup on catalog.tmdb_artwork_paths
// for any remaining person IDs lacking a profile portrait. When catalog.credits
// has no rows, authoritative TMDB credits seed the lists before falling back
// to plain cast_names/directors text arrays.
func (s *server) enrichTitleAggregateCredits(
	ctx context.Context,
	kind string,
	res *TitleAggregateResponse,
	authCastJSON []byte,
	authCrewJSON []byte,
	authCreatedByJSON []byte,
	hasArt bool,
) {
	var authCast, authCrew, authCreatedBy []authRawCredit
	_ = json.Unmarshal(authCastJSON, &authCast)
	_ = json.Unmarshal(authCrewJSON, &authCrew)
	_ = json.Unmarshal(authCreatedByJSON, &authCreatedBy)

	indexCredits := func(groups ...[]authRawCredit) (map[int64]authRawCredit, map[string]authRawCredit) {
		byID := make(map[int64]authRawCredit)
		byName := make(map[string]authRawCredit)
		for _, g := range groups {
			for _, item := range g {
				item.ProfilePath = strings.TrimSpace(item.ProfilePath)
				if item.ID > 0 {
					existing, ok := byID[item.ID]
					if !ok || (existing.ProfilePath == "" && item.ProfilePath != "") {
						byID[item.ID] = item
					}
				}
				nameKey := strings.ToLower(strings.TrimSpace(item.Name))
				if nameKey != "" {
					existing, ok := byName[nameKey]
					if !ok || (existing.ProfilePath == "" && item.ProfilePath != "") || (existing.ID == 0 && item.ID > 0) {
						byName[nameKey] = item
					}
				}
			}
		}
		return byID, byName
	}

	authDirectors := make([]authRawCredit, 0)
	for _, c := range authCrew {
		if strings.EqualFold(strings.TrimSpace(c.Job), "director") {
			authDirectors = append(authDirectors, c)
		}
	}
	if kind == "tv" && len(authDirectors) == 0 && len(authCreatedBy) > 0 {
		for _, c := range authCreatedBy {
			if strings.TrimSpace(c.Job) == "" {
				c.Job = "Creator"
			}
			authDirectors = append(authDirectors, c)
		}
	}

	castByID, castByName := indexCredits(authCast, authCrew, authCreatedBy)
	dirByID, dirByName := indexCredits(authDirectors, authCrew, authCreatedBy, authCast)

	hydrate := func(list []TitleAggregateCredit, byID map[int64]authRawCredit, byName map[string]authRawCredit) {
		for i := range list {
			c := &list[i]
			c.ProfilePath = strings.TrimSpace(c.ProfilePath)
			if c.TMDBPersonID > 0 && c.ProfilePath != "" {
				continue
			}
			var match authRawCredit
			var ok bool
			if c.TMDBPersonID > 0 {
				match, ok = byID[c.TMDBPersonID]
			}
			if !ok || (c.ProfilePath == "" && match.ProfilePath == "") {
				if byN, found := byName[strings.ToLower(strings.TrimSpace(c.Name))]; found {
					if !ok || (match.ProfilePath == "" && byN.ProfilePath != "") || (match.ID == 0 && byN.ID > 0) {
						match = byN
						ok = true
					}
				}
			}
			if ok {
				if c.TMDBPersonID == 0 && match.ID > 0 {
					c.TMDBPersonID = match.ID
				}
				if c.ProfilePath == "" && match.ProfilePath != "" {
					c.ProfilePath = match.ProfilePath
				}
			}
		}
	}

	// Seed from authoritative TMDB credits when catalog.credits returned nothing.
	if len(res.Credits.Cast) == 0 && len(authCast) > 0 {
		seen := make(map[string]struct{})
		for i, c := range authCast {
			if len(res.Credits.Cast) >= 15 {
				break
			}
			key := strings.ToLower(strings.TrimSpace(c.Name))
			if c.ID > 0 {
				key = fmt.Sprintf("id:%d", c.ID)
			}
			if key == "" {
				continue
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			order := c.Order
			if order == 0 {
				order = i + 1
			}
			res.Credits.Cast = append(res.Credits.Cast, TitleAggregateCredit{
				TMDBPersonID: c.ID,
				Name:         c.Name,
				Character:    strings.TrimSpace(c.Character),
				Department:   "Acting",
				ProfilePath:  strings.TrimSpace(c.ProfilePath),
				Order:        order,
			})
		}
	}
	if len(res.Credits.Directors) == 0 && len(authDirectors) > 0 {
		seen := make(map[string]struct{})
		for i, c := range authDirectors {
			if len(res.Credits.Directors) >= 10 {
				break
			}
			key := strings.ToLower(strings.TrimSpace(c.Name))
			if c.ID > 0 {
				key = fmt.Sprintf("id:%d", c.ID)
			}
			if key == "" {
				continue
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			job := strings.TrimSpace(c.Job)
			if job == "" {
				job = "Director"
			}
			res.Credits.Directors = append(res.Credits.Directors, TitleAggregateCredit{
				TMDBPersonID: c.ID,
				Name:         c.Name,
				Job:          job,
				Department:   "Directing",
				ProfilePath:  strings.TrimSpace(c.ProfilePath),
				Order:        i + 1,
			})
		}
	}

	hydrate(res.Credits.Cast, castByID, castByName)
	hydrate(res.Credits.Directors, dirByID, dirByName)

	// One batched fallback query into catalog.tmdb_artwork_paths for any person
	// with a known tmdb_person_id that still lacks a profile_path.
	if !hasArt || s.pool == nil {
		return
	}
	missingSet := make(map[int64]struct{})
	for _, c := range res.Credits.Cast {
		if c.TMDBPersonID > 0 && c.ProfilePath == "" {
			missingSet[c.TMDBPersonID] = struct{}{}
		}
	}
	for _, c := range res.Credits.Directors {
		if c.TMDBPersonID > 0 && c.ProfilePath == "" {
			missingSet[c.TMDBPersonID] = struct{}{}
		}
	}
	if len(missingSet) == 0 {
		return
	}
	missingIDs := make([]int64, 0, len(missingSet))
	for id := range missingSet {
		missingIDs = append(missingIDs, id)
	}
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (tmdb_id) tmdb_id, path
		FROM catalog.tmdb_artwork_paths
		WHERE entity_kind = 'person'
		  AND tmdb_id = ANY($1)
		  AND season_number = -1
		  AND episode_number = -1
		  AND role = 'profile'
		  AND path <> ''
		ORDER BY tmdb_id, preferred DESC, observed_at DESC`, missingIDs)
	if err != nil {
		if s.log != nil {
			s.log.Debug("person profile artwork fallback failed", "err", err)
		}
		return
	}
	defer rows.Close()
	profiles := make(map[int64]string, len(missingIDs))
	for rows.Next() {
		var id int64
		var path string
		if scanErr := rows.Scan(&id, &path); scanErr == nil && strings.TrimSpace(path) != "" {
			profiles[id] = strings.TrimSpace(path)
		}
	}
	for i := range res.Credits.Cast {
		if res.Credits.Cast[i].ProfilePath == "" && res.Credits.Cast[i].TMDBPersonID > 0 {
			res.Credits.Cast[i].ProfilePath = profiles[res.Credits.Cast[i].TMDBPersonID]
		}
	}
	for i := range res.Credits.Directors {
		if res.Credits.Directors[i].ProfilePath == "" && res.Credits.Directors[i].TMDBPersonID > 0 {
			res.Credits.Directors[i].ProfilePath = profiles[res.Credits.Directors[i].TMDBPersonID]
		}
	}
}

func (s *server) fetchTitleAggregateFromTMDB(
	ctx context.Context,
	kind string,
	tmdbID int64,
	shortLang string,
	tmdbLocale string,
) (*TitleAggregateResponse, error) {
	path := fmt.Sprintf("%s/%d", kind, tmdbID)
	q := url.Values{
		"language":           {tmdbLocale},
		"append_to_response": {"external_ids,credits,keywords"},
	}
	key := fmt.Sprintf("aggregate:%s:%d:%s", kind, tmdbID, tmdbLocale)
	fetchedRes, err := s.tmdb.fetchOne(ctx, key, path, q, kind, false)
	if err != nil || fetchedRes == nil || fetchedRes.status != http.StatusOK {
		status := 0
		if fetchedRes != nil {
			status = fetchedRes.status
		}
		return nil, fmt.Errorf("tmdb fallback status=%d err=%v", status, err)
	}
	raw := gunzipBytes(fetchedRes.body)
	var payload struct {
		ID               int64    `json:"id"`
		Title            string   `json:"title"`
		Name             string   `json:"name"`
		OriginalTitle    string   `json:"original_title"`
		OriginalName     string   `json:"original_name"`
		OriginalLanguage string   `json:"original_language"`
		Overview         string   `json:"overview"`
		Tagline          string   `json:"tagline"`
		Status           string   `json:"status"`
		Type             string   `json:"type"`
		ReleaseDate      string   `json:"release_date"`
		FirstAirDate     string   `json:"first_air_date"`
		LastAirDate      string   `json:"last_air_date"`
		Runtime          *int     `json:"runtime"`
		NumberOfSeasons  *int     `json:"number_of_seasons"`
		NumberOfEpisodes *int     `json:"number_of_episodes"`
		InProduction     *bool    `json:"in_production"`
		Adult            bool     `json:"adult"`
		PosterPath       string   `json:"poster_path"`
		BackdropPath     string   `json:"backdrop_path"`
		VoteAverage      *float64 `json:"vote_average"`
		VoteCount        int      `json:"vote_count"`
		Popularity       *float64 `json:"popularity"`
		Homepage         string   `json:"homepage"`
		Budget           *int64   `json:"budget"`
		Revenue          *int64   `json:"revenue"`
		OriginCountry    []string `json:"origin_country"`
		Genres           []struct {
			Name string `json:"name"`
		} `json:"genres"`
		ExternalIDs *struct {
			IMDbID string `json:"imdb_id"`
			TVDBID *int   `json:"tvdb_id"`
		} `json:"external_ids"`
		Collection *struct {
			ID   int64  `json:"id"`
			Name string `json:"name"`
		} `json:"belongs_to_collection"`
		Credits *struct {
			Cast []struct {
				ID          int64  `json:"id"`
				Name        string `json:"name"`
				Character   string `json:"character"`
				ProfilePath string `json:"profile_path"`
				Order       int    `json:"order"`
			} `json:"cast"`
			Crew []struct {
				ID          int64  `json:"id"`
				Name        string `json:"name"`
				Job         string `json:"job"`
				ProfilePath string `json:"profile_path"`
			} `json:"crew"`
		} `json:"credits"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	title := payload.Title
	origTitle := payload.OriginalTitle
	relDate := payload.ReleaseDate
	if kind == "tv" {
		if title == "" {
			title = payload.Name
		}
		if origTitle == "" {
			origTitle = payload.OriginalName
		}
		if relDate == "" {
			relDate = payload.FirstAirDate
		}
	}
	genres := make([]string, 0, len(payload.Genres))
	for _, g := range payload.Genres {
		if g.Name != "" {
			genres = append(genres, g.Name)
		}
	}
	res := &TitleAggregateResponse{
		Kind:             kind,
		MediaType:        kind,
		TMDBID:           tmdbID,
		Title:            title,
		OriginalTitle:    origTitle,
		OriginalLanguage: payload.OriginalLanguage,
		Overview:         payload.Overview,
		OverviewLang:     shortLang,
		Tagline:          payload.Tagline,
		Status:           payload.Status,
		Type:             payload.Type,
		ContentClass:     "feature_film",
		ReleaseDate:      relDate,
		LastAirDate:      payload.LastAirDate,
		Runtime:          payload.Runtime,
		NumberOfSeasons:  payload.NumberOfSeasons,
		NumberOfEpisodes: payload.NumberOfEpisodes,
		InProduction:     payload.InProduction,
		Adult:            payload.Adult,
		PosterPath:       payload.PosterPath,
		BackdropPath:     payload.BackdropPath,
		Genres:           genres,
		Tags:             []string{},
		OriginCountries:  payload.OriginCountry,
		Homepage:         payload.Homepage,
		Budget:           payload.Budget,
		Revenue:          payload.Revenue,
		Popularity:       payload.Popularity,
		Ratings: TitleAggregateRatings{
			TMDBRating: payload.VoteAverage,
			TMDBVotes:  payload.VoteCount,
		},
		Credits: TitleAggregateCredits{
			Cast:      []TitleAggregateCredit{},
			Directors: []TitleAggregateCredit{},
		},
		Source: "tmdb_live",
	}
	if kind == "tv" {
		res.ContentClass = "scripted_series"
	}
	if len(relDate) >= 4 {
		res.Year, _ = strconv.Atoi(relDate[:4])
	}
	if payload.ExternalIDs != nil {
		res.IMDbID = payload.ExternalIDs.IMDbID
		res.TVDBID = payload.ExternalIDs.TVDBID
	}
	if payload.Collection != nil && payload.Collection.ID > 0 {
		id := payload.Collection.ID
		res.CollectionID = &id
		res.CollectionName = payload.Collection.Name
		res.Collection = &TitleAggregateCollection{ID: id, Name: payload.Collection.Name}
	}
	if payload.Credits != nil {
		for i, c := range payload.Credits.Cast {
			if i >= 15 {
				break
			}
			res.Credits.Cast = append(res.Credits.Cast, TitleAggregateCredit{
				TMDBPersonID: c.ID,
				Name:         c.Name,
				Character:    c.Character,
				Department:   "Acting",
				ProfilePath:  c.ProfilePath,
				Order:        c.Order,
			})
		}
		for _, c := range payload.Credits.Crew {
			if c.Job == "Director" {
				res.Credits.Directors = append(res.Credits.Directors, TitleAggregateCredit{
					TMDBPersonID: c.ID,
					Name:         c.Name,
					Job:          c.Job,
					Department:   "Directing",
					ProfilePath:  c.ProfilePath,
				})
			}
		}
	}
	return res, nil
}
