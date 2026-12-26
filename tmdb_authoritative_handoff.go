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
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var tmdbEpisodeResponsePath = regexp.MustCompile(`^tv/(\d+)/season/(\d+)/episode/(\d+)$`)

func isTMDBAuthenticationFailure(err error) bool {
	if err == nil {
		return false
	}
	message := err.Error()
	return strings.Contains(message, "status 401") || strings.Contains(message, "status 403")
}

func tmdbAuthorityRequestScope(path string, q url.Values) (tmdbAuthorityScope, bool) {
	locale := q.Get("language")
	if locale == "" {
		locale = "en-US"
	}
	scopeKey := url.Values{}
	for k, values := range q {
		if k == "language" || k == "api_key" || k == "append_to_response" || len(values) == 0 {
			continue
		}
		scopeKey.Set(k, values[0])
	}
	if reMovie.MatchString(path) || reTv.MatchString(path) {
		kind, id := pathTmdbID(path)
		profile := "external_ids,credits,keywords"
		if strings.Contains(","+q.Get("append_to_response")+",", ",images,") {
			profile += ",images"
		}
		scopeKey.Set("append_to_response", profile)
		return tmdbAuthorityScope{EntityKind: kind, TMDBID: int64(id), SeasonNumber: -1, EpisodeNumber: -1, Endpoint: kind, Locale: locale, ScopeKey: scopeKey.Encode()}, true
	}
	if m := reSeason.FindStringSubmatch(path); m != nil {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		season, _ := strconv.Atoi(m[2])
		if profile := q.Get("append_to_response"); profile != "" {
			scopeKey.Set("append_to_response", profile)
		}
		return tmdbAuthorityScope{EntityKind: "season", TMDBID: id, SeasonNumber: season, EpisodeNumber: -1, Endpoint: path, Locale: locale, ScopeKey: scopeKey.Encode()}, true
	}
	if m := tmdbEpisodeResponsePath.FindStringSubmatch(path); m != nil {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		season, _ := strconv.Atoi(m[2])
		episode, _ := strconv.Atoi(m[3])
		if profile := q.Get("append_to_response"); profile != "" {
			scopeKey.Set("append_to_response", profile)
		}
		return tmdbAuthorityScope{EntityKind: "episode", TMDBID: id, SeasonNumber: season, EpisodeNumber: episode, Endpoint: path, Locale: locale, ScopeKey: scopeKey.Encode()}, true
	}
	if rePerson.MatchString(path) {
		kind, id := pathTmdbID(path)
		if profile := q.Get("append_to_response"); profile != "" {
			scopeKey.Set("append_to_response", profile)
		}
		return tmdbAuthorityScope{EntityKind: kind, TMDBID: int64(id), SeasonNumber: -1, EpisodeNumber: -1, Endpoint: strings.Split(path, "?")[0], Locale: locale, ScopeKey: scopeKey.Encode()}, true
	}
	return tmdbAuthorityScope{}, false
}

func supersetTMDBAuthorityScope(scope tmdbAuthorityScope, q url.Values) (tmdbAuthorityScope, bool) {
	if extrasAsked(q)["images"] || q.Get("include_image_language") != "" {
		return tmdbAuthorityScope{}, false
	}
	superset := scope
	if scope.EntityKind == "movie" || scope.EntityKind == "tv" {
		if strings.Contains(scope.ScopeKey, "images") {
			return tmdbAuthorityScope{}, false
		}
		parsed, err := url.ParseQuery(scope.ScopeKey)
		if err != nil {
			return tmdbAuthorityScope{}, false
		}
		appendProfile := parsed.Get("append_to_response")
		if appendProfile == "" {
			appendProfile = "external_ids,credits,keywords,images"
		} else {
			appendProfile += ",images"
		}
		parsed.Set("append_to_response", appendProfile)
		superset.ScopeKey = parsed.Encode()
		return superset, true
	}
	if scope.EntityKind == "season" || scope.EntityKind == "episode" || scope.EntityKind == "person" {
		if scope.ScopeKey == "" {
			superset.ScopeKey = "append_to_response=images"
			return superset, true
		}
		parsed, err := url.ParseQuery(scope.ScopeKey)
		if err != nil || strings.Contains(","+parsed.Get("append_to_response")+",", ",images,") {
			return tmdbAuthorityScope{}, false
		}
		if cur := parsed.Get("append_to_response"); cur == "" {
			parsed.Set("append_to_response", "images")
		} else {
			parsed.Set("append_to_response", cur+",images")
		}
		superset.ScopeKey = parsed.Encode()
		return superset, true
	}
	return tmdbAuthorityScope{}, false
}

func (s *server) hasAuthoritativeTables(ctx context.Context) bool {
	if s.pool == nil {
		return false
	}
	var available bool
	return s.pool.QueryRow(ctx, `SELECT to_regclass('catalog.tmdb_authoritative_records') IS NOT NULL AND to_regclass('catalog.tmdb_artwork_paths') IS NOT NULL`).Scan(&available) == nil && available
}

// persistTMDBAuthoritativeFromFetch persists a fetched 200 authoritative response
// directly into catalog.tmdb_authoritative_records (and reconciles canonical fields
// when a catalog.titles row exists), avoiding dual-writes to public.responses.
func (s *server) persistTMDBAuthoritativeFromFetch(ctx context.Context, scope tmdbAuthorityScope, fetchedAt time.Time, body []byte) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	if _, storeErr := storeTMDBAuthoritativeResponse(ctx, tx, scope, fetchedAt, body); storeErr == nil {
		if s.tmdbCatalogueEnabled() {
			if qErr := queueTMDBRelatedDetails(ctx, tx, scope, body); qErr != nil {
				_ = tx.Rollback(ctx)
				return qErr
			}
		}
		return tx.Commit(ctx)
	} else if errors.Is(storeErr, errTMDBAuthorityStale) {
		_ = tx.Rollback(ctx)
		return nil
	} else {
		_ = tx.Rollback(ctx)
	}
	// Fallback when a live /3/* entity is not yet in catalog.titles: store the
	// validated response directly into catalog.tmdb_authoritative_records.
	if err := scope.validate(); err != nil {
		return nil
	}
	if _, err := validateTMDBAuthorityBody(scope, body); err != nil {
		return nil
	}
	sum := sha256.Sum256(body)
	_, err = s.pool.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_records(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response_sha256,response)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb)
ON CONFLICT(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key) DO UPDATE
SET fetched_at=EXCLUDED.fetched_at,response_sha256=EXCLUDED.response_sha256,response=EXCLUDED.response,updated_at=clock_timestamp()
WHERE EXCLUDED.fetched_at>catalog.tmdb_authoritative_records.fetched_at`,
		scope.EntityKind, scope.TMDBID, normalizedSeason(scope), normalizedEpisode(scope),
		scope.Endpoint, scope.Locale, scope.ScopeKey, fetchedAt, hex.EncodeToString(sum[:]), string(body))
	return err
}

// loadTMDBAuthoritativeRecord loads a hydrated authoritative entity for /3/*
// live serving, computing freshness from fetched_at + titleFresh/classify TTL.
func (s *server) loadTMDBAuthoritativeRecord(ctx context.Context, path string, q url.Values) (*storedResponse, bool, error) {
	if !s.hasAuthoritativeTables(ctx) {
		return nil, false, nil
	}
	scope, ok := tmdbAuthorityRequestScope(path, q)
	if !ok {
		return nil, false, nil
	}
	recordScope := scope
	var body []byte
	var fetchedAt time.Time
	queryRecord := func(sc tmdbAuthorityScope) error {
		return s.pool.QueryRow(ctx, `SELECT response,fetched_at FROM catalog.tmdb_authoritative_records
WHERE entity_kind=$1 AND tmdb_id=$2 AND season_number=$3 AND episode_number=$4
AND endpoint=$5 AND locale=$6 AND scope_key=$7`, sc.EntityKind, sc.TMDBID,
			normalizedSeason(sc), normalizedEpisode(sc), sc.Endpoint, sc.Locale, sc.ScopeKey).Scan(&body, &fetchedAt)
	}
	err := queryRecord(recordScope)
	if errors.Is(err, pgx.ErrNoRows) {
		if superset, hasSuperset := supersetTMDBAuthorityScope(scope, q); hasSuperset {
			if supErr := queryRecord(superset); supErr == nil {
				recordScope = superset
				err = nil
			} else if !errors.Is(supErr, pgx.ErrNoRows) {
				err = supErr
			}
		}
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var document map[string]json.RawMessage
	if len(body) == 0 || len(body) > 8<<20 || json.Unmarshal(body, &document) != nil || document == nil {
		return nil, false, nil
	}
	if scope.EntityKind == "movie" || scope.EntityKind == "tv" {
		if err := s.overlayTMDBCanonicalEmptyValues(ctx, scope, document); err != nil {
			return nil, false, err
		}
	}
	asked := extrasAsked(q)
	if err := s.hydrateTMDBArtworkPaths(ctx, recordScope, document, asked["images"]); err != nil {
		return nil, false, err
	}
	if !asked["images"] && scope.EntityKind != "movie" && scope.EntityKind != "tv" {
		delete(document, "images")
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		return nil, false, err
	}
	gz := gzipBytes(encoded)
	sum := sha256.Sum256(gz)
	kind, ttl := classify(path)
	var span time.Duration
	switch kind {
	case "movie", "tv", "season":
		if decoded := decodeBody(encoded); decoded != nil {
			span = titleFresh(kind, decoded)
		} else {
			span = titleFreshLive
		}
	default:
		span = ttl.db
	}
	return &storedResponse{
		status:    http.StatusOK,
		body:      gz,
		etag:      hex.EncodeToString(sum[:]),
		fresh:     fetchedAt.Add(span),
		fetchedAt: fetchedAt,
		kind:      kind,
	}, true, nil
}

// serveTMDBAuthoritativeRecord is an offline strict read. It does not consult
// the expiring HTTP cache and never starts a provider request.
func (s *server) serveTMDBAuthoritativeRecord(w http.ResponseWriter, r *http.Request, path string) bool {
	if !s.hasAuthoritativeTables(r.Context()) {
		return false
	}
	scope, ok := tmdbAuthorityRequestScope(path, r.URL.Query())
	if !ok {
		return false
	}
	recordScope := scope
	var body []byte
	var fetchedAt time.Time
	queryRecord := func(sc tmdbAuthorityScope) error {
		return s.pool.QueryRow(r.Context(), `SELECT response,fetched_at FROM catalog.tmdb_authoritative_records
WHERE entity_kind=$1 AND tmdb_id=$2 AND season_number=$3 AND episode_number=$4
AND endpoint=$5 AND locale=$6 AND scope_key=$7`, sc.EntityKind, sc.TMDBID,
			normalizedSeason(sc), normalizedEpisode(sc), sc.Endpoint, sc.Locale, sc.ScopeKey).Scan(&body, &fetchedAt)
	}
	err := queryRecord(recordScope)
	if errors.Is(err, pgx.ErrNoRows) {
		if superset, hasSuperset := supersetTMDBAuthorityScope(scope, r.URL.Query()); hasSuperset {
			if supErr := queryRecord(superset); supErr == nil {
				recordScope = superset
				err = nil
			} else if !errors.Is(supErr, pgx.ErrNoRows) {
				err = supErr
			}
		}
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	if err != nil {
		if s.log != nil {
			s.log.Error("authoritative catalogue read failed", "kind", scope.EntityKind, "id", scope.TMDBID, "err", err)
		}
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	var document map[string]json.RawMessage
	if len(body) == 0 || len(body) > 8<<20 || json.Unmarshal(body, &document) != nil || document == nil {
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	if scope.EntityKind == "movie" || scope.EntityKind == "tv" {
		if err := s.overlayTMDBCanonicalEmptyValues(r.Context(), scope, document); err != nil {
			writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
			return true
		}
	}
	asked := extrasAsked(r.URL.Query())
	if err := s.hydrateTMDBArtworkPaths(r.Context(), recordScope, document, asked["images"]); err != nil {
		if s.log != nil {
			s.log.Error("authoritative artwork read failed", "kind", scope.EntityKind, "id", scope.TMDBID, "err", err)
		}
		writeCatalogueError(w, http.StatusServiceUnavailable, "catalogue unavailable")
		return true
	}
	if !asked["images"] && scope.EntityKind != "movie" && scope.EntityKind != "tv" {
		delete(document, "images")
	}
	body, _ = json.Marshal(document)
	gz := gzipBytes(body)
	if scope.EntityKind == "movie" || scope.EntityKind == "tv" {
		gz, _ = serveVariant(gz, asked)
		kind, id := scope.EntityKind, int(scope.TMDBID)
		gz, _ = withCatalogueIMDbRating(gz, s.currentCatalogueIMDbRating(r.Context(), kind, id))
	}
	sum := sha256.Sum256(gz)
	writeJSONWithCacheControl(w, r, http.StatusOK, gz, hex.EncodeToString(sum[:]), catalogueTitleCacheControl)
	_ = fetchedAt // retained by the durable record for provenance and freshness ordering.
	return true
}

func (s *server) overlayTMDBCanonicalEmptyValues(ctx context.Context, scope tmdbAuthorityScope, document map[string]json.RawMessage) error {
	var raw []byte
	if err := s.pool.QueryRow(ctx, `SELECT to_jsonb(t) FROM catalog.titles t WHERE kind=$1 AND tmdb_id=$2`, scope.EntityKind, scope.TMDBID).Scan(&raw); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	var canonical map[string]json.RawMessage
	if err := json.Unmarshal(raw, &canonical); err != nil {
		return err
	}
	defaultKeywordKey := "keywords"
	if scope.EntityKind == "tv" {
		defaultKeywordKey = "results"
	}
	if scope.Locale == "en-US" {
		for _, spec := range tmdbScalarSpecs {
			responseField := spec.key
			if scope.EntityKind == "tv" {
				switch spec.key {
				case "title":
					responseField = "name"
				case "original_title":
					responseField = "original_name"
				case "release_date":
					responseField = "first_air_date"
				case "runtime":
					responseField = "episode_run_time"
				}
			}
			providerValue, present := document[responseField]
			if !present || !tmdbRawExplicitEmpty(providerValue) {
				continue
			}
			canonicalValue := canonical[spec.column]
			if len(canonicalValue) == 0 || tmdbRawExplicitEmpty(canonicalValue) {
				continue
			}
			value, err := decodeCanonicalTMDBScalar(canonicalValue, spec.kind)
			if err != nil {
				return err
			}
			var encoded []byte
			if scope.EntityKind == "tv" && spec.key == "runtime" {
				encoded, err = json.Marshal([]any{value})
			} else {
				encoded, err = tmdbCanonicalResponseValue(value, spec.kind, providerValue, defaultKeywordKey)
			}
			if err != nil {
				return err
			}
			document[responseField] = encoded
		}
	}
	if linksRaw, ok := document["external_ids"]; ok {
		var links map[string]json.RawMessage
		if json.Unmarshal(linksRaw, &links) == nil && links != nil {
			for _, field := range []string{"imdb_id", "tvdb_id"} {
				value, present := links[field]
				if !present || !tmdbRawExplicitEmpty(value) {
					continue
				}
				if canonicalValue := canonical[field]; len(canonicalValue) != 0 && !tmdbRawExplicitEmpty(canonicalValue) {
					links[field] = canonicalValue
				}
			}
			if encoded, err := json.Marshal(links); err == nil {
				document["external_ids"] = encoded
			}
		}
	}
	if value, ok := document["imdb_id"]; ok && tmdbRawExplicitEmpty(value) {
		if canonicalID := canonical["imdb_id"]; len(canonicalID) != 0 && !tmdbRawExplicitEmpty(canonicalID) {
			document["imdb_id"] = canonicalID
		}
	}
	return nil
}

func tmdbRawExplicitEmpty(raw json.RawMessage) bool {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return true
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return false
	}
	switch normalized := value.(type) {
	case string:
		return strings.TrimSpace(normalized) == ""
	case []any:
		return len(normalized) == 0
	case map[string]any:
		if len(normalized) == 0 {
			return true
		}
		for _, key := range []string{"keywords", "results"} {
			if rawVal, exists := normalized[key]; exists {
				if rawVal == nil {
					return true
				}
				if values, ok := rawVal.([]any); ok && len(values) == 0 {
					return true
				}
			}
		}
	}
	return false
}

func tmdbCanonicalResponseValue(value any, kind string, providerValue json.RawMessage, defaultKeywordKey string) ([]byte, error) {
	if kind == "named_array" || kind == "language_array" || kind == "keywords" {
		values, ok := value.([]string)
		if !ok {
			return nil, fmt.Errorf("invalid canonical TMDB array")
		}
		key := "name"
		if kind == "language_array" {
			key = "iso_639_1"
		}
		items := make([]map[string]string, 0, len(values))
		for _, item := range values {
			items = append(items, map[string]string{key: item})
		}
		if kind == "keywords" {
			var section map[string]json.RawMessage
			if json.Unmarshal(providerValue, &section) == nil {
				if section == nil {
					section = map[string]json.RawMessage{}
				}
				resultKey := defaultKeywordKey
				if _, ok := section["keywords"]; ok {
					resultKey = "keywords"
				} else if _, ok := section["results"]; ok {
					resultKey = "results"
				}
				section[resultKey], _ = json.Marshal(items)
				return json.Marshal(section)
			}
		}
		return json.Marshal(items)
	}
	return json.Marshal(value)
}

func decodeCanonicalTMDBScalar(raw json.RawMessage, kind string) (any, error) {
	if kind == "named_array" || kind == "language_array" || kind == "keywords" {
		var values []string
		if err := json.Unmarshal(raw, &values); err != nil {
			return nil, err
		}
		return values, nil
	}
	return decodeTMDBScalar(raw, kind)
}

func (s *server) loadPreferredPersonProfiles(ctx context.Context, ids []int64) (map[int64]string, error) {
	profiles := map[int64]string{}
	if len(ids) == 0 {
		return profiles, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (tmdb_id) tmdb_id,path FROM catalog.tmdb_artwork_paths
WHERE entity_kind='person' AND role='profile' AND preferred AND tmdb_id=ANY($1::bigint[])
ORDER BY tmdb_id,observed_at DESC,path`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var personID int64
		var path string
		if err := rows.Scan(&personID, &path); err != nil {
			return nil, err
		}
		profiles[personID] = path
	}
	return profiles, rows.Err()
}

func collectPersonIDsNeedingProfile(people []map[string]json.RawMessage, ids []int64) []int64 {
	for _, person := range people {
		if value, present := person["profile_path"]; present && !tmdbRawExplicitEmpty(value) {
			continue
		}
		var personID int64
		if json.Unmarshal(person["id"], &personID) == nil && personID > 0 {
			ids = append(ids, personID)
		}
	}
	return ids
}

func applyPersonProfiles(people []map[string]json.RawMessage, profiles map[int64]string) {
	for _, person := range people {
		if value, present := person["profile_path"]; present && !tmdbRawExplicitEmpty(value) {
			continue
		}
		var personID int64
		if json.Unmarshal(person["id"], &personID) == nil {
			if path := profiles[personID]; path != "" {
				value, _ := json.Marshal(path)
				person["profile_path"] = value
			}
		}
	}
}

func (s *server) hydrateTMDBCollectionArtwork(ctx context.Context, document map[string]json.RawMessage) error {
	raw, ok := document["belongs_to_collection"]
	if !ok || tmdbRawExplicitEmpty(raw) {
		return nil
	}
	var coll map[string]json.RawMessage
	if json.Unmarshal(raw, &coll) != nil || coll == nil {
		return nil
	}
	var collID int64
	if json.Unmarshal(coll["id"], &collID) != nil || collID <= 0 {
		return nil
	}
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (role) role,path FROM catalog.tmdb_artwork_paths
WHERE entity_kind='collection' AND tmdb_id=$1 AND season_number=-1 AND episode_number=-1 AND role IN ('poster','backdrop') AND preferred
ORDER BY role,observed_at DESC,path`, collID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var role, path string
		if err := rows.Scan(&role, &path); err != nil {
			return err
		}
		key := role + "_path"
		if value, present := coll[key]; !present || tmdbRawExplicitEmpty(value) {
			coll[key], _ = json.Marshal(path)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	document["belongs_to_collection"], _ = json.Marshal(coll)
	return nil
}

func (s *server) hydrateTMDBSeasonPosters(ctx context.Context, tvID int64, document map[string]json.RawMessage) error {
	raw, ok := document["seasons"]
	if !ok {
		return nil
	}
	var seasons []map[string]json.RawMessage
	if json.Unmarshal(raw, &seasons) != nil {
		return nil
	}
	need := make([]int32, 0, len(seasons))
	for _, season := range seasons {
		if value, present := season["poster_path"]; present && !tmdbRawExplicitEmpty(value) {
			continue
		}
		var sn int
		if json.Unmarshal(season["season_number"], &sn) == nil && sn >= 0 {
			need = append(need, int32(sn))
		}
	}
	if len(need) == 0 {
		return nil
	}
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (season_number) season_number,path FROM catalog.tmdb_artwork_paths
WHERE entity_kind='season' AND tmdb_id=$1 AND season_number=ANY($2::integer[]) AND episode_number=-1 AND role='poster' AND preferred
ORDER BY season_number,observed_at DESC,path`, tvID, need)
	if err != nil {
		return err
	}
	defer rows.Close()
	posters := map[int]string{}
	for rows.Next() {
		var sn int
		var path string
		if err := rows.Scan(&sn, &path); err != nil {
			return err
		}
		posters[sn] = path
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, season := range seasons {
		if value, present := season["poster_path"]; present && !tmdbRawExplicitEmpty(value) {
			continue
		}
		var sn int
		if json.Unmarshal(season["season_number"], &sn) == nil {
			if path := posters[sn]; path != "" {
				season["poster_path"], _ = json.Marshal(path)
			}
		}
	}
	document["seasons"], _ = json.Marshal(seasons)
	return nil
}

func (s *server) hydrateTMDBArtworkPaths(ctx context.Context, scope tmdbAuthorityScope, document map[string]json.RawMessage, includeAlternatives bool) error {
	entity, id, season, episode := scope.EntityKind, scope.TMDBID, normalizedSeason(scope), normalizedEpisode(scope)
	rows, err := s.pool.Query(ctx, `SELECT role,path,language,preferred FROM catalog.tmdb_artwork_paths
WHERE entity_kind=$1 AND tmdb_id=$2 AND season_number=$3 AND episode_number=$4
ORDER BY role,preferred DESC,observed_at DESC,path`, entity, id, season, episode)
	if err != nil {
		return err
	}
	type asset struct {
		path, language string
		preferred      bool
	}
	assets := map[string][]asset{}
	for rows.Next() {
		var a asset
		var role string
		if err := rows.Scan(&role, &a.path, &a.language, &a.preferred); err != nil {
			rows.Close()
			return err
		}
		assets[role] = append(assets[role], a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	rootKeys := map[string]string{"poster": "poster_path", "backdrop": "backdrop_path", "still": "still_path", "profile": "profile_path"}
	for role, key := range rootKeys {
		if value, present := document[key]; present && !tmdbRawExplicitEmpty(value) || len(assets[role]) == 0 {
			continue
		}
		for _, a := range assets[role] {
			if a.preferred {
				raw, _ := json.Marshal(a.path)
				document[key] = raw
				break
			}
		}
	}
	if entity == "movie" {
		if err := s.hydrateTMDBCollectionArtwork(ctx, document); err != nil {
			return err
		}
	}
	if entity == "tv" {
		if err := s.hydrateTMDBSeasonPosters(ctx, id, document); err != nil {
			return err
		}
		if raw, ok := document["created_by"]; ok {
			var creators []map[string]json.RawMessage
			if json.Unmarshal(raw, &creators) == nil {
				ids := collectPersonIDsNeedingProfile(creators, nil)
				profiles, err := s.loadPreferredPersonProfiles(ctx, ids)
				if err != nil {
					return err
				}
				if len(profiles) > 0 {
					applyPersonProfiles(creators, profiles)
					document["created_by"], _ = json.Marshal(creators)
				}
			}
		}
	}
	if raw, ok := document["credits"]; ok {
		var credits map[string]json.RawMessage
		if json.Unmarshal(raw, &credits) == nil {
			var ids []int64
			for _, key := range []string{"cast", "crew", "guest_stars"} {
				var people []map[string]json.RawMessage
				if json.Unmarshal(credits[key], &people) == nil {
					ids = collectPersonIDsNeedingProfile(people, ids)
				}
			}
			profiles, err := s.loadPreferredPersonProfiles(ctx, ids)
			if err != nil {
				return err
			}
			if len(profiles) > 0 {
				for _, key := range []string{"cast", "crew", "guest_stars"} {
					var people []map[string]json.RawMessage
					if json.Unmarshal(credits[key], &people) == nil {
						applyPersonProfiles(people, profiles)
						credits[key], _ = json.Marshal(people)
					}
				}
				document["credits"], _ = json.Marshal(credits)
			}
		}
	}
	if raw, ok := document["episodes"]; ok {
		var episodes []map[string]json.RawMessage
		if json.Unmarshal(raw, &episodes) == nil {
			var ids []int64
			var epNumbers []int32
			for _, ep := range episodes {
				if value, present := ep["still_path"]; !present || tmdbRawExplicitEmpty(value) {
					var en int
					if json.Unmarshal(ep["episode_number"], &en) == nil && en >= 0 {
						epNumbers = append(epNumbers, int32(en))
					}
				}
				var guests []map[string]json.RawMessage
				if json.Unmarshal(ep["guest_stars"], &guests) == nil {
					ids = collectPersonIDsNeedingProfile(guests, ids)
				}
			}
			stills := map[int]string{}
			if len(epNumbers) > 0 && season >= 0 {
				sRows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (episode_number) episode_number,path FROM catalog.tmdb_artwork_paths
WHERE entity_kind='episode' AND tmdb_id=$1 AND season_number=$2 AND episode_number=ANY($3::integer[]) AND role='still' AND preferred
ORDER BY episode_number,observed_at DESC,path`, id, season, epNumbers)
				if err != nil {
					return err
				}
				for sRows.Next() {
					var en int
					var path string
					if err := sRows.Scan(&en, &path); err != nil {
						sRows.Close()
						return err
					}
					stills[en] = path
				}
				if err := sRows.Err(); err != nil {
					sRows.Close()
					return err
				}
				sRows.Close()
			}
			profiles, err := s.loadPreferredPersonProfiles(ctx, ids)
			if err != nil {
				return err
			}
			if len(profiles) > 0 || len(stills) > 0 {
				for _, ep := range episodes {
					if value, present := ep["still_path"]; !present || tmdbRawExplicitEmpty(value) {
						var en int
						if json.Unmarshal(ep["episode_number"], &en) == nil {
							if path := stills[en]; path != "" {
								ep["still_path"], _ = json.Marshal(path)
							}
						}
					}
					var guests []map[string]json.RawMessage
					if json.Unmarshal(ep["guest_stars"], &guests) == nil && len(profiles) > 0 {
						applyPersonProfiles(guests, profiles)
						ep["guest_stars"], _ = json.Marshal(guests)
					}
				}
				document["episodes"], _ = json.Marshal(episodes)
			}
		}
	}
	if includeAlternatives && (scope.EntityKind == "movie" || scope.EntityKind == "tv") {
		var images map[string]json.RawMessage
		if raw, ok := document["images"]; ok {
			_ = json.Unmarshal(raw, &images)
		}
		if images == nil {
			images = map[string]json.RawMessage{}
		}
		arrayKeys := map[string]string{"poster": "posters", "backdrop": "backdrops", "logo": "logos"}
		for role, key := range arrayKeys {
			items := make([]map[string]any, 0, len(assets[role]))
			seen := map[string]bool{}
			if raw := images[key]; len(raw) != 0 {
				var existing []map[string]any
				if json.Unmarshal(raw, &existing) == nil {
					for _, item := range existing {
						if p, ok := item["file_path"].(string); ok {
							items = append(items, item)
							seen[p] = true
						}
					}
				}
			}
			for _, a := range assets[role] {
				if !seen[a.path] {
					items = append(items, map[string]any{"file_path": a.path, "iso_639_1": a.language})
					seen[a.path] = true
				}
			}
			if len(items) != 0 {
				raw, _ := json.Marshal(items)
				images[key] = raw
			}
		}
		raw, _ := json.Marshal(images)
		document["images"] = raw
	}
	return nil
}

// enqueueTMDBAuthoritativeResponse persists the full unfiltered body before a
// live handler can remove appended sections or return it to the caller.
func (s *server) enqueueTMDBAuthoritativeResponse(ctx context.Context, path string, q url.Values, res *storedResponse) error {
	if !s.tmdbCatalogueEnabled() || s.pool == nil || res == nil || res.status != 200 {
		return nil
	}
	scope, ok := tmdbAuthorityRequestScope(path, q)
	if !ok {
		return nil
	}
	if err := scope.validate(); err != nil {
		return err
	}
	body := gunzipBytes(res.body)
	var object map[string]json.RawMessage
	if err := json.Unmarshal(body, &object); err != nil || object == nil {
		return fmt.Errorf("invalid TMDB response for authoritative handoff")
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_response_queue
(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb) ON CONFLICT DO NOTHING`, scope.EntityKind, scope.TMDBID,
		normalizedSeason(scope), normalizedEpisode(scope), scope.Endpoint, scope.Locale, scope.ScopeKey,
		res.fetchedAt, string(body))
	return err
}

func (s *server) processTMDBAuthoritativeResponse(ctx context.Context) {
	if !s.tmdbCatalogueEnabled() || s.pool == nil {
		return
	}
	for i := 0; i < 50; i++ {
		if ctx.Err() != nil {
			return
		}
		if !s.processOneTMDBAuthoritativeResponse(ctx) {
			return
		}
	}
}

func (s *server) processOneTMDBAuthoritativeResponse(ctx context.Context) bool {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false
	}
	defer tx.Rollback(ctx)
	var id int64
	var scope tmdbAuthorityScope
	var fetchedAt time.Time
	var body []byte
	err = tx.QueryRow(ctx, `SELECT response_id,entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response
FROM catalog.tmdb_authoritative_response_queue WHERE status='pending' ORDER BY response_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(
		&id, &scope.EntityKind, &scope.TMDBID, &scope.SeasonNumber, &scope.EpisodeNumber,
		&scope.Endpoint, &scope.Locale, &scope.ScopeKey, &fetchedAt, &body)
	if err == pgx.ErrNoRows {
		return false
	}
	if err != nil {
		return false
	}
	if _, err = storeTMDBAuthoritativeResponse(ctx, tx, scope, fetchedAt, body); err != nil {
		_ = tx.Rollback(ctx)
		if errors.Is(err, errTMDBAuthorityStale) {
			_, _ = s.pool.Exec(ctx, `DELETE FROM catalog.tmdb_authoritative_response_queue WHERE response_id=$1`, id)
			return true
		}
		_, _ = s.pool.Exec(ctx, `UPDATE catalog.tmdb_authoritative_response_queue SET status='review',attempts=attempts+1,last_error=left($2,240) WHERE response_id=$1 AND status='pending'`, id, err.Error())
		return true
	}
	if err = queueTMDBRelatedDetails(ctx, tx, scope, body); err != nil {
		return false
	}
	if _, err = tx.Exec(ctx, `DELETE FROM catalog.tmdb_authoritative_response_queue WHERE response_id=$1`, id); err != nil {
		return false
	}
	return tx.Commit(ctx) == nil
}

const (
	maxQueuedCastPerTitle       = 10
	maxTMDBFetchQueueAttempts   = 5
	missingSeasonQueueLowWater  = 1000
	missingSeasonInsertCap      = 500
	missingSeasonScanPageSize   = 100
	missingSeasonMaxPagesPerRun = 10
)

type missingSeasonCursor struct {
	popularity float64
	votes      int
	tmdbID     int64
}

type tmdbFetchQueueItem struct {
	id       int64
	kind     string
	season   int
	episode  int
	endpoint string
	locale   string
	scopeKey string
	token    string
	attempts int
}

func queueTMDBRelatedDetails(ctx context.Context, tx pgx.Tx, scope tmdbAuthorityScope, body []byte) error {
	var root struct {
		Popularity float64 `json:"popularity"`
		Seasons    []struct {
			Number int `json:"season_number"`
		} `json:"seasons"`
		Credits struct {
			Cast []struct {
				ID      int64   `json:"id"`
				Order   int     `json:"order"`
				Profile *string `json:"profile_path"`
			} `json:"cast"`
		} `json:"credits"`
	}
	if err := json.Unmarshal(body, &root); err != nil {
		return err
	}
	const imageProfile = "append_to_response=images"
	queue := func(kind string, id int64, season, episode int, endpoint string, showPop float64) error {
		if _, err := tx.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_fetch_queue(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,show_popularity) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`, kind, id, season, episode, endpoint, scope.Locale, imageProfile, showPop); err != nil {
			return err
		}
		return nil
	}
	if scope.EntityKind == "tv" {
		pop := root.Popularity
		if pop < 0 {
			pop = 0
		}
		// Queue regular seasons (>0) before specials (0) so main seasons always drain first.
		regular := make([]int, 0, len(root.Seasons))
		specials := make([]int, 0, 1)
		seenSeason := map[int]bool{}
		for _, season := range root.Seasons {
			if season.Number < 0 || seenSeason[season.Number] {
				continue
			}
			seenSeason[season.Number] = true
			if season.Number == 0 {
				specials = append(specials, season.Number)
			} else {
				regular = append(regular, season.Number)
			}
		}
		sort.Ints(regular)
		ordered := append(regular, specials...)
		for _, seasonNum := range ordered {
			endpoint := fmt.Sprintf("tv/%d/season/%d", scope.TMDBID, seasonNum)
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM catalog.tmdb_authoritative_records WHERE entity_kind='season' AND tmdb_id=$1 AND season_number=$2 AND episode_number=-1 AND endpoint=$3 AND locale=$4)`, scope.TMDBID, seasonNum, endpoint, scope.Locale).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				if err := queue("season", scope.TMDBID, seasonNum, -1, endpoint, pop); err != nil {
					return err
				}
			}
		}
	}
	// Do NOT auto-enqueue individual episode endpoints from season responses:
	// TMDB's season endpoint already returns still_path for episodes that have one.
	// Only enqueue top-billed cast members missing a profile_path (no crew or guest stars).
	if len(root.Credits.Cast) > 0 {
		type castCandidate struct {
			id      int64
			order   int
			idx     int
			profile *string
		}
		cast := make([]castCandidate, 0, len(root.Credits.Cast))
		for idx, person := range root.Credits.Cast {
			cast = append(cast, castCandidate{id: person.ID, order: person.Order, idx: idx, profile: person.Profile})
		}
		sort.SliceStable(cast, func(i, j int) bool {
			if cast[i].order != cast[j].order {
				return cast[i].order < cast[j].order
			}
			return cast[i].idx < cast[j].idx
		})
		seen := map[int64]bool{}
		checked := 0
		for _, person := range cast {
			if checked >= maxQueuedCastPerTitle {
				break
			}
			if person.id <= 0 || seen[person.id] {
				continue
			}
			seen[person.id] = true
			checked++
			if person.profile != nil && *person.profile != "" {
				continue
			}
			var hasProfile bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM catalog.tmdb_artwork_paths WHERE entity_kind='person' AND tmdb_id=$1 AND role='profile' AND preferred) OR EXISTS(SELECT 1 FROM catalog.tmdb_authoritative_records WHERE entity_kind='person' AND tmdb_id=$1 AND NULLIF(response->>'profile_path','') IS NOT NULL)`, person.id).Scan(&hasProfile); err != nil {
				return err
			}
			if !hasProfile {
				if err := queue("person", person.id, -1, -1, fmt.Sprintf("person/%d", person.id), 0); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// backfillMissingTVSeasons keeps the season fetch queue fed in popularity order
// so TV shows with authoritative records missing season documents self-heal
// without exploding the queue.
func (s *server) backfillMissingTVSeasons(ctx context.Context) {
	if !s.tmdbCatalogueEnabled() || s.pool == nil {
		return
	}
	if _, err := s.enqueueMissingTVSeasons(ctx, missingSeasonInsertCap); err != nil && s.log != nil {
		s.log.Warn("missing season backfill failed", "err", err)
	}
}

func (s *server) enqueueMissingTVSeasons(ctx context.Context, insertCap int) (int, error) {
	if s.pool == nil || insertCap <= 0 {
		return 0, nil
	}
	var ready bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('catalog.titles') IS NOT NULL
		AND to_regclass('catalog.tmdb_authoritative_records') IS NOT NULL
		AND to_regclass('catalog.tmdb_authoritative_fetch_queue') IS NOT NULL`).Scan(&ready); err != nil || !ready {
		return 0, err
	}
	var pendingSeasons int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM (
		SELECT 1 FROM catalog.tmdb_authoritative_fetch_queue
		WHERE status = 'pending' AND entity_kind = 'season'
		LIMIT $1
	) p`, missingSeasonQueueLowWater).Scan(&pendingSeasons); err != nil {
		return 0, err
	}
	if pendingSeasons >= missingSeasonQueueLowWater {
		return 0, nil
	}

	if !s.seasonBackfillMu.TryLock() {
		return 0, nil
	}
	defer s.seasonBackfillMu.Unlock()

	type showRow struct {
		tmdbID      int64
		pop         float64
		cursorPop   float64
		cursorVotes int
		seasons     json.RawMessage
	}
	const imageProfile = "append_to_response=images"
	totalInserted := 0
	for page := 0; page < missingSeasonMaxPagesPerRun && totalInserted < insertCap; page++ {
		var (
			rows pgx.Rows
			err  error
		)
		if s.seasonBackfillCursor == nil {
			rows, err = s.pool.Query(ctx, `SELECT t.tmdb_id,
				COALESCE(t.popularity, 0)::double precision AS pop,
				COALESCE(t.popularity, -1)::double precision AS cursor_pop,
				COALESCE(t.tmdb_votes, -1) AS cursor_votes,
				CASE WHEN jsonb_typeof(r.response->'seasons') = 'array' THEN r.response->'seasons' ELSE '[]'::jsonb END AS seasons
			FROM (
				SELECT tmdb_id, popularity, tmdb_votes
				FROM catalog.titles
				WHERE kind = 'tv'
				ORDER BY (COALESCE(popularity, -1)::double precision) DESC,
				         (COALESCE(tmdb_votes, -1)) DESC,
				         tmdb_id
				LIMIT $1
			) t
			LEFT JOIN catalog.tmdb_authoritative_records r
			  ON r.entity_kind = 'tv'
			 AND r.tmdb_id = t.tmdb_id
			 AND r.season_number = -1
			 AND r.episode_number = -1
			 AND r.endpoint = 'tv'
			 AND r.locale = 'en-US'
			ORDER BY (COALESCE(t.popularity, -1)::double precision) DESC,
			         (COALESCE(t.tmdb_votes, -1)) DESC,
			         t.tmdb_id`, missingSeasonScanPageSize)
		} else {
			cur := s.seasonBackfillCursor
			rows, err = s.pool.Query(ctx, `SELECT t.tmdb_id,
				COALESCE(t.popularity, 0)::double precision AS pop,
				COALESCE(t.popularity, -1)::double precision AS cursor_pop,
				COALESCE(t.tmdb_votes, -1) AS cursor_votes,
				CASE WHEN jsonb_typeof(r.response->'seasons') = 'array' THEN r.response->'seasons' ELSE '[]'::jsonb END AS seasons
			FROM (
				SELECT tmdb_id, popularity, tmdb_votes
				FROM catalog.titles
				WHERE kind = 'tv'
				  AND (
				    (COALESCE(popularity, -1)::double precision) < $1
				    OR ((COALESCE(popularity, -1)::double precision) = $1 AND (COALESCE(tmdb_votes, -1)) < $2)
				    OR ((COALESCE(popularity, -1)::double precision) = $1 AND (COALESCE(tmdb_votes, -1)) = $2 AND tmdb_id > $3)
				  )
				ORDER BY (COALESCE(popularity, -1)::double precision) DESC,
				         (COALESCE(tmdb_votes, -1)) DESC,
				         tmdb_id
				LIMIT $4
			) t
			LEFT JOIN catalog.tmdb_authoritative_records r
			  ON r.entity_kind = 'tv'
			 AND r.tmdb_id = t.tmdb_id
			 AND r.season_number = -1
			 AND r.episode_number = -1
			 AND r.endpoint = 'tv'
			 AND r.locale = 'en-US'
			ORDER BY (COALESCE(t.popularity, -1)::double precision) DESC,
			         (COALESCE(t.tmdb_votes, -1)) DESC,
			         t.tmdb_id`, cur.popularity, cur.votes, cur.tmdbID, missingSeasonScanPageSize)
		}
		if err != nil {
			return totalInserted, err
		}
		shows := make([]showRow, 0, missingSeasonScanPageSize)
		for rows.Next() {
			var sr showRow
			if scanErr := rows.Scan(&sr.tmdbID, &sr.pop, &sr.cursorPop, &sr.cursorVotes, &sr.seasons); scanErr != nil {
				rows.Close()
				return totalInserted, scanErr
			}
			shows = append(shows, sr)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return totalInserted, err
		}
		rows.Close()

		if len(shows) == 0 {
			s.seasonBackfillCursor = nil
			break
		}
		for _, show := range shows {
			var seasonList []struct {
				Number *int `json:"season_number"`
			}
			if err := json.Unmarshal(show.seasons, &seasonList); err != nil {
				s.seasonBackfillCursor = &missingSeasonCursor{popularity: show.cursorPop, votes: show.cursorVotes, tmdbID: show.tmdbID}
				continue
			}
			regular := make([]int, 0, len(seasonList))
			specials := make([]int, 0, 1)
			seen := map[int]bool{}
			for _, se := range seasonList {
				if se.Number == nil || *se.Number < 0 || *se.Number > 10000 || seen[*se.Number] {
					continue
				}
				seen[*se.Number] = true
				if *se.Number == 0 {
					specials = append(specials, *se.Number)
				} else {
					regular = append(regular, *se.Number)
				}
			}
			sort.Ints(regular)
			ordered := append(regular, specials...)
			if len(ordered) > 0 {
				var inserted int
				err := s.pool.QueryRow(ctx, `WITH wanted AS (
					SELECT num, ord
					FROM unnest($2::int[]) WITH ORDINALITY AS u(num, ord)
				), missing AS (
					SELECT w.num, w.ord
					FROM wanted w
					WHERE NOT EXISTS (
						SELECT 1 FROM catalog.tmdb_authoritative_records sr
						WHERE sr.entity_kind = 'season'
						  AND sr.tmdb_id = $1
						  AND sr.season_number = w.num
						  AND sr.episode_number = -1
						  AND sr.endpoint = 'tv/' || $1::text || '/season/' || w.num::text
						  AND sr.locale = 'en-US'
					)
					ORDER BY w.ord
				), ins AS (
					INSERT INTO catalog.tmdb_authoritative_fetch_queue(
						entity_kind, tmdb_id, season_number, episode_number, endpoint, locale, scope_key, show_popularity
					)
					SELECT 'season', $1, m.num, -1, 'tv/' || $1::text || '/season/' || m.num::text, 'en-US', $3, $4
					FROM missing m
					ON CONFLICT DO NOTHING
					RETURNING 1
				)
				SELECT count(*) FROM ins`, show.tmdbID, ordered, imageProfile, show.pop).Scan(&inserted)
				if err != nil {
					return totalInserted, err
				}
				totalInserted += inserted
			}
			s.seasonBackfillCursor = &missingSeasonCursor{popularity: show.cursorPop, votes: show.cursorVotes, tmdbID: show.tmdbID}
			if totalInserted >= insertCap {
				break
			}
		}
		if len(shows) < missingSeasonScanPageSize && totalInserted < insertCap {
			s.seasonBackfillCursor = nil
			break
		}
	}
	if totalInserted > 0 && s.log != nil {
		s.log.Info("missing tv seasons queued", "inserted", totalInserted)
	}
	return totalInserted, nil
}

func enqueueTMDBIdentityResolution(ctx context.Context, tx pgx.Tx, imdb string, claimKind string, claimID int64, ownerKind string, ownerID int64, at time.Time, hash string) error {
	_, err := tx.Exec(ctx, `INSERT INTO catalog.tmdb_identity_resolution_queue(imdb_id,claim_kind,claim_tmdb_id,owner_kind,owner_tmdb_id,fetched_at,response_sha256)
VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, imdb, claimKind, claimID, ownerKind, ownerID, at, hash)
	return err
}

func (s *server) processTMDBIdentityResolution(ctx context.Context) {
	if !s.tmdbCatalogueEnabled() || s.pool == nil {
		return
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return
	}
	var id, claimID, ownerID int64
	var imdb, claimKind, ownerKind, token string
	var at time.Time
	var hash string
	err = tx.QueryRow(ctx, `SELECT resolution_id,imdb_id,claim_kind,claim_tmdb_id,owner_kind,owner_tmdb_id,fetched_at,response_sha256 FROM catalog.tmdb_identity_resolution_queue WHERE (status='pending' AND due_at<=now()) OR (status='processing' AND lease_expires<now()) ORDER BY due_at,resolution_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id, &imdb, &claimKind, &claimID, &ownerKind, &ownerID, &at, &hash)
	if err == pgx.ErrNoRows {
		_ = tx.Rollback(ctx)
		return
	}
	if err != nil {
		_ = tx.Rollback(ctx)
		return
	}
	if err = tx.QueryRow(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status='processing',attempts=attempts+1,lease_token=md5(random()::text||clock_timestamp()::text),lease_expires=now()+interval '2 minutes' WHERE resolution_id=$1 RETURNING lease_token`, id).Scan(&token); err != nil {
		_ = tx.Rollback(ctx)
		return
	}
	if err = tx.Commit(ctx); err != nil {
		return
	}
	path := "find/" + imdb
	q := url.Values{"external_source": {"imdb_id"}, "language": {"en-US"}}
	key, err := canonicalKey(path, q)
	var res *storedResponse
	if err == nil {
		res, err = s.fetchSingle(ctx, key, path, q, "find", true)
	}
	if err != nil {
		status, delay := "pending", "1 minute"
		if isTMDBAuthenticationFailure(err) {
			status, delay = "review", "0 seconds"
		}
		_, _ = s.pool.Exec(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status=$3,due_at=now()+$4::interval,last_error=left($5,240),lease_token=NULL,lease_expires=NULL WHERE resolution_id=$1 AND lease_token=$2`, id, token, status, delay, scrub(err.Error()))
		return
	}
	var matches []tmdbFindMatch
	if res.status == http.StatusOK {
		matches, err = parseTMDBFindMatches(gunzipBytes(res.body))
		if err != nil {
			_, _ = s.pool.Exec(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status='review',last_error=left($3,240),lease_token=NULL,lease_expires=NULL WHERE resolution_id=$1 AND lease_token=$2`, id, token, err.Error())
			return
		}
	}
	s.applyTMDBIdentityResolution(ctx, id, token, imdb, claimKind, claimID, ownerKind, ownerID, at, hash, matches)
}

type tmdbFindMatch struct {
	Kind string
	ID   int64
}

func parseTMDBFindMatches(body []byte) ([]tmdbFindMatch, error) {
	var result struct {
		Movies []struct {
			ID int64 `json:"id"`
		} `json:"movie_results"`
		TV []struct {
			ID int64 `json:"id"`
		} `json:"tv_results"`
	}
	if len(body) == 0 || len(body) > 8<<20 || json.Unmarshal(body, &result) != nil {
		return nil, fmt.Errorf("invalid typed TMDB Find response")
	}
	matches := make([]tmdbFindMatch, 0, len(result.Movies)+len(result.TV))
	for _, v := range result.Movies {
		if v.ID <= 0 {
			return nil, fmt.Errorf("invalid movie identity in TMDB Find")
		}
		matches = append(matches, tmdbFindMatch{Kind: "movie", ID: v.ID})
	}
	for _, v := range result.TV {
		if v.ID <= 0 {
			return nil, fmt.Errorf("invalid TV identity in TMDB Find")
		}
		matches = append(matches, tmdbFindMatch{Kind: "tv", ID: v.ID})
	}
	return matches, nil
}

func (s *server) applyTMDBIdentityResolution(ctx context.Context, queueID int64, token, imdb, claimKind string, claimID int64, ownerKind string, ownerID int64, at time.Time, hash string, matches []tmdbFindMatch) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return
	}
	defer tx.Rollback(ctx)
	var lease bool
	if err := tx.QueryRow(ctx, `SELECT status='processing' AND lease_token=$2 FROM catalog.tmdb_identity_resolution_queue WHERE resolution_id=$1 FOR UPDATE`, queueID, token).Scan(&lease); err != nil || !lease {
		return
	}
	var currentHash string
	var currentAt time.Time
	err = tx.QueryRow(ctx, `SELECT response_sha256,observed_at FROM catalog.tmdb_authoritative_field_state WHERE entity_kind=$1 AND tmdb_id=$2 AND field_name='imdb_id' AND locale='en-US' AND scope_key=''`, claimKind, claimID).Scan(&currentHash, &currentAt)
	if err == nil && (currentHash != hash || !currentAt.Equal(at)) {
		_, _ = tx.Exec(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status='done',last_error='superseded by newer claim',lease_token=NULL,lease_expires=NULL WHERE resolution_id=$1`, queueID)
		_ = tx.Commit(ctx)
		return
	}
	if err != nil && err != pgx.ErrNoRows {
		return
	}
	winnerKind, winnerID := "", int64(0)
	winnerExists := false
	if len(matches) == 1 {
		winnerKind, winnerID = matches[0].Kind, matches[0].ID
	}
	if winnerKind != "" {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2)`, winnerKind, winnerID).Scan(&exists); err != nil {
			return
		}
		if !exists {
			winnerKind = ""
		} else {
			winnerExists = true
		}
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(749381205)`); err != nil {
		return
	}
	var currentOwners []tmdbTitleOwner
	rows, err := tx.Query(ctx, `SELECT kind,tmdb_id FROM catalog.titles WHERE imdb_id=$1 FOR UPDATE`, imdb)
	if err != nil {
		return
	}
	for rows.Next() {
		var o tmdbTitleOwner
		if err := rows.Scan(&o.kind, &o.id); err != nil {
			rows.Close()
			return
		}
		currentOwners = append(currentOwners, o)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return
	}
	rows.Close()
	selected := winnerExists
	if winnerKind != "" {
		for _, o := range currentOwners {
			if o.kind == winnerKind && o.id == winnerID {
				selected = true
			}
		}
		if winnerKind == claimKind && winnerID == claimID {
			selected = true
		}
	}
	if selected {
		var hasAuthoritativeEvidence bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (
 SELECT 1
 FROM catalog.tmdb_authoritative_field_state s
 JOIN catalog.tmdb_authoritative_records r
   ON r.entity_kind=s.entity_kind AND r.tmdb_id=s.tmdb_id
  AND r.response_sha256=s.response_sha256
 WHERE s.entity_kind=$1 AND s.tmdb_id=$2 AND s.field_name='imdb_id'
   AND s.locale='en-US' AND s.scope_key='' AND s.value=to_jsonb($3::text)
   AND r.endpoint=$1 AND r.locale='en-US'
   AND (r.response #>> '{external_ids,imdb_id}'=$3 OR r.response #>> '{imdb_id}'=$3)
)`, winnerKind, winnerID, imdb).Scan(&hasAuthoritativeEvidence)
		if err != nil {
			return
		}
		selected = hasAuthoritativeEvidence
	}
	if selected {
		var winnerObserved time.Time
		err := tx.QueryRow(ctx, `SELECT observed_at FROM catalog.tmdb_authoritative_field_state WHERE entity_kind=$1 AND tmdb_id=$2 AND field_name='imdb_id' AND locale='en-US' AND scope_key=''`, winnerKind, winnerID).Scan(&winnerObserved)
		if err != nil && err != pgx.ErrNoRows {
			return
		}
		if err == nil && winnerObserved.After(at) {
			_, _ = tx.Exec(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status='done',last_error='superseded by newer owner claim',lease_token=NULL,lease_expires=NULL WHERE resolution_id=$1`, queueID)
			_ = tx.Commit(ctx)
			return
		}
		var oldID pgtype.Text
		var oldSource pgtype.Text
		var oldVerified pgtype.Bool
		if err := tx.QueryRow(ctx, `SELECT imdb_id,imdb_id_source,imdb_verified FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, winnerKind, winnerID).Scan(&oldID, &oldSource, &oldVerified); err != nil {
			return
		}
		if oldID.Valid && oldID.String != imdb {
			var protected bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM catalog.titles WHERE imdb_id=$1 AND NOT(kind=$2 AND tmdb_id=$3) AND (imdb_id_source='tmdb_api' OR imdb_verified=true))`, oldID.String, winnerKind, winnerID).Scan(&protected); err != nil {
				return
			}
			if protected {
				selected = false
			}
		}
	}
	if selected {
		if _, err := tx.Exec(ctx, `UPDATE catalog.titles SET imdb_id=NULL,imdb_id_source=NULL,imdb_verified=false WHERE imdb_id=$1 AND NOT(kind=$2 AND tmdb_id=$3)`, imdb, winnerKind, winnerID); err != nil {
			return
		}
		if _, err := tx.Exec(ctx, `UPDATE catalog.titles SET imdb_id=$3,imdb_id_source='tmdb_api',imdb_verified=false WHERE kind=$1 AND tmdb_id=$2 AND (imdb_id IS DISTINCT FROM $3 OR imdb_id_source IS DISTINCT FROM 'tmdb_api' OR imdb_verified IS DISTINCT FROM false)`, winnerKind, winnerID, imdb); err != nil {
			return
		}
		for _, o := range append(currentOwners, tmdbTitleOwner{kind: winnerKind, id: winnerID}) {
			value := "null"
			disposition := "transferred"
			if o.kind == winnerKind && o.id == winnerID {
				b, _ := json.Marshal(imdb)
				value = string(b)
				disposition = "applied"
			}
			if err := writeTMDBFieldState(ctx, tx, o.kind, o.id, "imdb_id", "en-US", at, hash, value); err != nil {
				return
			}
			sc := tmdbAuthorityScope{EntityKind: o.kind, TMDBID: o.id, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: o.kind, Locale: "en-US"}
			if err := saveTMDBIdentityClaim(ctx, tx, sc, "imdb_id", imdb, at, hash, disposition, imdb); err != nil {
				return
			}
			if _, err := syncTMDBTitleProjection(ctx, tx, o.kind, o.id); err != nil {
				return
			}
		}
		_, err = tx.Exec(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status='done',last_error=NULL,lease_token=NULL,lease_expires=NULL WHERE resolution_id=$1`, queueID)
	} else {
		// An ambiguous, empty, non-local, or unsupported Find is not evidence
		// that any existing owner is wrong. Preserve canonical IDs and projections.
		_, err = tx.Exec(ctx, `UPDATE catalog.tmdb_identity_resolution_queue SET status='unresolved',last_error='TMDB Find did not prove a unique local typed owner with matching authoritative evidence',lease_token=NULL,lease_expires=NULL WHERE resolution_id=$1`, queueID)
	}
	if err == nil {
		_ = tx.Commit(ctx)
	}
}

func (s *server) claimNextTMDBAuthoritativeFetch(ctx context.Context) (*tmdbFetchQueueItem, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// Transition expired leases that already hit the max attempt cap straight to review.
	if _, err := tx.Exec(ctx, `UPDATE catalog.tmdb_authoritative_fetch_queue
SET status='review',lease_token=NULL,lease_expires=NULL,last_error=COALESCE(NULLIF(last_error,''),'exceeded max fetch attempts')
WHERE status='processing' AND lease_expires<now() AND attempts>=$1`, maxTMDBFetchQueueAttempts); err != nil {
		return nil, err
	}
	var item tmdbFetchQueueItem
	err = tx.QueryRow(ctx, `SELECT work_id,entity_kind,season_number,episode_number,endpoint,locale,scope_key
FROM catalog.tmdb_authoritative_fetch_queue
WHERE status='processing' AND lease_expires<now()
ORDER BY lease_expires LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(
		&item.id, &item.kind, &item.season, &item.episode, &item.endpoint, &item.locale, &item.scopeKey)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `SELECT work_id,entity_kind,season_number,episode_number,endpoint,locale,scope_key
FROM catalog.tmdb_authoritative_fetch_queue
WHERE status='pending' AND due_at<=now()
ORDER BY (CASE entity_kind WHEN 'season' THEN 0 WHEN 'tv' THEN 1 WHEN 'movie' THEN 2 WHEN 'person' THEN 3 ELSE 4 END),
         show_popularity DESC,
         due_at,
         work_id
LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(
			&item.id, &item.kind, &item.season, &item.episode, &item.endpoint, &item.locale, &item.scopeKey)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := tx.QueryRow(ctx, `UPDATE catalog.tmdb_authoritative_fetch_queue
SET status='processing',attempts=attempts+1,lease_token=md5(random()::text||clock_timestamp()::text),lease_expires=now()+interval '2 minutes'
WHERE work_id=$1 RETURNING lease_token,attempts`, item.id).Scan(&item.token, &item.attempts); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &item, nil
}

// processTMDBAuthoritativeFetch admits one related detail request per tick.
// It shares the same limiter/cooldown and applies the response directly into
// catalog.tmdb_authoritative_records without duplicating into public.responses.
func (s *server) processTMDBAuthoritativeFetch(ctx context.Context) {
	if !s.tmdbCatalogueEnabled() || s.pool == nil {
		return
	}
	item, err := s.claimNextTMDBAuthoritativeFetch(ctx)
	if err != nil || item == nil {
		return
	}
	id, path, locale, token, kind, scopeKey := item.id, item.endpoint, item.locale, item.token, item.kind, item.scopeKey
	q := url.Values{"language": {locale}}
	if scopeKey == "append_to_response=images" {
		q.Set("append_to_response", "images")
	}
	key, err := canonicalKey(path, q)
	var response *storedResponse
	if err == nil {
		response, err = s.fetchSingleWithOptions(ctx, key, path, q, kind, true, fetchOptions{
			skipResponseCache:      true,
			skipAuthoritativeQueue: true,
		})
	}
	status := "done"
	lastError := ""
	if err != nil {
		status = "pending"
		if isTMDBAuthenticationFailure(err) {
			status = "review"
		}
		lastError = scrub(err.Error())
	} else if response != nil && response.status != http.StatusOK {
		status = "review"
		lastError = "TMDB detail returned non-success status"
	} else if response != nil {
		scope, ok := tmdbAuthorityRequestScope(path, q)
		if !ok {
			status = "review"
			lastError = "invalid TMDB authoritative fetch scope"
		} else {
			body := gunzipBytes(response.body)
			applyTx, txErr := s.pool.Begin(ctx)
			if txErr != nil {
				status = "pending"
				lastError = txErr.Error()
			} else {
				_, storeErr := storeTMDBAuthoritativeResponse(ctx, applyTx, scope, response.fetchedAt, body)
				if errors.Is(storeErr, errTMDBAuthorityStale) {
					_ = applyTx.Rollback(ctx)
				} else if storeErr != nil {
					_ = applyTx.Rollback(ctx)
					status = "review"
					lastError = storeErr.Error()
				} else if qErr := queueTMDBRelatedDetails(ctx, applyTx, scope, body); qErr != nil {
					_ = applyTx.Rollback(ctx)
					status = "pending"
					lastError = qErr.Error()
				} else if _, uErr := applyTx.Exec(ctx, `UPDATE catalog.tmdb_authoritative_fetch_queue SET status='done',due_at=now(),last_error=NULL,lease_token=NULL,lease_expires=NULL WHERE work_id=$1 AND status='processing' AND lease_token=$2`, id, token); uErr != nil {
					_ = applyTx.Rollback(ctx)
					status = "pending"
					lastError = uErr.Error()
				} else if cErr := applyTx.Commit(ctx); cErr == nil {
					return
				} else {
					status = "pending"
					lastError = cErr.Error()
				}
			}
		}
	}
	delay := "0 seconds"
	if status == "pending" {
		if item.attempts >= maxTMDBFetchQueueAttempts {
			status = "review"
		} else {
			mins := 1 << (item.attempts - 1)
			if mins > 30 {
				mins = 30
			}
			delay = fmt.Sprintf("%d minutes", mins)
		}
	}
	_, _ = s.pool.Exec(ctx, `UPDATE catalog.tmdb_authoritative_fetch_queue SET status=$2,due_at=now()+$3::interval,last_error=NULLIF($4,''),lease_token=NULL,lease_expires=NULL WHERE work_id=$1 AND status='processing' AND lease_token=$5`, id, status, delay, lastError, token)
}
