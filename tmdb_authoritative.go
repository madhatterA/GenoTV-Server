package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var tmdbAuthorityKind = regexp.MustCompile(`^(movie|tv|season|episode|person|collection|company|network)$`)
var tmdbAuthorityEndpoint = regexp.MustCompile(`^[a-z0-9/_-]+$`)
var tmdbAuthorityLocale = regexp.MustCompile(`^[A-Za-z0-9-]*$`)
var errTMDBAuthorityStale = errors.New("stale TMDB authoritative observation")

type tmdbAuthorityScope struct {
	EntityKind    string
	TMDBID        int64
	SeasonNumber  int
	EpisodeNumber int
	Endpoint      string
	Locale        string
	ScopeKey      string
}

type tmdbAuthorityResult struct {
	Changed          bool
	Stale            bool
	ChangedFields    []string
	ArtworkRows      int
	ArtworkChanged   bool
	IdentityConflict bool
	ResponseHash     string
}

type tmdbArtworkPath struct {
	EntityKind    string
	TMDBID        int64
	SeasonNumber  int
	EpisodeNumber int
	Role          string
	Path          string
	Language      string
	Width         *int
	Height        *int
	AspectRatio   *float64
	VoteAverage   *float64
	VoteCount     *int
	FileType      string
	SourceScope   string
	Preferred     bool
	Rank          int
}

type tmdbArtworkGroup struct {
	EntityKind    string
	TMDBID        int64
	SeasonNumber  int
	EpisodeNumber int
	Role          string
	SourceScope   string
	ClearScope    bool
	HasAlternates bool
	Paths         []tmdbArtworkPath
}

func (s tmdbAuthorityScope) validate() error {
	if !tmdbAuthorityKind.MatchString(s.EntityKind) || s.TMDBID <= 0 || !tmdbAuthorityEndpoint.MatchString(s.Endpoint) || !tmdbAuthorityLocale.MatchString(s.Locale) || len(s.ScopeKey) > 512 {
		return fmt.Errorf("invalid TMDB authoritative scope")
	}
	if s.SeasonNumber < -1 || s.EpisodeNumber < -1 || (s.EntityKind == "season" && s.SeasonNumber < 0) || (s.EntityKind == "episode" && (s.SeasonNumber < 0 || s.EpisodeNumber < 0)) {
		return fmt.Errorf("invalid TMDB season/episode scope")
	}
	if s.EntityKind != "season" && s.EntityKind != "episode" && (s.SeasonNumber != -1 || s.EpisodeNumber != -1) {
		return fmt.Errorf("unexpected season/episode numbers")
	}
	return nil
}

func validateTMDBAuthorityBody(scope tmdbAuthorityScope, body []byte) (map[string]json.RawMessage, error) {
	if len(body) == 0 || len(body) > 8<<20 {
		return nil, fmt.Errorf("TMDB body size outside limit")
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil || root == nil {
		return nil, fmt.Errorf("TMDB body is not an object")
	}
	var id int64
	if err := json.Unmarshal(root["id"], &id); err != nil || id <= 0 {
		return nil, fmt.Errorf("TMDB body has no valid identity")
	}
	if scope.EntityKind != "season" && scope.EntityKind != "episode" && id != scope.TMDBID {
		return nil, fmt.Errorf("TMDB identity mismatch")
	}
	if scope.EntityKind == "movie" || scope.EntityKind == "tv" {
		field := "title"
		if scope.EntityKind == "tv" {
			field = "name"
		}
		var title string
		if err := json.Unmarshal(root[field], &title); err != nil || strings.TrimSpace(title) == "" {
			return nil, fmt.Errorf("TMDB title field is missing")
		}
	}
	if scope.EntityKind == "season" {
		var n int
		if err := json.Unmarshal(root["season_number"], &n); err != nil || n != scope.SeasonNumber {
			return nil, fmt.Errorf("TMDB season identity mismatch")
		}
	}
	if scope.EntityKind == "episode" {
		var sn, en int
		if json.Unmarshal(root["season_number"], &sn) != nil || json.Unmarshal(root["episode_number"], &en) != nil || sn != scope.SeasonNumber || en != scope.EpisodeNumber {
			return nil, fmt.Errorf("TMDB episode identity mismatch")
		}
	}
	return root, nil
}

// storeTMDBAuthoritativeResponse stores one complete typed response and applies
// only fields actually present. It must run inside the caller's transaction.
func storeTMDBAuthoritativeResponse(ctx context.Context, tx pgx.Tx, scope tmdbAuthorityScope, fetchedAt time.Time, body []byte) (tmdbAuthorityResult, error) {
	var result tmdbAuthorityResult
	if err := scope.validate(); err != nil {
		return result, err
	}
	root, err := validateTMDBAuthorityBody(scope, body)
	if err != nil {
		return result, err
	}
	sum := sha256.Sum256(body)
	result.ResponseHash = hex.EncodeToString(sum[:])
	var priorAt time.Time
	var priorHash string
	err = tx.QueryRow(ctx, `SELECT fetched_at,response_sha256 FROM catalog.tmdb_authoritative_records WHERE entity_kind=$1 AND tmdb_id=$2 AND season_number=$3 AND episode_number=$4 AND endpoint=$5 AND locale=$6 AND scope_key=$7 FOR UPDATE`, scope.EntityKind, scope.TMDBID, normalizedSeason(scope), normalizedEpisode(scope), scope.Endpoint, scope.Locale, scope.ScopeKey).Scan(&priorAt, &priorHash)
	if err != nil && err != pgx.ErrNoRows {
		return result, err
	}
	if err == nil {
		if fetchedAt.Before(priorAt) || fetchedAt.Equal(priorAt) && priorHash != result.ResponseHash {
			result.Stale = true
			return result, errTMDBAuthorityStale
		}
		if fetchedAt.Equal(priorAt) && priorHash == result.ResponseHash {
			return result, nil
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_records(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response_sha256,response)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb)
ON CONFLICT(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key) DO UPDATE SET fetched_at=EXCLUDED.fetched_at,response_sha256=EXCLUDED.response_sha256,response=EXCLUDED.response,updated_at=clock_timestamp()
WHERE EXCLUDED.fetched_at>catalog.tmdb_authoritative_records.fetched_at`, scope.EntityKind, scope.TMDBID, normalizedSeason(scope), normalizedEpisode(scope), scope.Endpoint, scope.Locale, scope.ScopeKey, fetchedAt, result.ResponseHash, string(body)); err != nil {
		return result, err
	}
	changed, fields, err := applyTMDBAuthorityTitleFields(ctx, tx, scope, fetchedAt, result.ResponseHash, root)
	if err != nil {
		return result, err
	}
	identityChanged, identityFields, identityConflict, oldOwnerKeys, err := applyTMDBAuthorityIdentities(ctx, tx, scope, fetchedAt, result.ResponseHash, root)
	if err != nil {
		return result, err
	}
	result.IdentityConflict = identityConflict
	fields = append(fields, identityFields...)
	if fields == nil {
		fields = []string{}
	}
	result.ChangedFields = fields
	result.Changed = changed || identityChanged
	popularityObserved := false
	for _, f := range fields {
		if f == "popularity" {
			popularityObserved = true
			break
		}
	}
	if result.Changed || len(identityFields) > 0 || popularityObserved {
		if _, err = syncTMDBTitleProjection(ctx, tx, scope.EntityKind, scope.TMDBID); err != nil {
			return result, err
		}
	}
	for _, owner := range oldOwnerKeys {
		if _, err := syncTMDBTitleProjection(ctx, tx, owner.kind, owner.id); err != nil {
			return result, err
		}
	}
	if priorHash != result.ResponseHash {
		groups, err := extractTMDBArtworkGroups(scope, root)
		if err != nil {
			return result, err
		}
		rows, artChanged, err := reconcileTMDBArtwork(ctx, tx, groups, fetchedAt)
		if err != nil {
			return result, err
		}
		result.ArtworkRows = rows
		result.ArtworkChanged = artChanged
	}
	return result, nil
}

type tmdbTitleOwner struct {
	kind string
	id   int64
}

func applyTMDBAuthorityIdentities(ctx context.Context, tx pgx.Tx, scope tmdbAuthorityScope, fetchedAt time.Time, responseHash string, root map[string]json.RawMessage) (bool, []string, bool, []tmdbTitleOwner, error) {
	if (scope.EntityKind != "movie" && scope.EntityKind != "tv") || scope.Endpoint != scope.EntityKind || scope.Locale != "en-US" {
		return false, nil, false, nil, nil
	}
	extRaw, hasExt := root["external_ids"]
	var ext map[string]json.RawMessage
	if hasExt && json.Unmarshal(extRaw, &ext) != nil {
		return false, nil, false, nil, nil
	} // malformed append is independent; full doc remains available for review.
	type claim struct {
		field   string
		value   any
		encoded string
		present bool
		invalid bool
	}
	claims := []claim{}
	imdbRaw, imdbPresent := json.RawMessage(nil), false
	if hasExt {
		if v, ok := ext["imdb_id"]; ok {
			imdbRaw, imdbPresent = v, true
		}
	}
	rootIMDb, rootPresent := root["imdb_id"]
	if !imdbPresent && rootPresent {
		imdbRaw, imdbPresent = rootIMDb, true
	}
	inconsistent := false
	if hasExt && rootPresent && imdbPresent && string(rootIMDb) != "null" && string(imdbRaw) != "null" {
		var a, b string
		if json.Unmarshal(rootIMDb, &a) == nil && json.Unmarshal(imdbRaw, &b) == nil && a != b {
			inconsistent = true
		}
	}
	if imdbPresent {
		var value any
		invalid := false
		if string(imdbRaw) != "null" {
			var id string
			if json.Unmarshal(imdbRaw, &id) != nil || !tmdbIMDbID.MatchString(id) {
				invalid = true
			} else {
				value = id
			}
		}
		claims = append(claims, claim{field: "imdb_id", value: value, encoded: string(imdbRaw), present: true, invalid: invalid || inconsistent})
	}
	if scope.EntityKind == "tv" && hasExt {
		if raw, ok := ext["tvdb_id"]; ok {
			var value any
			invalid := false
			if string(raw) != "null" {
				var id int
				if json.Unmarshal(raw, &id) != nil || id <= 0 || id > math.MaxInt32 {
					invalid = true
				} else {
					value = id
				}
			}
			claims = append(claims, claim{field: "tvdb_id", value: value, encoded: string(raw), present: true, invalid: invalid})
		}
	}
	changed := false
	fields := []string{}
	conflict := false
	ownersToSync := []tmdbTitleOwner{}
	for _, c := range claims {
		var observed time.Time
		err := tx.QueryRow(ctx, `SELECT observed_at FROM catalog.tmdb_authoritative_field_state WHERE entity_kind=$1 AND tmdb_id=$2 AND field_name=$3 AND locale=$4 AND scope_key='' FOR UPDATE`, scope.EntityKind, scope.TMDBID, c.field, scope.Locale).Scan(&observed)
		if err != nil && err != pgx.ErrNoRows {
			return changed, fields, conflict, ownersToSync, err
		}
		if err == nil && !fetchedAt.After(observed) {
			if err := saveTMDBIdentityClaim(ctx, tx, scope, c.field, c.value, fetchedAt, responseHash, "stale", nil); err != nil {
				return changed, fields, conflict, ownersToSync, err
			}
			continue
		}
		disposition := "applied"
		var prior any
		// An explicit provider null is retained in the observation, but it does
		// not erase an established external identifier.
		if c.invalid {
			disposition = "conflict"
		} else if c.value == nil {
			disposition = "preserved_empty"
		}
		if c.field == "imdb_id" {
			var oldID, oldSource pgtype.Text
			var verified pgtype.Bool
			if err := tx.QueryRow(ctx, `SELECT imdb_id,imdb_id_source,imdb_verified FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, scope.EntityKind, scope.TMDBID).Scan(&oldID, &oldSource, &verified); err != nil {
				return changed, fields, conflict, ownersToSync, err
			}
			if oldID.Valid {
				prior = oldID.String
			}
			if c.invalid {
				disposition = "conflict"
			} else if c.value == nil {
				// Preserve canonical ID and its derived associations.
			} else if c.value != nil {
				candidate := c.value.(string)
				if oldID.Valid && oldID.String != candidate && ((verified.Valid && verified.Bool) || (oldSource.Valid && oldSource.String == "manual")) {
					disposition = "conflict"
				}
				var rejected bool
				if disposition == "applied" {
					if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM catalog.reviewed_identity_rejections WHERE kind=$1 AND tmdb_id=$2 AND rejected_imdb_id=$3)`, scope.EntityKind, scope.TMDBID, candidate).Scan(&rejected); err != nil {
						return changed, fields, conflict, ownersToSync, err
					}
					if rejected {
						disposition = "conflict"
					}
				}
				var incompatible bool
				if disposition == "applied" {
					err := tx.QueryRow(ctx, `SELECT EXISTS (
 SELECT 1 FROM catalog.imdb_only_titles WHERE imdb_id=$1 AND (
  (kind IS NOT NULL AND kind<>$2)
  OR ($2='tv' AND COALESCE(imdb_type,'') NOT IN ('tvSeries','tvMiniSeries'))
  OR ($2='movie' AND COALESCE(imdb_type,'') NOT IN ('movie','tvMovie'))
 ))`, candidate, scope.EntityKind).Scan(&incompatible)
					if err != nil && !strings.Contains(err.Error(), "does not exist") {
						return changed, fields, conflict, ownersToSync, err
					}
					if incompatible {
						disposition = "conflict"
					}
				}
				if disposition == "applied" {
					rows, err := tx.Query(ctx, `SELECT kind,tmdb_id,imdb_id_source,imdb_verified FROM catalog.titles WHERE imdb_id=$1 AND NOT(kind=$2 AND tmdb_id=$3) FOR UPDATE`, candidate, scope.EntityKind, scope.TMDBID)
					if err != nil {
						return changed, fields, conflict, ownersToSync, err
					}
					var conflictOwner *tmdbTitleOwner
					for rows.Next() {
						var owner tmdbTitleOwner
						var source pgtype.Text
						var isVerified pgtype.Bool
						if err := rows.Scan(&owner.kind, &owner.id, &source, &isVerified); err != nil {
							rows.Close()
							return changed, fields, conflict, ownersToSync, err
						}
						if source.Valid && source.String == "tmdb_api" || isVerified.Valid && isVerified.Bool {
							disposition = "conflict"
							ownerCopy := owner
							conflictOwner = &ownerCopy
							break
						}
						ownersToSync = append(ownersToSync, owner)
					}
					err = rows.Err()
					rows.Close()
					if err != nil {
						return changed, fields, conflict, ownersToSync, err
					}
					if conflictOwner == nil && len(ownersToSync) > 0 {
						// A title response proves the incoming claim, but it does not prove
						// that a pre-existing legacy owner is the wrong typed title.
						disposition = "conflict"
						owner := ownersToSync[0]
						conflictOwner = &owner
					}
					if conflictOwner != nil {
						if err := enqueueTMDBIdentityResolution(ctx, tx, candidate, scope.EntityKind, scope.TMDBID, conflictOwner.kind, conflictOwner.id, fetchedAt, responseHash); err != nil {
							return changed, fields, conflict, ownersToSync, err
						}
					}
				}
			}
			if disposition == "applied" {
				var nextID, source any
				verifiedValue := false
				if c.value != nil {
					nextID = c.value
					if oldID.Valid && oldID.String == stringValue(c.value) {
						if oldSource.Valid && oldSource.String != "" {
							source = oldSource.String
						} else {
							source = "tmdb_api"
						}
						verifiedValue = verified.Valid && verified.Bool
					} else {
						source = "tmdb_api"
					}
				}
				tag, err := tx.Exec(ctx, `UPDATE catalog.titles SET imdb_id=$3,imdb_id_source=$4,imdb_verified=$5 WHERE kind=$1 AND tmdb_id=$2 AND (imdb_id IS DISTINCT FROM $3 OR imdb_id_source IS DISTINCT FROM $4 OR imdb_verified IS DISTINCT FROM $5)`, scope.EntityKind, scope.TMDBID, nextID, source, verifiedValue)
				if err != nil {
					return changed, fields, conflict, ownersToSync, err
				}
				if oldID.Valid && oldID.String != stringValue(c.value) && scope.EntityKind == "tv" && !(oldSource.Valid && oldSource.String == "tmdb_api") && !(verified.Valid && verified.Bool) && c.value != nil {
					var episodes bool
					if err := tx.QueryRow(ctx, `SELECT to_regclass('catalog.episodes') IS NOT NULL`).Scan(&episodes); err != nil {
						return changed, fields, conflict, ownersToSync, err
					}
					if episodes {
						if _, err := tx.Exec(ctx, `UPDATE catalog.episodes SET series_imdb_id=$2 WHERE series_imdb_id=$1`, oldID.String, c.value); err != nil {
							return changed, fields, conflict, ownersToSync, err
						}
					}
				}
				changed = changed || tag.RowsAffected() > 0
			} else {
				conflict = true
			}
		} else if c.field == "tvdb_id" {
			var old pgtype.Int4
			if err := tx.QueryRow(ctx, `SELECT tvdb_id FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, scope.EntityKind, scope.TMDBID).Scan(&old); err != nil {
				return changed, fields, conflict, ownersToSync, err
			}
			if old.Valid {
				prior = old.Int32
			}
			if c.invalid {
				disposition = "conflict"
			} else if c.value == nil {
				// Preserve canonical ID.
			} else if c.value != nil {
				var owned bool
				if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM catalog.titles WHERE kind='tv' AND tvdb_id=$1 AND NOT(kind=$2 AND tmdb_id=$3))`, c.value, scope.EntityKind, scope.TMDBID).Scan(&owned); err != nil {
					return changed, fields, conflict, ownersToSync, err
				}
				if owned {
					disposition = "conflict"
				}
			}
			if disposition == "applied" {
				var next any = c.value
				tag, err := tx.Exec(ctx, `UPDATE catalog.titles SET tvdb_id=$3 WHERE kind=$1 AND tmdb_id=$2 AND tvdb_id IS DISTINCT FROM $3`, scope.EntityKind, scope.TMDBID, next)
				if err != nil {
					return changed, fields, conflict, ownersToSync, err
				}
				changed = changed || tag.RowsAffected() > 0
			} else if disposition == "conflict" {
				conflict = true
			}
		}
		if err := saveTMDBIdentityClaim(ctx, tx, scope, c.field, c.value, fetchedAt, responseHash, disposition, prior); err != nil {
			return changed, fields, conflict, ownersToSync, err
		}
		if err := writeTMDBFieldState(ctx, tx, scope.EntityKind, scope.TMDBID, c.field, scope.Locale, fetchedAt, responseHash, c.encoded); err != nil {
			return changed, fields, conflict, ownersToSync, err
		}
		if disposition == "applied" {
			fields = append(fields, c.field)
		}
	}
	return changed, fields, conflict, ownersToSync, nil
}

func stringValue(v any) string {
	if x, ok := v.(string); ok {
		return x
	}
	return ""
}
func writeTMDBFieldState(ctx context.Context, tx pgx.Tx, kind string, id int64, field, locale string, at time.Time, hash, value string) error {
	_, err := tx.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_field_state(entity_kind,tmdb_id,field_name,locale,scope_key,observed_at,response_sha256,value) VALUES($1,$2,$3,$4,'',$5,$6,$7::jsonb) ON CONFLICT(entity_kind,tmdb_id,field_name,locale,scope_key) DO UPDATE SET observed_at=EXCLUDED.observed_at,response_sha256=EXCLUDED.response_sha256,value=EXCLUDED.value WHERE EXCLUDED.observed_at>catalog.tmdb_authoritative_field_state.observed_at`, kind, id, field, locale, at, hash, value)
	return err
}
func saveTMDBIdentityClaim(ctx context.Context, tx pgx.Tx, scope tmdbAuthorityScope, field string, value any, at time.Time, hash, disposition string, prior any) error {
	var currentText, priorText any
	if value != nil {
		currentText = fmt.Sprint(value)
	}
	if prior != nil {
		priorText = fmt.Sprint(prior)
	}
	_, err := tx.Exec(ctx, `INSERT INTO catalog.tmdb_identity_claims(entity_kind,tmdb_id,field_name,external_value,fetched_at,response_sha256,disposition,prior_value) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(entity_kind,tmdb_id,field_name,fetched_at,response_sha256) DO UPDATE SET external_value=EXCLUDED.external_value,disposition=EXCLUDED.disposition,prior_value=EXCLUDED.prior_value`, scope.EntityKind, scope.TMDBID, field, currentText, at, hash, disposition, priorText)
	return err
}

func syncTMDBTitleProjection(ctx context.Context, tx pgx.Tx, kind string, id int64) (bool, error) {
	var ready bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.media_search_catalog') IS NOT NULL AND to_regclass('catalog.ratings') IS NOT NULL AND to_regclass('catalog.alt_titles') IS NOT NULL`).Scan(&ready); err != nil || !ready {
		return false, err
	}
	var fullCols int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name IN ('title_norm','search_tsv','former_titles')`).Scan(&fullCols); err != nil {
		return false, err
	}
	var hasPopObserved bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='tmdb_popularity_observed_at')`).Scan(&hasPopObserved); err != nil {
		return false, err
	}
	if fullCols < 3 {
		var hasTitle bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='title')`).Scan(&hasTitle); err != nil {
			return false, err
		}
		popObservedSet := ""
		popObservedCmp := ""
		if hasPopObserved {
			popObservedSet = ",tmdb_popularity_observed_at=CASE WHEN t.popularity IS NOT NULL THEN t.tmdb_api_fetched_at ELSE NULL END"
			popObservedCmp = " OR m.tmdb_popularity_observed_at IS DISTINCT FROM CASE WHEN t.popularity IS NOT NULL THEN t.tmdb_api_fetched_at ELSE NULL END"
		}
		if hasTitle {
			tag, err := tx.Exec(ctx, `UPDATE public.media_search_catalog m SET title=COALESCE(NULLIF(t.title,''),NULLIF(t.original_title,''),m.title),imdb_id=t.imdb_id,imdb_rating=r.imdb_rating,imdb_votes=COALESCE(r.imdb_votes,0),alt_titles=COALESCE(a.titles,'{}'),tmdb_rating=t.tmdb_rating,tmdb_votes=COALESCE(t.tmdb_votes,0),tmdb_popularity=COALESCE(t.popularity,0)`+popObservedSet+`,updated_at=GREATEST(clock_timestamp(),m.updated_at+interval '1 microsecond') FROM catalog.titles t LEFT JOIN catalog.ratings r ON r.imdb_id=t.imdb_id LEFT JOIN LATERAL(SELECT array_agg(title ORDER BY ordering) titles FROM catalog.alt_titles WHERE imdb_id=t.imdb_id) a ON TRUE WHERE t.kind=$1 AND t.tmdb_id=$2 AND m.media_type=t.kind AND m.tmdb_id=t.tmdb_id AND (m.title IS DISTINCT FROM COALESCE(NULLIF(t.title,''),NULLIF(t.original_title,''),m.title) OR m.imdb_id IS DISTINCT FROM t.imdb_id OR m.imdb_rating IS DISTINCT FROM r.imdb_rating OR m.imdb_votes IS DISTINCT FROM COALESCE(r.imdb_votes,0) OR m.alt_titles IS DISTINCT FROM COALESCE(a.titles,'{}') OR m.tmdb_rating IS DISTINCT FROM t.tmdb_rating OR m.tmdb_votes IS DISTINCT FROM COALESCE(t.tmdb_votes,0) OR m.tmdb_popularity IS DISTINCT FROM COALESCE(t.popularity,0)`+popObservedCmp+`)`, kind, id)
			return tag.RowsAffected() > 0, err
		}
		tag, err := tx.Exec(ctx, `UPDATE public.media_search_catalog m SET imdb_id=t.imdb_id,imdb_rating=r.imdb_rating,imdb_votes=COALESCE(r.imdb_votes,0),alt_titles=COALESCE(a.titles,'{}'),tmdb_rating=t.tmdb_rating,tmdb_votes=COALESCE(t.tmdb_votes,0),tmdb_popularity=COALESCE(t.popularity,0)`+popObservedSet+`,updated_at=GREATEST(clock_timestamp(),m.updated_at+interval '1 microsecond') FROM catalog.titles t LEFT JOIN catalog.ratings r ON r.imdb_id=t.imdb_id LEFT JOIN LATERAL(SELECT array_agg(title ORDER BY ordering) titles FROM catalog.alt_titles WHERE imdb_id=t.imdb_id) a ON TRUE WHERE t.kind=$1 AND t.tmdb_id=$2 AND m.media_type=t.kind AND m.tmdb_id=t.tmdb_id AND (m.imdb_id IS DISTINCT FROM t.imdb_id OR m.imdb_rating IS DISTINCT FROM r.imdb_rating OR m.imdb_votes IS DISTINCT FROM COALESCE(r.imdb_votes,0) OR m.alt_titles IS DISTINCT FROM COALESCE(a.titles,'{}') OR m.tmdb_rating IS DISTINCT FROM t.tmdb_rating OR m.tmdb_votes IS DISTINCT FROM COALESCE(t.tmdb_votes,0) OR m.tmdb_popularity IS DISTINCT FROM COALESCE(t.popularity,0)`+popObservedCmp+`)`, kind, id)
		return tag.RowsAffected() > 0, err
	}
	var hasArtworkPaths bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('catalog.tmdb_artwork_paths') IS NOT NULL`).Scan(&hasArtworkPaths); err != nil {
		return false, err
	}
	var hasBackdropCol bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='backdrop_path')`).Scan(&hasBackdropCol); err != nil {
		return false, err
	}
	var hasRatingsRT, hasRatingsMeta bool
	if err := tx.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='catalog' AND table_name='ratings' AND column_name='rt')
		AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='rt_score'),
		EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='catalog' AND table_name='ratings' AND column_name='metacritic')
		AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='media_search_catalog' AND column_name='meta_score')`).Scan(&hasRatingsRT, &hasRatingsMeta); err != nil {
		return false, err
	}
	rtSelectExpr := `NULL::smallint AS next_rt_score`
	rtSet := ``
	rtCmp := ``
	if hasRatingsRT {
		rtSelectExpr = `CASE WHEN r.rt ~ '^[[:space:]]*[0-9]{1,3}[[:space:]]*(%|/100)?[[:space:]]*$' AND substring(r.rt FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::integer BETWEEN 0 AND 100 THEN substring(r.rt FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::smallint ELSE NULL::smallint END AS next_rt_score`
		rtSet = "\n    rt_score = r.next_rt_score,"
		rtCmp = "\n    m.rt_score IS DISTINCT FROM r.next_rt_score OR"
	}
	metaSelectExpr := `NULL::smallint AS next_meta_score`
	metaSet := ``
	metaCmp := ``
	if hasRatingsMeta {
		metaSelectExpr = `CASE WHEN r.metacritic ~ '^[[:space:]]*[0-9]{1,3}[[:space:]]*(%|/100)?[[:space:]]*$' AND substring(r.metacritic FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::integer BETWEEN 0 AND 100 THEN substring(r.metacritic FROM '^[[:space:]]*([0-9]{1,3})[[:space:]]*(?:%|/100)?[[:space:]]*$')::smallint ELSE NULL::smallint END AS next_meta_score`
		metaSet = "\n    meta_score = r.next_meta_score,"
		metaCmp = "\n    m.meta_score IS DISTINCT FROM r.next_meta_score OR"
	}
	posterJoin := `LEFT JOIN LATERAL (SELECT NULL::text AS poster_path) p ON TRUE`
	backdropJoin := `LEFT JOIN LATERAL (SELECT NULL::text AS backdrop_path) b ON TRUE`
	if hasArtworkPaths {
		posterJoin = `LEFT JOIN LATERAL (SELECT a.path AS poster_path FROM catalog.tmdb_artwork_paths a WHERE a.entity_kind=t.kind AND a.tmdb_id=t.tmdb_id AND a.season_number=-1 AND a.episode_number=-1 AND a.role='poster' AND a.preferred=true AND a.path<>'' ORDER BY a.observed_at DESC LIMIT 1) p ON TRUE`
		backdropJoin = `LEFT JOIN LATERAL (SELECT a.path AS backdrop_path FROM catalog.tmdb_artwork_paths a WHERE a.entity_kind=t.kind AND a.tmdb_id=t.tmdb_id AND a.season_number=-1 AND a.episode_number=-1 AND a.role='backdrop' AND a.preferred=true AND a.path<>'' ORDER BY a.observed_at DESC LIMIT 1) b ON TRUE`
	}
	backdropResolvedExpr := ``
	backdropSet := ``
	backdropCmp := ``
	if hasBackdropCol {
		backdropResolvedExpr = "\n         COALESCE(s.next_backdrop_path, m.backdrop_path) AS resolved_backdrop,"
		backdropSet = "\n    backdrop_path = r.resolved_backdrop,"
		backdropCmp = "\n    m.backdrop_path IS DISTINCT FROM r.resolved_backdrop OR"
	}
	query := `
WITH src AS (
  SELECT t.kind,
         t.tmdb_id,
         t.imdb_id,
         COALESCE(NULLIF(t.title, ''), NULLIF(t.original_title, ''), t.kind || ' ' || t.tmdb_id) AS next_title,
         t.original_title AS next_original_title,
         COALESCE(t.genres, '{}'::text[]) AS next_genres,
         t.original_language AS next_original_language,
         COALESCE(t.directors, '{}'::text[]) AS next_directors,
         COALESCE(t.cast_names, '{}'::text[]) AS next_cast,
         EXTRACT(YEAR FROM t.release_date)::smallint AS next_release_year_from_date,
         t.year::smallint AS next_year_fallback,
         t.release_date AS next_release_date,
         COALESCE(a.titles, '{}'::text[]) AS next_alt_titles,
         r.imdb_rating AS next_imdb_rating,
         COALESCE(r.imdb_votes, 0) AS next_imdb_votes,
         ` + rtSelectExpr + `,
         ` + metaSelectExpr + `,
         t.tmdb_rating AS next_tmdb_rating,
         COALESCE(t.tmdb_votes, 0) AS next_tmdb_votes,
         GREATEST(COALESCE(t.popularity, 0), 0) AS next_popularity,
         CASE WHEN t.popularity IS NOT NULL THEN t.tmdb_api_fetched_at ELSE NULL END AS next_popularity_observed_at,
         p.poster_path AS next_poster_path,
         b.backdrop_path AS next_backdrop_path
  FROM catalog.titles t
  LEFT JOIN catalog.ratings r ON r.imdb_id = t.imdb_id
  LEFT JOIN LATERAL (
    SELECT array_agg(dedup.title ORDER BY dedup.ordering, dedup.title) AS titles
    FROM (
      SELECT DISTINCT ON (lower(btrim(x.title))) x.title, x.ordering
      FROM catalog.alt_titles x
      WHERE x.imdb_id = t.imdb_id AND x.title IS NOT NULL AND btrim(x.title) <> ''
      ORDER BY lower(btrim(x.title)), x.ordering, x.title
    ) dedup
  ) a ON TRUE
  ` + posterJoin + `
  ` + backdropJoin + `
  WHERE t.kind = $1 AND t.tmdb_id = $2
),
computed AS (
  SELECT m.media_uid,
         s.*,
         COALESCE(s.next_release_year_from_date, s.next_year_fallback, m.release_year) AS resolved_year,
         COALESCE(s.next_poster_path, m.poster_path) AS resolved_poster,` + backdropResolvedExpr + `
         (
           SELECT COALESCE(array_agg(ft ORDER BY lower(btrim(ft))), '{}'::text[])
           FROM (
             SELECT DISTINCT ON (lower(btrim(val))) val AS ft
             FROM unnest(
               COALESCE(m.former_titles, '{}'::text[])
               || CASE WHEN m.title IS NOT NULL AND btrim(m.title) <> ''
                         AND lower(btrim(m.title)) <> lower(btrim(s.next_title))
                         AND lower(btrim(m.title)) <> lower(btrim(COALESCE(s.next_original_title, '')))
                       THEN ARRAY[m.title] ELSE '{}'::text[] END
               || CASE WHEN m.original_title IS NOT NULL AND btrim(m.original_title) <> ''
                         AND lower(btrim(m.original_title)) <> lower(btrim(s.next_title))
                         AND lower(btrim(m.original_title)) <> lower(btrim(COALESCE(s.next_original_title, '')))
                       THEN ARRAY[m.original_title] ELSE '{}'::text[] END
             ) AS val
             WHERE val IS NOT NULL AND btrim(val) <> ''
               AND lower(btrim(val)) <> lower(btrim(s.next_title))
               AND lower(btrim(val)) <> lower(btrim(COALESCE(s.next_original_title, '')))
             ORDER BY lower(btrim(val))
           ) fdedup
         ) AS resolved_former_titles
  FROM public.media_search_catalog m
  JOIN src s ON m.media_type = s.kind AND m.tmdb_id = s.tmdb_id
),
ranked AS (
  SELECT c.*,
         lower(public.immutable_unaccent(c.next_title)) AS next_title_norm,
         lower(public.immutable_unaccent(COALESCE(c.next_original_title, ''))) AS next_original_title_norm,
         lower(public.immutable_unaccent(c.next_title || ' ' || COALESCE(c.next_original_title, ''))) AS next_trgm_title_text,
         (
           setweight(to_tsvector('simple', public.immutable_unaccent(COALESCE(c.next_title, ''))), 'A') ||
           setweight(to_tsvector('simple', public.immutable_unaccent(COALESCE(c.next_original_title, ''))), 'A') ||
           setweight(to_tsvector('simple', public.immutable_unaccent(array_to_string(c.next_alt_titles || c.resolved_former_titles, ' '))), 'B') ||
           setweight(to_tsvector('simple', public.immutable_unaccent(array_to_string(c.next_directors || c.next_cast, ' '))), 'C')
         ) AS next_search_tsv,
         LEAST(100.0, GREATEST(0.0, 12.0 * (
           0.60 * log(10, GREATEST(c.next_imdb_votes, 0)::numeric + 1) +
           0.25 * log(10, GREATEST(c.next_popularity, 0)::numeric + 1) +
           0.15 * log(10, GREATEST(c.next_tmdb_votes, 0)::numeric + 1) +
           CASE
             WHEN c.next_release_date BETWEEN CURRENT_DATE - 90 AND CURRENT_DATE + 180 THEN 1.0
             WHEN c.next_release_date >= CURRENT_DATE - 365 AND c.next_release_date < CURRENT_DATE - 90 THEN 0.4
             ELSE 0.0
           END
         ) * CASE WHEN COALESCE(c.next_poster_path, (SELECT pm.poster_path FROM public.media_search_catalog pm WHERE pm.media_uid = c.media_uid)) IS NULL
                   OR c.resolved_year IS NULL
                  THEN 0.5 ELSE 1.0 END))::real AS next_rank_score
  FROM computed c
)
UPDATE public.media_search_catalog m
SET imdb_id = r.imdb_id,
    title = r.next_title,
    original_title = r.next_original_title,
    genres = r.next_genres,
    original_language = r.next_original_language,
    director_names = r.next_directors,
    top_cast_names = r.next_cast,
    release_year = r.resolved_year,
    poster_path = r.resolved_poster,` + backdropSet + `
    imdb_rating = r.next_imdb_rating,
    imdb_votes = r.next_imdb_votes,` + rtSet + metaSet + `
    alt_titles = r.next_alt_titles,
    former_titles = r.resolved_former_titles,
    tmdb_rating = r.next_tmdb_rating,
    tmdb_votes = r.next_tmdb_votes,
    tmdb_popularity = r.next_popularity,` + func() string {
		if hasPopObserved {
			return "\n    tmdb_popularity_observed_at = r.next_popularity_observed_at,"
		}
		return ""
	}() + `
    title_norm = r.next_title_norm,
    original_title_norm = r.next_original_title_norm,
    trgm_title_text = r.next_trgm_title_text,
    search_tsv = r.next_search_tsv,
    search_rank_score = r.next_rank_score,
    updated_at = GREATEST(clock_timestamp(), m.updated_at + interval '1 microsecond')
FROM ranked r
WHERE m.media_uid = r.media_uid
  AND (
    m.imdb_id IS DISTINCT FROM r.imdb_id OR
    m.title IS DISTINCT FROM r.next_title OR
    m.original_title IS DISTINCT FROM r.next_original_title OR
    m.genres IS DISTINCT FROM r.next_genres OR
    m.original_language IS DISTINCT FROM r.next_original_language OR
    m.director_names IS DISTINCT FROM r.next_directors OR
    m.top_cast_names IS DISTINCT FROM r.next_cast OR
    m.release_year IS DISTINCT FROM r.resolved_year OR
    m.poster_path IS DISTINCT FROM r.resolved_poster OR` + backdropCmp + `
    m.imdb_rating IS DISTINCT FROM r.next_imdb_rating OR
    m.imdb_votes IS DISTINCT FROM r.next_imdb_votes OR` + rtCmp + metaCmp + `
    m.alt_titles IS DISTINCT FROM r.next_alt_titles OR
    m.former_titles IS DISTINCT FROM r.resolved_former_titles OR
    m.tmdb_rating IS DISTINCT FROM r.next_tmdb_rating OR
    m.tmdb_votes IS DISTINCT FROM r.next_tmdb_votes OR
    m.tmdb_popularity IS DISTINCT FROM r.next_popularity OR` + func() string {
		if hasPopObserved {
			return "\n    m.tmdb_popularity_observed_at IS DISTINCT FROM r.next_popularity_observed_at OR"
		}
		return ""
	}() + `
    m.title_norm IS DISTINCT FROM r.next_title_norm OR
    m.original_title_norm IS DISTINCT FROM r.next_original_title_norm OR
    m.trgm_title_text IS DISTINCT FROM r.next_trgm_title_text OR
    m.search_tsv IS DISTINCT FROM r.next_search_tsv OR
    m.search_rank_score IS DISTINCT FROM r.next_rank_score
  )`
	tag, err := tx.Exec(ctx, query, kind, id)
	return tag.RowsAffected() > 0, err
}

func normalizedSeason(s tmdbAuthorityScope) int {
	if s.SeasonNumber < 0 {
		return -1
	}
	return s.SeasonNumber
}
func normalizedEpisode(s tmdbAuthorityScope) int {
	if s.EpisodeNumber < 0 {
		return -1
	}
	return s.EpisodeNumber
}
func sameJSONHash(raw []byte, digest string) bool { return hashJSON(raw) == digest }
func hashJSON(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}
func nullableJSON(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

type tmdbScalarSpec struct{ key, column, kind string }

var tmdbScalarSpecs = []tmdbScalarSpec{
	{"title", "title", "string"}, {"original_title", "original_title", "string"}, {"original_language", "original_language", "string"},
	{"overview", "overview", "string"}, {"tagline", "tagline", "string"}, {"status", "status", "string"}, {"type", "type", "string"},
	{"release_date", "release_date", "date"}, {"last_air_date", "last_air_date", "date"}, {"runtime", "runtime", "int"},
	{"number_of_seasons", "number_of_seasons", "int"}, {"number_of_episodes", "number_of_episodes", "int"}, {"in_production", "in_production", "bool"}, {"adult", "adult", "bool"},
	{"genres", "genres", "named_array"}, {"keywords", "keywords", "keywords"}, {"production_companies", "production_companies", "named_array"},
	{"production_countries", "production_countries", "named_array"}, {"origin_country", "origin_countries", "string_array"}, {"spoken_languages", "spoken_languages", "language_array"},
	{"networks", "networks", "named_array"}, {"created_by", "created_by", "named_array"}, {"homepage", "homepage", "string"},
	{"budget", "budget", "int64"}, {"revenue", "revenue", "int64"}, {"popularity", "popularity", "float"}, {"vote_average", "tmdb_rating", "float"}, {"vote_count", "tmdb_votes", "int"},
}

func applyTMDBAuthorityTitleFields(ctx context.Context, tx pgx.Tx, scope tmdbAuthorityScope, fetchedAt time.Time, responseHash string, root map[string]json.RawMessage) (bool, []string, error) {
	if (scope.EntityKind != "movie" && scope.EntityKind != "tv") || scope.Endpoint != "movie" && scope.Endpoint != "tv" || scope.Locale != "en-US" {
		return false, nil, nil
	}
	var priorFetchedAt pgtype.Timestamptz
	if err := tx.QueryRow(ctx, `SELECT tmdb_api_fetched_at FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, scope.EntityKind, scope.TMDBID).Scan(&priorFetchedAt); err != nil {
		if err == pgx.ErrNoRows {
			return false, nil, fmt.Errorf("TMDB title canonical row missing")
		}
		return false, nil, err
	}
	if priorFetchedAt.Valid && priorFetchedAt.Time.After(fetchedAt) {
		return false, nil, nil
	}
	keys := make(map[string]json.RawMessage, len(root))
	for k, v := range root {
		keys[k] = v
	}
	if scope.EntityKind == "tv" {
		if v, ok := keys["name"]; ok {
			keys["title"] = v
		}
		if v, ok := keys["original_name"]; ok {
			keys["original_title"] = v
		}
		if v, ok := keys["first_air_date"]; ok {
			keys["release_date"] = v
		}
		if v, ok := keys["episode_run_time"]; ok {
			var ns []int
			if json.Unmarshal(v, &ns) == nil {
				if len(ns) == 0 {
					keys["runtime"] = json.RawMessage("null")
				} else {
					b, _ := json.Marshal(ns[0])
					keys["runtime"] = b
				}
			}
		}
	}
	values := map[string]any{}
	jsonValues := map[string]string{}
	for _, spec := range tmdbScalarSpecs {
		raw, ok := keys[spec.key]
		if !ok {
			continue
		}
		value, err := decodeTMDBScalar(raw, spec.kind)
		if err != nil {
			return false, nil, fmt.Errorf("invalid TMDB field %s: %w", spec.key, err)
		}
		values[spec.column] = value
		jsonValues[spec.column] = string(raw)
	}
	if len(values) == 0 {
		return false, nil, nil
	}
	cols := []string{}
	args := []any{scope.EntityKind, scope.TMDBID}
	fields := []string{}
	canonicalFields := []string{}
	for _, spec := range tmdbScalarSpecs {
		value, ok := values[spec.column]
		if !ok {
			continue
		}
		fields = append(fields, spec.column)
		if preserveTMDBExplicitEmpty(json.RawMessage(jsonValues[spec.column]), value) {
			continue
		}
		cols = append(cols, fmt.Sprintf("%s=$%d", spec.column, len(args)+1))
		args = append(args, value)
		canonicalFields = append(canonicalFields, spec.column)
		if spec.column == "release_date" {
			if dateStr, ok := value.(string); ok && dateStr != "" {
				if parsedDate, parseErr := time.Parse("2006-01-02", dateStr); parseErr == nil {
					cols = append(cols, fmt.Sprintf("year=$%d", len(args)+1))
					args = append(args, parsedDate.Year())
					canonicalFields = append(canonicalFields, "year")
				}
			}
		}
	}
	canonicalChanged := false
	if len(canonicalFields) > 0 {
		fetchedPos := len(args) + 1
		cols = append(cols, fmt.Sprintf("tmdb_api_fetched_at=GREATEST(COALESCE(tmdb_api_fetched_at,'-infinity'::timestamptz),$%d)", fetchedPos))
		args = append(args, fetchedAt)
		where := make([]string, len(canonicalFields))
		hasPopularityField := false
		for i, field := range canonicalFields {
			where[i] = field + " IS DISTINCT FROM $" + fmt.Sprint(i+3)
			if field == "popularity" {
				hasPopularityField = true
			}
		}
		if hasPopularityField {
			where = append(where, fmt.Sprintf("COALESCE(tmdb_api_fetched_at,'-infinity'::timestamptz) < $%d", fetchedPos))
		}
		sql := `UPDATE catalog.titles SET ` + strings.Join(cols, ",") + ` WHERE kind=$1 AND tmdb_id=$2 AND (` + strings.Join(where, " OR ") + `)`
		tag, err := tx.Exec(ctx, sql, args...)
		if err != nil {
			return false, nil, err
		}
		canonicalChanged = tag.RowsAffected() > 0
	}
	sort.Strings(fields)
	return canonicalChanged, fields, nil
}

func preserveTMDBExplicitEmpty(raw json.RawMessage, value any) bool {
	if strings.TrimSpace(string(raw)) == "null" {
		return true
	}
	switch normalized := value.(type) {
	case string:
		return strings.TrimSpace(normalized) == ""
	case []string:
		return len(normalized) == 0
	default:
		return false
	}
}

func decodeTMDBScalar(raw json.RawMessage, kind string) (any, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	switch kind {
	case "string", "date":
		var v string
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		if kind == "date" && v != "" {
			if _, err := time.Parse("2006-01-02", v); err != nil {
				return nil, err
			}
		}
		return v, nil
	case "int":
		var v int
		err := json.Unmarshal(raw, &v)
		return v, err
	case "int64":
		var v int64
		err := json.Unmarshal(raw, &v)
		return v, err
	case "bool":
		var v bool
		err := json.Unmarshal(raw, &v)
		return v, err
	case "float":
		var v float64
		err := json.Unmarshal(raw, &v)
		if err == nil && (math.IsNaN(v) || math.IsInf(v, 0)) {
			err = fmt.Errorf("non-finite")
		}
		return v, err
	case "string_array":
		var v []string
		err := json.Unmarshal(raw, &v)
		return v, err
	case "named_array", "language_array":
		var items []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, err
		}
		out := make([]string, 0, len(items))
		for _, item := range items {
			var v string
			for _, key := range []string{"name", "english_name", "iso_639_1"} {
				if b, ok := item[key]; ok && json.Unmarshal(b, &v) == nil && v != "" {
					break
				}
			}
			if v != "" {
				out = append(out, v)
			}
		}
		return out, nil
	case "keywords":
		var items []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			var section map[string]json.RawMessage
			if sectionErr := json.Unmarshal(raw, &section); sectionErr != nil {
				return nil, err
			}
			wrapped, ok := section["keywords"]
			if !ok {
				wrapped, ok = section["results"]
			}
			if !ok {
				return nil, fmt.Errorf("keywords section has no result array")
			}
			if err := json.Unmarshal(wrapped, &items); err != nil {
				return nil, err
			}
		}
		out := make([]string, 0, len(items))
		for _, item := range items {
			var v string
			if b, ok := item["name"]; ok && json.Unmarshal(b, &v) == nil && v != "" {
				out = append(out, v)
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported scalar type")
	}
}

func tmdbArtworkSource(scope tmdbAuthorityScope, suffix string) string {
	return fmt.Sprintf("%s:%d:%d:%d|%s|%s|%s|%s", scope.EntityKind, scope.TMDBID, normalizedSeason(scope), normalizedEpisode(scope), scope.Endpoint, scope.Locale, scope.ScopeKey, suffix)
}

func extractTMDBArtworkGroups(scope tmdbAuthorityScope, root map[string]json.RawMessage) ([]tmdbArtworkGroup, error) {
	type artworkKey struct {
		entity  string
		id      int64
		season  int
		episode int
		role    string
	}
	groups := []tmdbArtworkGroup{}
	index := map[artworkKey]int{}
	addPreferred := func(entity string, id int64, sn, en int, role, path string) error {
		if path == "" {
			return nil
		}
		if !validTMDBArtworkPath(path) {
			return fmt.Errorf("invalid TMDB artwork path")
		}
		fileType := ""
		if dot := strings.LastIndex(path, "."); dot >= 0 {
			fileType = strings.ToLower(path[dot+1:])
		}
		k := artworkKey{entity: entity, id: id, season: sn, episode: en, role: role}
		if _, exists := index[k]; exists {
			return nil
		}
		index[k] = len(groups)
		groups = append(groups, tmdbArtworkGroup{
			EntityKind:    entity,
			TMDBID:        id,
			SeasonNumber:  sn,
			EpisodeNumber: en,
			Role:          role,
			SourceScope:   "",
			Paths: []tmdbArtworkPath{{
				EntityKind:    entity,
				TMDBID:        id,
				SeasonNumber:  sn,
				EpisodeNumber: en,
				Role:          role,
				Path:          path,
				Language:      "",
				FileType:      fileType,
				SourceScope:   "",
				Preferred:     true,
			}},
		})
		return nil
	}
	addRoot := func(key, role, entity string, id int64, sn, en int) error {
		raw, ok := root[key]
		if !ok || string(raw) == "null" {
			return nil
		}
		var v string
		if err := json.Unmarshal(raw, &v); err != nil {
			return fmt.Errorf("invalid TMDB artwork path")
		}
		if v == "" {
			return nil
		}
		return addPreferred(entity, id, sn, en, role, v)
	}
	// Validate images section if present; skip non-preferred gallery arrays because
	// catalog.tmdb_authoritative_records.response->'images' already serves them.
	// If a root preferred path is absent, fall back to the first gallery entry.
	addFirstImageFallback := func(images map[string]json.RawMessage, arrKey, role, entity string, id int64, sn, en int) error {
		raw, ok := images[arrKey]
		if !ok {
			return nil
		}
		var arr []json.RawMessage
		if err := json.Unmarshal(raw, &arr); err != nil {
			return fmt.Errorf("invalid artwork set")
		}
		if len(arr) == 0 {
			return nil
		}
		var item map[string]json.RawMessage
		if err := json.Unmarshal(arr[0], &item); err != nil {
			return err
		}
		var path string
		if err := json.Unmarshal(item["file_path"], &path); err != nil || !validTMDBArtworkPath(path) {
			return fmt.Errorf("invalid TMDB artwork path")
		}
		return addPreferred(entity, id, sn, en, role, path)
	}
	addRankedAlternates := func(images map[string]json.RawMessage, arrKey, role, entity string, id int64, sn, en int) error {
		raw, ok := images[arrKey]
		if !ok {
			return nil
		}
		var arr []json.RawMessage
		if err := json.Unmarshal(raw, &arr); err != nil {
			return fmt.Errorf("invalid artwork set")
		}
		if len(arr) == 0 {
			return nil
		}
		type altCandidate struct {
			path        tmdbArtworkPath
			voteCount   int
			voteAverage float64
		}
		k := artworkKey{entity: entity, id: id, season: sn, episode: en, role: role}
		primaryPath := ""
		if idx, exists := index[k]; exists && len(groups[idx].Paths) > 0 {
			primaryPath = groups[idx].Paths[0].Path
		}
		seen := map[string]struct{}{}
		candidates := make([]altCandidate, 0, len(arr))
		for _, entry := range arr {
			var item map[string]json.RawMessage
			if err := json.Unmarshal(entry, &item); err != nil {
				return err
			}
			var path string
			if err := json.Unmarshal(item["file_path"], &path); err != nil || !validTMDBArtworkPath(path) {
				return fmt.Errorf("invalid TMDB artwork path")
			}
			if primaryPath == "" {
				if err := addPreferred(entity, id, sn, en, role, path); err != nil {
					return err
				}
				primaryPath = path
				continue
			}
			if path == primaryPath {
				continue
			}
			lang := ""
			if rawLang, ok := item["iso_639_1"]; ok && string(rawLang) != "null" {
				var l string
				if json.Unmarshal(rawLang, &l) == nil {
					lang = strings.ToLower(strings.TrimSpace(l))
				}
			}
			if lang != "en" && lang != "fa" && lang != "" {
				continue
			}
			dedupKey := lang + "|" + path
			if _, dup := seen[dedupKey]; dup {
				continue
			}
			seen[dedupKey] = struct{}{}
			fileType := ""
			if dot := strings.LastIndex(path, "."); dot >= 0 {
				fileType = strings.ToLower(path[dot+1:])
			}
			var widthPtr, heightPtr, vcPtr *int
			var arPtr, vaPtr *float64
			var vc int
			var va float64
			if v, ok := item["width"]; ok && string(v) != "null" {
				var n int
				if json.Unmarshal(v, &n) == nil && n >= 0 {
					widthPtr = &n
				}
			}
			if v, ok := item["height"]; ok && string(v) != "null" {
				var n int
				if json.Unmarshal(v, &n) == nil && n >= 0 {
					heightPtr = &n
				}
			}
			if v, ok := item["aspect_ratio"]; ok && string(v) != "null" {
				var f float64
				if json.Unmarshal(v, &f) == nil && f >= 0 && !math.IsNaN(f) && !math.IsInf(f, 0) {
					arPtr = &f
				}
			}
			if v, ok := item["vote_average"]; ok && string(v) != "null" {
				var f float64
				if json.Unmarshal(v, &f) == nil && f >= 0 && !math.IsNaN(f) && !math.IsInf(f, 0) {
					vaPtr = &f
					va = f
				}
			}
			if v, ok := item["vote_count"]; ok && string(v) != "null" {
				var n int
				if json.Unmarshal(v, &n) == nil && n >= 0 {
					vcPtr = &n
					vc = n
				}
			}
			candidates = append(candidates, altCandidate{
				path: tmdbArtworkPath{
					EntityKind:    entity,
					TMDBID:        id,
					SeasonNumber:  sn,
					EpisodeNumber: en,
					Role:          role,
					Path:          path,
					Language:      lang,
					Width:         widthPtr,
					Height:        heightPtr,
					AspectRatio:   arPtr,
					VoteAverage:   vaPtr,
					VoteCount:     vcPtr,
					FileType:      fileType,
					SourceScope:   "images",
					Preferred:     false,
				},
				voteCount:   vc,
				voteAverage: va,
			})
		}
		if idx, exists := index[k]; exists {
			groups[idx].HasAlternates = true
			sort.Slice(candidates, func(i, j int) bool {
				if candidates[i].voteCount != candidates[j].voteCount {
					return candidates[i].voteCount > candidates[j].voteCount
				}
				if candidates[i].voteAverage != candidates[j].voteAverage {
					return candidates[i].voteAverage > candidates[j].voteAverage
				}
				return candidates[i].path.Path < candidates[j].path.Path
			})
			picked := make([]tmdbArtworkPath, 0, 4)
			used := make([]bool, len(candidates))
			for _, wantLang := range []string{"fa", "en", ""} {
				for i, c := range candidates {
					if !used[i] && c.path.Language == wantLang && len(picked) < 4 {
						used[i] = true
						picked = append(picked, c.path)
						break
					}
				}
			}
			for i, c := range candidates {
				if !used[i] && len(picked) < 4 {
					used[i] = true
					picked = append(picked, c.path)
				}
			}
			for i := range picked {
				picked[i].Rank = i + 1
				groups[idx].Paths = append(groups[idx].Paths, picked[i])
			}
		}
		return nil
	}
	if scope.EntityKind == "movie" || scope.EntityKind == "tv" {
		if err := addRoot("poster_path", "poster", scope.EntityKind, scope.TMDBID, -1, -1); err != nil {
			return nil, err
		}
		if err := addRoot("backdrop_path", "backdrop", scope.EntityKind, scope.TMDBID, -1, -1); err != nil {
			return nil, err
		}
		if v, ok := root["images"]; ok {
			var images map[string]json.RawMessage
			if json.Unmarshal(v, &images) != nil {
				return nil, fmt.Errorf("invalid images section")
			}
			for _, pair := range [][2]string{{"posters", "poster"}, {"backdrops", "backdrop"}} {
				if err := addRankedAlternates(images, pair[0], pair[1], scope.EntityKind, scope.TMDBID, -1, -1); err != nil {
					return nil, err
				}
			}
			if err := addFirstImageFallback(images, "logos", "logo", scope.EntityKind, scope.TMDBID, -1, -1); err != nil {
				return nil, err
			}
		}
	}
	if scope.EntityKind == "season" || scope.EntityKind == "episode" {
		role, key, arrKey := "poster", "poster_path", "posters"
		if scope.EntityKind == "episode" {
			role, key, arrKey = "still", "still_path", "stills"
		}
		if err := addRoot(key, role, scope.EntityKind, scope.TMDBID, scope.SeasonNumber, scope.EpisodeNumber); err != nil {
			return nil, err
		}
		if raw, ok := root["images"]; ok {
			var images map[string]json.RawMessage
			if json.Unmarshal(raw, &images) != nil {
				return nil, fmt.Errorf("invalid images section")
			}
			if err := addFirstImageFallback(images, arrKey, role, scope.EntityKind, scope.TMDBID, scope.SeasonNumber, scope.EpisodeNumber); err != nil {
				return nil, err
			}
		}
	}
	if raw, ok := root["seasons"]; ok {
		var seasons []map[string]json.RawMessage
		if json.Unmarshal(raw, &seasons) != nil {
			return nil, fmt.Errorf("invalid season list")
		}
		for _, season := range seasons {
			var sn int
			if json.Unmarshal(season["season_number"], &sn) != nil || sn < 0 {
				continue
			}
			var path string
			if json.Unmarshal(season["poster_path"], &path) == nil && path != "" {
				if err := addPreferred("season", scope.TMDBID, sn, -1, "poster", path); err != nil {
					return nil, fmt.Errorf("invalid season artwork path")
				}
			}
		}
	}
	if raw, ok := root["credits"]; ok {
		var credits map[string]json.RawMessage
		if json.Unmarshal(raw, &credits) != nil {
			return nil, fmt.Errorf("invalid credits section")
		}
		for _, list := range []string{"cast", "crew", "guest_stars"} {
			if v, ok := credits[list]; ok {
				var people []map[string]json.RawMessage
				if json.Unmarshal(v, &people) != nil {
					return nil, fmt.Errorf("invalid credits people")
				}
				for _, person := range people {
					var id int64
					var path string
					if json.Unmarshal(person["id"], &id) != nil || id <= 0 || json.Unmarshal(person["profile_path"], &path) != nil || path == "" {
						continue
					}
					if err := addPreferred("person", id, -1, -1, "profile", path); err != nil {
						return nil, fmt.Errorf("invalid profile path")
					}
				}
			}
		}
	}
	if raw, ok := root["episodes"]; ok {
		var eps []map[string]json.RawMessage
		if json.Unmarshal(raw, &eps) != nil {
			return nil, fmt.Errorf("invalid episode list")
		}
		for _, ep := range eps {
			var sn, en int
			var path string
			if json.Unmarshal(ep["season_number"], &sn) != nil {
				sn = scope.SeasonNumber
			}
			if json.Unmarshal(ep["episode_number"], &en) != nil || en < 0 {
				continue
			}
			if json.Unmarshal(ep["still_path"], &path) == nil && path != "" {
				if err := addPreferred("episode", scope.TMDBID, sn, en, "still", path); err != nil {
					return nil, fmt.Errorf("invalid episode still path")
				}
			}
			if rawGuests, ok := ep["guest_stars"]; ok {
				var guests []map[string]json.RawMessage
				if json.Unmarshal(rawGuests, &guests) != nil {
					return nil, fmt.Errorf("invalid episode guest stars")
				}
				for _, guest := range guests {
					var personID int64
					var profile string
					if json.Unmarshal(guest["id"], &personID) != nil || personID <= 0 {
						continue
					}
					if value, ok := guest["profile_path"]; !ok || string(value) == "null" {
						continue
					} else if json.Unmarshal(value, &profile) != nil || !validTMDBArtworkPath(profile) {
						return nil, fmt.Errorf("invalid guest profile path")
					}
					if err := addPreferred("person", personID, -1, -1, "profile", profile); err != nil {
						return nil, fmt.Errorf("invalid guest profile path")
					}
				}
			}
		}
	}
	if scope.EntityKind == "person" {
		if err := addRoot("profile_path", "profile", "person", scope.TMDBID, -1, -1); err != nil {
			return nil, err
		}
		if raw, ok := root["images"]; ok {
			var images map[string]json.RawMessage
			if json.Unmarshal(raw, &images) != nil {
				return nil, fmt.Errorf("invalid person images section")
			}
			if err := addFirstImageFallback(images, "profiles", "profile", "person", scope.TMDBID, -1, -1); err != nil {
				return nil, fmt.Errorf("invalid profile image set")
			}
		}
	}
	if scope.EntityKind == "collection" {
		for key, role := range map[string]string{"poster_path": "poster", "backdrop_path": "backdrop"} {
			if err := addRoot(key, role, "collection", scope.TMDBID, -1, -1); err != nil {
				return nil, err
			}
		}
	}
	if scope.EntityKind == "company" || scope.EntityKind == "network" {
		if err := addRoot("logo_path", "logo", scope.EntityKind, scope.TMDBID, -1, -1); err != nil {
			return nil, err
		}
	}
	if raw, ok := root["belongs_to_collection"]; ok && string(raw) != "null" {
		var collection map[string]json.RawMessage
		if json.Unmarshal(raw, &collection) != nil {
			return nil, fmt.Errorf("invalid collection section")
		}
		var id int64
		if json.Unmarshal(collection["id"], &id) != nil || id <= 0 {
			return nil, fmt.Errorf("invalid collection identity")
		}
		for key, role := range map[string]string{"poster_path": "poster", "backdrop_path": "backdrop"} {
			if value, ok := collection[key]; ok && string(value) != "null" {
				var path string
				if json.Unmarshal(value, &path) != nil || !validTMDBArtworkPath(path) {
					return nil, fmt.Errorf("invalid collection artwork path")
				}
				if err := addPreferred("collection", id, -1, -1, role, path); err != nil {
					return nil, fmt.Errorf("invalid collection artwork path")
				}
			}
		}
	}
	for key, entity := range map[string]string{"production_companies": "company", "networks": "network"} {
		if raw, ok := root[key]; ok {
			var items []map[string]json.RawMessage
			if json.Unmarshal(raw, &items) != nil {
				return nil, fmt.Errorf("invalid %s artwork entities", key)
			}
			for _, item := range items {
				var id int64
				if json.Unmarshal(item["id"], &id) != nil || id <= 0 {
					continue
				}
				if value, ok := item["logo_path"]; ok && string(value) != "null" {
					var path string
					if json.Unmarshal(value, &path) != nil || !validTMDBArtworkPath(path) {
						return nil, fmt.Errorf("invalid logo path")
					}
					if err := addPreferred(entity, id, -1, -1, "logo", path); err != nil {
						return nil, fmt.Errorf("invalid logo path")
					}
				}
			}
		}
	}
	if raw, ok := root["created_by"]; ok {
		var people []map[string]json.RawMessage
		if json.Unmarshal(raw, &people) != nil {
			return nil, fmt.Errorf("invalid creator list")
		}
		for _, person := range people {
			var id int64
			if json.Unmarshal(person["id"], &id) != nil || id <= 0 {
				continue
			}
			if value, ok := person["profile_path"]; ok && string(value) != "null" {
				var path string
				if json.Unmarshal(value, &path) != nil || !validTMDBArtworkPath(path) {
					return nil, fmt.Errorf("invalid creator profile path")
				}
				if err := addPreferred("person", id, -1, -1, "profile", path); err != nil {
					return nil, fmt.Errorf("invalid creator profile path")
				}
			}
		}
	}
	return groups, nil
}

func validTMDBArtworkPath(path string) bool {
	return len(path) > 1 && strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "//") && !strings.ContainsAny(path, "?#") && !strings.Contains(path, "/../") && !strings.Contains(path, "/./") && !strings.HasPrefix(strings.ToLower(path), "http://") && !strings.HasPrefix(strings.ToLower(path), "https://")
}

func reconcileTMDBArtwork(ctx context.Context, tx pgx.Tx, groups []tmdbArtworkGroup, observedAt time.Time) (int, bool, error) {
	rows := 0
	changed := false
	var hasRankCol bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='catalog' AND table_name='tmdb_artwork_paths' AND column_name='rank')`).Scan(&hasRankCol); err != nil {
		return 0, false, err
	}
	for _, g := range groups {
		if len(g.Paths) == 0 {
			continue
		}
		var primary *tmdbArtworkPath
		alternates := make([]tmdbArtworkPath, 0, len(g.Paths))
		for i := range g.Paths {
			if g.Paths[i].Preferred {
				if primary == nil {
					primary = &g.Paths[i]
				}
			} else {
				alternates = append(alternates, g.Paths[i])
			}
		}
		if primary != nil {
			// Demote or remove only prior preferred/root rows; never wipe ranked source_scope='images' alternates.
			delTag, err := tx.Exec(ctx, `DELETE FROM catalog.tmdb_artwork_paths
WHERE entity_kind=$1 AND tmdb_id=$2 AND season_number=$3 AND episode_number=$4 AND role=$5
  AND (preferred = true OR (language = '' AND source_scope = ''))
  AND NOT (language = '' AND source_scope = '' AND path = $6)`,
				primary.EntityKind, primary.TMDBID, primary.SeasonNumber, primary.EpisodeNumber, primary.Role, primary.Path)
			if err != nil {
				return rows, changed, err
			}
			if delTag.RowsAffected() > 0 {
				changed = true
			}
			var insTag interface{ RowsAffected() int64 }
			if hasRankCol {
				insTag, err = tx.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,season_number,episode_number,role,path,language,width,height,aspect_ratio,vote_average,vote_count,file_type,source_scope,preferred,rank,observed_at)
VALUES($1,$2,$3,$4,$5,$6,'',$7,$8,$9,$10,$11,$12,'',true,0,$13)
ON CONFLICT(entity_kind,tmdb_id,season_number,episode_number,role,language,source_scope,path) DO UPDATE
SET preferred=true, rank=0, observed_at=EXCLUDED.observed_at
WHERE catalog.tmdb_artwork_paths.preferred IS DISTINCT FROM true OR catalog.tmdb_artwork_paths.rank IS DISTINCT FROM 0`,
					primary.EntityKind, primary.TMDBID, primary.SeasonNumber, primary.EpisodeNumber, primary.Role, primary.Path,
					primary.Width, primary.Height, primary.AspectRatio, primary.VoteAverage, primary.VoteCount, primary.FileType, observedAt)
			} else {
				insTag, err = tx.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,season_number,episode_number,role,path,language,width,height,aspect_ratio,vote_average,vote_count,file_type,source_scope,preferred,observed_at)
VALUES($1,$2,$3,$4,$5,$6,'',$7,$8,$9,$10,$11,$12,'',true,$13)
ON CONFLICT(entity_kind,tmdb_id,season_number,episode_number,role,language,source_scope,path) DO UPDATE
SET preferred=true, observed_at=EXCLUDED.observed_at
WHERE catalog.tmdb_artwork_paths.preferred IS DISTINCT FROM true`,
					primary.EntityKind, primary.TMDBID, primary.SeasonNumber, primary.EpisodeNumber, primary.Role, primary.Path,
					primary.Width, primary.Height, primary.AspectRatio, primary.VoteAverage, primary.VoteCount, primary.FileType, observedAt)
			}
			if err != nil {
				return rows, changed, err
			}
			rows++
			if insTag.RowsAffected() > 0 {
				changed = true
			}
		}
		if g.HasAlternates {
			// Replace stale ranked alternates only when the incoming payload explicitly included non-empty images.
			keepKeys := make([]string, 0, len(alternates))
			for _, alt := range alternates {
				keepKeys = append(keepKeys, alt.Language+"|"+alt.Path)
			}
			delAlt, err := tx.Exec(ctx, `DELETE FROM catalog.tmdb_artwork_paths
WHERE entity_kind=$1 AND tmdb_id=$2 AND season_number=$3 AND episode_number=$4 AND role=$5
  AND source_scope='images' AND preferred=false
  AND NOT ((language || '|' || path) = ANY($6::text[]))`,
				g.EntityKind, g.TMDBID, g.SeasonNumber, g.EpisodeNumber, g.Role, keepKeys)
			if err != nil {
				return rows, changed, err
			}
			if delAlt.RowsAffected() > 0 {
				changed = true
			}
			for _, alt := range alternates {
				var altTag interface{ RowsAffected() int64 }
				if hasRankCol {
					altTag, err = tx.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,season_number,episode_number,role,path,language,width,height,aspect_ratio,vote_average,vote_count,file_type,source_scope,preferred,rank,observed_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'images',false,$14,$15)
ON CONFLICT(entity_kind,tmdb_id,season_number,episode_number,role,language,source_scope,path) DO UPDATE
SET preferred=false, rank=EXCLUDED.rank, width=EXCLUDED.width, height=EXCLUDED.height, aspect_ratio=EXCLUDED.aspect_ratio, vote_average=EXCLUDED.vote_average, vote_count=EXCLUDED.vote_count, observed_at=EXCLUDED.observed_at
WHERE catalog.tmdb_artwork_paths.preferred IS DISTINCT FROM false OR catalog.tmdb_artwork_paths.rank IS DISTINCT FROM EXCLUDED.rank`,
						alt.EntityKind, alt.TMDBID, alt.SeasonNumber, alt.EpisodeNumber, alt.Role, alt.Path, alt.Language,
						alt.Width, alt.Height, alt.AspectRatio, alt.VoteAverage, alt.VoteCount, alt.FileType, alt.Rank, observedAt)
				} else {
					altTag, err = tx.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,season_number,episode_number,role,path,language,width,height,aspect_ratio,vote_average,vote_count,file_type,source_scope,preferred,observed_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'images',false,$14)
ON CONFLICT(entity_kind,tmdb_id,season_number,episode_number,role,language,source_scope,path) DO UPDATE
SET preferred=false, observed_at=EXCLUDED.observed_at
WHERE catalog.tmdb_artwork_paths.preferred IS DISTINCT FROM false`,
						alt.EntityKind, alt.TMDBID, alt.SeasonNumber, alt.EpisodeNumber, alt.Role, alt.Path, alt.Language,
						alt.Width, alt.Height, alt.AspectRatio, alt.VoteAverage, alt.VoteCount, alt.FileType, observedAt)
				}
				if err != nil {
					return rows, changed, err
				}
				rows++
				if altTag.RowsAffected() > 0 {
					changed = true
				}
			}
		}
	}
	return rows, changed, nil
}
