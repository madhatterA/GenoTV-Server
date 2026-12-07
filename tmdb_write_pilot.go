package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const tmdbWritePilotRunID = "genometa-tmdb-write-pilot-v1"

type tmdbWritePilotTarget struct {
	kind, path string
	id         int64
	season     int
	episode    int
	locale     string
}

type tmdbWritePilotCall struct {
	Attempt              int      `json:"attempt"`
	Kind                 string   `json:"kind"`
	ID                   int64    `json:"id"`
	Endpoint             string   `json:"endpoint"`
	Status               int      `json:"http_status"`
	Disposition          string   `json:"disposition"`
	FieldsPresent        []string `json:"fields_present"`
	FieldsChanged        []string `json:"fields_changed"`
	FieldsPopulated      []string `json:"fields_populated"`
	FieldsReplaced       []string `json:"fields_replaced_or_cleared"`
	FieldsConfirmed      []string `json:"fields_confirmed"`
	FieldsPopulatedCount int      `json:"fields_populated_count"`
	FieldsChangedCount   int      `json:"fields_changed_count"`
	FieldsReplacedCount  int      `json:"fields_replaced_or_cleared_count"`
	FieldsConfirmedCount int      `json:"fields_confirmed_count"`
	ArtworkPathCount     int      `json:"artwork_path_count"`
	ArtworkRows          int      `json:"artwork_rows"`
	ArtworkChanged       bool     `json:"artwork_changed"`
	ArtworkPaths         any      `json:"saved_artwork_paths"`
	ErrorClass           string   `json:"error_class,omitempty"`
}

func runTMDBCatalogueWritePilot(ctx context.Context) error {
	currentUser, userErr := user.Current()
	username := ""
	if userErr == nil {
		username = currentUser.Username
	}
	if err := validateTMDBWritePilotMode(username, getenv("TMDB_PILOT_SERVER_ONLY", "")); err != nil {
		return err
	}
	return runTMDBWritePilotAfterPreflight(ctx)
}

func validateTMDBWritePilotMode(username, serverOnly string) error {
	if serverOnly != "1" || username != "postgres" {
		return fmt.Errorf("write pilot is restricted to the server postgres account")
	}
	for _, key := range []string{"POPULATION", "TMDB_CATALOGUE_SCHEDULING", "TMDB_CATALOGUE_RECONCILIATION", "TMDB_CATALOGUE_WRITES"} {
		if getenv(key, "off") != "off" {
			return fmt.Errorf("write pilot requires global completion and population flags off")
		}
	}
	return nil
}

func runTMDBWritePilotAfterPreflight(ctx context.Context) error {
	base := getenv("TMDB_BASE", "https://api.themoviedb.org/3")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme != "https" || parsed.Host != "api.themoviedb.org" {
		return fmt.Errorf("write pilot requires the production TMDB HTTPS host")
	}
	if os.Getenv("TMDB_TOKEN") == "" {
		return fmt.Errorf("write pilot requires the existing service TMDB credential")
	}
	log := slog.New(slog.NewJSONHandler(discardWriter{}, nil))
	pool, err := openDB(ctx, getenv("DATABASE_URL", "postgres:///genometa?host=/var/run/postgresql"))
	if err != nil {
		return fmt.Errorf("open pilot database: %w", err)
	}
	defer pool.Close()
	if err := migrate(ctx, pool); err != nil {
		return fmt.Errorf("pilot schema check failed: %w", err)
	}
	run, targets, err := prepareTMDBWritePilot(ctx, pool)
	if err != nil {
		return err
	}
	s := &server{pool: pool, store: newPGStore(pool), log: log,
		tmdb: newTmdbClient(os.Getenv("TMDB_TOKEN"), base, log, pool)}
	s.tmdb.http = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	results := []tmdbWritePilotCall{}
	related := []tmdbWritePilotTarget{}
	for _, target := range targets {
		call, root, callErr := s.runTMDBWritePilotCall(ctx, target)
		results = append(results, call)
		printTMDBWritePilotCall(call)
		if callErr != nil {
			_ = finishTMDBWritePilot(ctx, pool, run, "failed")
			return callErr
		}
		related = append(related, relatedTMDBPilotTargets(target, root)...)
	}
	queue := dedupeTMDBPilotTargets(related)
	seen := map[string]bool{}
	for i := 0; i < len(queue) && len(results) < 5; i++ {
		target := queue[i]
		key := tmdbPilotTargetKey(target)
		if seen[key] {
			continue
		}
		seen[key] = true
		call, root, callErr := s.runTMDBWritePilotCall(ctx, target)
		results = append(results, call)
		printTMDBWritePilotCall(call)
		if callErr != nil {
			_ = finishTMDBWritePilot(ctx, pool, run, "failed")
			return callErr
		}
		for _, next := range relatedTMDBPilotTargets(target, root) {
			if !seen[tmdbPilotTargetKey(next)] {
				queue = append(queue, next)
			}
		}
	}
	if err := finishTMDBWritePilot(ctx, pool, run, "complete"); err != nil {
		return err
	}
	encoded, _ := json.Marshal(map[string]any{"run_id": run, "detail_limit": 5, "attempt_cap": 10, "calls": results})
	fmt.Println(string(encoded))
	return nil
}

func printTMDBWritePilotCall(call tmdbWritePilotCall) {
	encoded, _ := json.Marshal(call)
	fmt.Println(string(encoded))
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func prepareTMDBWritePilot(ctx context.Context, pool interface {
	Begin(context.Context) (pgx.Tx, error)
}) (string, []tmdbWritePilotTarget, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return "", nil, err
	}
	defer tx.Rollback(ctx)
	var prior string
	err = tx.QueryRow(ctx, `SELECT status FROM public.tmdb_authoritative_write_pilot_runs WHERE run_id=$1 FOR UPDATE`, tmdbWritePilotRunID).Scan(&prior)
	if err == nil {
		return "", nil, fmt.Errorf("write pilot already exists in state %s", prior)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", nil, err
	}
	rows, err := tx.Query(ctx, `SELECT kind,tmdb_id FROM (
 SELECT DISTINCT ON(kind) kind,tmdb_id FROM catalog.titles t
 WHERE kind IN ('movie','tv') AND tmdb_id>0
 AND (imdb_id IS NULL OR imdb_id_source IS DISTINCT FROM 'tmdb_api')
 AND NOT EXISTS(SELECT 1 FROM catalog.tmdb_authoritative_records a WHERE a.entity_kind=t.kind AND a.tmdb_id=t.tmdb_id AND a.endpoint=t.kind AND a.locale='en-US' AND a.scope_key LIKE '%images%')
 ORDER BY kind,CASE WHEN imdb_id IS NULL THEN 0 ELSE 1 END,popularity DESC NULLS LAST,tmdb_id
) cohort ORDER BY kind`)
	if err != nil {
		return "", nil, err
	}
	targets := []tmdbWritePilotTarget{}
	for rows.Next() {
		var kind string
		var id int64
		if err := rows.Scan(&kind, &id); err != nil {
			rows.Close()
			return "", nil, err
		}
		targets = append(targets, tmdbWritePilotTarget{kind: kind, id: id, path: fmt.Sprintf("%s/%d", kind, id), season: -1, episode: -1, locale: "en-US"})
	}
	rows.Close()
	if len(targets) != 2 {
		return "", nil, fmt.Errorf("write pilot requires DB-selected movie and TV controls")
	}
	selection, _ := json.Marshal(targets)
	if _, err := tx.Exec(ctx, `INSERT INTO public.tmdb_authoritative_write_pilot_runs(run_id,max_attempts,max_details,selected_targets,status,started_at) VALUES($1,10,5,$2,'running',now())`, tmdbWritePilotRunID, selection); err != nil {
		return "", nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", nil, err
	}
	return tmdbWritePilotRunID, targets, nil
}

func (s *server) runTMDBWritePilotCall(ctx context.Context, target tmdbWritePilotTarget) (tmdbWritePilotCall, map[string]json.RawMessage, error) {
	var call tmdbWritePilotCall
	call.Kind, call.ID, call.Endpoint = target.kind, target.id, target.path
	attempt, err := reserveTMDBWritePilotAttempt(ctx, s.pool, target)
	if err != nil {
		return call, nil, fmt.Errorf("pilot request cap reservation failed")
	}
	call.Attempt = attempt
	q := url.Values{"language": {target.locale}, "append_to_response": {"images"}}
	if target.kind == "movie" || target.kind == "tv" {
		q.Set("append_to_response", "external_ids,credits,keywords,images")
	}
	key, err := canonicalKey(target.path, q)
	if err != nil {
		return call, nil, err
	}
	fetched, err := s.tmdb.fetchOne(ctx, key, target.path, q, target.kind, false)
	if err != nil {
		call.Disposition, call.ErrorClass = "error", scrubPilotError(err)
		_ = s.finishTMDBWritePilotCall(ctx, call)
		return call, nil, err
	}
	call.Status = fetched.status
	if fetched.status != http.StatusOK {
		call.Disposition = "error"
		call.ErrorClass = fmt.Sprintf("http_%d", fetched.status)
		_ = s.finishTMDBWritePilotCall(ctx, call)
		return call, nil, fmt.Errorf("pilot detail returned HTTP %d", fetched.status)
	}
	body := gunzipBytes(fetched.body)
	scope, ok := tmdbAuthorityRequestScope(target.path, q)
	if !ok {
		return call, nil, fmt.Errorf("pilot response scope rejected")
	}
	root, err := validateTMDBAuthorityBody(scope, body)
	if err != nil {
		call.Disposition, call.ErrorClass = "error", "identity_validation"
		_ = s.finishTMDBWritePilotCall(ctx, call)
		return call, nil, err
	}
	call.FieldsPresent = sortedJSONKeys(root)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return call, nil, err
	}
	fetchedAt := time.Now().UTC()
	var beforeDoc, afterDoc map[string]json.RawMessage
	if target.kind == "movie" || target.kind == "tv" {
		if err := tx.QueryRow(ctx, `SELECT to_jsonb(t) FROM catalog.titles t WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, target.kind, target.id).Scan(&beforeDoc); err != nil {
			_ = tx.Rollback(ctx)
			return call, nil, err
		}
	}
	merged, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, fetchedAt, body)
	if err == nil && (target.kind == "movie" || target.kind == "tv") {
		err = tx.QueryRow(ctx, `SELECT to_jsonb(t) FROM catalog.titles t WHERE kind=$1 AND tmdb_id=$2`, target.kind, target.id).Scan(&afterDoc)
	}
	if err == nil {
		err = queueTMDBRelatedDetails(ctx, tx, scope, body)
	}
	if err == nil {
		err = tx.Commit(ctx)
	} else {
		_ = tx.Rollback(ctx)
	}
	if err != nil {
		call.Disposition, call.ErrorClass = "error", "writer_rejected"
		_ = s.finishTMDBWritePilotCall(ctx, call)
		return call, nil, err
	}
	call.FieldsChanged = tmdbPilotResponseFieldNames(merged.ChangedFields)
	call.ArtworkRows, call.ArtworkChanged = merged.ArtworkRows, merged.ArtworkChanged
	changed := map[string]bool{}
	for _, field := range call.FieldsChanged {
		changed[field] = true
	}
	if target.kind == "movie" || target.kind == "tv" {
		for _, field := range tmdbPilotAssertedFields(root) {
			if !changed[field] {
				call.FieldsConfirmed = append(call.FieldsConfirmed, field)
				continue
			}
			column := tmdbPilotColumn(field)
			if pilotJSONEmpty(beforeDoc[column]) && !pilotJSONEmpty(afterDoc[column]) {
				call.FieldsPopulated = append(call.FieldsPopulated, field)
			} else {
				call.FieldsReplaced = append(call.FieldsReplaced, field)
			}
		}
	} else {
		call.FieldsConfirmed = []string{}
	}
	groups, err := extractTMDBArtworkGroups(scope, root)
	if err != nil {
		return call, nil, err
	}
	paths := map[string][]string{}
	for _, group := range groups {
		for _, artwork := range group.Paths {
			paths[artwork.Role] = append(paths[artwork.Role], artwork.Path)
		}
	}
	for role := range paths {
		sort.Strings(paths[role])
		paths[role] = uniqueStrings(paths[role])
	}
	call.ArtworkPaths = paths
	for _, rolePaths := range paths {
		call.ArtworkPathCount += len(rolePaths)
	}
	call.Disposition = "written"
	if len(merged.ChangedFields) == 0 && !merged.ArtworkChanged {
		call.Disposition = "confirmed"
	}
	call.FieldsPopulatedCount = len(call.FieldsPopulated)
	call.FieldsChangedCount = len(call.FieldsChanged)
	call.FieldsReplacedCount = len(call.FieldsReplaced)
	call.FieldsConfirmedCount = len(call.FieldsConfirmed)
	if err := s.finishTMDBWritePilotCall(ctx, call); err != nil {
		return call, nil, err
	}
	return call, root, nil
}

func tmdbPilotAssertedFields(root map[string]json.RawMessage) []string {
	fields := []string{}
	for _, spec := range tmdbScalarSpecs {
		if _, ok := root[spec.key]; ok {
			fields = append(fields, spec.key)
		}
	}
	// TV details use provider aliases for shared canonical columns.
	for provider, canonical := range map[string]string{
		"name": "title", "original_name": "original_title",
		"first_air_date": "release_date", "episode_run_time": "runtime",
	} {
		if _, ok := root[provider]; ok {
			fields = append(fields, canonical)
		}
	}
	var external struct {
		IMDb json.RawMessage `json:"imdb_id"`
		TVDB json.RawMessage `json:"tvdb_id"`
	}
	if raw, ok := root["external_ids"]; ok && json.Unmarshal(raw, &external) == nil {
		if external.IMDb != nil {
			fields = append(fields, "imdb_id")
		}
		if external.TVDB != nil {
			fields = append(fields, "tvdb_id")
		}
	}
	sort.Strings(fields)
	return uniqueStrings(fields)
}

func tmdbPilotColumn(field string) string {
	for _, spec := range tmdbScalarSpecs {
		if field == spec.key {
			return spec.column
		}
	}
	if field == "imdb_id" || field == "tvdb_id" {
		return field
	}
	return field
}

func tmdbPilotResponseFieldNames(columns []string) []string {
	fields := make([]string, 0, len(columns))
	for _, column := range columns {
		field := column
		for _, spec := range tmdbScalarSpecs {
			if column == spec.column {
				field = spec.key
				break
			}
		}
		fields = append(fields, field)
	}
	sort.Strings(fields)
	return uniqueStrings(fields)
}

func pilotJSONEmpty(raw json.RawMessage) bool {
	if len(raw) == 0 || string(raw) == "null" {
		return true
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return false
	}
	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v) == ""
	case []any:
		return len(v) == 0
	case map[string]any:
		return len(v) == 0
	default:
		return false
	}
}

func reserveTMDBWritePilotAttempt(ctx context.Context, pool *pgxpool.Pool, target tmdbWritePilotTarget) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var attempt int
	err = tx.QueryRow(ctx, `UPDATE public.tmdb_authoritative_write_pilot_runs SET reserved_attempts=reserved_attempts+1 WHERE run_id=$1 AND status='running' AND reserved_attempts<max_attempts AND reserved_attempts<10 RETURNING reserved_attempts`, tmdbWritePilotRunID).Scan(&attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("pilot per-run request cap reached")
	}
	if err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO public.tmdb_authoritative_write_pilot_calls(run_id,attempt_no,entity_kind,tmdb_id,season_number,episode_number,endpoint,disposition) VALUES($1,$2,$3,$4,$5,$6,$7,'reserved')`, tmdbWritePilotRunID, attempt, target.kind, target.id, target.season, target.episode, target.path); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return attempt, nil
}

func (s *server) finishTMDBWritePilotCall(ctx context.Context, c tmdbWritePilotCall) error {
	present, _ := json.Marshal(c.FieldsPresent)
	changed, _ := json.Marshal(c.FieldsChanged)
	confirmed, _ := json.Marshal(c.FieldsConfirmed)
	paths, _ := json.Marshal(c.ArtworkPaths)
	_, err := s.pool.Exec(ctx, `UPDATE public.tmdb_authoritative_write_pilot_calls SET http_status=$3,disposition=$4,fields_present=$5,fields_changed=$6,fields_confirmed=$7,saved_artwork_paths=$8,error_class=$9,completed_at=now() WHERE run_id=$1 AND attempt_no=$2`, tmdbWritePilotRunID, c.Attempt, nullableStatus(c.Status), c.Disposition, present, changed, confirmed, paths, c.ErrorClass)
	return err
}

func finishTMDBWritePilot(ctx context.Context, pool interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, run, status string) error {
	_, err := pool.Exec(ctx, `UPDATE public.tmdb_authoritative_write_pilot_runs SET status=$2,finished_at=now() WHERE run_id=$1 AND status='running'`, run, status)
	return err
}

func relatedTMDBPilotTargets(parent tmdbWritePilotTarget, root map[string]json.RawMessage) []tmdbWritePilotTarget {
	var detail struct {
		Seasons []struct {
			Number int `json:"season_number"`
		} `json:"seasons"`
		Episodes []struct {
			Number int     `json:"episode_number"`
			Season int     `json:"season_number"`
			Still  *string `json:"still_path"`
		} `json:"episodes"`
		Credits struct {
			Cast []struct {
				ID      int64   `json:"id"`
				Profile *string `json:"profile_path"`
			} `json:"cast"`
			Crew []struct {
				ID      int64   `json:"id"`
				Profile *string `json:"profile_path"`
			} `json:"crew"`
		} `json:"credits"`
	}
	encoded, _ := json.Marshal(root)
	_ = json.Unmarshal(encoded, &detail)
	targets := []tmdbWritePilotTarget{}
	if parent.kind == "tv" {
		for _, season := range detail.Seasons {
			if season.Number >= 0 {
				targets = append(targets, tmdbWritePilotTarget{kind: "season", id: parent.id, path: fmt.Sprintf("tv/%d/season/%d", parent.id, season.Number), season: season.Number, episode: -1, locale: parent.locale})
			}
		}
	}
	if parent.kind == "season" {
		for _, ep := range detail.Episodes {
			if ep.Number < 0 || (ep.Still != nil && *ep.Still != "") {
				continue
			}
			sn := ep.Season
			if sn < 0 {
				sn = parent.season
			}
			targets = append(targets, tmdbWritePilotTarget{kind: "episode", id: parent.id, path: fmt.Sprintf("tv/%d/season/%d/episode/%d", parent.id, sn, ep.Number), season: sn, episode: ep.Number, locale: parent.locale})
		}
	}
	seen := map[int64]bool{}
	for _, credit := range append(detail.Credits.Cast, detail.Credits.Crew...) {
		if credit.ID <= 0 || seen[credit.ID] || (credit.Profile != nil && *credit.Profile != "") {
			continue
		}
		seen[credit.ID] = true
		targets = append(targets, tmdbWritePilotTarget{kind: "person", id: credit.ID, path: fmt.Sprintf("person/%d", credit.ID), season: -1, episode: -1, locale: parent.locale})
	}
	return targets
}

func dedupeTMDBPilotTargets(in []tmdbWritePilotTarget) []tmdbWritePilotTarget {
	seen := map[string]bool{}
	out := []tmdbWritePilotTarget{}
	for _, t := range in {
		key := tmdbPilotTargetKey(t)
		if !seen[key] {
			seen[key] = true
			out = append(out, t)
		}
	}
	return out
}

func tmdbPilotTargetKey(t tmdbWritePilotTarget) string {
	return fmt.Sprintf("%s|%d|%d|%d", t.kind, t.id, t.season, t.episode)
}

func sortedJSONKeys(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
func uniqueStrings(in []string) []string {
	out := in[:0]
	for _, v := range in {
		if len(out) == 0 || out[len(out)-1] != v {
			out = append(out, v)
		}
	}
	return out
}
func nullableStatus(v int) any {
	if v == 0 {
		return nil
	}
	return v
}
func scrubPilotError(err error) string {
	if err == nil {
		return ""
	}
	if strings.Contains(err.Error(), "status 401") {
		return "http_401"
	}
	if strings.Contains(err.Error(), "status 403") {
		return "http_403"
	}
	return "upstream_or_writer_error"
}

var _ = time.Second
