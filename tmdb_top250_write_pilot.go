package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const tmdbTop250RunID = "genometa-tmdb-top250x250-20261207-v2"
const tmdbTop250CohortSourceRunID = "genometa-tmdb-top250x250-20261207-v1"

type tmdbTop250Target struct {
	Index      int    `json:"index"`
	Kind       string `json:"kind"`
	ID         int64  `json:"tmdb_id"`
	PreRowHash string `json:"pre_row_sha256"`
}

type tmdbTop250Field struct {
	Name          string          `json:"name"`
	Class         string          `json:"class"`
	Before        json.RawMessage `json:"before"`
	After         json.RawMessage `json:"after"`
	ProviderValue json.RawMessage `json:"provider_value"`
}

var tmdbTop250PilotDDL = []string{
	`CREATE TABLE IF NOT EXISTS public.tmdb_authoritative_bulk_pilot_runs (
 run_id text PRIMARY KEY CHECK (run_id IN ('genometa-tmdb-top250x250-20261207-v1','genometa-tmdb-top250x250-20261207-v2')),
 status text NOT NULL CHECK (status IN ('running','paused_auth','paused_throttle','complete','complete_with_errors')),
 selected_targets jsonb NOT NULL CHECK (jsonb_typeof(selected_targets)='array'),
 cohort_sha256 text NOT NULL CHECK (cohort_sha256 ~ '^[0-9a-f]{64}$'),
 max_attempts integer NOT NULL CHECK (max_attempts=500),
 reserved_attempts integer NOT NULL DEFAULT 0 CHECK (reserved_attempts BETWEEN 0 AND 500),
 started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz
)`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_runs DROP CONSTRAINT IF EXISTS tmdb_authoritative_bulk_pilot_runs_run_id_check`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_runs ADD CONSTRAINT tmdb_authoritative_bulk_pilot_runs_run_id_check CHECK (run_id IN ('genometa-tmdb-top250x250-20261207-v1','genometa-tmdb-top250x250-20261207-v2'))`,
	`CREATE TABLE IF NOT EXISTS public.tmdb_authoritative_bulk_pilot_calls (
 run_id text NOT NULL REFERENCES public.tmdb_authoritative_bulk_pilot_runs(run_id),
 target_index integer NOT NULL CHECK (target_index BETWEEN 1 AND 500),
 entity_kind text NOT NULL CHECK (entity_kind IN ('movie','tv')),
 tmdb_id bigint NOT NULL CHECK (tmdb_id>0),
 pre_row_sha256 text NOT NULL CHECK (pre_row_sha256 ~ '^[0-9a-f]{64}$'),
 status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','reserved','cached','written','confirmed','error','baseline_drift','unknown')),
 http_attempt_no integer,
 http_status integer,
 error_class text,
 locale text NOT NULL DEFAULT 'en-US', scope_key text NOT NULL,
 fetched_at timestamptz, response_sha256 text,
 observation_outcome text,
 canonical_before jsonb, canonical_after jsonb,
 field_report jsonb NOT NULL DEFAULT '[]'::jsonb,
 missing_db_fields jsonb NOT NULL DEFAULT '[]'::jsonb,
 empty_provider_fields jsonb NOT NULL DEFAULT '[]'::jsonb,
 json_only_fields jsonb NOT NULL DEFAULT '[]'::jsonb,
 section_state jsonb NOT NULL DEFAULT '{}'::jsonb,
 artwork_paths jsonb NOT NULL DEFAULT '{}'::jsonb,
 artwork_before jsonb NOT NULL DEFAULT '[]'::jsonb,
 artwork_after jsonb NOT NULL DEFAULT '[]'::jsonb,
 artwork_added integer NOT NULL DEFAULT 0,
 artwork_removed integer NOT NULL DEFAULT 0,
 artwork_confirmed integer NOT NULL DEFAULT 0,
 artwork_rows integer NOT NULL DEFAULT 0,
 artwork_changed boolean NOT NULL DEFAULT false,
 cache_reused boolean NOT NULL DEFAULT false,
 reserved_at timestamptz, completed_at timestamptz,
 PRIMARY KEY(run_id,target_index), UNIQUE(run_id,entity_kind,tmdb_id), UNIQUE(run_id,http_attempt_no)
)`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_calls ADD COLUMN IF NOT EXISTS artwork_before jsonb NOT NULL DEFAULT '[]'::jsonb`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_calls ADD COLUMN IF NOT EXISTS artwork_after jsonb NOT NULL DEFAULT '[]'::jsonb`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_calls ADD COLUMN IF NOT EXISTS artwork_added integer NOT NULL DEFAULT 0`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_calls ADD COLUMN IF NOT EXISTS artwork_removed integer NOT NULL DEFAULT 0`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_calls ADD COLUMN IF NOT EXISTS artwork_confirmed integer NOT NULL DEFAULT 0`,
	`ALTER TABLE public.tmdb_authoritative_bulk_pilot_calls ADD COLUMN IF NOT EXISTS empty_provider_fields jsonb NOT NULL DEFAULT '[]'::jsonb`,
}

func runTMDBTop250WritePilotCLI(ctx context.Context) error {
	fs := flag.NewFlagSet("tmdb-catalogue-top250-write-pilot", flag.ContinueOnError)
	resume := fs.Bool("resume", false, "continue only never-reserved targets from the pinned run")
	if err := fs.Parse(os.Args[2:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected pilot arguments")
	}
	currentUser, err := user.Current()
	if err != nil {
		return fmt.Errorf("cannot verify pilot account")
	}
	if err := validateTMDBWritePilotMode(currentUser.Username, getenv("TMDB_PILOT_SERVER_ONLY", "")); err != nil {
		return err
	}
	base := getenv("TMDB_BASE", "https://api.themoviedb.org/3")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme != "https" || parsed.Host != "api.themoviedb.org" {
		return fmt.Errorf("pilot requires production TMDB HTTPS host")
	}
	if os.Getenv("TMDB_TOKEN") == "" {
		return fmt.Errorf("pilot requires existing service credential")
	}
	pool, err := openDB(ctx, getenv("DATABASE_URL", "postgres:///genometa?host=/var/run/postgresql"))
	if err != nil {
		return fmt.Errorf("open pilot database")
	}
	defer pool.Close()
	if err := migrate(ctx, pool); err != nil {
		return fmt.Errorf("pilot schema check failed")
	}
	log := slog.New(slog.NewJSONHandler(discardWriter{}, nil))
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient(os.Getenv("TMDB_TOKEN"), base, log, pool), log: log}
	s.tmdb.http = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return runTMDBTop250WritePilot(ctx, pool, s, *resume)
}

func runTMDBTop250WritePilot(ctx context.Context, pool *pgxpool.Pool, s *server, resume bool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1))`, tmdbTop250RunID).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("top-250 pilot is already running")
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(hashtext($1))`, tmdbTop250RunID)
	for _, ddl := range tmdbTop250PilotDDL {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("pilot table setup failed")
		}
	}
	targets, status, err := prepareTMDBTop250Run(ctx, pool, resume)
	if err != nil {
		return err
	}
	if status == "complete" || status == "complete_with_errors" {
		return fmt.Errorf("pilot run already finished")
	}
	if status == "paused_auth" && !resume {
		return fmt.Errorf("pilot is auth-paused; use explicit resume after credential validation")
	}
	if _, err := pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_runs SET status='running',finished_at=NULL WHERE run_id=$1`, tmdbTop250RunID); err != nil {
		return err
	}
	errorsSeen, paused := false, ""
	for _, target := range targets {
		var callStatus string
		if err := pool.QueryRow(ctx, `SELECT status FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=$2`, tmdbTop250RunID, target.Index).Scan(&callStatus); err != nil {
			return err
		}
		if callStatus == "reserved" { // The request may have left the host; never repeat it.
			_, _ = pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_calls SET status='unknown',error_class='interrupted_after_reservation',completed_at=now() WHERE run_id=$1 AND target_index=$2 AND status='reserved'`, tmdbTop250RunID, target.Index)
			errorsSeen = true
			continue
		}
		if callStatus != "pending" {
			continue
		}
		status, err := s.runTMDBTop250Call(ctx, pool, target)
		if err != nil {
			errorsSeen = true
		}
		if status == "paused_auth" || status == "paused_throttle" {
			paused = status
			break
		}
		if s.tmdb.four29.Load() > 0 {
			paused = "paused_throttle"
			break
		}
	}
	final := "complete"
	if paused != "" {
		final = paused
	}
	if errorsSeen && paused == "" {
		final = "complete_with_errors"
	}
	_, err = pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_runs SET status=$2,finished_at=CASE WHEN $2 IN ('complete','complete_with_errors') THEN now() ELSE NULL END WHERE run_id=$1`, tmdbTop250RunID, final)
	if err != nil {
		return err
	}
	var counts []byte
	_ = pool.QueryRow(ctx, `SELECT jsonb_build_object('targets',count(*),'http_attempts',count(*) FILTER(WHERE http_attempt_no IS NOT NULL),'cache_reused',count(*) FILTER(WHERE cache_reused),'verified_usable_responses',count(*) FILTER(WHERE status IN ('written','confirmed')),'written',count(*) FILTER(WHERE status='written'),'confirmed',count(*) FILTER(WHERE status='confirmed'),'provider_200_unusable',count(*) FILTER(WHERE http_status=200 AND status NOT IN ('written','confirmed')),'errors',count(*) FILTER(WHERE status IN ('error','unknown','baseline_drift'))) FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1`, tmdbTop250RunID).Scan(&counts)
	var countObject json.RawMessage = counts
	encoded, _ := json.Marshal(map[string]any{"run_id": tmdbTop250RunID, "status": final, "reserved_attempts": reservedTMDBTop250Attempts(ctx, pool), "counts": countObject})
	fmt.Println(string(encoded))
	if paused != "" {
		return fmt.Errorf("pilot stopped after shared provider throttle/auth block")
	}
	return nil
}

func prepareTMDBTop250Run(ctx context.Context, pool *pgxpool.Pool, resume bool) ([]tmdbTop250Target, string, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, "", err
	}
	defer tx.Rollback(ctx)
	var raw []byte
	var cohortHash string
	var status string
	err = tx.QueryRow(ctx, `SELECT selected_targets,cohort_sha256,status FROM public.tmdb_authoritative_bulk_pilot_runs WHERE run_id=$1 FOR UPDATE`, tmdbTop250RunID).Scan(&raw, &cohortHash, &status)
	if err == nil {
		if !resume {
			return nil, "", fmt.Errorf("pilot run exists; explicit --resume required")
		}
		var targets []tmdbTop250Target
		if err := json.Unmarshal(raw, &targets); err != nil {
			return nil, "", fmt.Errorf("stored cohort is invalid")
		}
		if len(targets) != 500 {
			return nil, "", fmt.Errorf("stored cohort size is invalid")
		}
		canonicalTargets, _ := json.Marshal(targets)
		storedDigest := sha256.Sum256(canonicalTargets)
		if hex.EncodeToString(storedDigest[:]) != cohortHash {
			return nil, "", fmt.Errorf("stored cohort digest is invalid")
		}
		var callCount int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1`, tmdbTop250RunID).Scan(&callCount); err != nil || callCount != len(targets) {
			return nil, "", fmt.Errorf("stored call manifest is incomplete")
		}
		for i, target := range targets {
			var kind string
			var id int64
			var preHash string
			if err := tx.QueryRow(ctx, `SELECT entity_kind,tmdb_id,pre_row_sha256 FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=$2`, tmdbTop250RunID, i+1).Scan(&kind, &id, &preHash); err != nil || kind != target.Kind || id != target.ID || preHash != target.PreRowHash || target.Index != i+1 {
				return nil, "", fmt.Errorf("stored call manifest does not match pinned cohort")
			}
		}
		return targets, status, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, "", err
	}
	var sourceCount, sourceMovies, sourceTV int
	if err := tx.QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE entity_kind='movie'),count(*) FILTER(WHERE entity_kind='tv') FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1`, tmdbTop250CohortSourceRunID).Scan(&sourceCount, &sourceMovies, &sourceTV); err != nil {
		return nil, "", err
	}
	if sourceCount != 500 || sourceMovies != 250 || sourceTV != 250 {
		return nil, "", fmt.Errorf("original typed cohort is incomplete")
	}
	rows, err := tx.Query(ctx, `SELECT c.entity_kind,c.tmdb_id,c.target_index,to_jsonb(t)
FROM public.tmdb_authoritative_bulk_pilot_calls c
JOIN catalog.titles t ON t.kind=c.entity_kind AND t.tmdb_id=c.tmdb_id
WHERE c.run_id=$1 ORDER BY c.target_index`, tmdbTop250CohortSourceRunID)
	if err != nil {
		return nil, "", err
	}
	targets := make([]tmdbTop250Target, 0, 500)
	for rows.Next() {
		var t tmdbTop250Target
		var image []byte
		if err := rows.Scan(&t.Kind, &t.ID, &t.Index, &image); err != nil {
			rows.Close()
			return nil, "", err
		}
		var row map[string]json.RawMessage
		if err := json.Unmarshal(image, &row); err != nil {
			rows.Close()
			return nil, "", err
		}
		canonical, _ := json.Marshal(row)
		t.PreRowHash = hashJSON(canonical)
		targets = append(targets, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, "", err
	}
	rows.Close()
	if len(targets) != 500 {
		return nil, "", fmt.Errorf("original typed cohort has missing canonical rows")
	}
	for i := range targets {
		if targets[i].Index != i+1 {
			return nil, "", fmt.Errorf("original typed cohort indexes are not contiguous")
		}
	}
	selected, _ := json.Marshal(targets)
	sum := sha256.Sum256(selected)
	digest := hex.EncodeToString(sum[:])
	if _, err := tx.Exec(ctx, `INSERT INTO public.tmdb_authoritative_bulk_pilot_runs(run_id,status,selected_targets,cohort_sha256,max_attempts) VALUES($1,'running',$2,$3,500)`, tmdbTop250RunID, selected, digest); err != nil {
		return nil, "", err
	}
	for _, t := range targets {
		if _, err := tx.Exec(ctx, `INSERT INTO public.tmdb_authoritative_bulk_pilot_calls(run_id,target_index,entity_kind,tmdb_id,pre_row_sha256,scope_key) VALUES($1,$2,$3,$4,$5,'append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages')`, tmdbTop250RunID, t.Index, t.Kind, t.ID, t.PreRowHash); err != nil {
			return nil, "", err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, "", err
	}
	return targets, "running", nil
}

func (s *server) runTMDBTop250Call(ctx context.Context, pool *pgxpool.Pool, target tmdbTop250Target) (string, error) {
	path := fmt.Sprintf("%s/%d", target.Kind, target.ID)
	q := url.Values{"language": {"en-US"}, "append_to_response": {"external_ids,credits,keywords,images"}}
	key, err := canonicalKey(path, q)
	if err != nil {
		return "error", err
	}
	var before []byte
	if err := pool.QueryRow(ctx, `SELECT to_jsonb(t) FROM catalog.titles t WHERE kind=$1 AND tmdb_id=$2`, target.Kind, target.ID).Scan(&before); err != nil {
		markTMDBTop250Call(ctx, pool, target, "error", 0, "canonical_row_missing")
		return "error", err
	}
	if hashTMDBTop250Row(before) != target.PreRowHash {
		markTMDBTop250Call(ctx, pool, target, "baseline_drift", 0, "baseline_drift_before_request")
		return "error", nil
	}
	var body []byte
	var fetchedAt time.Time
	cacheUsed := false
	if stored, e := s.store.get(ctx, key); e == nil && stored != nil && stored.status == 200 && stored.fresh.After(time.Now()) && len(stored.body) <= 8<<20 {
		candidate := gunzipBytes(stored.body)
		if len(candidate) > 0 && len(candidate) <= 8<<20 && tmdbTop250CacheComplete(candidate, target, q) {
			body = candidate
			fetchedAt = stored.fetchedAt
			cacheUsed = true
		}
	}
	attempt := 0
	if !cacheUsed {
		attempt, err = reserveTMDBTop250Attempt(ctx, pool, target)
		if err != nil {
			markTMDBTop250Call(ctx, pool, target, "error", 0, "attempt_cap_reached")
			return "error", err
		}
		f, fetchErr := s.tmdb.fetchOne(ctx, key, path, q, target.Kind, false)
		if fetchErr != nil {
			class := "provider_error"
			state := "error"
			if s.tmdb.authBlocked.Load() {
				class = "authentication_blocked"
				state = "error"
			}
			markTMDBTop250ReservedCall(ctx, pool, target, attempt, 0, state, class)
			if s.tmdb.authBlocked.Load() {
				_, _ = pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_runs SET status='paused_auth' WHERE run_id=$1`, tmdbTop250RunID)
				return "paused_auth", fetchErr
			}
			if s.tmdb.four29.Load() > 0 {
				_, _ = pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_runs SET status='paused_throttle' WHERE run_id=$1`, tmdbTop250RunID)
				return "paused_throttle", fetchErr
			}
			return "error", fetchErr
		}
		if f.status != http.StatusOK {
			markTMDBTop250ReservedCall(ctx, pool, target, attempt, f.status, "error", fmt.Sprintf("http_%d", f.status))
			return "error", fmt.Errorf("provider status %d", f.status)
		}
		body = gunzipBytes(f.body)
		fetchedAt = time.Now().UTC()
	}
	scope, ok := tmdbAuthorityRequestScope(path, q)
	if !ok {
		markTMDBTop250ReservedCall(ctx, pool, target, attempt, http.StatusOK, "error", "scope_rejected")
		return "error", fmt.Errorf("request scope rejected")
	}
	root, err := validateTMDBAuthorityBody(scope, body)
	if err != nil {
		markTMDBTop250ReservedCall(ctx, pool, target, attempt, http.StatusOK, "error", "identity_validation")
		return "error", err
	}
	callState, err := s.writeTMDBTop250Result(ctx, pool, target, scope, body, root, fetchedAt, attempt, cacheUsed)
	return callState, err
}

func tmdbTop250CacheComplete(body []byte, target tmdbTop250Target, q url.Values) bool {
	scope, ok := tmdbAuthorityRequestScope(fmt.Sprintf("%s/%d", target.Kind, target.ID), q)
	if !ok {
		return false
	}
	if _, err := validateTMDBAuthorityBody(scope, body); err != nil {
		return false
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(body, &root) != nil {
		return false
	}
	for _, key := range []string{"external_ids", "credits", "keywords", "images"} {
		var obj map[string]json.RawMessage
		if len(root[key]) == 0 || json.Unmarshal(root[key], &obj) != nil || obj == nil {
			return false
		}
	}
	return true
}

func reserveTMDBTop250Attempt(ctx context.Context, pool *pgxpool.Pool, t tmdbTop250Target) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var n int
	err = tx.QueryRow(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_runs SET reserved_attempts=reserved_attempts+1 WHERE run_id=$1 AND status='running' AND reserved_attempts<max_attempts RETURNING reserved_attempts`, tmdbTop250RunID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("500 attempt cap exhausted")
	}
	result, updateErr := tx.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_calls SET status='reserved',http_attempt_no=$3,reserved_at=now() WHERE run_id=$1 AND target_index=$2 AND status='pending'`, tmdbTop250RunID, t.Index, n)
	if updateErr != nil {
		return 0, updateErr
	}
	if result.RowsAffected() != 1 {
		return 0, fmt.Errorf("target is not pending")
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return n, nil
}

func markTMDBTop250Call(ctx context.Context, pool *pgxpool.Pool, t tmdbTop250Target, status string, attempt int, class string) {
	_, _ = pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_calls SET status=$3,http_attempt_no=NULLIF($4,0),error_class=$5,completed_at=now() WHERE run_id=$1 AND target_index=$2 AND status='pending'`, tmdbTop250RunID, t.Index, status, attempt, class)
}
func markTMDBTop250ReservedCall(ctx context.Context, pool *pgxpool.Pool, t tmdbTop250Target, attempt, httpStatus int, status, class string) {
	_, _ = pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_calls SET status=$3,http_status=NULLIF($4,0),http_attempt_no=$5,error_class=$6,completed_at=now() WHERE run_id=$1 AND target_index=$2 AND status='reserved'`, tmdbTop250RunID, t.Index, status, httpStatus, attempt, class)
}

func (s *server) writeTMDBTop250Result(ctx context.Context, pool *pgxpool.Pool, t tmdbTop250Target, scope tmdbAuthorityScope, body []byte, root map[string]json.RawMessage, fetchedAt time.Time, attempt int, cacheUsed bool) (string, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return "error", err
	}
	defer tx.Rollback(ctx)
	var before map[string]json.RawMessage
	if err := tx.QueryRow(ctx, `SELECT to_jsonb(t) FROM catalog.titles t WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, t.Kind, t.ID).Scan(&before); err != nil {
		return "error", err
	}
	beforeBytes, _ := json.Marshal(before)
	if hashTMDBTop250Row(beforeBytes) != t.PreRowHash {
		status := "baseline_drift"
		_, err = tx.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_calls SET status=$3,error_class='baseline_drift_during_fetch',completed_at=now() WHERE run_id=$1 AND target_index=$2`, tmdbTop250RunID, t.Index, status)
		if err != nil {
			return "error", err
		}
		if err := tx.Commit(ctx); err != nil {
			return "error", err
		}
		return status, nil
	}
	artBefore, err := tmdbTop250ArtworkSnapshot(ctx, tx, scope)
	if err != nil {
		return "error", fmt.Errorf("snapshot artwork before merge: %w", err)
	}
	var txProbe int
	if err := tx.QueryRow(ctx, `SELECT 1`).Scan(&txProbe); err != nil {
		return "error", fmt.Errorf("transaction failed before merge: %w", err)
	}
	merged, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, fetchedAt, body)
	if err != nil {
		return "error", fmt.Errorf("authoritative merge: %w", err)
	}
	var after map[string]json.RawMessage
	if err := tx.QueryRow(ctx, `SELECT to_jsonb(t) FROM catalog.titles t WHERE kind=$1 AND tmdb_id=$2`, t.Kind, t.ID).Scan(&after); err != nil {
		return "error", err
	}
	artAfter, err := tmdbTop250ArtworkSnapshot(ctx, tx, scope)
	if err != nil {
		return "error", fmt.Errorf("snapshot artwork after merge: %w", err)
	}
	artAdded, artRemoved, artConfirmed := tmdbTop250CompareArtwork(artBefore, artAfter)
	fields := tmdbTop250ClassifyFields(t.Kind, root, before, after, merged.IdentityConflict)
	missing := tmdbTop250MissingFields(t.Kind, after)
	jsonOnly := tmdbTop250JSONOnlyFields(root)
	sections := tmdbTop250SectionState(root)
	groups, err := extractTMDBArtworkGroups(scope, root)
	if err != nil {
		return "error", err
	}
	paths := map[string][]string{}
	for _, g := range groups {
		for _, p := range g.Paths {
			paths[p.Role] = append(paths[p.Role], p.Path)
		}
	}
	for role := range paths {
		sort.Strings(paths[role])
		paths[role] = uniqueStrings(paths[role])
	}
	fieldJSON, _ := json.Marshal(fields)
	missingJSON, _ := json.Marshal(missing)
	unknownJSON, _ := json.Marshal(jsonOnly)
	sectionJSON, _ := json.Marshal(sections)
	pathsJSON, _ := json.Marshal(paths)
	artBeforeJSON, _ := json.Marshal(artBefore)
	artAfterJSON, _ := json.Marshal(artAfter)
	beforeJSON, _ := json.Marshal(before)
	afterJSON, _ := json.Marshal(after)
	status := "written"
	if !merged.Changed && !merged.ArtworkChanged {
		status = "confirmed"
	}
	emptyFieldsJSON, _ := json.Marshal(tmdbTop250EmptyProviderFields(t.Kind, root))
	if _, err := tx.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_calls SET status=$3,http_status=200,http_attempt_no=NULLIF($4,0),fetched_at=$5,response_sha256=$6,observation_outcome=$7,canonical_before=$8::jsonb,canonical_after=$9::jsonb,field_report=$10::jsonb,missing_db_fields=$11::jsonb,json_only_fields=$12::jsonb,section_state=$13::jsonb,artwork_paths=$14::jsonb,artwork_rows=$15,artwork_changed=$16,cache_reused=$17,artwork_before=$18::jsonb,artwork_after=$19::jsonb,artwork_added=$20,artwork_removed=$21,artwork_confirmed=$22,empty_provider_fields=$23::jsonb,completed_at=now() WHERE run_id=$1 AND target_index=$2 AND status IN ('pending','reserved')`, tmdbTop250RunID, t.Index, status, attempt, fetchedAt, merged.ResponseHash, top250ObservationOutcome(merged), string(beforeJSON), string(afterJSON), string(fieldJSON), string(missingJSON), string(unknownJSON), string(sectionJSON), string(pathsJSON), merged.ArtworkRows, merged.ArtworkChanged, cacheUsed, string(artBeforeJSON), string(artAfterJSON), artAdded, artRemoved, artConfirmed, string(emptyFieldsJSON)); err != nil {
		return "error", fmt.Errorf("persist observation report: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "error", err
	}
	return status, nil
}

func tmdbTop250ArtworkSnapshot(ctx context.Context, tx pgx.Tx, scope tmdbAuthorityScope) ([]map[string]any, error) {
	prefix := tmdbArtworkSource(scope, "")
	rootPrefix := scope.Endpoint + "|" + scope.Locale + "|" + scope.ScopeKey + "|"
	rows, err := tx.Query(ctx, `SELECT jsonb_build_object('kind',entity_kind,'id',tmdb_id,'season',season_number,'episode',episode_number,'role',role,'path',path,'language',language,'scope',source_scope) FROM catalog.tmdb_artwork_paths WHERE source_scope LIKE $1 OR (entity_kind=$2 AND tmdb_id=$3 AND (source_scope = '' OR source_scope LIKE $4)) ORDER BY entity_kind,tmdb_id,season_number,episode_number,role,language,path`, prefix+"%", scope.EntityKind, scope.TMDBID, rootPrefix+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []map[string]any{}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item map[string]any
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func hashTMDBTop250Row(raw []byte) string {
	var row map[string]json.RawMessage
	if json.Unmarshal(raw, &row) != nil {
		return ""
	}
	canonical, err := json.Marshal(row)
	if err != nil {
		return ""
	}
	return hashJSON(canonical)
}

func tmdbTop250CompareArtwork(before, after []map[string]any) (added, removed, confirmed int) {
	key := func(item map[string]any) string { b, _ := json.Marshal(item); return string(b) }
	a, b := map[string]bool{}, map[string]bool{}
	for _, item := range before {
		a[key(item)] = true
	}
	for _, item := range after {
		b[key(item)] = true
	}
	for k := range b {
		if a[k] {
			confirmed++
		} else {
			added++
		}
	}
	for k := range a {
		if !b[k] {
			removed++
		}
	}
	return
}

func top250ObservationOutcome(r tmdbAuthorityResult) string {
	if r.IdentityConflict {
		return "identity_conflict"
	}
	if r.Changed || r.ArtworkChanged {
		return "changed"
	}
	return "unchanged"
}

func tmdbTop250ClassifyFields(kind string, root map[string]json.RawMessage, before, after map[string]json.RawMessage, identityConflict bool) []tmdbTop250Field {
	fields := []tmdbTop250Field{}
	for _, name := range tmdbPilotAssertedFields(root) {
		col := tmdbPilotColumn(name)
		b, a := before[col], after[col]
		provider := tmdbTop250ProviderValue(kind, name, root)
		class := "confirmed"
		if identityConflict && (name == "imdb_id" || name == "tvdb_id") {
			class = "identity_conflict_returned_only"
		} else if tmdbTop250ProviderEmpty(provider) {
			class = "provider_empty"
		} else if pilotJSONEmpty(b) && !pilotJSONEmpty(a) {
			class = "populated"
		} else if !pilotJSONEmpty(b) && pilotJSONEmpty(a) {
			class = "cleared"
		} else if string(b) != string(a) {
			class = "authoritative_changed"
		}
		fields = append(fields, tmdbTop250Field{Name: name, Class: class, Before: b, After: a, ProviderValue: provider})
	}
	return fields
}

func tmdbTop250EmptyProviderFields(kind string, root map[string]json.RawMessage) []string {
	fields := []string{}
	for _, name := range tmdbPilotAssertedFields(root) {
		if tmdbTop250ProviderEmpty(tmdbTop250ProviderValue(kind, name, root)) {
			fields = append(fields, name)
		}
	}
	return fields
}

func tmdbTop250ProviderValue(kind, name string, root map[string]json.RawMessage) json.RawMessage {
	if name == "imdb_id" || name == "tvdb_id" {
		var ids map[string]json.RawMessage
		_ = json.Unmarshal(root["external_ids"], &ids)
		return ids[name]
	}
	key := name
	if kind == "tv" {
		switch name {
		case "title":
			key = "name"
		case "original_title":
			key = "original_name"
		case "release_date":
			key = "first_air_date"
		case "runtime":
			key = "episode_run_time"
		}
	}
	return root[key]
}

func tmdbTop250ProviderEmpty(raw json.RawMessage) bool {
	return pilotJSONEmpty(raw)
}

func tmdbTop250MissingFields(kind string, after map[string]json.RawMessage) []string {
	missing := []string{}
	for _, spec := range tmdbScalarSpecs {
		if !tmdbTop250FieldApplicable(kind, spec.key) {
			continue
		}
		if pilotJSONEmpty(after[spec.column]) {
			missing = append(missing, spec.key)
		}
	}
	sort.Strings(missing)
	return missing
}
func tmdbTop250FieldApplicable(kind, key string) bool {
	tvOnly := map[string]bool{"type": true, "last_air_date": true, "number_of_seasons": true, "number_of_episodes": true, "in_production": true, "networks": true, "created_by": true}
	movieOnly := map[string]bool{"budget": true, "revenue": true}
	if kind == "movie" && tvOnly[key] {
		return false
	}
	if kind == "tv" && movieOnly[key] {
		return false
	}
	return true
}
func tmdbTop250JSONOnlyFields(root map[string]json.RawMessage) []string {
	known := map[string]bool{"id": true, "external_ids": true, "credits": true, "keywords": true, "images": true}
	for _, alias := range []string{"name", "original_name", "first_air_date", "episode_run_time"} {
		known[alias] = true
	}
	for _, s := range tmdbScalarSpecs {
		known[s.key] = true
	}
	out := []string{}
	for key := range root {
		if !known[key] {
			out = append(out, key)
		}
	}
	sort.Strings(out)
	return out
}
func tmdbTop250SectionState(root map[string]json.RawMessage) map[string]string {
	out := map[string]string{}
	for _, name := range []string{"external_ids", "credits", "keywords", "images"} {
		raw, ok := root[name]
		if !ok {
			out[name] = "omitted"
			continue
		}
		if string(raw) == "null" {
			out[name] = "null"
			continue
		}
		var value map[string]json.RawMessage
		if json.Unmarshal(raw, &value) != nil {
			out[name] = "invalid"
		} else if len(value) == 0 {
			out[name] = "empty"
		} else {
			out[name] = "present"
		}
	}
	return out
}

func reservedTMDBTop250Attempts(ctx context.Context, pool *pgxpool.Pool) int {
	var n int
	_ = pool.QueryRow(ctx, `SELECT reserved_attempts FROM public.tmdb_authoritative_bulk_pilot_runs WHERE run_id=$1`, tmdbTop250RunID).Scan(&n)
	return n
}
