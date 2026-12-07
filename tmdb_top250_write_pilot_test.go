package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestTMDBTop250PilotPinsDeterministicTypedCohortAndCap(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"movie", "tv"} {
		for i := 1; i <= 251; i++ {
			// Equal popularity exercises the stable TMDB ID tie break.
			if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind,tmdb_id,title,popularity,data_source,data_as_of) VALUES($1,$2,$3,10,'fixture',current_date)`, kind, i, fmt.Sprintf("%s-%03d", kind, i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, ddl := range tmdbTop250PilotDDL {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	targets, status, err := prepareTMDBTop250Run(ctx, pool, false)
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" || len(targets) != 500 {
		t.Fatalf("status=%s targets=%d", status, len(targets))
	}
	resumed, resumedStatus, err := prepareTMDBTop250Run(ctx, pool, true)
	if err != nil || resumedStatus != "running" || len(resumed) != 500 || resumed[499].PreRowHash != targets[499].PreRowHash {
		t.Fatalf("pinned resume failed: status=%s targets=%d err=%v", resumedStatus, len(resumed), err)
	}
	if targets[0].Kind != "movie" || targets[0].ID != 1 || targets[249].Kind != "movie" || targets[249].ID != 250 || targets[250].Kind != "tv" || targets[250].ID != 1 || targets[499].ID != 250 {
		t.Fatalf("unexpected rank/tie order: first=%+v movie250=%+v tv1=%+v tv250=%+v", targets[0], targets[249], targets[250], targets[499])
	}
	if _, err := reserveTMDBTop250Attempt(ctx, pool, targets[0]); err != nil {
		t.Fatal(err)
	}
	var used, cap int
	if err := pool.QueryRow(ctx, `SELECT reserved_attempts,max_attempts FROM public.tmdb_authoritative_bulk_pilot_runs WHERE run_id=$1`, tmdbTop250RunID).Scan(&used, &cap); err != nil {
		t.Fatal(err)
	}
	if used != 1 || cap != 500 {
		t.Fatalf("attempt counter=%d cap=%d", used, cap)
	}
	if _, err := reserveTMDBTop250Attempt(ctx, pool, targets[0]); err == nil {
		t.Fatal("duplicate target reservation succeeded")
	}
	var stillUsed int
	if err := pool.QueryRow(ctx, `SELECT reserved_attempts FROM public.tmdb_authoritative_bulk_pilot_runs WHERE run_id=$1`, tmdbTop250RunID).Scan(&stillUsed); err != nil || stillUsed != 1 {
		t.Fatalf("duplicate reservation changed durable counter: %d err=%v", stillUsed, err)
	}
}

func TestTMDBTop250PilotUsesWriterReportsPersistedArtworkAndResumes(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text)`); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"movie", "tv"} {
		for i := 1; i <= 250; i++ {
			if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind,tmdb_id,title,popularity,data_source,data_as_of) VALUES($1,$2,$3,$4,'fixture',current_date)`, kind, i, fmt.Sprintf("%s-%03d", kind, i), float64(251-i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, ddl := range tmdbTop250PilotDDL {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	targets, _, err := prepareTMDBTop250Run(ctx, pool, false)
	if err != nil {
		t.Fatal(err)
	}
	body := func(id int, title string) []byte {
		return []byte(fmt.Sprintf(`{"id":%d,"title":%q,"original_title":%q,"overview":"overview","vote_average":8.2,"vote_count":33,"popularity":18.1,"genres":[{"id":1,"name":"Drama"}],"external_ids":{"imdb_id":"tt1234567"},"credits":{"cast":[{"id":77,"name":"Cast","profile_path":"/cast.jpg"}],"crew":[]},"keywords":{"keywords":[{"id":2,"name":"test"}]},"images":{"posters":[{"file_path":"/poster.jpg","width":500,"height":750},{"file_path":"/poster2.jpg","width":400,"height":600}],"backdrops":[],"logos":[]},"unknown_payload":"kept-in-durable-json"}`, id, title, title))
	}
	upstreamCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		id := 1
		if r.URL.Path == "/movie/3" {
			_, _ = w.Write(body(999, "wrong identity"))
			return
		}
		_, _ = w.Write(body(id, "Updated"))
	}))
	defer upstream.Close()
	log := discardLogger()
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, log, pool), log: log}
	s.tmdb.http = &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	cacheTarget := targets[1]
	q := url.Values{"language": {"en-US"}, "append_to_response": {"external_ids,credits,keywords,images"}}
	scope, ok := tmdbAuthorityRequestScope("movie/1", q)
	if !ok {
		t.Fatal("test request scope rejected")
	}
	posterScope := scope.Endpoint + "|" + scope.Locale + "|" + scope.ScopeKey + "|images.posters"
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,role,path,language,source_scope,preferred,observed_at) VALUES('movie',1,'poster','/poster.jpg','',$1,false,now()),('movie',1,'poster','/obsolete.jpg','',$1,false,now())`, posterScope); err != nil {
		t.Fatal(err)
	}
	key, err := canonicalKey(fmt.Sprintf("%s/%d", cacheTarget.Kind, cacheTarget.ID), q)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.store.put(ctx, &putRequest{key: key, kind: "movie", tmdbID: int(cacheTarget.ID), status: 200, body: gzipBytes(body(int(cacheTarget.ID), "Cached")), fresh: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	firstState, err := s.runTMDBTop250Call(ctx, pool, targets[0])
	if err != nil || firstState != "written" {
		t.Fatalf("network writer state=%s err=%v", firstState, err)
	}
	cachedState, err := s.runTMDBTop250Call(ctx, pool, cacheTarget)
	if err != nil || cachedState != "written" {
		t.Fatalf("cache writer state=%s err=%v", cachedState, err)
	}
	failureState, err := s.runTMDBTop250Call(ctx, pool, targets[2])
	if err == nil || failureState != "error" {
		t.Fatalf("bad identity state=%s err=%v", failureState, err)
	}
	if upstreamCalls != 2 {
		t.Fatalf("provider requests=%d, want network+identity failure only", upstreamCalls)
	}
	var added, removed, confirmed, artRows, attempts int
	var artBefore, artAfter, fieldReport, missing, jsonOnly []byte
	var cacheReused bool
	if err := pool.QueryRow(ctx, `SELECT artwork_added,artwork_removed,artwork_confirmed,artwork_rows,artwork_before,artwork_after,field_report,missing_db_fields,json_only_fields,cache_reused,http_attempt_no FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=1`, tmdbTop250RunID).Scan(&added, &removed, &confirmed, &artRows, &artBefore, &artAfter, &fieldReport, &missing, &jsonOnly, &cacheReused, &attempts); err != nil {
		t.Fatal(err)
	}
	if added != 2 || removed != 1 || confirmed != 1 || artRows == 0 || len(artBefore) == 0 || len(artAfter) == 0 || cacheReused || attempts != 1 {
		t.Fatalf("persisted artwork/report mismatch added=%d confirmed=%d artRows=%d before=%s after=%s cache=%v attempts=%d", added, confirmed, artRows, artBefore, artAfter, cacheReused, attempts)
	}
	var fields []tmdbTop250Field
	if err := json.Unmarshal(fieldReport, &fields); err != nil {
		t.Fatal(err)
	}
	foundTitleChange := false
	for _, f := range fields {
		if f.Name == "title" && f.Class == "authoritative_changed" {
			foundTitleChange = true
		}
	}
	if !foundTitleChange {
		t.Fatalf("field report lacks title update: %s", fieldReport)
	}
	var unknown []string
	if err := json.Unmarshal(jsonOnly, &unknown); err != nil {
		t.Fatal(err)
	}
	if len(unknown) != 1 || unknown[0] != "unknown_payload" {
		t.Fatalf("JSON-only report=%s", jsonOnly)
	}
	var cachedAttempt *int
	if err := pool.QueryRow(ctx, `SELECT cache_reused,http_attempt_no FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=2`, tmdbTop250RunID).Scan(&cacheReused, &cachedAttempt); err != nil || !cacheReused || cachedAttempt != nil {
		t.Fatalf("cache reused=%v attempt=%v err=%v", cacheReused, cachedAttempt, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.tmdb_authoritative_bulk_pilot_runs SET status='paused_auth' WHERE run_id=$1`, tmdbTop250RunID); err != nil {
		t.Fatal(err)
	}
	resumed, _, err := prepareTMDBTop250Run(ctx, pool, true)
	if err != nil || len(resumed) != 500 {
		t.Fatalf("resume manifest len=%d err=%v", len(resumed), err)
	}
	var preserved []byte
	if err := pool.QueryRow(ctx, `SELECT field_report FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=1`, tmdbTop250RunID).Scan(&preserved); err != nil || string(preserved) != string(fieldReport) {
		t.Fatalf("resume changed observation data: err=%v", err)
	}
	var preservedArtwork []byte
	if err := pool.QueryRow(ctx, `SELECT artwork_after FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=1`, tmdbTop250RunID).Scan(&preservedArtwork); err != nil || string(preservedArtwork) != string(artAfter) {
		t.Fatalf("resume changed artwork observations: err=%v", err)
	}
	var used int
	if err := pool.QueryRow(ctx, `SELECT reserved_attempts FROM public.tmdb_authoritative_bulk_pilot_runs WHERE run_id=$1`, tmdbTop250RunID).Scan(&used); err != nil || used != 2 {
		t.Fatalf("actual attempt count=%d err=%v", used, err)
	}
	var responseHash string
	if err := pool.QueryRow(ctx, `SELECT response_sha256 FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=1`, tmdbTop250RunID).Scan(&responseHash); err != nil || len(responseHash) != 64 {
		t.Fatalf("response hash=%q err=%v", responseHash, err)
	}
	if _, err := hex.DecodeString(responseHash); err != nil {
		t.Fatal(err)
	}
	var failedStatus string
	var failedHTTP int
	var failedClass string
	if err := pool.QueryRow(ctx, `SELECT status,http_status,error_class FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1 AND target_index=3`, tmdbTop250RunID).Scan(&failedStatus, &failedHTTP, &failedClass); err != nil || failedStatus != "error" || failedHTTP != http.StatusOK || failedClass != "identity_validation" {
		t.Fatalf("failed response accounting status=%s http=%d class=%s err=%v", failedStatus, failedHTTP, failedClass, err)
	}
	var usable, unusable int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE status IN ('written','confirmed')),count(*) FILTER(WHERE http_status=200 AND status NOT IN ('written','confirmed')) FROM public.tmdb_authoritative_bulk_pilot_calls WHERE run_id=$1`, tmdbTop250RunID).Scan(&usable, &unusable); err != nil || usable != 2 || unusable != 1 {
		t.Fatalf("usable=%d unusable_200=%d err=%v", usable, unusable, err)
	}
}
