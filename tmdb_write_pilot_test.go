package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTMDBWritePilotUsesSharedWriterAndJournalsSavedPaths(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind,tmdb_id,title,data_source,data_as_of) VALUES('movie',42,'old','test',current_date)`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO public.tmdb_authoritative_write_pilot_runs(run_id,status) VALUES($1,'running')`, tmdbWritePilotRunID)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/movie/42" {
			t.Errorf("unexpected fake request path %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"id":42,"title":"Fresh title","vote_average":7.4,"images":{"posters":[{"file_path":"/pilot-poster.jpg","width":500,"height":750}]}}`))
	}))
	defer upstream.Close()
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	call, _, err := s.runTMDBWritePilotCall(ctx, tmdbWritePilotTarget{kind: "movie", id: 42, path: "movie/42", season: -1, episode: -1, locale: "en-US"})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || call.Disposition != "written" || call.ArtworkPathCount != 1 || !pilotContainsString(call.FieldsPopulated, "vote_average") || !pilotContainsString(call.FieldsReplaced, "title") {
		t.Fatalf("call=%+v requests=%d", call, calls)
	}
	var saved map[string][]string
	if err := pool.QueryRow(ctx, `SELECT saved_artwork_paths FROM public.tmdb_authoritative_write_pilot_calls WHERE run_id=$1 AND attempt_no=1`, tmdbWritePilotRunID).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if len(saved["poster"]) != 1 || saved["poster"][0] != "/pilot-poster.jpg" {
		t.Fatalf("saved artwork journal=%v", saved)
	}
	var imageCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_artwork_paths WHERE entity_kind='movie' AND tmdb_id=42 AND path='/pilot-poster.jpg'`).Scan(&imageCount); err != nil || imageCount != 1 {
		t.Fatalf("persisted artwork count=%d err=%v", imageCount, err)
	}
	var title string
	if err := pool.QueryRow(ctx, `SELECT title FROM catalog.titles WHERE kind='movie' AND tmdb_id=42`).Scan(&title); err != nil || title != "Fresh title" {
		t.Fatalf("canonical title=%q err=%v", title, err)
	}
}

func pilotContainsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestTMDBWritePilotCapIsDurableAcrossClients(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.tmdb_authoritative_write_pilot_runs(run_id,status) VALUES($1,'running')`, tmdbWritePilotRunID); err != nil {
		t.Fatal(err)
	}
	target := tmdbWritePilotTarget{kind: "movie", id: 42, path: "movie/42", season: -1, episode: -1}
	for i := 1; i <= 10; i++ {
		attempt, err := reserveTMDBWritePilotAttempt(ctx, pool, target)
		if err != nil || attempt != i {
			t.Fatalf("reservation %d => %d, %v", i, attempt, err)
		}
	}
	if _, err := reserveTMDBWritePilotAttempt(ctx, pool, target); err == nil {
		t.Fatal("11th request was admitted")
	}
	var reserved, attempts int
	if err := pool.QueryRow(ctx, `SELECT reserved_attempts,(SELECT count(*) FROM public.tmdb_authoritative_write_pilot_calls WHERE run_id=$1) FROM public.tmdb_authoritative_write_pilot_runs WHERE run_id=$1`, tmdbWritePilotRunID).Scan(&reserved, &attempts); err != nil {
		t.Fatal(err)
	}
	if reserved != 10 || attempts != 10 {
		t.Fatalf("durable cap reserved=%d journal=%d", reserved, attempts)
	}
}

func TestTMDBWritePilotRequiresServerAccountAndFlagsOff(t *testing.T) {
	t.Setenv("POPULATION", "off")
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "off")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "off")
	t.Setenv("TMDB_CATALOGUE_WRITES", "off")
	if err := validateTMDBWritePilotMode("postgres", "1"); err != nil {
		t.Fatalf("server pilot preflight rejected safe settings: %v", err)
	}
	if err := validateTMDBWritePilotMode("local-user", "1"); err == nil {
		t.Fatal("pilot accepted a non-server account")
	}
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	if err := validateTMDBWritePilotMode("postgres", "1"); err == nil {
		t.Fatal("pilot accepted continuous-write mode")
	}
}

func TestTMDBPilotRelatedTargetsAreTypedAndBoundable(t *testing.T) {
	parent := tmdbWritePilotTarget{kind: "tv", id: 10, path: "tv/10", season: -1, episode: -1, locale: "en-US"}
	var root map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{"seasons":[{"season_number":1}],"credits":{"cast":[{"id":7,"profile_path":null}]}}`), &root); err != nil {
		t.Fatal(err)
	}
	targets := relatedTMDBPilotTargets(parent, root)
	if len(targets) != 2 || targets[0].kind != "season" || targets[1].kind != "person" || targets[0].id != 10 || targets[1].id != 7 {
		t.Fatalf("typed related targets=%+v", targets)
	}
	seasonRoot := map[string]json.RawMessage{}
	if err := json.Unmarshal([]byte(`{"episodes":[{"episode_number":2,"season_number":1,"still_path":null}]}`), &seasonRoot); err != nil {
		t.Fatal(err)
	}
	episodes := relatedTMDBPilotTargets(tmdbWritePilotTarget{kind: "season", id: 10, season: 1}, seasonRoot)
	if len(episodes) != 1 || episodes[0].kind != "episode" || episodes[0].season != 1 || episodes[0].episode != 2 {
		t.Fatalf("episode target=%+v", episodes)
	}
}
