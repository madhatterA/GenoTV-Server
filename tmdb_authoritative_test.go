package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestTMDBAuthoritativeMergeAndArtworkScope(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog; CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,original_title text,overview text,tagline text,genres text[],tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id)); INSERT INTO catalog.titles(kind,tmdb_id,title,original_title,overview,tagline,genres,tmdb_rating,tmdb_votes,popularity) VALUES('movie',42,'stale title','old','old overview','keep tagline','{Old}',1.0,2,3.0);`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "movie", TMDBID: 42, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "en-US", ScopeKey: "append=images"}
	fetched := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	first := []byte(`{"id":42,"title":"Authoritative title","original_title":"New original","overview":null,"vote_average":7.5,"vote_count":11,"popularity":8.25,"genres":[{"id":1,"name":"Drama"}],"poster_path":"/root.jpg","images":{"posters":[{"file_path":"/alt.jpg","iso_639_1":"en","width":100,"height":150,"aspect_ratio":0.66,"vote_average":8.1,"vote_count":4}]}}`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, fetched, first)
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !result.Changed || result.ArtworkRows != 2 {
		t.Fatalf("unexpected first result: %+v", result)
	}
	var title, original string
	var overview, tagline *string
	var rating float32
	var votes int
	var genres []string
	if err := pool.QueryRow(ctx, `SELECT title,original_title,overview,tagline,tmdb_rating,tmdb_votes,genres FROM catalog.titles WHERE kind='movie' AND tmdb_id=42`).Scan(&title, &original, &overview, &tagline, &rating, &votes, &genres); err != nil {
		t.Fatal(err)
	}
	if title != "Authoritative title" || original != "New original" || overview == nil || *overview != "old overview" || tagline == nil || *tagline != "keep tagline" || rating != 7.5 || votes != 11 || len(genres) != 1 || genres[0] != "Drama" {
		t.Fatalf("authoritative merge failed: %q %q %v %v %v %d %v", title, original, overview, tagline, rating, votes, genres)
	}
	var full json.RawMessage
	if err := pool.QueryRow(ctx, `SELECT response FROM catalog.tmdb_authoritative_records WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&full); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(full, &doc); err != nil || doc["images"] == nil {
		t.Fatalf("full response was not retained: %v", err)
	}
	var artwork int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_artwork_paths WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&artwork); err != nil || artwork != 2 {
		t.Fatalf("artwork count=%d err=%v", artwork, err)
	}
	// Exact replay is idempotent and an older source timestamp cannot roll back fields or artwork.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, fetched, first)
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if replay.Changed || replay.ArtworkRows != 0 {
		t.Fatalf("equal replay churned data: %+v", replay)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	stale := []byte(`{"id":42,"title":"older","overview":"older"}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = storeTMDBAuthoritativeResponse(ctx, tx, scope, fetched.Add(-time.Minute), stale)
	if !errors.Is(err, errTMDBAuthorityStale) {
		tx.Rollback(ctx)
		t.Fatalf("expected stale rejection, got %v", err)
	}
	_ = tx.Rollback(ctx)
	// A later response with an explicit empty image set clears alternatives in that scope; omitted overview/tagline remain unchanged.
	later := []byte(`{"id":42,"title":"Fresh title","overview":null,"tagline":"","genres":[],"vote_average":0,"vote_count":0,"images":{"posters":[]}}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, fetched.Add(time.Minute), later)
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !updated.Changed {
		t.Fatalf("newer title was not applied: %+v", updated)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_artwork_paths WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&artwork); err != nil || artwork != 2 {
		t.Fatalf("empty image scope removed saved artwork: %d %v", artwork, err)
	}
	if err := pool.QueryRow(ctx, `SELECT title,overview,tagline,tmdb_rating,tmdb_votes,genres FROM catalog.titles WHERE kind='movie' AND tmdb_id=42`).Scan(&title, &overview, &tagline, &rating, &votes, &genres); err != nil {
		t.Fatal(err)
	}
	if title != "Fresh title" || overview == nil || *overview != "old overview" || tagline == nil || *tagline != "keep tagline" || rating != 0 || votes != 0 || len(genres) != 1 || genres[0] != "Drama" {
		t.Fatalf("empty provider values were not preserved or zero values were rejected: %q %v %v %v %d %v", title, overview, tagline, rating, votes, genres)
	}
	var observedOverview json.RawMessage
	if err := pool.QueryRow(ctx, `SELECT value FROM catalog.tmdb_authoritative_field_state WHERE entity_kind='movie' AND tmdb_id=42 AND field_name='overview' AND scope_key=''`).Scan(&observedOverview); err != nil || string(observedOverview) != "null" {
		t.Fatalf("raw provider null was not retained for audit: %s %v", observedOverview, err)
	}
}

func TestTMDBAuthorityEmptyAliasAndIdentifiersPreserveCanonicalValues(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,original_title text,overview text,tagline text,runtime int,genres text[],adult boolean,imdb_id text,imdb_id_source text,imdb_verified boolean,tvdb_id int,tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
INSERT INTO catalog.titles(kind,tmdb_id,title,runtime,genres,adult,imdb_id,imdb_id_source,imdb_verified,tvdb_id) VALUES('tv',77,'Keep title',42,'{Drama}',true,'tt1234567','trusted_import',true,700);`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 77, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US", ScopeKey: "append=external_ids"}
	body := []byte(`{"id":77,"name":"Keep title","runtime":null,"episode_run_time":[],"genres":[],"adult":false,"external_ids":{"imdb_id":null,"tvdb_id":null}}`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC), body); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var title string
	var runtime, tvdb *int
	var genres []string
	var adult bool
	var imdb *string
	var source *string
	var verified bool
	if err := pool.QueryRow(ctx, `SELECT title,runtime,genres,adult,imdb_id,imdb_id_source,imdb_verified,tvdb_id FROM catalog.titles WHERE kind='tv' AND tmdb_id=77`).Scan(&title, &runtime, &genres, &adult, &imdb, &source, &verified, &tvdb); err != nil {
		t.Fatal(err)
	}
	if title != "Keep title" || runtime == nil || *runtime != 42 || len(genres) != 1 || genres[0] != "Drama" || adult || imdb == nil || *imdb != "tt1234567" || source == nil || *source != "trusted_import" || !verified || tvdb == nil || *tvdb != 700 {
		t.Fatalf("empty response erased canonical values or false was rejected: title=%q runtime=%v genres=%v adult=%v imdb=%v source=%v verified=%v tvdb=%v", title, runtime, genres, adult, imdb, source, verified, tvdb)
	}
	var rawRuntime, rawGenres, rawIMDb, rawTVDB json.RawMessage
	for field, target := range map[string]*json.RawMessage{"runtime": &rawRuntime, "genres": &rawGenres, "imdb_id": &rawIMDb, "tvdb_id": &rawTVDB} {
		if err := pool.QueryRow(ctx, `SELECT value FROM catalog.tmdb_authoritative_field_state WHERE entity_kind='tv' AND tmdb_id=77 AND field_name=$1 AND scope_key=''`, field).Scan(target); err != nil {
			t.Fatalf("missing raw field state %s: %v", field, err)
		}
	}
	if string(rawRuntime) != "null" || string(rawGenres) != "[]" || string(rawIMDb) != "null" || string(rawTVDB) != "null" {
		t.Fatalf("raw provider values not retained: runtime=%s genres=%s imdb=%s tvdb=%s", rawRuntime, rawGenres, rawIMDb, rawTVDB)
	}
}

func TestTMDBLiveResponseHandoffReplaysWithoutAnotherFetch(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,original_title text,overview text,tagline text,genres text[],tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
INSERT INTO catalog.titles(kind,tmdb_id,title) VALUES('movie',42,'old');`)
	if err != nil {
		t.Fatal(err)
	}
	upstreamCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		if !strings.Contains(r.URL.Query().Get("append_to_response"), "images") {
			t.Errorf("images append missing from request profile: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"id":42,"title":"Updated","genres":[],"vote_average":7.9,"vote_count":8,"popularity":3.5,"external_ids":{},"images":{"posters":[{"file_path":"/alt.jpg","width":500,"height":750}]}}`))
	}))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	q := url.Values{"language": {"en-US"}, "append_to_response": {"images"}}
	key, err := canonicalKey("movie/42", q)
	if err != nil {
		t.Fatal(err)
	}
	response, err := s.fetchSingle(ctx, key, "movie/42", q, "movie", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.enqueueTMDBAuthoritativeResponse(ctx, "movie/42", q, response); err != nil {
		t.Fatal(err)
	}
	replay, err := s.fetchSingle(ctx, key, "movie/42", q, "movie", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.enqueueTMDBAuthoritativeResponse(ctx, "movie/42", q, replay); err != nil {
		t.Fatal(err)
	}
	if upstreamCalls != 1 || !replay.fetchedAt.Equal(response.fetchedAt) {
		t.Fatalf("cache replay calls=%d first=%v replay=%v", upstreamCalls, response.fetchedAt, replay.fetchedAt)
	}
	var queued int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_response_queue WHERE status='pending'`).Scan(&queued); err != nil || queued != 1 {
		t.Fatalf("pending handoffs=%d err=%v", queued, err)
	}
	s.processTMDBAuthoritativeResponse(ctx)
	var title, status string
	if err := pool.QueryRow(ctx, `SELECT title FROM catalog.titles WHERE kind='movie' AND tmdb_id=42`).Scan(&title); err != nil || title != "Updated" {
		var lastErr *string
		_ = pool.QueryRow(ctx, `SELECT last_error FROM catalog.tmdb_authoritative_response_queue`).Scan(&lastErr)
		if lastErr == nil {
			t.Fatalf("authoritative merge title=%q err=%v handoff_error=<nil>", title, err)
		}
		t.Fatalf("authoritative merge title=%q err=%v handoff_error=%s", title, err, *lastErr)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM catalog.tmdb_authoritative_response_queue`).Scan(&status); err != nil || status != "done" {
		t.Fatalf("handoff status=%q err=%v", status, err)
	}
	strictRequest := httptest.NewRequest(http.MethodGet, "/api/catalogue/movie/42?language=en-US&append_to_response=images", nil)
	strictRequest.SetPathValue("path", "movie/42")
	strictResponse := httptest.NewRecorder()
	s.serveCatalogue(strictResponse, strictRequest, true)
	var strictBody map[string]any
	if err := json.Unmarshal(strictResponse.Body.Bytes(), &strictBody); err != nil || strictBody["title"] != "Updated" || strictBody["images"] == nil || strictBody["poster_path"] != "/alt.jpg" || upstreamCalls != 1 {
		t.Fatalf("strict read body=%v err=%v provider_calls=%d", strictBody, err, upstreamCalls)
	}
	clearBody := []byte(`{"id":42,"title":"Updated","images":{"posters":[]}}`)
	if err := s.enqueueTMDBAuthoritativeResponse(ctx, "movie/42", q, &storedResponse{status: http.StatusOK, body: gzipBytes(clearBody), fetchedAt: response.fetchedAt.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	s.processTMDBAuthoritativeResponse(ctx)
	clearReq := httptest.NewRequest(http.MethodGet, "/api/catalogue/movie/42?language=en-US&append_to_response=images", nil)
	clearReq.SetPathValue("path", "movie/42")
	clearResp := httptest.NewRecorder()
	s.serveCatalogue(clearResp, clearReq, true)
	var cleared map[string]any
	if err := json.Unmarshal(clearResp.Body.Bytes(), &cleared); err != nil {
		t.Fatal(err)
	}
	images := cleared["images"].(map[string]any)
	if cleared["poster_path"] != "/alt.jpg" || len(images["posters"].([]any)) == 0 || upstreamCalls != 1 {
		t.Fatalf("explicit empty image set hid saved artwork: body=%v calls=%d", cleared, upstreamCalls)
	}
	stored := []struct {
		scope tmdbAuthorityScope
		body  string
	}{
		{tmdbAuthorityScope{EntityKind: "season", TMDBID: 42, SeasonNumber: 1, EpisodeNumber: -1, Endpoint: "tv/42/season/1", Locale: "en-US"}, `{"id":9001,"season_number":1,"name":"Season 1","poster_path":"/season.jpg","episodes":[{"id":1001,"season_number":1,"episode_number":1,"name":"Pilot","still_path":"/still.jpg","guest_stars":[{"id":77,"name":"Guest"}]}]}`},
		{tmdbAuthorityScope{EntityKind: "episode", TMDBID: 42, SeasonNumber: 1, EpisodeNumber: 1, Endpoint: "tv/42/season/1/episode/1", Locale: "en-US"}, `{"id":1001,"season_number":1,"episode_number":1,"name":"Pilot","still_path":"/still.jpg"}`},
		{tmdbAuthorityScope{EntityKind: "person", TMDBID: 77, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "person/77", Locale: "en-US"}, `{"id":77,"name":"Guest","profile_path":"/cast.jpg"}`},
	}
	for _, item := range stored {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := storeTMDBAuthoritativeResponse(ctx, tx, item.scope, response.fetchedAt.Add(time.Second), []byte(item.body)); err != nil {
			tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"tv/42/season/1", "tv/42/season/1/episode/1", "person/77"} {
		r := httptest.NewRequest(http.MethodGet, "/api/catalogue/"+path+"?language=en-US", nil)
		r.SetPathValue("path", path)
		w := httptest.NewRecorder()
		s.serveCatalogue(w, r, true)
		if w.Code != http.StatusOK {
			t.Fatalf("strict %s status=%d body=%s", path, w.Code, w.Body.String())
		}
		var got map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if path == "tv/42/season/1" {
			episode := got["episodes"].([]any)[0].(map[string]any)
			guest := episode["guest_stars"].([]any)[0].(map[string]any)
			if episode["still_path"] != "/still.jpg" || guest["profile_path"] != "/cast.jpg" {
				t.Fatalf("embedded season paths: %v", got)
			}
		} else if path == "tv/42/season/1/episode/1" && got["still_path"] != "/still.jpg" {
			t.Fatalf("episode still path: %v", got)
		} else if path == "person/77" && got["profile_path"] != "/cast.jpg" {
			t.Fatalf("person profile path: %v", got)
		}
	}
}

func TestTMDBAuthorityRequestScopesCoverLiveEntityRoutes(t *testing.T) {
	cases := []struct {
		path, kind string
		id         int64
		season, ep int
	}{
		{"movie/42", "movie", 42, -1, -1},
		{"tv/1396", "tv", 1396, -1, -1},
		{"tv/1396/season/2", "season", 1396, 2, -1},
		{"tv/1396/season/2/episode/3", "episode", 1396, 2, 3},
		{"person/287", "person", 287, -1, -1},
	}
	for _, tc := range cases {
		scope, ok := tmdbAuthorityRequestScope(tc.path, url.Values{"language": {"fr-FR"}, "include_image_language": {"en,null"}})
		if !ok || scope.EntityKind != tc.kind || scope.TMDBID != tc.id || scope.SeasonNumber != tc.season || scope.EpisodeNumber != tc.ep || scope.Locale != "fr-FR" || !strings.Contains(scope.ScopeKey, "include_image_language") {
			t.Errorf("scope for %s = %+v, ok=%t", tc.path, scope, ok)
		}
	}
}

func TestTMDBTVDetailsQueueMissingSeasonsOnly(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 1396, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US"}
	body := []byte(`{"id":1396,"name":"Breaking Bad","seasons":[{"season_number":0},{"season_number":1},{"season_number":1},{"season_number":2}]}`)
	if err := queueTMDBRelatedDetails(ctx, tx, scope, body); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := queueTMDBRelatedDetails(ctx, tx, scope, body); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var queued int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_fetch_queue WHERE entity_kind='season' AND tmdb_id=1396`).Scan(&queued); err != nil || queued != 3 {
		t.Fatalf("season work=%d err=%v", queued, err)
	}
}

func TestTMDBSeasonSchedulesOnlyMissingEpisodeAndPeopleGaps(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "season", TMDBID: 1396, SeasonNumber: 1, EpisodeNumber: -1, Endpoint: "tv/1396/season/1", Locale: "en-US"}
	var guests strings.Builder
	for i := 0; i < 21; i++ {
		if i > 0 {
			guests.WriteByte(',')
		}
		fmt.Fprintf(&guests, `{"id":%d,"name":"Guest"}`, 5000+i)
	}
	body := []byte(fmt.Sprintf(`{"id":555,"season_number":1,"episodes":[{"id":11,"season_number":1,"episode_number":1,"still_path":"/ready.jpg","guest_stars":[{"id":77,"name":"A"}]},{"id":12,"season_number":1,"episode_number":2,"still_path":null,"guest_stars":[{"id":77,"name":"A"},{"id":88,"name":"B"}]},{"id":13,"season_number":1,"episode_number":201,"still_path":null,"guest_stars":[%s]}]}`, guests.String()))
	if err := queueTMDBRelatedDetails(ctx, tx, scope, body); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var episodes, people int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE entity_kind='episode'),count(*) FILTER(WHERE entity_kind='person') FROM catalog.tmdb_authoritative_fetch_queue`).Scan(&episodes, &people); err != nil || episodes != 2 || people != 23 {
		t.Fatalf("queued episode/person work=%d/%d err=%v", episodes, people, err)
	}
	var profiles int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_fetch_queue WHERE scope_key='append_to_response=images'`).Scan(&profiles); err != nil || profiles != 25 {
		t.Fatalf("image profile work=%d err=%v", profiles, err)
	}
}

func TestTMDBRelatedFetchRequestsImageProfiles(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Query().Get("append_to_response") != "images" {
			t.Errorf("missing images profile for %s: %s", r.URL.Path, r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"id":1}`))
	}))
	defer upstream.Close()
	client := newTmdbClient("", upstream.URL, discardLogger())
	for _, path := range []string{"tv/1396/season/1", "tv/1396/season/1/episode/1", "person/77"} {
		if _, err := client.fetchOne(context.Background(), path+"?append_to_response=images", path, url.Values{"append_to_response": {"images"}}, "detail", true); err != nil {
			t.Fatalf("fetch %s: %v", path, err)
		}
	}
	if calls != 3 {
		t.Fatalf("related detail upstream calls=%d", calls)
	}
}

func TestTMDBAuthFailuresParkRelatedAndFindWork(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_identity_resolution_queue(imdb_id,claim_kind,claim_tmdb_id,owner_kind,owner_tmdb_id,fetched_at,response_sha256) VALUES('tt1234567','tv',1,'movie',2,now(),repeat('a',64)); INSERT INTO catalog.tmdb_authoritative_fetch_queue(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key) VALUES('person',77,-1,-1,'person/77','en-US','append_to_response=images')`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(http.StatusUnauthorized) }))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	s.processTMDBIdentityResolution(ctx)
	s.processTMDBIdentityResolution(ctx)
	// Simulate another service instance using the same credential; it must see
	// the durable provider auth park before attempting the related fetch.
	s.tmdb = newTmdbClient("", upstream.URL, discardLogger(), pool)
	s.processTMDBAuthoritativeFetch(ctx)
	s.processTMDBAuthoritativeFetch(ctx)
	var findStatus, fetchStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM catalog.tmdb_identity_resolution_queue`).Scan(&findStatus); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM catalog.tmdb_authoritative_fetch_queue`).Scan(&fetchStatus); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || findStatus != "review" || fetchStatus != "review" {
		t.Fatalf("auth requests=%d find=%s related=%s", calls, findStatus, fetchStatus)
	}
}

func TestTMDBLiveMissHandsOffFullBodyBeforeStrictFiltering(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog; CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,original_title text,overview text,tagline text,homepage text,runtime int,genres text[],keywords text[],tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id)); CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text); CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text); INSERT INTO catalog.titles(kind,tmdb_id,title,overview,homepage,runtime,genres) VALUES('movie',42,'old','Saved overview','https://saved.example/',99,'{Drama}');`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Query().Get("append_to_response") != "external_ids,credits,keywords" {
			t.Errorf("incomplete fetch profile: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"id":42,"title":"Fresh","overview":null,"homepage":"","runtime":null,"genres":[],"external_ids":{"imdb_id":"tt1234567"},"credits":{"cast":[{"id":7,"name":"A"}]},"keywords":{"keywords":[{"id":1,"name":"tag"}]}}`))
	}))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger(), hits: newHitMap(), limits: newClientLimits()}
	liveReq := httptest.NewRequest(http.MethodGet, "/api/catalogue/movie/42?language=en-US", nil)
	liveReq.SetPathValue("path", "movie/42")
	live := httptest.NewRecorder()
	s.serveCatalogue(live, liveReq, false)
	var public map[string]any
	if err := json.Unmarshal(live.Body.Bytes(), &public); err != nil || live.Code != http.StatusOK {
		t.Fatalf("live status=%d body=%s err=%v", live.Code, live.Body.String(), err)
	}
	for _, field := range []string{"external_ids", "credits", "keywords", "images"} {
		if _, ok := public[field]; ok {
			t.Fatalf("unrequested %s leaked into live response", field)
		}
	}
	var pending int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_response_queue WHERE status='pending'`).Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("pending raw handoff=%d err=%v", pending, err)
	}
	s.processTMDBAuthoritativeResponse(ctx)
	var stored map[string]any
	if err := pool.QueryRow(ctx, `SELECT response FROM catalog.tmdb_authoritative_records WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&stored); err != nil {
		var status string
		var lastError *string
		_ = pool.QueryRow(ctx, `SELECT status,last_error FROM catalog.tmdb_authoritative_response_queue`).Scan(&status, &lastError)
		message := ""
		if lastError != nil {
			message = *lastError
		}
		t.Fatalf("durable record error=%v queue=%s handoff_error=%s", err, status, message)
	}
	for _, field := range []string{"external_ids", "credits", "keywords"} {
		if _, ok := stored[field]; !ok {
			t.Fatalf("raw durable record lost %s: %v", field, stored)
		}
	}
	strictReq := httptest.NewRequest(http.MethodGet, "/api/catalogue/movie/42?language=en-US", nil)
	strictReq.SetPathValue("path", "movie/42")
	strict := httptest.NewRecorder()
	s.serveCatalogue(strict, strictReq, true)
	if strict.Code != http.StatusOK || calls != 1 {
		t.Fatalf("strict status=%d upstream_calls=%d body=%s", strict.Code, calls, strict.Body.String())
	}
	var strictBody map[string]any
	if err := json.Unmarshal(strict.Body.Bytes(), &strictBody); err != nil {
		t.Fatal(err)
	}
	if strictBody["overview"] != "Saved overview" || strictBody["homepage"] != "https://saved.example/" || strictBody["runtime"] != float64(99) || len(strictBody["genres"].([]any)) != 1 {
		t.Fatalf("strict durable read returned provider empty values over canonical values: %v", strictBody)
	}
	for _, field := range []string{"external_ids", "credits", "keywords", "images"} {
		if _, ok := strictBody[field]; ok {
			t.Fatalf("unrequested %s leaked into strict response", field)
		}
	}
}

func TestTMDBArtworkPathRejectsURLsAndTraversal(t *testing.T) {
	for _, p := range []string{"https://image.tmdb.org/a.jpg", "//host/a.jpg", "/a/../b.jpg", "/a.png?x=1", ""} {
		if validTMDBArtworkPath(p) {
			t.Errorf("accepted unsafe path %q", p)
		}
	}
	if !validTMDBArtworkPath("/abc_xyz-1.jpg") {
		t.Fatal("rejected a valid TMDB path")
	}
}

func TestTMDBSeasonArtworkExtractionUsesTypedParentAndEpisodeScopes(t *testing.T) {
	scope := tmdbAuthorityScope{EntityKind: "season", TMDBID: 1668, SeasonNumber: 1, EpisodeNumber: -1, Endpoint: "tv/1668/season/1", Locale: "en-US", ScopeKey: "append=credits"}
	body := []byte(`{"id":9001,"season_number":1,"poster_path":"/season.jpg","episodes":[{"id":1001,"season_number":1,"episode_number":1,"still_path":"/ep1.jpg","guest_stars":[{"id":77,"profile_path":"/person.jpg"}]},{"id":1002,"season_number":1,"episode_number":2,"still_path":"/ep2.jpg","guest_stars":[{"id":77,"profile_path":"/person.jpg"}]}]}`)
	root, err := validateTMDBAuthorityBody(scope, body)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := extractTMDBArtworkGroups(scope, root)
	if err != nil {
		t.Fatal(err)
	}
	var seasonPosters, episodeStills, personProfiles int
	for _, group := range groups {
		for _, path := range group.Paths {
			switch group.EntityKind {
			case "season":
				if path.Path == "/season.jpg" && group.TMDBID == 1668 && group.SeasonNumber == 1 {
					seasonPosters++
				}
			case "episode":
				if group.TMDBID == 1668 && group.SeasonNumber == 1 && group.EpisodeNumber > 0 {
					episodeStills++
				}
			case "person":
				if group.TMDBID == 77 && path.Path == "/person.jpg" && strings.Contains(group.SourceScope, "episodes.1.") {
					personProfiles++
				}
			}
		}
	}
	if seasonPosters != 1 || episodeStills != 2 || personProfiles != 2 {
		t.Fatalf("unexpected paths: season=%d episodes=%d profiles=%d", seasonPosters, episodeStills, personProfiles)
	}
}

func TestTMDBAuthoritativeIDTransferProjectionClearAndProviderConflict(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	setup := `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean,tvdb_id int,title text,original_title text,original_language text,release_date date,last_air_date date,year int,runtime int,number_of_seasons int,number_of_episodes int,in_production boolean,adult boolean,genres text[],keywords text[],production_companies text[],production_countries text[],origin_countries text[] NOT NULL DEFAULT '{}',spoken_languages text[],networks text[],created_by text[],directors text[],writers text[],cast_names text[],homepage text,budget bigint,revenue bigint,popularity real,tmdb_rating real,tmdb_votes int,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,ordering int);
CREATE TABLE catalog.episodes(episode_imdb_id text,series_imdb_id text,season int,episode int);
CREATE TABLE public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,imdb_rating real,imdb_votes int NOT NULL,alt_titles text[] NOT NULL,tmdb_rating real,tmdb_votes int NOT NULL,tmdb_popularity real NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,imdb_id_source,imdb_verified,tvdb_id,title,tmdb_rating,tmdb_votes,popularity) VALUES('tv',10,'tt9999999','legacy',false,100,'Old TV',6,10,1),('movie',20,'tt1234567','legacy',false,NULL,'Wrong movie',5,9,2),('movie',30,'tt7654321','tmdb_api',false,NULL,'Provider owner',4,8,3),('tv',40,'tt1111111','legacy',false,NULL,'Second TV',3,7,4);
INSERT INTO catalog.imdb_only_titles VALUES('tt1234567','tv','tvSeries');
INSERT INTO catalog.ratings VALUES('tt1234567',8.8,50),('tt7654321',7.7,70),('tt9999999',1,2);
INSERT INTO catalog.alt_titles VALUES('tt1234567','New Alias',1);
INSERT INTO catalog.episodes VALUES('ttepisode1','tt9999999',1,1);
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,imdb_rating,imdb_votes,alt_titles,tmdb_rating,tmdb_votes,tmdb_popularity) VALUES('tv_10','tv',10,'tt9999999',1,2,'{}',6,10,1),('movie_20','movie',20,'tt1234567',8.8,50,'{Wrong Alias}',5,9,2),('movie_30','movie',30,'tt7654321',7.7,70,'{}',4,8,3),('tv_40','tv',40,'tt1111111',NULL,0,'{}',3,7,4);`
	if _, err := pool.Exec(ctx, setup); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 10, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US", ScopeKey: "append=external_ids"}
	at := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	body := []byte(`{"id":10,"name":"Correct TV","external_ids":{"imdb_id":"tt1234567","tvdb_id":202}}`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, at, body)
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !result.IdentityConflict {
		t.Fatal("legacy identity collision was not deferred to unique typed Find")
	}
	var targetID, episodeSeries string
	var ownerID, targetSource, ownerSource *string
	var targetVerified bool
	if err := pool.QueryRow(ctx, `SELECT imdb_id,imdb_id_source,imdb_verified FROM catalog.titles WHERE kind='tv' AND tmdb_id=10`).Scan(&targetID, &targetSource, &targetVerified); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT imdb_id,imdb_id_source FROM catalog.titles WHERE kind='movie' AND tmdb_id=20`).Scan(&ownerID, &ownerSource); err != nil {
		t.Fatal(err)
	}
	if targetID != "tt9999999" || targetSource == nil || *targetSource != "legacy" || targetVerified || ownerID == nil || *ownerID != "tt1234567" || ownerSource == nil || *ownerSource != "legacy" {
		t.Fatalf("unverified collision changed before Find proof: target=%s source=%v verified=%v owner=%v/%v", targetID, targetSource, targetVerified, ownerID, ownerSource)
	}
	var projectedID string
	var projectedRating float32
	var aliases []string
	if err := pool.QueryRow(ctx, `SELECT imdb_id,imdb_rating,alt_titles FROM public.media_search_catalog WHERE media_uid='tv_10'`).Scan(&projectedID, &projectedRating, &aliases); err != nil {
		t.Fatal(err)
	}
	if projectedID != "tt9999999" || projectedRating != 1 {
		t.Fatalf("projection changed before Find proof: %s %v", projectedID, projectedRating)
	}
	var oldProjectionID *string
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM public.media_search_catalog WHERE media_uid='movie_20'`).Scan(&oldProjectionID); err != nil || oldProjectionID == nil || *oldProjectionID != "tt1234567" {
		t.Fatalf("unverified legacy projection changed before Find proof: %v %v", oldProjectionID, err)
	}
	if err := pool.QueryRow(ctx, `SELECT series_imdb_id FROM catalog.episodes WHERE episode_imdb_id='ttepisode1'`).Scan(&episodeSeries); err != nil || episodeSeries != "tt9999999" {
		t.Fatalf("episode parent changed before Find proof: %q %v", episodeSeries, err)
	}
	// Explicit nulls are retained for audit without clearing established IDs or their projection.
	clear := []byte(`{"id":10,"name":"Correct TV","external_ids":{"imdb_id":null,"tvdb_id":null}}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = storeTMDBAuthoritativeResponse(ctx, tx, scope, at.Add(time.Minute), clear)
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var clearedID *string
	var clearedTVDB *int
	if err := pool.QueryRow(ctx, `SELECT imdb_id,tvdb_id FROM catalog.titles WHERE kind='tv' AND tmdb_id=10`).Scan(&clearedID, &clearedTVDB); err != nil {
		t.Fatal(err)
	}
	if clearedID == nil || *clearedID != "tt9999999" || clearedTVDB == nil || *clearedTVDB != 202 {
		t.Fatalf("explicit null erased or invented established IDs: %v %v", clearedID, clearedTVDB)
	}
	var preservedProjectionID *string
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM public.media_search_catalog WHERE media_uid='tv_10'`).Scan(&preservedProjectionID); err != nil || preservedProjectionID == nil || *preservedProjectionID != "tt9999999" {
		t.Fatalf("null observation changed projection: %v %v", preservedProjectionID, err)
	}
	var rawIMDb json.RawMessage
	if err := pool.QueryRow(ctx, `SELECT value FROM catalog.tmdb_authoritative_field_state WHERE entity_kind='tv' AND tmdb_id=10 AND field_name='imdb_id' AND scope_key=''`).Scan(&rawIMDb); err != nil || string(rawIMDb) != "null" {
		t.Fatalf("raw null IMDb observation was not retained: %s %v", rawIMDb, err)
	}
	var nullDisposition string
	if err := pool.QueryRow(ctx, `SELECT disposition FROM catalog.tmdb_identity_claims WHERE entity_kind='tv' AND tmdb_id=10 AND field_name='imdb_id' ORDER BY fetched_at DESC LIMIT 1`).Scan(&nullDisposition); err != nil || nullDisposition != "preserved_empty" {
		t.Fatalf("empty observation disposition=%q err=%v", nullDisposition, err)
	}
	stale := []byte(`{"id":10,"name":"Old","external_ids":{"imdb_id":"tt9999999"}}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = storeTMDBAuthoritativeResponse(ctx, tx, scope, at.Add(-time.Minute), stale)
	if !errors.Is(err, errTMDBAuthorityStale) {
		tx.Rollback(ctx)
		t.Fatalf("stale identity was not fenced: %v", err)
	}
	_ = tx.Rollback(ctx)
	// A provider-owned cross-kind claim is retained as a conflict without transfer.
	conflictScope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 40, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US", ScopeKey: "append=external_ids"}
	conflictBody := []byte(`{"id":40,"name":"Second TV","external_ids":{"imdb_id":"tt7654321"}}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	conflict, err := storeTMDBAuthoritativeResponse(ctx, tx, conflictScope, at.Add(2*time.Minute), conflictBody)
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !conflict.IdentityConflict {
		t.Fatal("provider-owned collision was not retained as conflict")
	}
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM catalog.titles WHERE kind='tv' AND tmdb_id=40`).Scan(&projectedID); err != nil || projectedID != "tt1111111" {
		t.Fatalf("provider collision changed canonical ID: %q %v", projectedID, err)
	}
	var disposition string
	if err := pool.QueryRow(ctx, `SELECT disposition FROM catalog.tmdb_identity_claims WHERE entity_kind='tv' AND tmdb_id=40 AND field_name='imdb_id'`).Scan(&disposition); err != nil || disposition != "conflict" {
		t.Fatalf("provider claim not durably recorded: %s %v", disposition, err)
	}
	findCalls := map[string]int{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		findCalls[id]++
		if id == "tt7654321" {
			_, _ = w.Write([]byte(`{"movie_results":[],"tv_results":[{"id":40}]}`))
			return
		}
		if id == "tt7654322" {
			_, _ = w.Write([]byte(`{"movie_results":[{"id":20}],"tv_results":[{"id":42}]}`))
			return
		}
		if id == "tt7654323" {
			_, _ = w.Write([]byte(`{"movie_results":[],"tv_results":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"movie_results":[{"id":999}],"tv_results":[]}`))
	}))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	resolver := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	resolver.processTMDBIdentityResolution(ctx)
	resolver.processTMDBIdentityResolution(ctx)
	var resolvedID *string
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM catalog.titles WHERE kind='tv' AND tmdb_id=40`).Scan(&resolvedID); err != nil || resolvedID == nil || *resolvedID != "tt7654321" {
		t.Fatalf("unique typed Find did not assign candidate: %v %v", resolvedID, err)
	}
	var resolvedProjectionID *string
	var resolvedRating *float64
	if err := pool.QueryRow(ctx, `SELECT imdb_id,imdb_rating FROM public.media_search_catalog WHERE media_uid='tv_40'`).Scan(&resolvedProjectionID, &resolvedRating); err != nil || resolvedProjectionID == nil || *resolvedProjectionID != "tt7654321" || resolvedRating == nil || math.Abs(*resolvedRating-7.7) > 0.001 {
		var projectionID string
		if resolvedProjectionID != nil {
			projectionID = *resolvedProjectionID
		}
		var projectionRating float64
		if resolvedRating != nil {
			projectionRating = *resolvedRating
		}
		t.Fatalf("unique Find projection=%q rating=%v err=%v", projectionID, projectionRating, err)
	}
	var displaced *string
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM catalog.titles WHERE kind='movie' AND tmdb_id=30`).Scan(&displaced); err != nil || displaced != nil {
		t.Fatalf("unique typed Find did not clear old owner: %v %v", displaced, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,imdb_id_source,imdb_verified,title) VALUES('movie',31,'tt7654322','tmdb_api',false,'Second provider owner'),('tv',42,NULL,NULL,false,'Third TV'); INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,imdb_votes,alt_titles,tmdb_votes,tmdb_popularity) VALUES('movie_31','movie',31,'tt7654322',0,'{}',0,0),('tv_42','tv',42,NULL,0,'{}',0,0)`); err != nil {
		t.Fatal(err)
	}
	ambiguousScope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 42, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US", ScopeKey: "append=external_ids"}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = storeTMDBAuthoritativeResponse(ctx, tx, ambiguousScope, at.Add(3*time.Minute), []byte(`{"id":42,"name":"Third TV","external_ids":{"imdb_id":"tt7654322"}}`))
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	resolver.processTMDBIdentityResolution(ctx)
	if findCalls["tt7654321"] != 1 || findCalls["tt7654322"] != 1 {
		t.Fatalf("unexpected Find call counts: %v", findCalls)
	}
	var ambiguousOwner *string
	var unresolved string
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM catalog.titles WHERE kind='movie' AND tmdb_id=31`).Scan(&ambiguousOwner); err != nil || ambiguousOwner == nil || *ambiguousOwner != "tt7654322" {
		t.Fatalf("ambiguous Find damaged pre-existing owner: %v %v", ambiguousOwner, err)
	}
	var ambiguousSource *string
	var ambiguousProjection *string
	if err := pool.QueryRow(ctx, `SELECT imdb_id_source FROM catalog.titles WHERE kind='movie' AND tmdb_id=31`).Scan(&ambiguousSource); err != nil || ambiguousSource == nil || *ambiguousSource != "tmdb_api" {
		t.Fatalf("ambiguous Find changed owner source: %v %v", ambiguousSource, err)
	}
	if err := pool.QueryRow(ctx, `SELECT imdb_id FROM public.media_search_catalog WHERE media_uid='movie_31'`).Scan(&ambiguousProjection); err != nil || ambiguousProjection == nil || *ambiguousProjection != "tt7654322" {
		t.Fatalf("ambiguous Find changed projection: %v %v", ambiguousProjection, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM catalog.tmdb_identity_resolution_queue WHERE imdb_id='tt7654322'`).Scan(&unresolved); err != nil || unresolved != "unresolved" {
		t.Fatalf("ambiguous resolution status=%q err=%v", unresolved, err)
	}
	// Empty Find and a unique Find result with no corresponding local row are
	// equally insufficient grounds to erase the pre-existing owner.
	for _, tc := range []struct {
		imdb            string
		owner, claimant int
	}{{"tt7654323", 32, 43}, {"tt7654324", 33, 44}} {
		if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,imdb_id_source,imdb_verified,title) VALUES('movie',$1,$2,'tmdb_api',false,'Protected owner'),('tv',$3,NULL,NULL,false,'Claimant')`, tc.owner, tc.imdb, tc.claimant); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,imdb_votes,alt_titles,tmdb_votes,tmdb_popularity) VALUES($1,'movie',$2,$3,0,'{}',0,0)`, fmt.Sprintf("movie_%d", tc.owner), tc.owner, tc.imdb); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,imdb_votes,alt_titles,tmdb_votes,tmdb_popularity) VALUES($1,'tv',$2,NULL,0,'{}',0,0)`, fmt.Sprintf("tv_%d", tc.claimant), tc.claimant); err != nil {
			t.Fatal(err)
		}
		sc := tmdbAuthorityScope{EntityKind: "tv", TMDBID: int64(tc.claimant), SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US", ScopeKey: "append=external_ids"}
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, err = storeTMDBAuthoritativeResponse(ctx, tx, sc, at.Add(4*time.Minute), []byte(fmt.Sprintf(`{"id":%d,"name":"Claimant","external_ids":{"imdb_id":"%s"}}`, tc.claimant, tc.imdb)))
		if err != nil {
			tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err = tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		resolver.processTMDBIdentityResolution(ctx)
		var retained, projected *string
		if err := pool.QueryRow(ctx, `SELECT imdb_id FROM catalog.titles WHERE kind='movie' AND tmdb_id=$1`, tc.owner).Scan(&retained); err != nil || retained == nil || *retained != tc.imdb {
			t.Fatalf("unproven Find changed owner %d: %v %v", tc.owner, retained, err)
		}
		if err := pool.QueryRow(ctx, `SELECT imdb_id FROM public.media_search_catalog WHERE media_uid=$1`, fmt.Sprintf("movie_%d", tc.owner)).Scan(&projected); err != nil || projected == nil || *projected != tc.imdb {
			t.Fatalf("unproven Find changed projection %d: %v %v", tc.owner, projected, err)
		}
	}
}
