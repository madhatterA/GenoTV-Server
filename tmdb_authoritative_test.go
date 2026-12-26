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
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog; DROP TABLE IF EXISTS catalog.titles; CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,original_title text,overview text,tagline text,genres text[],tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id)); INSERT INTO catalog.titles(kind,tmdb_id,title,original_title,overview,tagline,genres,tmdb_rating,tmdb_votes,popularity) VALUES('movie',42,'stale title','old','old overview','keep tagline','{Old}',1.0,2,3.0);`); err != nil {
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
	var artwork, preferredArtwork int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE preferred) FROM catalog.tmdb_artwork_paths WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&artwork, &preferredArtwork); err != nil || artwork != 2 || preferredArtwork != 1 {
		t.Fatalf("artwork count=%d preferred=%d err=%v", artwork, preferredArtwork, err)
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
	// A later response with an explicit empty image set preserves canonical artwork; omitted overview/tagline remain unchanged.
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
	if err := pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE preferred) FROM catalog.tmdb_artwork_paths WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&artwork, &preferredArtwork); err != nil || artwork != 2 || preferredArtwork != 1 {
		t.Fatalf("empty image scope removed saved artwork: total=%d preferred=%d %v", artwork, preferredArtwork, err)
	}
	if err := pool.QueryRow(ctx, `SELECT title,overview,tagline,tmdb_rating,tmdb_votes,genres FROM catalog.titles WHERE kind='movie' AND tmdb_id=42`).Scan(&title, &overview, &tagline, &rating, &votes, &genres); err != nil {
		t.Fatal(err)
	}
	if title != "Fresh title" || overview == nil || *overview != "old overview" || tagline == nil || *tagline != "keep tagline" || rating != 0 || votes != 0 || len(genres) != 1 || genres[0] != "Drama" {
		t.Fatalf("empty provider values were not preserved or zero values were rejected: %q %v %v %v %d %v", title, overview, tagline, rating, votes, genres)
	}
	var scalarFieldState int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_field_state WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&scalarFieldState); err != nil || scalarFieldState != 0 {
		t.Fatalf("expected 0 scalar field_state rows, got %d err=%v", scalarFieldState, err)
	}
	var obsCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_observations`).Scan(&obsCount); err != nil || obsCount != 0 {
		t.Fatalf("expected 0 authoritative observation rows, got %d err=%v", obsCount, err)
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
	var rawIMDb, rawTVDB json.RawMessage
	for field, target := range map[string]*json.RawMessage{"imdb_id": &rawIMDb, "tvdb_id": &rawTVDB} {
		if err := pool.QueryRow(ctx, `SELECT value FROM catalog.tmdb_authoritative_field_state WHERE entity_kind='tv' AND tmdb_id=77 AND field_name=$1 AND scope_key=''`, field).Scan(target); err != nil {
			t.Fatalf("missing raw field state %s: %v", field, err)
		}
	}
	if string(rawIMDb) != "null" || string(rawTVDB) != "null" {
		t.Fatalf("raw provider identity values not retained: imdb=%s tvdb=%s", rawIMDb, rawTVDB)
	}
	var fieldStateCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_field_state WHERE entity_kind='tv' AND tmdb_id=77`).Scan(&fieldStateCount); err != nil || fieldStateCount != 2 {
		t.Fatalf("expected only imdb_id/tvdb_id in field_state, got %d err=%v", fieldStateCount, err)
	}
}

func TestTMDBLiveResponseHandoffReplaysWithoutAnotherFetch(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.imdb_only_titles, catalog.ratings, catalog.alt_titles, catalog.episodes, catalog.reviewed_identity_rejections, public.media_search_catalog;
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
	replay, err := s.fetchSingle(ctx, key, "movie/42", q, "movie", false)
	if err != nil {
		t.Fatal(err)
	}
	if upstreamCalls != 1 || replay.fetchedAt.Sub(response.fetchedAt).Abs() > time.Millisecond {
		t.Fatalf("cache replay calls=%d first=%v replay=%v", upstreamCalls, response.fetchedAt, replay.fetchedAt)
	}
	var respCacheCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM responses`).Scan(&respCacheCount); err != nil || respCacheCount != 0 {
		t.Fatalf("authoritative response duplicated into public.responses: count=%d err=%v", respCacheCount, err)
	}
	// Enqueuing the same response and processing it should delete the queue row cleanly.
	if err := s.enqueueTMDBAuthoritativeResponse(ctx, "movie/42", q, response); err != nil {
		t.Fatal(err)
	}
	s.processTMDBAuthoritativeResponse(ctx)
	var title string
	if err := pool.QueryRow(ctx, `SELECT title FROM catalog.titles WHERE kind='movie' AND tmdb_id=42`).Scan(&title); err != nil || title != "Updated" {
		t.Fatalf("authoritative merge title=%q err=%v", title, err)
	}
	var remaining int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_response_queue`).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("expected response queue row deleted after apply, got %d err=%v", remaining, err)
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
	// Pre-populate season 1 with an empty scope_key to verify it is still recognized as stored.
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_records(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response_sha256,response)
VALUES('season',1396,1,-1,'tv/1396/season/1','en-US','',now(),repeat('a',64),'{"id":1,"season_number":1}'::jsonb)`); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 1396, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US"}
	body := []byte(`{"id":1396,"name":"Breaking Bad","popularity":901.5,"seasons":[{"season_number":0},{"season_number":1},{"season_number":1},{"season_number":2},{"season_number":3}]}`)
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
	var pop float64
	if err := pool.QueryRow(ctx, `SELECT count(*), COALESCE(min(show_popularity),0) FROM catalog.tmdb_authoritative_fetch_queue WHERE entity_kind='season' AND tmdb_id=1396`).Scan(&queued, &pop); err != nil || queued != 3 {
		t.Fatalf("season work=%d pop=%v err=%v", queued, pop, err)
	}
	if pop != 901.5 {
		t.Fatalf("expected show_popularity=901.5, got %v", pop)
	}
	var s1Queued int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_fetch_queue WHERE entity_kind='season' AND tmdb_id=1396 AND season_number=1`).Scan(&s1Queued); err != nil || s1Queued != 0 {
		t.Fatalf("already-stored season 1 should not be queued, got %d err=%v", s1Queued, err)
	}
}

func TestTMDBSeasonDoesNotFloodEpisodesAndCapsCastProfiles(t *testing.T) {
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
	var cast strings.Builder
	for i := 0; i < 15; i++ {
		if i > 0 {
			cast.WriteByte(',')
		}
		profile := "null"
		if i == 0 {
			profile = `"/already-has-profile.jpg"`
		}
		fmt.Fprintf(&cast, `{"id":%d,"name":"Actor %d","order":%d,"profile_path":%s}`, 9000+i, i, i, profile)
	}
	body := []byte(fmt.Sprintf(`{"id":555,"season_number":1,"episodes":[{"id":11,"season_number":1,"episode_number":1,"still_path":"/ready.jpg","guest_stars":[{"id":77,"name":"A"}]},{"id":12,"season_number":1,"episode_number":2,"still_path":null,"guest_stars":[{"id":77,"name":"A"},{"id":88,"name":"B"}]},{"id":13,"season_number":1,"episode_number":201,"still_path":null,"guest_stars":[%s]}],"credits":{"cast":[%s],"crew":[{"id":7001,"name":"Crew Member","profile_path":null}]}}`, guests.String(), cast.String()))
	if err := queueTMDBRelatedDetails(ctx, tx, scope, body); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var episodes, people int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE entity_kind='episode'),count(*) FILTER(WHERE entity_kind='person') FROM catalog.tmdb_authoritative_fetch_queue`).Scan(&episodes, &people); err != nil {
		t.Fatal(err)
	}
	if episodes != 0 {
		t.Fatalf("expected 0 auto-queued episode rows, got %d", episodes)
	}
	// Top 10 billed cast inspected; index 0 already has profile_path so 9 queued.
	if people != 9 {
		t.Fatalf("expected 9 queued top-billed cast rows (no crew/guests), got %d", people)
	}
}

func TestTMDBFetchQueuePriorityClaimsSeasonsAndPopularityFirst(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	// Insert older person and episode rows first, then newer season rows with different popularities.
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_fetch_queue(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,due_at,show_popularity) VALUES
('person',1,-1,-1,'person/1','en-US','append_to_response=images',now()-interval '10 days',999),
('episode',1,1,1,'tv/1/season/1/episode/1','en-US','append_to_response=images',now()-interval '10 days',999),
('season',100,1,-1,'tv/100/season/1','en-US','append_to_response=images',now()-interval '1 hour',50),
('season',1399,2,-1,'tv/1399/season/2','en-US','append_to_response=images',now(),950)`); err != nil {
		t.Fatal(err)
	}
	s := &server{pool: pool, log: discardLogger()}
	first, err := s.claimNextTMDBAuthoritativeFetch(ctx)
	if err != nil || first == nil {
		t.Fatalf("first claim failed: item=%+v err=%v", first, err)
	}
	if first.kind != "season" || first.endpoint != "tv/1399/season/2" {
		t.Fatalf("expected highest-popularity season first, got %+v", first)
	}
	second, err := s.claimNextTMDBAuthoritativeFetch(ctx)
	if err != nil || second == nil {
		t.Fatalf("second claim failed: item=%+v err=%v", second, err)
	}
	if second.kind != "season" || second.endpoint != "tv/100/season/1" {
		t.Fatalf("expected remaining season second, got %+v", second)
	}
	third, err := s.claimNextTMDBAuthoritativeFetch(ctx)
	if err != nil || third == nil {
		t.Fatalf("third claim failed: item=%+v err=%v", third, err)
	}
	if third.kind != "person" {
		t.Fatalf("expected person before episode, got %+v", third)
	}
	fourth, err := s.claimNextTMDBAuthoritativeFetch(ctx)
	if err != nil || fourth == nil {
		t.Fatalf("fourth claim failed: item=%+v err=%v", fourth, err)
	}
	if fourth.kind != "episode" {
		t.Fatalf("expected episode last, got %+v", fourth)
	}
}

func TestTMDBFetchQueueTransitionsMaxAttemptsToReview(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_fetch_queue(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,attempts)
VALUES('season',1399,2,-1,'tv/1399/season/2','en-US','append_to_response=images',$1)`, maxTMDBFetchQueueAttempts-1); err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	s.processTMDBAuthoritativeFetch(ctx)
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT status,attempts FROM catalog.tmdb_authoritative_fetch_queue WHERE tmdb_id=1399 AND season_number=2`).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if status != "review" || attempts != maxTMDBFetchQueueAttempts {
		t.Fatalf("expected review after %d attempts, got status=%s attempts=%d", maxTMDBFetchQueueAttempts, status, attempts)
	}
}

func TestTMDBMissingSeasonBackfillEnqueuesWithoutDuplicates(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles;
CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,popularity real,tmdb_votes int,PRIMARY KEY(kind,tmdb_id));
INSERT INTO catalog.titles(kind,tmdb_id,title,popularity,tmdb_votes) VALUES
('tv',1399,'Game of Thrones',800,25000),
('tv',1396,'Breaking Bad',900,19000),
('tv',9999,'No Pop Show A',NULL,NULL),
('tv',10000,'No Pop Show B',NULL,NULL);
INSERT INTO catalog.tmdb_authoritative_records(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response_sha256,response) VALUES
('tv',1399,-1,-1,'tv','en-US','append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages',now(),repeat('a',64),'{"id":1399,"seasons":[{"season_number":0},{"season_number":1},{"season_number":2},{"season_number":3}]}'::jsonb),
('season',1399,1,-1,'tv/1399/season/1','en-US','',now(),repeat('b',64),'{"id":1,"season_number":1}'::jsonb),
('tv',1396,-1,-1,'tv','en-US','append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages',now(),repeat('c',64),'{"id":1396,"seasons":[{"season_number":1},{"season_number":2}]}'::jsonb),
('tv',9999,-1,-1,'tv','en-US','append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages',now(),repeat('d',64),'{"id":9999,"seasons":[{"season_number":1}]}'::jsonb),
('tv',10000,-1,-1,'tv','en-US','append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages',now(),repeat('e',64),'{"id":10000,"seasons":[{"season_number":1}]}'::jsonb);`); err != nil {
		t.Fatal(err)
	}
	s := &server{pool: pool, log: discardLogger()}
	n, err := s.enqueueMissingTVSeasons(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	// GoT missing 0,2,3 (1 already stored with empty scope_key); BB missing 1,2; No Pop A & B missing 1 each => 7 total.
	if n != 7 {
		t.Fatalf("expected 7 missing seasons enqueued, got %d", n)
	}
	// Second run must enqueue 0 duplicates.
	n2, err := s.enqueueMissingTVSeasons(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if n2 != 0 {
		t.Fatalf("expected 0 duplicate seasons on second run, got %d", n2)
	}
	// Verify claim order puts Breaking Bad (pop 900) before Game of Thrones (pop 800) before NULL-pop shows.
	first, err := s.claimNextTMDBAuthoritativeFetch(ctx)
	if err != nil || first == nil || first.endpoint != "tv/1396/season/1" {
		t.Fatalf("expected BB S1 first, got %+v err=%v", first, err)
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
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog; DROP TABLE IF EXISTS catalog.titles, catalog.imdb_only_titles, catalog.ratings, catalog.alt_titles, catalog.episodes, catalog.reviewed_identity_rejections, public.media_search_catalog; CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,original_title text,overview text,tagline text,homepage text,runtime int,genres text[],keywords text[],tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id)); CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text); CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text); INSERT INTO catalog.titles(kind,tmdb_id,title,overview,homepage,runtime,genres) VALUES('movie',42,'old','Saved overview','https://saved.example/',99,'{Drama}');`); err != nil {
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
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_response_queue`).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("expected direct authoritative store with 0 queued rows, got %d err=%v", pending, err)
	}
	var respCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM responses`).Scan(&respCount); err != nil || respCount != 0 {
		t.Fatalf("expected 0 rows in public.responses for authoritative /3/* hit, got %d err=%v", respCount, err)
	}
	var stored map[string]any
	if err := pool.QueryRow(ctx, `SELECT response FROM catalog.tmdb_authoritative_records WHERE entity_kind='movie' AND tmdb_id=42`).Scan(&stored); err != nil {
		t.Fatalf("durable record error=%v", err)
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
				if group.TMDBID == 77 && path.Path == "/person.jpg" && group.SourceScope == "" && path.Preferred {
					personProfiles++
				}
			}
		}
	}
	if seasonPosters != 1 || episodeStills != 2 || personProfiles != 1 {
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

func TestTMDBStrictSupersetReadPreservesLocaleAndZeroUpstream(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.imdb_only_titles, catalog.ratings, catalog.alt_titles, catalog.episodes, catalog.reviewed_identity_rejections, public.media_search_catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,title text,original_title text,original_language text,overview text,tagline text,status text,type text,release_date date,last_air_date date,year int,runtime int,number_of_seasons int,number_of_episodes int,in_production boolean,adult boolean,genres text[],keywords text[],production_companies text[],production_countries text[],origin_countries text[] NOT NULL DEFAULT '{}',spoken_languages text[],networks text[],created_by text[],directors text[],writers text[],cast_names text[],homepage text,budget bigint,revenue bigint,popularity real,tmdb_rating real,tmdb_votes int,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,ordering int);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
CREATE TABLE public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,imdb_rating real,imdb_votes int NOT NULL DEFAULT 0,alt_titles text[] NOT NULL DEFAULT '{}',tmdb_rating real,tmdb_votes int NOT NULL DEFAULT 0,tmdb_popularity real NOT NULL DEFAULT 0,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,imdb_id_source,imdb_verified,title,overview,genres,keywords,tmdb_rating,tmdb_votes)
VALUES ('movie',42,'tt0000042','manual',true,'Fight Club','English overview','{Drama}','{twist}',8.4,100),
       ('tv',42,'tt0000142','manual',true,'Test Show','English TV overview','{Drama}','{mystery}',8.1,50);
INSERT INTO catalog.ratings VALUES ('tt0000042',8.8,200),('tt0000142',8.5,120);
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,imdb_rating,imdb_votes,tmdb_rating,tmdb_votes)
VALUES ('movie_42','movie',42,'tt0000042',8.8,200,8.4,100),
       ('tv_42','tv',42,'tt0000142',8.5,120,8.1,50);`)
	if err != nil {
		t.Fatal(err)
	}
	var upstreamHits int
	tripwire := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits++
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer tripwire.Close()

	at := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	records := []struct {
		scope tmdbAuthorityScope
		body  string
	}{
		{
			tmdbAuthorityScope{EntityKind: "movie", TMDBID: 42, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "en-US", ScopeKey: "append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages"},
			`{"id":42,"title":"Fight Club","overview":"English overview","vote_average":8.4,"belongs_to_collection":{"id":10,"name":"Club Collection","poster_path":null,"backdrop_path":null},"external_ids":{"imdb_id":"tt0000042"},"credits":{"cast":[{"id":77,"name":"Actor","profile_path":null}]},"keywords":{"keywords":[{"id":1,"name":"twist"}]},"images":{"posters":[{"file_path":"/m42.jpg","iso_639_1":"en"}]}}`,
		},
		{
			tmdbAuthorityScope{EntityKind: "collection", TMDBID: 10, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "collection/10", Locale: "en-US"},
			`{"id":10,"name":"Club Collection","poster_path":"/coll-poster.jpg","backdrop_path":"/coll-back.jpg"}`,
		},
		{
			tmdbAuthorityScope{EntityKind: "movie", TMDBID: 42, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "fa-IR", ScopeKey: "append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages"},
			`{"id":42,"title":"باشگاه مشت‌زنی","overview":"","genres":[{"id":18,"name":"درام"}],"external_ids":{"imdb_id":"tt0000042"},"images":{"posters":[{"file_path":"/m42-fa.jpg","iso_639_1":"fa"}]}}`,
		},
		{
			tmdbAuthorityScope{EntityKind: "tv", TMDBID: 42, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US", ScopeKey: "append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages"},
			`{"id":42,"name":"Test Show","created_by":[{"id":77,"name":"Creator","profile_path":null}],"seasons":[{"season_number":1,"name":"Season 1","poster_path":null}],"external_ids":{"imdb_id":"tt0000142","tvdb_id":900},"keywords":{"results":null},"images":{"posters":[{"file_path":"/tv42.jpg"}]}}`,
		},
		{
			tmdbAuthorityScope{EntityKind: "season", TMDBID: 42, SeasonNumber: 1, EpisodeNumber: -1, Endpoint: "tv/42/season/1", Locale: "en-US", ScopeKey: "append_to_response=images"},
			`{"id":9001,"season_number":1,"name":"Season 1","poster_path":"/season1.jpg","episodes":[{"id":1001,"season_number":1,"episode_number":1,"name":"Pilot","air_date":"2026-01-01","overview":"Pilot overview","still_path":null,"guest_stars":[{"id":77,"name":"Guest","profile_path":null}]}],"images":{"posters":[{"file_path":"/season1.jpg"}]}}`,
		},
		{
			tmdbAuthorityScope{EntityKind: "episode", TMDBID: 42, SeasonNumber: 1, EpisodeNumber: 1, Endpoint: "tv/42/season/1/episode/1", Locale: "en-US", ScopeKey: "append_to_response=images"},
			`{"id":1001,"season_number":1,"episode_number":1,"name":"Pilot","air_date":"2026-01-01","overview":"Pilot overview","still_path":"/ep1-still.jpg","images":{"stills":[{"file_path":"/ep1-still.jpg"}]}}`,
		},
		{
			tmdbAuthorityScope{EntityKind: "person", TMDBID: 77, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "person/77", Locale: "en-US", ScopeKey: "append_to_response=images"},
			`{"id":77,"name":"Guest","profile_path":"/p77.jpg","images":{"profiles":[{"file_path":"/p77.jpg"}]}}`,
		},
	}
	for _, rec := range records {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := storeTMDBAuthoritativeResponse(ctx, tx, rec.scope, at, []byte(rec.body)); err != nil {
			tx.Rollback(ctx)
			t.Fatalf("store %+v: %v", rec.scope, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", tripwire.URL, discardLogger(), pool), log: discardLogger(), hits: newHitMap(), limits: newClientLimits()}
	srv := httptest.NewServer(newMux(s))
	defer srv.Close()

	// 1. Movie strict read without images must hit the +images superset durable record, hydrate collection/cast artwork, keep ratings separate, and strip images.
	res := get(t, srv.URL+"/api/catalogue/movie/42?language=en-US&append_to_response=external_ids,credits,keywords")
	var movieBody map[string]any
	if err := json.NewDecoder(res.Body).Decode(&movieBody); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("strict movie status=%d err=%v body=%v", res.StatusCode, err, movieBody)
	}
	res.Body.Close()
	if _, leaked := movieBody["images"]; leaked {
		t.Fatalf("unrequested images leaked into strict movie response: %v", movieBody)
	}
	if movieBody["imdb_rating"] != float64(8.8) || movieBody["vote_average"] != float64(8.4) {
		t.Fatalf("expected separate ratings 8.8/8.4, got %v/%v", movieBody["imdb_rating"], movieBody["vote_average"])
	}
	coll, _ := movieBody["belongs_to_collection"].(map[string]any)
	if coll["poster_path"] != "/coll-poster.jpg" || coll["backdrop_path"] != "/coll-back.jpg" {
		t.Fatalf("collection artwork not hydrated: %v", coll)
	}
	cast := movieBody["credits"].(map[string]any)["cast"].([]any)
	if cast[0].(map[string]any)["profile_path"] != "/p77.jpg" {
		t.Fatalf("cast profile_path null not hydrated: %v", cast[0])
	}

	// 2. fa-IR strict read must preserve empty Persian overview instead of overwriting with English canonical text.
	resFa := get(t, srv.URL+"/api/catalogue/movie/42?language=fa-IR")
	var faBody map[string]any
	if err := json.NewDecoder(resFa.Body).Decode(&faBody); err != nil || resFa.StatusCode != http.StatusOK {
		t.Fatalf("strict fa-IR movie status=%d err=%v", resFa.StatusCode, err)
	}
	resFa.Body.Close()
	if faBody["title"] != "باشگاه مشت‌زنی" || faBody["overview"] != "" {
		t.Fatalf("fa-IR locale overwritten or missed: title=%v overview=%v", faBody["title"], faBody["overview"])
	}

	// 3. TV strict read hydrates created_by profile_path, seasons poster_path, and TV keywords without panicking on null.
	resTV := get(t, srv.URL+"/api/catalogue/tv/42?language=en-US&append_to_response=external_ids,credits,keywords")
	var tvBody map[string]any
	if err := json.NewDecoder(resTV.Body).Decode(&tvBody); err != nil || resTV.StatusCode != http.StatusOK {
		t.Fatalf("strict tv status=%d err=%v", resTV.StatusCode, err)
	}
	resTV.Body.Close()
	if tvBody["created_by"].([]any)[0].(map[string]any)["profile_path"] != "/p77.jpg" {
		t.Fatalf("tv created_by profile_path not hydrated: %v", tvBody["created_by"])
	}
	if tvBody["seasons"].([]any)[0].(map[string]any)["poster_path"] != "/season1.jpg" {
		t.Fatalf("tv season poster_path not hydrated: %v", tvBody["seasons"])
	}
	kwResults := tvBody["keywords"].(map[string]any)["results"].([]any)
	if len(kwResults) != 1 || kwResults[0].(map[string]any)["name"] != "mystery" {
		t.Fatalf("tv keywords canonical overlay failed: %v", tvBody["keywords"])
	}

	// 4. Season strict read without images must hit +images record, keep episode air_date/overview, hydrate still_path and guest_stars profile_path, and strip images.
	resSeason := get(t, srv.URL+"/api/catalogue/tv/42/season/1?language=en-US")
	var seasonBody map[string]any
	if err := json.NewDecoder(resSeason.Body).Decode(&seasonBody); err != nil || resSeason.StatusCode != http.StatusOK {
		t.Fatalf("strict season status=%d err=%v body=%v", resSeason.StatusCode, err, seasonBody)
	}
	resSeason.Body.Close()
	if _, leaked := seasonBody["images"]; leaked {
		t.Fatalf("unrequested images leaked into season response")
	}
	ep := seasonBody["episodes"].([]any)[0].(map[string]any)
	if ep["air_date"] != "2026-01-01" || ep["overview"] != "Pilot overview" || ep["still_path"] != "/ep1-still.jpg" {
		t.Fatalf("season episode fields/still_path missing: %v", ep)
	}
	if ep["guest_stars"].([]any)[0].(map[string]any)["profile_path"] != "/p77.jpg" {
		t.Fatalf("season guest_star profile_path null not hydrated: %v", ep["guest_stars"])
	}

	// 5. Episode and Person strict reads without images must hit +images records and strip images.
	resEp := get(t, srv.URL+"/api/catalogue/tv/42/season/1/episode/1?language=en-US")
	var epBody map[string]any
	if err := json.NewDecoder(resEp.Body).Decode(&epBody); err != nil || resEp.StatusCode != http.StatusOK {
		t.Fatalf("strict episode status=%d err=%v", resEp.StatusCode, err)
	}
	resEp.Body.Close()
	if _, leaked := epBody["images"]; leaked || epBody["air_date"] != "2026-01-01" || epBody["overview"] != "Pilot overview" || epBody["still_path"] != "/ep1-still.jpg" {
		t.Fatalf("strict episode response mismatch: %v", epBody)
	}

	resPerson := get(t, srv.URL+"/api/catalogue/person/77?language=en-US")
	var personBody map[string]any
	if err := json.NewDecoder(resPerson.Body).Decode(&personBody); err != nil || resPerson.StatusCode != http.StatusOK {
		t.Fatalf("strict person status=%d err=%v", resPerson.StatusCode, err)
	}
	resPerson.Body.Close()
	if _, leaked := personBody["images"]; leaked || personBody["profile_path"] != "/p77.jpg" {
		t.Fatalf("strict person response mismatch: %v", personBody)
	}

	if upstreamHits != 0 {
		t.Fatalf("strict authoritative rereads triggered %d upstream calls", upstreamHits)
	}
}

func TestTMDBVerifiedAndManualIdentityPreservedAcrossStaleAndConflictingResponses(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.imdb_only_titles, catalog.ratings, catalog.alt_titles, catalog.episodes, catalog.reviewed_identity_rejections, public.media_search_catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,title text,tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,imdb_id_source,imdb_verified,title)
VALUES ('tv',1668,'tt0108778','manual',true,'Friends'),
       ('movie',550,'tt0137523','name_year_match',true,'Fight Club');`)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	// 1. Confirming the same IMDb ID must preserve imdb_verified=true and imdb_id_source='name_year_match'.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	movieScope := tmdbAuthorityScope{EntityKind: "movie", TMDBID: 550, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "en-US"}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, movieScope, at, []byte(`{"id":550,"title":"Fight Club","external_ids":{"imdb_id":"tt0137523"}}`)); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var movieSrc string
	var movieVerified bool
	if err := pool.QueryRow(ctx, `SELECT imdb_id_source, imdb_verified FROM catalog.titles WHERE kind='movie' AND tmdb_id=550`).Scan(&movieSrc, &movieVerified); err != nil {
		t.Fatal(err)
	}
	if movieSrc != "name_year_match" || !movieVerified {
		t.Fatalf("confirming matching IMDb ID downgraded verified source: src=%q verified=%t", movieSrc, movieVerified)
	}

	// 2. Conflicting different IMDb ID must NOT overwrite verified/manual owner tt0108778.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tvScope := tmdbAuthorityScope{EntityKind: "tv", TMDBID: 1668, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "tv", Locale: "en-US"}
	res, err := storeTMDBAuthoritativeResponse(ctx, tx, tvScope, at, []byte(`{"id":1668,"name":"Friends","external_ids":{"imdb_id":"tt9999999"}}`))
	if err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !res.IdentityConflict {
		t.Fatalf("expected IdentityConflict when overwriting manual/verified IMDb ID")
	}
	var tvIMDb, tvSrc string
	var tvVerified bool
	if err := pool.QueryRow(ctx, `SELECT imdb_id, imdb_id_source, imdb_verified FROM catalog.titles WHERE kind='tv' AND tmdb_id=1668`).Scan(&tvIMDb, &tvSrc, &tvVerified); err != nil {
		t.Fatal(err)
	}
	if tvIMDb != "tt0108778" || tvSrc != "manual" || !tvVerified {
		t.Fatalf("verified manual ID overwritten: imdb=%q src=%q verified=%t", tvIMDb, tvSrc, tvVerified)
	}

	// 3. Stale response must be fenced and preserve verified ID.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = storeTMDBAuthoritativeResponse(ctx, tx, tvScope, at.Add(-time.Minute), []byte(`{"id":1668,"name":"Friends Old","external_ids":{"imdb_id":"tt8888888"}}`))
	_ = tx.Rollback(ctx)
	if !errors.Is(err, errTMDBAuthorityStale) {
		t.Fatalf("expected errTMDBAuthorityStale, got %v", err)
	}
}

func TestTMDBAuthoritativeRenameProjectsTitleYearAndPreservesFormerAlias(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;
CREATE OR REPLACE FUNCTION public.immutable_unaccent(input text) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $$ SELECT public.unaccent('public.unaccent', input) $$;
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,title text,original_title text,original_language text,overview text,tagline text,status text,type text,release_date date,last_air_date date,year int,runtime int,number_of_seasons int,number_of_episodes int,in_production boolean,adult boolean,genres text[],keywords text[],production_companies text[],production_countries text[],origin_countries text[] NOT NULL DEFAULT '{}',spoken_languages text[],networks text[],created_by text[],directors text[],writers text[],cast_names text[],homepage text,budget bigint,revenue bigint,popularity real,tmdb_rating real,tmdb_votes int,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,region text,language text,types text,is_original boolean,ordering int);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
CREATE TABLE public.media_search_catalog(
  media_uid text PRIMARY KEY, media_type text NOT NULL, tmdb_id integer NOT NULL, imdb_id text,
  title text NOT NULL, original_title text, alt_titles text[] NOT NULL DEFAULT '{}',
  former_titles text[] NOT NULL DEFAULT '{}', director_names text[] NOT NULL DEFAULT '{}',
  top_cast_names text[] NOT NULL DEFAULT '{}', genres text[] NOT NULL DEFAULT '{}',
  original_language text, release_year smallint, poster_path text,
  imdb_rating real, imdb_votes integer NOT NULL DEFAULT 0, tmdb_rating real,
  tmdb_votes integer NOT NULL DEFAULT 0, tmdb_popularity real NOT NULL DEFAULT 0,
  rt_score smallint, meta_score smallint, search_rank_score real NOT NULL DEFAULT 0,
  consensus_quality_score real, in_hot_index boolean NOT NULL DEFAULT false,
  hot_pinned boolean NOT NULL DEFAULT false, promotion_pending boolean NOT NULL DEFAULT false,
  local_click_count integer NOT NULL DEFAULT 0, last_clicked_at timestamptz,
  meili_synced_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now(),
  title_norm text NOT NULL DEFAULT '', original_title_norm text NOT NULL DEFAULT '',
  trgm_title_text text NOT NULL DEFAULT '', search_tsv tsvector NOT NULL DEFAULT ''::tsvector
);
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,title,original_title,release_date,year,popularity,tmdb_rating,tmdb_votes)
VALUES ('movie',980431,'tt18259538','Avatar The Last Airbender: Echoes and Aftershocks','Avatar The Last Airbender: Echoes and Aftershocks','2025-10-10',2025,20.0,0,0),
       ('tv',246,'tt0417299','Avatar: The Last Airbender','Avatar: The Last Airbender','2005-02-21',2005,80.0,8.7,4000);
INSERT INTO catalog.alt_titles(imdb_id,title,region,language,types,is_original,ordering)
VALUES ('tt18259538','The Legend of Aang: The Last Airbender','US',NULL,'working',false,23);
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,title,original_title,release_year,search_rank_score,title_norm,original_title_norm,trgm_title_text,search_tsv)
VALUES ('movie_980431','movie',980431,'tt18259538','Avatar The Last Airbender: Echoes and Aftershocks','Avatar The Last Airbender: Echoes and Aftershocks',2025,37.6,'avatar the last airbender: echoes and aftershocks','avatar the last airbender: echoes and aftershocks','avatar the last airbender: echoes and aftershocks',to_tsvector('simple','Avatar The Last Airbender: Echoes and Aftershocks')),
       ('tv_246','tv',246,'tt0417299','Avatar: The Last Airbender','Avatar: The Last Airbender',2005,51.6,'avatar: the last airbender','avatar: the last airbender','avatar: the last airbender',to_tsvector('simple','Avatar: The Last Airbender'));
`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "movie", TMDBID: 980431, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "en-US"}
	at := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"id":980431,"title":"Avatar Aang: The Last Airbender","original_title":"Avatar Aang: The Last Airbender","release_date":"2026-07-24","popularity":45.0,"external_ids":{"imdb_id":"tt18259538"}}`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, at, body); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var catTitle, projTitle string
	var catYear, projYear int
	var former []string
	var projPop float64
	var projObservedAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT title, year FROM catalog.titles WHERE kind='movie' AND tmdb_id=980431`).Scan(&catTitle, &catYear); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT title, release_year, former_titles, tmdb_popularity, tmdb_popularity_observed_at FROM public.media_search_catalog WHERE media_uid='movie_980431'`).Scan(&projTitle, &projYear, &former, &projPop, &projObservedAt); err != nil {
		t.Fatal(err)
	}
	if catTitle != "Avatar Aang: The Last Airbender" || catYear != 2026 || projTitle != "Avatar Aang: The Last Airbender" || projYear != 2026 {
		t.Fatalf("rename mismatch: cat=(%q,%d) proj=(%q,%d)", catTitle, catYear, projTitle, projYear)
	}
	if projPop != 45.0 || projObservedAt == nil || !projObservedAt.Equal(at) {
		t.Fatalf("popularity observation not projected: pop=%v observed=%v want=%v", projPop, projObservedAt, at)
	}
	if len(former) != 1 || former[0] != "Avatar The Last Airbender: Echoes and Aftershocks" {
		t.Fatalf("former title not preserved: %#v", former)
	}

	repo := newPostgresSearchRepository(pool)
	for _, q := range []string{
		"Avatar Aang: The Last Airbender",
		"The Legend of Aang: The Last Airbender",
		"Avatar The Last Airbender: Echoes and Aftershocks",
		"avatar aang",
	} {
		hits, err := repo.SearchMedia(ctx, SearchSpec{Query: q, Limit: 5})
		if err != nil || len(hits) == 0 || hits[0].ID != "movie_980431" || hits[0].Title != "Avatar Aang: The Last Airbender" {
			t.Fatalf("cold search %q failed: hits=%#v err=%v", q, hits, err)
		}
	}
}

func TestFreshnessPropagationRatingsPopularityConfirmAndAckGuard(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS unaccent;
CREATE OR REPLACE FUNCTION public.immutable_unaccent(input text) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $$ SELECT public.unaccent('public.unaccent', input) $$;
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,title text,original_title text,original_language text,overview text,tagline text,status text,type text,release_date date,last_air_date date,year int,runtime int,number_of_seasons int,number_of_episodes int,in_production boolean,adult boolean,genres text[],keywords text[],production_companies text[],production_countries text[],origin_countries text[] NOT NULL DEFAULT '{}',spoken_languages text[],networks text[],created_by text[],directors text[],writers text[],cast_names text[],homepage text,budget bigint,revenue bigint,popularity real,tmdb_rating real,tmdb_votes int,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text PRIMARY KEY,imdb_rating real,imdb_votes int,rt text,metacritic text,rt_checked_at timestamptz,rt_source text,rt_as_of date,imdb_as_of date);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,region text,language text,types text,is_original boolean,ordering int);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
CREATE TABLE public.media_search_catalog(
  media_uid text PRIMARY KEY, media_type text NOT NULL, tmdb_id integer NOT NULL, imdb_id text,
  title text NOT NULL, original_title text, alt_titles text[] NOT NULL DEFAULT '{}',
  former_titles text[] NOT NULL DEFAULT '{}', director_names text[] NOT NULL DEFAULT '{}',
  top_cast_names text[] NOT NULL DEFAULT '{}', genres text[] NOT NULL DEFAULT '{}',
  original_language text, release_year smallint, poster_path text,
  imdb_rating real, imdb_votes integer NOT NULL DEFAULT 0, tmdb_rating real,
  tmdb_votes integer NOT NULL DEFAULT 0, tmdb_popularity real NOT NULL DEFAULT 0,
  rt_score smallint, meta_score smallint, search_rank_score real NOT NULL DEFAULT 0,
  consensus_quality_score real, in_hot_index boolean NOT NULL DEFAULT false,
  hot_pinned boolean NOT NULL DEFAULT false, promotion_pending boolean NOT NULL DEFAULT false,
  local_click_count integer NOT NULL DEFAULT 0, last_clicked_at timestamptz,
  meili_synced_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now(),
  title_norm text NOT NULL DEFAULT '', original_title_norm text NOT NULL DEFAULT '',
  trgm_title_text text NOT NULL DEFAULT '', search_tsv tsvector NOT NULL DEFAULT ''::tsvector
);
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,title,original_title,release_date,year,popularity,tmdb_rating,tmdb_votes)
VALUES ('movie',501,'tt5000001','Fresh Film','Fresh Film','2024-05-01',2024,50.0,6.5,100);
INSERT INTO catalog.ratings(imdb_id,imdb_rating,imdb_votes,rt,metacritic,imdb_as_of)
VALUES ('tt5000001',6.0,1000,'70%','65/100',current_date);
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,title,original_title,release_year,imdb_rating,imdb_votes,tmdb_rating,tmdb_votes,tmdb_popularity,rt_score,meta_score,search_rank_score,in_hot_index,title_norm,original_title_norm,trgm_title_text,search_tsv)
VALUES ('movie_501','movie',501,'tt5000001','Fresh Film','Fresh Film',2024,6.0,1000,6.5,100,50.0,70,65,30.0,true,'fresh film','fresh film','fresh film',to_tsvector('simple','Fresh Film'));
`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	var rev0 int64
	if err := pool.QueryRow(ctx, `SELECT rev FROM public.discover_catalog_revision WHERE id=1`).Scan(&rev0); err != nil {
		t.Fatal(err)
	}

	// 1. Rating-only changes in catalog.ratings (imdb_rating, rt, metacritic) propagate to media_search_catalog and bump discover_catalog_revision.
	var prevUpdated time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM public.media_search_catalog WHERE media_uid='movie_501'`).Scan(&prevUpdated); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE catalog.ratings SET imdb_rating=8.3, imdb_votes=25000, rt='91%', metacritic='84/100' WHERE imdb_id='tt5000001'`); err != nil {
		t.Fatal(err)
	}
	var imdbRating float64
	var rtScore, metaScore int
	var updated1 time.Time
	var rev1 int64
	if err := pool.QueryRow(ctx, `SELECT imdb_rating, rt_score, meta_score, updated_at FROM public.media_search_catalog WHERE media_uid='movie_501'`).Scan(&imdbRating, &rtScore, &metaScore, &updated1); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT rev FROM public.discover_catalog_revision WHERE id=1`).Scan(&rev1); err != nil {
		t.Fatal(err)
	}
	if imdbRating < 8.29 || rtScore != 91 || metaScore != 84 || !updated1.After(prevUpdated) || rev1 <= rev0 {
		t.Fatalf("rating-only propagation failed: imdb=%v rt=%d meta=%d updated=%v>%v rev=%d>%d", imdbRating, rtScore, metaScore, updated1, prevUpdated, rev1, rev0)
	}

	// 2. Newer TMDB observation with same popularity still refreshes tmdb_popularity_observed_at, and tmdb_rating-only change updates media_search_catalog.
	scope := tmdbAuthorityScope{EntityKind: "movie", TMDBID: 501, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "en-US"}
	t1 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	body1 := []byte(`{"id":501,"title":"Fresh Film","original_title":"Fresh Film","release_date":"2024-05-01","popularity":50.0,"vote_average":7.8,"vote_count":200}`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, t1, body1); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	t2 := t1.Add(47 * time.Hour)
	body2 := []byte(`{"id":501,"title":"Fresh Film","original_title":"Fresh Film","release_date":"2024-05-01","popularity":50.0,"vote_average":7.8,"vote_count":200}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, t2, body2); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var tmdbRating float64
	var obsAt time.Time
	var updated2 time.Time
	if err := pool.QueryRow(ctx, `SELECT tmdb_rating, tmdb_popularity_observed_at, updated_at FROM public.media_search_catalog WHERE media_uid='movie_501'`).Scan(&tmdbRating, &obsAt, &updated2); err != nil {
		t.Fatal(err)
	}
	if tmdbRating < 7.79 || !obsAt.Equal(t2) || !updated2.After(updated1) {
		t.Fatalf("TMDB rating/popularity confirm failed: tmdb_rating=%v obsAt=%v (want %v) updated2=%v>%v", tmdbRating, obsAt, t2, updated2, updated1)
	}

	// 3. media_meili_sync_catalog includes tmdb_votes and tmdb_popularity.
	var viewVotes int
	var viewPop float64
	if err := pool.QueryRow(ctx, `SELECT tmdb_votes, tmdb_popularity FROM public.media_meili_sync_catalog WHERE id='movie_501'`).Scan(&viewVotes, &viewPop); err != nil {
		t.Fatal(err)
	}
	if viewVotes != 200 || viewPop != 50.0 {
		t.Fatalf("media_meili_sync_catalog votes/pop = (%d, %v), want (200, 50.0)", viewVotes, viewPop)
	}

	// 4. phase4_ack_media_sync rejects stale and duplicate acks, accepts exact newer version.
	if _, err := pool.Exec(ctx, `CREATE OR REPLACE FUNCTION public.phase4_ack_media_sync(p_media_uid text, p_expected_updated_at timestamptz) RETURNS boolean LANGUAGE plpgsql AS $$ DECLARE v_rows integer; BEGIN UPDATE public.media_search_catalog SET meili_synced_at = CASE WHEN in_hot_index THEN p_expected_updated_at ELSE NULL END, promotion_pending = CASE WHEN in_hot_index THEN FALSE ELSE promotion_pending END WHERE media_uid = p_media_uid AND updated_at = p_expected_updated_at AND ((in_hot_index AND (meili_synced_at IS NULL OR meili_synced_at < p_expected_updated_at)) OR (NOT in_hot_index AND meili_synced_at IS NOT NULL AND meili_synced_at < p_expected_updated_at)); GET DIAGNOSTICS v_rows = ROW_COUNT; RETURN v_rows = 1; END; $$;`); err != nil {
		t.Fatal(err)
	}
	var ack bool
	if err := pool.QueryRow(ctx, `SELECT public.phase4_ack_media_sync('movie_501', $1)`, updated1).Scan(&ack); err != nil || ack {
		t.Fatalf("stale ack must return false, got %v err=%v", ack, err)
	}
	if err := pool.QueryRow(ctx, `SELECT public.phase4_ack_media_sync('movie_501', $1)`, updated2).Scan(&ack); err != nil || !ack {
		t.Fatalf("matching ack must return true, got %v err=%v", ack, err)
	}
	if err := pool.QueryRow(ctx, `SELECT public.phase4_ack_media_sync('movie_501', $1)`, updated2).Scan(&ack); err != nil || ack {
		t.Fatalf("duplicate replay ack must return false, got %v err=%v", ack, err)
	}
}

func TestLeanAuthoritativeStorageRedesign(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	setup := `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.imdb_only_titles, catalog.ratings, catalog.alt_titles, catalog.episodes, catalog.reviewed_identity_rejections, public.media_search_catalog;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean DEFAULT false,tvdb_id int,title text,original_title text,original_language text,overview text,tagline text,status text,type text,release_date date,last_air_date date,year int,runtime int,number_of_seasons int,number_of_episodes int,in_production boolean,adult boolean,genres text[],keywords text[],production_companies text[],production_countries text[],origin_countries text[] NOT NULL DEFAULT '{}',spoken_languages text[],networks text[],created_by text[],directors text[],writers text[],cast_names text[],homepage text,budget bigint,revenue bigint,popularity real,tmdb_rating real,tmdb_votes int,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,ordering int);
CREATE TABLE public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,title text,imdb_rating real,imdb_votes int NOT NULL DEFAULT 0,alt_titles text[] NOT NULL DEFAULT '{}',tmdb_rating real,tmdb_votes int NOT NULL DEFAULT 0,tmdb_popularity real NOT NULL DEFAULT 0,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,title) VALUES('movie',550,'Fight Club'),('movie',551,'Second Movie');
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title) VALUES('movie_550','movie',550,'Fight Club'),('movie_551','movie',551,'Second Movie');
INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,priority,due_at) VALUES('movie',550,10,now()),('movie',551,10,now());`
	if _, err := pool.Exec(ctx, setup); err != nil {
		t.Fatal(err)
	}
	upstreamCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		switch r.URL.Path {
		case "/movie/550":
			_, _ = w.Write([]byte(`{"id":550,"title":"Fight Club","original_title":"Fight Club","overview":"An insomniac office worker.","vote_average":8.4,"vote_count":28000,"popularity":75.2,"poster_path":"/p550.jpg","backdrop_path":"/b550.jpg","external_ids":{"imdb_id":"tt0137523"},"production_companies":[{"id":508,"name":"Regency","logo_path":"/co508.png"}],"credits":{"cast":[{"id":287,"name":"Brad Pitt","profile_path":"/brad.jpg"}]},"images":{"posters":[{"file_path":"/p550.jpg"},{"file_path":"/p550_alt.jpg"}],"backdrops":[{"file_path":"/b550.jpg"},{"file_path":"/b550_alt.jpg"}]}}`))
		case "/movie/551":
			_, _ = w.Write([]byte(`{"id":551,"title":"Second Movie","original_title":"Second Movie","overview":"Shares cast and company.","vote_average":7.1,"vote_count":500,"popularity":12.0,"poster_path":"/p551.jpg","external_ids":{"imdb_id":"tt0137524"},"production_companies":[{"id":508,"name":"Regency","logo_path":"/co508.png"}],"credits":{"cast":[{"id":287,"name":"Brad Pitt","profile_path":"/brad.jpg"}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()
	t.Setenv("POPULATION", "on")
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger(), hits: newHitMap(), limits: newClientLimits()}

	// 1. Run continuous population for both movies.
	batch, err := s.claimTMDBCatalogue(ctx, 10)
	if err != nil || len(batch) != 2 {
		t.Fatalf("claim batch=%d err=%v", len(batch), err)
	}
	for _, w := range batch {
		if err := s.processTMDBCatalogue(ctx, w); err != nil {
			t.Fatalf("processTMDBCatalogue(%d): %v", w.id, err)
		}
	}

	// Verify zero dual-writes to responses, catalogue_observations, authoritative_observations, response_queue.
	for table, query := range map[string]string{
		"responses":                        `SELECT count(*) FROM responses`,
		"tmdb_catalogue_observations":      `SELECT count(*) FROM tmdb_catalogue_observations`,
		"tmdb_authoritative_observations":  `SELECT count(*) FROM catalog.tmdb_authoritative_observations`,
		"tmdb_authoritative_response_queue": `SELECT count(*) FROM catalog.tmdb_authoritative_response_queue`,
	} {
		var n int
		if err := pool.QueryRow(ctx, query).Scan(&n); err != nil || n != 0 {
			t.Fatalf("expected 0 rows in %s, got %d err=%v", table, n, err)
		}
	}
	var authRecords int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_records WHERE entity_kind='movie'`).Scan(&authRecords); err != nil || authRecords != 2 {
		t.Fatalf("expected 2 authoritative records, got %d err=%v", authRecords, err)
	}

	// 2. Verify field_state contains ONLY imdb_id/tvdb_id (no scalar fields).
	var nonIdentityFields int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_field_state WHERE field_name NOT IN ('imdb_id','tvdb_id')`).Scan(&nonIdentityFields); err != nil || nonIdentityFields != 0 {
		t.Fatalf("expected 0 non-identity field_state rows, got %d err=%v", nonIdentityFields, err)
	}
	var identityFields int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_field_state WHERE field_name='imdb_id'`).Scan(&identityFields); err != nil || identityFields != 2 {
		t.Fatalf("expected 2 imdb_id field_state rows, got %d err=%v", identityFields, err)
	}

	// 3. Verify artwork_paths deduplicates shared person & company across titles and keeps preferred + ranked alternates.
	var bradRows, companyRows, movie550PreferredPosters, movie550TotalPosters int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_artwork_paths WHERE entity_kind='person' AND tmdb_id=287`).Scan(&bradRows); err != nil || bradRows != 1 {
		t.Fatalf("expected 1 deduplicated person artwork row, got %d err=%v", bradRows, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_artwork_paths WHERE entity_kind='company' AND tmdb_id=508`).Scan(&companyRows); err != nil || companyRows != 1 {
		t.Fatalf("expected 1 deduplicated company artwork row, got %d err=%v", companyRows, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE preferred), count(*) FROM catalog.tmdb_artwork_paths WHERE entity_kind='movie' AND tmdb_id=550 AND role='poster'`).Scan(&movie550PreferredPosters, &movie550TotalPosters); err != nil || movie550PreferredPosters != 1 || movie550TotalPosters != 2 {
		t.Fatalf("expected 1 preferred and 2 total poster rows for movie 550, got preferred=%d total=%d err=%v", movie550PreferredPosters, movie550TotalPosters, err)
	}

	// 4. Verify stale response queue row is deleted (NOT marked 'review').
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_authoritative_response_queue(entity_kind,tmdb_id,season_number,episode_number,endpoint,locale,scope_key,fetched_at,response)
VALUES('movie',550,-1,-1,'movie','en-US','append_to_response=external_ids%2Ccredits%2Ckeywords%2Cimages',now()-interval '1 hour','{"id":550,"title":"Stale"}'::jsonb)`); err != nil {
		t.Fatal(err)
	}
	s.processTMDBAuthoritativeResponse(ctx)
	var queueTotal int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog.tmdb_authoritative_response_queue`).Scan(&queueTotal); err != nil || queueTotal != 0 {
		t.Fatalf("expected stale queue row deleted, got %d err=%v", queueTotal, err)
	}

	// 5. Verify /3/movie/550 serves from catalog.tmdb_authoritative_records without upstream call or public.responses write.
	beforeCalls := upstreamCalls
	req := httptest.NewRequest(http.MethodGet, "/3/movie/550?language=en-US", nil)
	req.SetPathValue("path", "movie/550")
	rec := httptest.NewRecorder()
	s.tmdbHandler(rec, req)
	if rec.Code != http.StatusOK || upstreamCalls != beforeCalls {
		t.Fatalf("/3/movie/550 status=%d calls_before=%d calls_after=%d body=%s", rec.Code, beforeCalls, upstreamCalls, rec.Body.String())
	}
	var respCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM responses`).Scan(&respCount); err != nil || respCount != 0 {
		t.Fatalf("expected 0 rows in responses after /3/movie/550 hit, got %d err=%v", respCount, err)
	}
}

func TestReconcileTMDBArtworkPreservesLocalizedAlternates(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles;
CREATE TABLE catalog.titles(kind text,tmdb_id int,title text,original_title text,overview text,tagline text,genres text[],tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
INSERT INTO catalog.titles(kind,tmdb_id,title) VALUES('movie',603,'The Matrix');`); err != nil {
		t.Fatal(err)
	}
	scope := tmdbAuthorityScope{EntityKind: "movie", TMDBID: 603, SeasonNumber: -1, EpisodeNumber: -1, Endpoint: "movie", Locale: "en-US", ScopeKey: "append=images"}
	t1 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	withImages := []byte(`{
		"id":603,"title":"The Matrix","poster_path":"/p_primary_v1.jpg","backdrop_path":"/b_primary_v1.jpg",
		"images":{
			"posters":[
				{"file_path":"/p_primary_v1.jpg","iso_639_1":"en","vote_count":50,"vote_average":8.5},
				{"file_path":"/p_fa.jpg","iso_639_1":"fa","vote_count":12,"vote_average":8.1},
				{"file_path":"/p_en.jpg","iso_639_1":"en","vote_count":30,"vote_average":8.4},
				{"file_path":"/p_textless.jpg","iso_639_1":null,"vote_count":20,"vote_average":8.2},
				{"file_path":"/p_fr_ignored.jpg","iso_639_1":"fr","vote_count":99,"vote_average":9.0}
			]
		}
	}`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, t1, withImages); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Second refresh carries only a new top-level poster_path without images array:
	// primary rank=0 must update while pre-existing fa, en, and textless rank=1..4 alternates survive intact.
	topLevelOnly := []byte(`{"id":603,"title":"The Matrix","poster_path":"/p_primary_v2.jpg"}`)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, t1.Add(time.Hour), topLevelOnly); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	rows, err := pool.Query(ctx, `SELECT path, language, source_scope, preferred, rank
FROM catalog.tmdb_artwork_paths
WHERE entity_kind='movie' AND tmdb_id=603 AND role='poster'
ORDER BY preferred DESC, rank ASC, path ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type artRow struct {
		path, lang, scope string
		preferred         bool
		rank              int
	}
	var got []artRow
	for rows.Next() {
		var r artRow
		if err := rows.Scan(&r.path, &r.lang, &r.scope, &r.preferred, &r.rank); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if len(got) != 4 {
		t.Fatalf("expected 1 primary + 3 localized alternates (fa/en/textless), got %+v", got)
	}
	if got[0].path != "/p_primary_v2.jpg" || !got[0].preferred || got[0].rank != 0 || got[0].lang != "" || got[0].scope != "" {
		t.Fatalf("primary row = %+v, want /p_primary_v2.jpg preferred rank=0", got[0])
	}
	langs := map[string]string{}
	for _, alt := range got[1:] {
		if alt.preferred || alt.scope != "images" || alt.rank < 1 || alt.rank > 4 {
			t.Fatalf("unexpected alternate row: %+v", alt)
		}
		langs[alt.lang] = alt.path
	}
	if langs["fa"] != "/p_fa.jpg" || langs["en"] != "/p_en.jpg" || langs[""] != "/p_textless.jpg" {
		t.Fatalf("localized alternates not preserved: %+v", langs)
	}
}

func TestMigration018NormalizingTriggerAndDriftHealth(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles (
  kind text NOT NULL, tmdb_id integer NOT NULL, imdb_id text, tvdb_id integer,
  title text, original_title text, original_language text, overview text, tagline text,
  status text, type text, release_date date, last_air_date date, year smallint,
  runtime integer, number_of_seasons integer, number_of_episodes integer,
  in_production boolean, adult boolean, genres text[], keywords text[],
  production_companies text[], production_countries text[], origin_countries text[],
  spoken_languages text[], networks text[], created_by text[], directors text[],
  writers text[], cast_names text[], homepage text, budget bigint, revenue bigint,
  popularity real, tmdb_rating real, tmdb_votes integer, tmdb_api_fetched_at timestamptz,
  PRIMARY KEY (kind, tmdb_id)
);
CREATE TABLE public.media_search_catalog (
  media_uid text PRIMARY KEY, media_type text NOT NULL, tmdb_id integer NOT NULL,
  imdb_id text, title text NOT NULL, original_title text, original_language text,
  release_year smallint, poster_path text, genres text[] NOT NULL DEFAULT '{}',
  tmdb_votes integer NOT NULL DEFAULT 0, in_hot_index boolean NOT NULL DEFAULT false,
  meili_synced_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE public.search_query_log (
  search_id text PRIMARY KEY, query_norm text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO public.search_query_log(search_id, query_norm) VALUES ('blank1', ''), ('blank2', '   '), ('ok1', 'matrix');`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	// Synthetic raw TMDB insert with runtime=0, tmdb_votes=0, tmdb_rating=0, Biography genre, HTML entity, and N/A plot.
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.titles
		(kind, tmdb_id, imdb_id, title, original_language, overview, tagline, homepage, release_date, year, runtime, budget, revenue, adult, genres, keywords, tmdb_rating, tmdb_votes, projected_sha256)
		VALUES ('movie', 777, 'tt0000777', '  Fast &amp;   Furious  ', 'en', 'N/A', '   ', '', '2001-06-22', 1999, 0, 0, -5, NULL, ARRAY['Biography','Action','Short'], ARRAY['racing'], 0, 0, 'sha777')`); err != nil {
		t.Fatalf("normalizing trigger must accept raw TMDB payload without rejecting: %v", err)
	}

	var title string
	var overview, tagline, homepage *string
	var year int
	var runtime *int
	var budget, revenue *int64
	var rating *float64
	var adult bool
	var genres, tags []string
	if err := pool.QueryRow(ctx, `SELECT title, overview, tagline, homepage, year, runtime, budget, revenue, tmdb_rating, adult, genres, tags
		FROM catalog.titles WHERE kind='movie' AND tmdb_id=777`).Scan(
		&title, &overview, &tagline, &homepage, &year, &runtime, &budget, &revenue, &rating, &adult, &genres, &tags); err != nil {
		t.Fatal(err)
	}
	if title != "Fast & Furious" || overview != nil || tagline != nil || homepage != nil || year != 2001 || runtime != nil || budget != nil || revenue != nil || rating != nil || adult {
		t.Fatalf("trigger normalization mismatch: title=%q ov=%v tag=%v hp=%v yr=%d rt=%v b=%v rev=%v rat=%v adult=%v", title, overview, tagline, homepage, year, runtime, budget, revenue, rating, adult)
	}
	// Lossless tags must preserve Biography, Action, Short, and racing; canonical genres must be History + Action.
	tagSet := map[string]bool{}
	for _, tg := range tags {
		tagSet[tg] = true
	}
	for _, want := range []string{"Biography", "Action", "Short", "racing"} {
		if !tagSet[want] {
			t.Fatalf("lost tag %q in tags=%v", want, tags)
		}
	}
	if strings.Join(genres, ",") != "History,Action" {
		t.Fatalf("canonical genres = %v, want [History Action]", genres)
	}

	// Verify 019 pruned blank telemetry rows and enforces chk_search_query_log_nonempty.
	var logCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.search_query_log`).Scan(&logCount); err != nil || logCount != 1 {
		t.Fatalf("expected 1 non-empty search_query_log row, got %d err=%v", logCount, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.search_query_log(search_id, query_norm) VALUES ('blank3', '   ')`); err == nil {
		t.Fatal("expected CHECK constraint to reject blank query_norm")
	}

	// Populate matching search projection + preferred artwork and verify catalog_drift_health reports 0 drift.
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,season_number,episode_number,role,path,language,source_scope,preferred,rank,observed_at)
		VALUES ('movie',777,-1,-1,'poster','/p777.jpg','','',true,0,now()),
		       ('movie',777,-1,-1,'backdrop','/b777.jpg','','',true,0,now());
	INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,imdb_id,title,original_language,poster_path,backdrop_path,genres,tags,content_class,tmdb_votes,projected_sha256,in_hot_index,meili_synced_at,updated_at)
		VALUES ('movie_777','movie',777,'tt0000777','Fast & Furious','en','/p777.jpg','/b777.jpg',ARRAY['History','Action'],ARRAY['Biography','Action','Short','racing'],'feature_film',0,'sha777',true,now(),now());
	UPDATE public.media_search_catalog SET meili_synced_at = updated_at WHERE media_uid = 'movie_777';`); err != nil {
		t.Fatal(err)
	}
	var titleDrift, posterDrift, backdropDrift, genresDrift, tagsDrift, unprojected, hotUnsynced, invalidIdx int64
	if err := pool.QueryRow(ctx, `SELECT title_drift, poster_path_drift, backdrop_path_drift, genres_drift, tags_drift, unprojected_count, hot_unsynced_meili, invalid_indexes FROM public.catalog_drift_health`).Scan(
		&titleDrift, &posterDrift, &backdropDrift, &genresDrift, &tagsDrift, &unprojected, &hotUnsynced, &invalidIdx); err != nil {
		t.Fatal(err)
	}
	if titleDrift != 0 || posterDrift != 0 || backdropDrift != 0 || genresDrift != 0 || tagsDrift != 0 || unprojected != 0 || hotUnsynced != 0 || invalidIdx != 0 {
		t.Fatalf("expected 0 drift in catalog_drift_health, got title=%d poster=%d backdrop=%d genres=%d tags=%d unproj=%d unsynced=%d invalid=%d",
			titleDrift, posterDrift, backdropDrift, genresDrift, tagsDrift, unprojected, hotUnsynced, invalidIdx)
	}
}
