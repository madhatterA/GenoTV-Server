package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestLegacySeasonMissFetchesEpisodesAndStills(t *testing.T) {
	up := &upstreamFake{status: http.StatusOK, body: `{"season_number":1,"episodes":[{"season_number":1,"episode_number":1,"name":"Stick or Twist","still_path":"/still.jpg"}]}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	server := newFlowTestServer(t, newFakeStore(), upstream)
	defer server.Close()
	res := get(t, server.URL+"/3/tv/247718/season/1?language=en-US")
	defer res.Body.Close()
	var body map[string]any
	if res.StatusCode != http.StatusOK {
		t.Fatalf("season status: %d", res.StatusCode)
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	episodes := body["episodes"].([]any)
	if episodes[0].(map[string]any)["still_path"] != "/still.jpg" {
		t.Fatalf("missing still: %v", body)
	}
	if up.hits.Load() != 1 {
		t.Fatalf("upstream requests: %d", up.hits.Load())
	}
}

func TestCatalogueTrendingRefreshesStaleSnapshot(t *testing.T) {
	up := &upstreamFake{status: http.StatusOK, body: `{"results":[{"id":2,"title":"current"}]}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	store := newFakeStore()
	server := newFlowTestServer(t, store, upstream)
	defer server.Close()
	target := server.URL + "/api/catalogue/trending/movie/week?language=en-US&page=1"
	first := get(t, target)
	first.Body.Close()
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first status: %d", first.StatusCode)
	}
	store.age("trending/movie/week?language=en-US&page=1", true)
	up.body = `{"results":[{"id":3,"title":"new"}]}`
	second := get(t, target)
	defer second.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(second.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body["results"].([]any)[0].(map[string]any)["title"].(string), "new") {
		t.Fatalf("stale snapshot: %v", body)
	}
	if up.hits.Load() != 2 {
		t.Fatalf("upstream requests: %d", up.hits.Load())
	}
	_, ttl := classify("trending/movie/week")
	if ttl.db != 12*time.Hour {
		t.Fatalf("trending freshness: %v", ttl.db)
	}
}

func TestLegacyMissingShowFetchesSeasonSummaries(t *testing.T) {
	up := &upstreamFake{status: http.StatusOK, body: `{"id":247718,"name":"MobLand","seasons":[{"season_number":1,"episode_count":10}]}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	server := newFlowTestServer(t, newFakeStore(), upstream)
	defer server.Close()
	res := get(t, server.URL+"/3/tv/247718?language=en-US")
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("show status: %d", res.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body["seasons"].([]any)) != 1 {
		t.Fatalf("season summaries missing: %v", body)
	}
	if got := up.hits.Load(); got != 1 {
		t.Fatalf("legacy TV detail upstream requests: %d", got)
	}
}

func TestScheduledTrendingRefreshOverwritesFreshSnapshot(t *testing.T) {
	t.Setenv("POPULATION", "on")
	up := &upstreamFake{status: http.StatusOK, body: `{"results":[{"id":3}]}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	store := newFakeStore()
	server := &server{store: store, tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger()}
	server.refreshTrending(context.Background())
	for _, key := range []string{"trending/movie/week?language=en-US&page=1", "trending/tv/week?language=en-US&page=1"} {
		row, err := store.get(context.Background(), key)
		if err != nil || row == nil || row.fresh.Before(time.Now().Add(11*time.Hour)) {
			t.Fatalf("missing fresh scheduled snapshot %s: %v", key, err)
		}
	}
	server.refreshTrending(context.Background())
	if up.hits.Load() != 4 {
		t.Fatalf("scheduled refresh should replace fresh rows: %d", up.hits.Load())
	}
}

func TestCatalogueSeasonUsesDatabaseWithoutUpstream(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
 CREATE TABLE catalog.titles (kind text, tmdb_id integer, imdb_id text, number_of_seasons integer);
 CREATE TABLE catalog.episodes (series_imdb_id text, season integer, episode integer, title text, runtime integer);
 INSERT INTO catalog.titles VALUES ('tv', 247718, 'tt31510819', 1);
 INSERT INTO catalog.episodes VALUES ('tt31510819', 1, 1, 'Stick or Twist', 60);`)
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{http.StatusNotFound, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			up := &upstreamFake{status: status, body: `{}`}
			upstream := httptest.NewServer(up)
			defer upstream.Close()
			s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger(), hits: newHitMap()}
			server := httptest.NewServer(newMux(s))
			defer server.Close()
			for i := 0; i < 2; i++ {
				res := get(t, server.URL+"/api/catalogue/tv/247718/season/1?language=en-US")
				var body map[string]any
				err := json.NewDecoder(res.Body).Decode(&body)
				res.Body.Close()
				if res.StatusCode != http.StatusOK || err != nil {
					t.Fatalf("fallback status %d, decode %v", res.StatusCode, err)
				}
				episodes, ok := body["episodes"].([]any)
				if !ok || len(episodes) != 1 || episodes[0].(map[string]any)["name"] != "Stick or Twist" {
					t.Fatalf("fallback episodes: %v", body)
				}
			}
			if got := up.hits.Load(); got != 0 {
				t.Fatalf("strict catalogue requested upstream metadata %d times", got)
			}
		})
	}
}

func TestCatalogueSeasonDistinguishesUnavailableFromUnknown(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
 CREATE TABLE catalog.titles (kind text, tmdb_id integer, imdb_id text, number_of_seasons integer);
 CREATE TABLE catalog.episodes (series_imdb_id text, season integer, episode integer, title text, runtime integer);
 INSERT INTO catalog.titles VALUES ('tv', 247719, 'ttEmpty', 1), ('tv', 247720, 'ttUnknownCount', NULL), ('tv', 247722, '', 1);`)
	if err != nil {
		t.Fatal(err)
	}
	up := &upstreamFake{status: http.StatusServiceUnavailable, body: `{}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	store := newFakeStore()
	s := &server{pool: pool, store: store, tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger(), hits: newHitMap()}
	server := httptest.NewServer(newMux(s))
	defer server.Close()

	empty := get(t, server.URL+"/api/catalogue/tv/247719/season/1?language=en-US")
	emptyBody, _ := io.ReadAll(empty.Body)
	empty.Body.Close()
	if empty.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(emptyBody), "catalogue unavailable") {
		t.Fatalf("season without local episode evidence: status=%d body=%s", empty.StatusCode, emptyBody)
	}

	unknownCount := get(t, server.URL+"/api/catalogue/tv/247720/season/1?language=en-US")
	unknownCount.Body.Close()
	if unknownCount.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("season with unknown count status: %d", unknownCount.StatusCode)
	}
	incomplete := get(t, server.URL+"/api/catalogue/tv/247722/season/1?language=en-US")
	incomplete.Body.Close()
	if incomplete.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("season with incomplete title mapping status: %d", incomplete.StatusCode)
	}

	unknown := get(t, server.URL+"/api/catalogue/tv/247719/season/2?language=en-US")
	unknown.Body.Close()
	if unknown.StatusCode != http.StatusNotFound {
		t.Fatalf("out-of-range season status: %d", unknown.StatusCode)
	}
	var body map[string]any
	var decodeErr error
	key, err := canonicalKey("tv/247719/season/1", url.Values{"language": {"en-US"}})
	if err != nil {
		t.Fatal(err)
	}
	store.m[key] = &storedResponse{status: http.StatusOK,
		body:  gzipBytes([]byte(`{"season_number":1,"episodes":[{"episode_number":1,"name":"Cached"}]}`)),
		fresh: time.Now().Add(time.Hour), kind: "season"}
	cached := get(t, server.URL+"/api/catalogue/tv/247719/season/1?language=en-US")
	decodeErr = json.NewDecoder(cached.Body).Decode(&body)
	cached.Body.Close()
	if cached.StatusCode != http.StatusOK || decodeErr != nil || body["episodes"].([]any)[0].(map[string]any)["name"] != "Cached" {
		t.Fatalf("cached season response: status=%d decode=%v body=%v", cached.StatusCode, decodeErr, body)
	}
	if got := up.hits.Load(); got != 0 {
		t.Fatalf("strict catalogue requested upstream metadata %d times", got)
	}
}

func TestCatalogueSeasonDatabaseFailureIsUnavailable(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
 CREATE TABLE catalog.titles (kind text, tmdb_id integer, imdb_id text, number_of_seasons integer);
 INSERT INTO catalog.titles VALUES ('tv', 247721, 'ttBroken', 1);`)
	if err != nil {
		t.Fatal(err)
	}
	up := &upstreamFake{status: http.StatusServiceUnavailable, body: `{}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger(), hits: newHitMap()}
	server := httptest.NewServer(newMux(s))
	defer server.Close()

	res := get(t, server.URL+"/api/catalogue/tv/247721/season/1?language=en-US")
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "catalogue unavailable") {
		t.Fatalf("database failure response: status=%d body=%s", res.StatusCode, body)
	}
	if got := up.hits.Load(); got != 0 {
		t.Fatalf("strict catalogue requested upstream metadata %d times", got)
	}
}
