package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestCatalogueColdDetailEpisodeAndGenreFallbacks(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
 CREATE TABLE catalog.titles (
   kind text, tmdb_id integer, imdb_id text, tvdb_id integer, title text, original_title text,
   original_language text, overview text, tagline text, status text, type text,
   release_date date, last_air_date date, year smallint, runtime integer,
   number_of_seasons integer, number_of_episodes integer, in_production boolean,
   adult boolean, genres text[], keywords text[], production_companies text[],
   production_countries text[], spoken_languages text[], networks text[],
   created_by text[], directors text[], writers text[], cast_names text[],
   homepage text, budget bigint, revenue bigint, popularity real,
   tmdb_rating real, tmdb_votes integer);
 CREATE TABLE catalog.episodes (
   imdb_id text, series_imdb_id text, season integer, episode integer,
   title text, year smallint, runtime integer);
 CREATE TABLE catalog.credits (
   imdb_id text, ordering integer, person_id text, category text, job text,
   characters text[]);
 CREATE TABLE catalog.people (person_id text, name text);
 CREATE TABLE catalog.tmdb_artwork_paths (
   entity_kind text, tmdb_id bigint, season_number integer, episode_number integer,
   role text, path text, language text NOT NULL DEFAULT '', source_scope text NOT NULL DEFAULT '',
   preferred boolean NOT NULL DEFAULT false, rank smallint NOT NULL DEFAULT 0, observed_at timestamptz);
	 CREATE TABLE public.media_search_catalog (
	   media_uid text, media_type text, tmdb_id integer, poster_path text,
	   imdb_id text, imdb_rating real);`)
	if err != nil {
		t.Fatal(err)
	}
	insert := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	columns := `kind,tmdb_id,imdb_id,title,original_title,original_language,overview,tagline,status,type,
		release_date,last_air_date,year,runtime,number_of_seasons,number_of_episodes,in_production,adult,
		genres,keywords,production_companies,production_countries,spoken_languages,networks,created_by,
		directors,writers,cast_names,homepage,budget,revenue,popularity,tmdb_rating,tmdb_votes`
	insert(`INSERT INTO catalog.titles (` + columns + `) VALUES
	 ('movie',550,'tt550','Fight Club','Fight Club','en','Plot','Tagline','Released',NULL,
	  '1999-10-15',NULL,1999,139,NULL,NULL,false,false,'{Drama}','{}','{Studio}',
	  '{United States of America}','{English}','{}','{}','{David Fincher}','{Jim Uhls}',
	  '{Edward Norton}','https://example.test',100,200,3.5,8.0,42)`)
	insert(`INSERT INTO catalog.titles (` + columns + `) VALUES
	 ('tv',1396,'tt0903747','Breaking Bad','Breaking Bad','en','Plot','Tagline','Ended','Scripted',
	  '2008-01-20','2013-09-29',2008,49,5,62,false,false,'{Drama,Crime}','{crime}','{Studio}',
	  '{United States of America}','{English}','{AMC}','{Vince Gilligan}','{Vince Gilligan}',
	  '{Vince Gilligan}','{Bryan Cranston}','https://example.test',0,0,211.0,9.0,1000)`)
	insert(`INSERT INTO catalog.titles (` + columns + `) VALUES
	 ('tv',213375,'ttVision','Vision Quest','Vision Quest','en','Plot',NULL,'Planned','Miniseries',
	  '2026-01-01',NULL,2026,NULL,1,0,true,false,'{Drama}','{}','{}','{}','{}','{}','{}',
	  '{}','{}','{}',NULL,NULL,NULL,342.0,NULL,0)`)
	insert(`INSERT INTO catalog.titles (` + columns + `) VALUES
	 ('tv',213376,'ttNoStats','No Stats','No Stats','en','Plot',NULL,'Returning Series','Scripted',
	  NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'{}','{}','{}','{}','{}','{}','{}','{}','{}','{}',
	  NULL,NULL,NULL,NULL,NULL,NULL)`)
	insert(`UPDATE catalog.titles SET tvdb_id=81189 WHERE kind='tv' AND tmdb_id=1396`)
	insert(`UPDATE catalog.titles SET imdb_id=NULL, tvdb_id=999999 WHERE kind='tv' AND tmdb_id=213376`)
	insert(`INSERT INTO catalog.episodes VALUES ('tt0903747e1', 'tt0903747', 1, 1, 'Pilot', 2008, 58)`)
	insert(`INSERT INTO catalog.episodes VALUES
	 ('ttVision1', 'ttVision', 1, 1, 'One', 2026, 40),
	 ('ttVision1d', 'ttVision', 1, 1, 'One duplicate', 2026, 40),
	 ('ttVision2', 'ttVision', 1, 2, 'Two', 2026, 40),
	 ('ttVision3', 'ttVision', 1, 3, 'Three', 2026, 40),
	 ('ttVision4', 'ttVision', 1, 4, 'Four', 2026, 40),
	 ('ttVision5', 'ttVision', 2, 1, 'Five', 2026, 40),
	 ('ttVision6', 'ttVision', 2, 2, 'Six', 2026, 40),
	 ('ttVision7', 'ttVision', 2, 3, 'Seven', 2026, 40),
	 ('ttVision8', 'ttVision', 2, 4, 'Eight', 2026, 40)`)
	insert(`INSERT INTO catalog.people VALUES ('nm1', 'Bryan Cranston'), ('nm2', 'Vince Gilligan')`)
	insert(`INSERT INTO catalog.credits VALUES
	 ('tt0903747', 1, 'nm1', 'actor', NULL, NULL),
	 ('tt0903747', 1, 'nm2', 'director', NULL, NULL)`)
	insert(`INSERT INTO catalog.tmdb_artwork_paths (entity_kind,tmdb_id,season_number,episode_number,role,path,language,source_scope,preferred,rank,observed_at)
	 VALUES ('tv',1396,-1,-1,'backdrop','/backdrop.jpg','','',true,0,now()),
	        ('tv',1396,-1,-1,'backdrop','/backdrop-alt.jpg','fa','images',false,1,now())`)
	insert(`INSERT INTO public.media_search_catalog
		(media_uid,media_type,tmdb_id,poster_path,imdb_id,imdb_rating) VALUES
		('movie_550','movie',550,'/poster.jpg','tt550',NULL),
		('tv_1396','tv',1396,'/poster-tv.jpg','tt0903747',8.8)`)
	up := &upstreamFake{status: http.StatusServiceUnavailable, body: `{}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	store := newFakeStore()
	s := &server{pool: pool, store: store, tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger(), hits: newHitMap()}
	server := httptest.NewServer(newMux(s))
	defer server.Close()

	for _, target := range []string{
		"/api/catalogue/movie/550?language=en-US",
		"/api/catalogue/tv/1396?language=en-US",
		"/api/catalogue/tv/213375?language=en-US",
		"/api/catalogue/tv/213376?language=en-US",
		"/api/catalogue/tv/1396/season/1/episode/1?language=en-US",
		"/api/catalogue/genre/movie/list?language=en-US",
		"/api/catalogue/genre/tv/list?language=en-US",
	} {
		res := get(t, server.URL+target)
		var body map[string]any
		err := json.NewDecoder(res.Body).Decode(&body)
		res.Body.Close()
		if res.StatusCode != http.StatusOK || err != nil {
			t.Fatalf("%s: status=%d decode=%v body=%v", target, res.StatusCode, err, body)
		}
		if up.hits.Load() != 0 {
			t.Fatalf("%s added an upstream metadata request", target)
		}
		switch target {
		case "/api/catalogue/movie/550?language=en-US":
			if body["title"] != "Fight Club" || body["poster_path"] != "/poster.jpg" || body["tagline"] != "Tagline" || body["vote_count"] != float64(42) || body["budget"] != float64(100) || body["adult"] != false {
				t.Fatalf("movie fallback fields: %v", body)
			}
			if externalIDs, _ := body["external_ids"].(map[string]any); externalIDs["imdb_id"] != "tt550" || externalIDs["tvdb_id"] != nil {
				t.Fatalf("movie external IDs changed: %v", externalIDs)
			}
			if _, ok := body["imdb_rating"]; ok {
				t.Fatalf("unrated movie has an IMDb rating: %v", body)
			}
		case "/api/catalogue/tv/1396?language=en-US":
			if body["imdb_rating"] != float64(8.8) || body["vote_average"] != float64(9) {
				t.Fatalf("TV ratings should keep IMDb separate from TMDB: %v", body)
			}
			externalIDs, _ := body["external_ids"].(map[string]any)
			credits, _ := body["credits"].(map[string]any)
			cast, _ := credits["cast"].([]any)
			crew, _ := credits["crew"].([]any)
			seasons, _ := body["seasons"].([]any)
			var season map[string]any
			if len(seasons) == 1 {
				season, _ = seasons[0].(map[string]any)
			}
			if body["name"] != "Breaking Bad" || body["original_name"] != "Breaking Bad" || body["original_title"] != nil || body["number_of_episodes"] != float64(62) || body["status"] != "Ended" || body["backdrop_path"] != "/backdrop.jpg" || externalIDs["imdb_id"] != "tt0903747" || externalIDs["tvdb_id"] != float64(81189) || len(cast) != 1 || cast[0].(map[string]any)["name"] != "Bryan Cranston" || len(crew) != 1 || crew[0].(map[string]any)["job"] != "Director" || len(seasons) != 1 || season["season_number"] != float64(1) || season["name"] != "Season 1" || season["episode_count"] != float64(1) {
				t.Errorf("TV fallback fields: %v", body)
			}
		case "/api/catalogue/tv/213375?language=en-US":
			externalIDs, _ := body["external_ids"].(map[string]any)
			seasons, _ := body["seasons"].([]any)
			if body["number_of_episodes"] != float64(8) || body["number_of_seasons"] != float64(2) || externalIDs["imdb_id"] != "ttVision" || externalIDs["tvdb_id"] != nil || len(seasons) != 2 || seasons[0].(map[string]any)["episode_count"] != float64(4) || seasons[1].(map[string]any)["episode_count"] != float64(4) {
				t.Fatalf("reconciled Vision Quest counts: %v", body)
			}
		case "/api/catalogue/tv/213376?language=en-US":
			externalIDs, _ := body["external_ids"].(map[string]any)
			if len(externalIDs) != 1 || externalIDs["tvdb_id"] != float64(999999) {
				t.Fatalf("TVDB-only external IDs missing: %v", body["external_ids"])
			}
			if _, ok := body["number_of_episodes"]; ok {
				t.Fatalf("unknown episode count should remain absent: %v", body)
			}
			if _, ok := body["number_of_seasons"]; ok {
				t.Fatalf("unknown season count should remain absent: %v", body)
			}
		case "/api/catalogue/tv/1396/season/1/episode/1?language=en-US":
			if body["name"] != "Pilot" || body["season_number"] != float64(1) || body["episode_number"] != float64(1) {
				t.Fatalf("episode fallback fields: %v", body)
			}
		case "/api/catalogue/genre/movie/list?language=en-US":
			if genres, ok := body["genres"].([]any); !ok || len(genres) != 1 || genres[0].(map[string]any)["id"] != float64(18) {
				t.Fatalf("movie genres: %v", body)
			}
		case "/api/catalogue/genre/tv/list?language=en-US":
			if genres, ok := body["genres"].([]any); !ok || len(genres) != 2 {
				t.Fatalf("TV genres: %v", body)
			}
		}
	}
	faMiss := get(t, server.URL+"/api/catalogue/tv/1396?language=fa-IR")
	faMiss.Body.Close()
	if faMiss.StatusCode != http.StatusNotFound {
		t.Fatalf("cold fallback fa-IR status = %d, want 404", faMiss.StatusCode)
	}
	filtered := get(t, server.URL+"/api/catalogue/tv/1396?language=en-US&append_to_response=external_ids")
	var filteredBody map[string]any
	if decodeErr := json.NewDecoder(filtered.Body).Decode(&filteredBody); filtered.StatusCode != http.StatusOK || decodeErr != nil || filteredBody["external_ids"] == nil {
		filtered.Body.Close()
		t.Fatalf("filtered fallback status=%d decode=%v body=%v", filtered.StatusCode, decodeErr, filteredBody)
	}
	filtered.Body.Close()
	if _, hasCredits := filteredBody["credits"]; hasCredits {
		t.Fatalf("filtered fallback leaked unrequested credits: %v", filteredBody)
	}
	if _, hasKeywords := filteredBody["keywords"]; hasKeywords {
		t.Fatalf("filtered fallback leaked unrequested keywords: %v", filteredBody)
	}
	key, err := canonicalKey("tv/1396", url.Values{"language": {"en-US"}})
	if err != nil {
		t.Fatal(err)
	}
	store.m[key] = &storedResponse{status: http.StatusOK,
		body:  gzipBytes([]byte(`{"id":1396,"name":"Warm cache","vote_average":9}`)),
		fresh: time.Now().Add(time.Hour), kind: "tv"}
	warm := get(t, server.URL+"/api/catalogue/tv/1396?language=en-US")
	var warmBody map[string]any
	decodeErr := json.NewDecoder(warm.Body).Decode(&warmBody)
	warm.Body.Close()
	if warm.StatusCode != http.StatusOK || decodeErr != nil || warmBody["name"] != "Warm cache" || warmBody["imdb_rating"] != float64(8.8) || warmBody["vote_average"] != float64(9) {
		t.Fatalf("fresh cached TV detail response: status=%d decode=%v body=%v", warm.StatusCode, decodeErr, warmBody)
	}
	movieKey, err := canonicalKey("movie/550", url.Values{"language": {"en-US"}})
	if err != nil {
		t.Fatal(err)
	}
	store.m[movieKey] = &storedResponse{status: http.StatusOK,
		body:  gzipBytes([]byte(`{"id":550,"title":"Fight Club","vote_average":8,"imdb_rating":8.8}`)),
		fresh: time.Now().Add(time.Hour), kind: "movie"}
	cachedMovie := get(t, server.URL+"/api/catalogue/movie/550?language=en-US")
	var cachedMovieBody map[string]any
	decodeErr = json.NewDecoder(cachedMovie.Body).Decode(&cachedMovieBody)
	cachedMovie.Body.Close()
	if cachedMovie.StatusCode != http.StatusOK || decodeErr != nil || cachedMovieBody["vote_average"] != float64(8) {
		t.Fatalf("cached movie fields: status=%d decode=%v body=%v", cachedMovie.StatusCode, decodeErr, cachedMovieBody)
	}
	if _, ok := cachedMovieBody["imdb_rating"]; ok {
		t.Fatalf("movie cache retained an IMDb rating: %v", cachedMovieBody)
	}
	missing := get(t, server.URL+"/api/catalogue/movie/999?language=en-US")
	var notFound map[string]any
	decodeErr = json.NewDecoder(missing.Body).Decode(&notFound)
	missing.Body.Close()
	if missing.StatusCode != http.StatusNotFound || decodeErr != nil || notFound["success"] != false || notFound["status_code"] != float64(34) {
		t.Fatalf("missing detail response: status=%d decode=%v body=%v", missing.StatusCode, decodeErr, notFound)
	}
	invalid := get(t, server.URL+"/api/catalogue/movie/550?language=invalid")
	invalid.Body.Close()
	if invalid.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid detail request status: %d", invalid.StatusCode)
	}
	delete(store.m, movieKey)
	if _, err := pool.Exec(ctx, "DROP TABLE catalog.titles"); err != nil {
		t.Fatal(err)
	}
	unavailable := get(t, server.URL+"/api/catalogue/movie/550?language=en-US")
	var dbError map[string]any
	decodeErr = json.NewDecoder(unavailable.Body).Decode(&dbError)
	unavailable.Body.Close()
	if unavailable.StatusCode != http.StatusServiceUnavailable || decodeErr != nil || dbError["success"] != false {
		t.Fatalf("detail database failure response: status=%d decode=%v body=%v", unavailable.StatusCode, decodeErr, dbError)
	}
	if got := up.hits.Load(); got != 0 {
		t.Fatalf("cold strict catalogue routes requested upstream metadata %d times", got)
	}
}

func TestCatalogueColdTVOriginCountryExposed(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
	CREATE TABLE catalog.titles (
		kind text, tmdb_id integer, imdb_id text, tvdb_id integer, title text, original_title text,
		original_language text, overview text, tagline text, status text, type text,
		release_date date, last_air_date date, year smallint, runtime integer,
		number_of_seasons integer, number_of_episodes integer, in_production boolean,
		adult boolean, genres text[], keywords text[], production_companies text[],
		production_countries text[], origin_countries text[], spoken_languages text[], networks text[],
		created_by text[], directors text[], writers text[], cast_names text[],
		homepage text, budget bigint, revenue bigint, popularity real,
		tmdb_rating real, tmdb_votes integer);
	CREATE TABLE catalog.episodes (imdb_id text, series_imdb_id text, season integer, episode integer, title text, year smallint, runtime integer);
	CREATE TABLE catalog.credits (imdb_id text, ordering integer, person_id text, category text, job text, characters text[]);
	CREATE TABLE catalog.people (person_id text, name text);
	CREATE TABLE catalog.tmdb_artwork_paths (entity_kind text, tmdb_id bigint, season_number integer, episode_number integer, role text, path text, language text NOT NULL DEFAULT '', source_scope text NOT NULL DEFAULT '', preferred boolean NOT NULL DEFAULT false, rank smallint NOT NULL DEFAULT 0, observed_at timestamptz);
	CREATE TABLE public.media_search_catalog (media_uid text, media_type text, tmdb_id integer, poster_path text, imdb_id text, imdb_rating real);
	INSERT INTO catalog.titles (kind, tmdb_id, imdb_id, title, original_title, original_language, overview, genres, origin_countries)
	VALUES ('tv', 1668, 'tt0108778', 'Friends', 'Friends', 'en', 'Plot', '{Comedy}', '{US}');`)
	if err != nil {
		t.Fatal(err)
	}
	up := &upstreamFake{status: http.StatusServiceUnavailable, body: `{}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger(), hits: newHitMap()}
	srv := httptest.NewServer(newMux(s))
	defer srv.Close()

	res := get(t, srv.URL+"/api/catalogue/tv/1668?language=en-US")
	defer res.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	origins, ok := body["origin_country"].([]any)
	if !ok || len(origins) != 1 || origins[0] != "US" {
		t.Fatalf("expected origin_country [US] in cold TV fallback, got %v (body=%v)", body["origin_country"], body)
	}
	if up.hits.Load() != 0 {
		t.Fatalf("upstream hit %d times during cold fallback", up.hits.Load())
	}
}

func TestCatalogueDatabaseFallbackRejectsNonEnglishLocaleAndFiltersExtras(t *testing.T) {
	s := &server{store: newFakeStore(), log: discardLogger(), hits: newHitMap()}
	mux := newMux(s)

	// Non-en-US locale without a stored fa-IR record must NOT fall back to English bulk data.
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/catalogue/movie/550?language=fa-IR", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("fa-IR miss without stored record status = %d, want 404 (body=%s)", w.Code, w.Body.String())
	}

	// Explicit append_to_response filter must strip unrequested extras while keeping omitted append_to_response backward-compatible.
	makeFull := func() map[string]any {
		return map[string]any{
			"id":           1396,
			"name":         "Breaking Bad",
			"external_ids": map[string]any{"imdb_id": "tt0903747"},
			"credits":      map[string]any{"cast": []any{}},
			"keywords":     map[string]any{"results": []any{}},
		}
	}
	filtered := filterCatalogueFallbackExtras(makeFull(), "external_ids")
	if _, ok := filtered["external_ids"]; !ok {
		t.Fatalf("requested external_ids missing: %v", filtered)
	}
	if _, ok := filtered["credits"]; ok {
		t.Fatalf("unrequested credits leaked when append_to_response=external_ids: %v", filtered)
	}
	if _, ok := filtered["keywords"]; ok {
		t.Fatalf("unrequested keywords leaked when append_to_response=external_ids: %v", filtered)
	}
	unfiltered := filterCatalogueFallbackExtras(makeFull(), "")
	if _, ok := unfiltered["credits"]; !ok || unfiltered["external_ids"] == nil {
		t.Fatalf("omitted append_to_response must preserve default fallback sections: %v", unfiltered)
	}
}

func TestCatalogueSeasonAndEpisodeFallbackHydratesStills(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
	CREATE TABLE catalog.titles (kind text, tmdb_id integer, imdb_id text, number_of_seasons integer);
	CREATE TABLE catalog.episodes (series_imdb_id text, season integer, episode integer, title text, runtime integer);
	CREATE TABLE catalog.tmdb_artwork_paths (
		entity_kind text, tmdb_id bigint, season_number integer, episode_number integer,
		role text, path text, language text NOT NULL DEFAULT '', source_scope text NOT NULL DEFAULT '',
		preferred boolean NOT NULL DEFAULT false, rank smallint NOT NULL DEFAULT 0, observed_at timestamptz);
	INSERT INTO catalog.titles VALUES ('tv', 1396, 'tt0903747', 1);
	INSERT INTO catalog.episodes VALUES
		('tt0903747', 1, 1, 'Pilot', 58),
		('tt0903747', 1, 2, 'Cat''s in the Bag...', 48),
		('tt0903747', 1, 3, '...And the Bag''s in the River', 48);
	INSERT INTO catalog.tmdb_artwork_paths (entity_kind,tmdb_id,season_number,episode_number,role,path,preferred,observed_at) VALUES
		('episode', 1396, 1, 1, 'still', '/pilot-old.jpg', true, '2025-01-01T00:00:00Z'),
		('episode', 1396, 1, 1, 'still', '/pilot-preferred.jpg', true, '2026-01-01T00:00:00Z'),
		('episode', 1396, 1, 2, 'still', '/ep2-not-preferred.jpg', false, '2026-01-01T00:00:00Z'),
		('episode', 1396, 1, 3, 'still', '', true, '2026-01-01T00:00:00Z');`)
	if err != nil {
		t.Fatal(err)
	}
	up := &upstreamFake{status: http.StatusServiceUnavailable, body: `{}`}
	upstream := httptest.NewServer(up)
	defer upstream.Close()
	s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", upstream.URL, discardLogger()), log: discardLogger(), hits: newHitMap()}
	srv := httptest.NewServer(newMux(s))
	defer srv.Close()

	// Single episode with preferred still returns the newest preferred still_path.
	res := get(t, srv.URL+"/api/catalogue/tv/1396/season/1/episode/1?language=en-US")
	var epBody map[string]any
	decodeErr := json.NewDecoder(res.Body).Decode(&epBody)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || decodeErr != nil || epBody["still_path"] != "/pilot-preferred.jpg" {
		t.Fatalf("episode 1 still fallback: status=%d err=%v body=%v", res.StatusCode, decodeErr, epBody)
	}

	// Single episode without preferred still omits still_path.
	res = get(t, srv.URL+"/api/catalogue/tv/1396/season/1/episode/2?language=en-US")
	epBody = nil
	decodeErr = json.NewDecoder(res.Body).Decode(&epBody)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || decodeErr != nil {
		t.Fatalf("episode 2 fallback status=%d err=%v", res.StatusCode, decodeErr)
	}
	if _, exists := epBody["still_path"]; exists {
		t.Fatalf("episode 2 should omit non-preferred still_path: %v", epBody)
	}

	// Season fallback batches stills: ep1 gets newest preferred, ep2 & ep3 omit still_path.
	res = get(t, srv.URL+"/api/catalogue/tv/1396/season/1?language=en-US")
	var seasonBody map[string]any
	decodeErr = json.NewDecoder(res.Body).Decode(&seasonBody)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || decodeErr != nil {
		t.Fatalf("season 1 fallback status=%d err=%v", res.StatusCode, decodeErr)
	}
	eps, ok := seasonBody["episodes"].([]any)
	if !ok || len(eps) != 3 {
		t.Fatalf("season 1 episodes: %v", seasonBody)
	}
	ep1 := eps[0].(map[string]any)
	ep2 := eps[1].(map[string]any)
	ep3 := eps[2].(map[string]any)
	if ep1["still_path"] != "/pilot-preferred.jpg" {
		t.Fatalf("season ep1 still_path = %v, want /pilot-preferred.jpg", ep1["still_path"])
	}
	if _, exists := ep2["still_path"]; exists {
		t.Fatalf("season ep2 should omit non-preferred still_path: %v", ep2)
	}
	if _, exists := ep3["still_path"]; exists {
		t.Fatalf("season ep3 should omit empty still_path: %v", ep3)
	}
	if up.hits.Load() != 0 {
		t.Fatalf("season/episode fallback hit upstream %d times", up.hits.Load())
	}
}
