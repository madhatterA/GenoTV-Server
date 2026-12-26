package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTitleAggregateMovieAndTVEnglishAndPersian(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles (
  kind text NOT NULL, tmdb_id integer NOT NULL, imdb_id text, tvdb_id integer,
  title text, original_title text, original_language text, overview text, tagline text,
  status text, type text, release_date date, last_air_date date, year smallint,
  runtime integer, number_of_seasons integer, number_of_episodes integer,
  in_production boolean, adult boolean DEFAULT false, softcore boolean DEFAULT false,
  content_class text DEFAULT 'feature_film', genres text[], tags text[] DEFAULT '{}',
  keywords text[], production_companies text[], production_countries text[],
  origin_countries text[], spoken_languages text[], networks text[], created_by text[],
  directors text[], writers text[], cast_names text[], homepage text,
  budget bigint, revenue bigint, popularity real, tmdb_rating real, tmdb_votes integer,
  projected_sha256 text, tmdb_api_fetched_at timestamptz,
  PRIMARY KEY (kind, tmdb_id)
);
CREATE TABLE catalog.ratings (imdb_id text PRIMARY KEY, imdb_rating real, imdb_votes integer, rt text, metacritic text);
CREATE TABLE catalog.people (person_id text PRIMARY KEY, name text);
CREATE TABLE catalog.credits (imdb_id text, ordering integer, person_id text, category text, job text, characters text[]);
CREATE TABLE public.people_search_catalog (id text PRIMARY KEY, name text, tmdb_person_id bigint, profile_path text);
CREATE TABLE public.media_search_catalog (
  media_uid text PRIMARY KEY, media_type text NOT NULL, tmdb_id integer NOT NULL,
  imdb_id text, title text NOT NULL, original_language text, genres text[] NOT NULL DEFAULT '{}',
  poster_path text, backdrop_path text, tmdb_votes integer NOT NULL DEFAULT 0,
  rt_score smallint, meta_score smallint, consensus_quality_score real, discover_score real,
  collection_id bigint, collection_name text, in_hot_index boolean DEFAULT false,
  meili_synced_at timestamptz, updated_at timestamptz DEFAULT now()
);`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	if _, err := pool.Exec(ctx, `
INSERT INTO catalog.titles
  (kind, tmdb_id, imdb_id, title, original_title, original_language, overview, tagline, status, content_class, release_date, year, runtime, adult, softcore, genres, tags, keywords, origin_countries, production_countries, production_companies, spoken_languages, popularity, tmdb_rating, tmdb_votes, projected_sha256)
VALUES
  ('movie', 603, 'tt0133093', 'The Matrix', 'The Matrix', 'en', 'A hacker discovers reality is a simulation.', 'Free your mind', 'Released', 'feature_film', '1999-03-31', 1999, 136, false, false, ARRAY['Action','Science Fiction'], ARRAY['cyberpunk','Action','Science Fiction'], ARRAY['cyberpunk'], ARRAY['US'], ARRAY['United States'], ARRAY['Warner Bros.'], ARRAY['English'], 91.5, 8.2, 25000, 'sha603abc'),
  ('tv', 1396, 'tt0903747', 'Breaking Bad', 'Breaking Bad', 'en', 'A chemistry teacher turns to cooking meth.', 'All Hail the King', 'Ended', 'scripted_series', '2008-01-20', 2008, 49, false, false, ARRAY['Drama','Crime'], ARRAY['Crime','Drama'], ARRAY['cartel'], ARRAY['US'], ARRAY['United States'], ARRAY['Sony'], ARRAY['English'], 180.0, 8.9, 14000, 'sha1396xyz');
UPDATE catalog.titles SET tvdb_id = 81189, number_of_seasons = 5, number_of_episodes = 62, networks = ARRAY['AMC'], type = 'Scripted' WHERE kind = 'tv' AND tmdb_id = 1396;
INSERT INTO catalog.ratings VALUES
  ('tt0133093', 8.7, 2000000, '83%', '73/100'),
  ('tt0903747', 9.5, 2200000, '96%', '87/100');
INSERT INTO public.media_search_catalog
  (media_uid, media_type, tmdb_id, imdb_id, title, poster_path, backdrop_path, rt_score, meta_score, consensus_quality_score, discover_score, collection_id, collection_name)
VALUES
  ('movie_603', 'movie', 603, 'tt0133093', 'The Matrix', '/old_poster.jpg', '/old_backdrop.jpg', 83, 73, 8.4, 92.1, 2344, 'The Matrix Collection'),
  ('tv_1396', 'tv', 1396, 'tt0903747', 'Breaking Bad', '/bb_poster.jpg', '/bb_backdrop.jpg', 96, 87, 9.2, 97.4, NULL, NULL);
INSERT INTO catalog.tmdb_artwork_paths (entity_kind, tmdb_id, season_number, episode_number, role, path, language, source_scope, preferred, rank, observed_at) VALUES
  ('movie', 603, -1, -1, 'poster', '/repaired_matrix_poster.jpg', '', '', true, 0, now()),
  ('movie', 603, -1, -1, 'poster', '/fa_matrix_poster.jpg', 'fa', 'images', false, 1, now()),
  ('movie', 603, -1, -1, 'backdrop', '/repaired_matrix_backdrop.jpg', '', '', true, 0, now());
INSERT INTO catalog.people VALUES ('nm0000206', 'Keanu Reeves'), ('nm0905154', 'Lana Wachowski');
INSERT INTO public.people_search_catalog VALUES ('nm0000206', 'Keanu Reeves', 6384, '/keanu.jpg'), ('nm0905154', 'Lana Wachowski', 9340, '/lana.jpg');
INSERT INTO catalog.credits VALUES
  ('tt0133093', 1, 'nm0000206', 'actor', NULL, ARRAY['Neo']),
  ('tt0133093', 1, 'nm0905154', 'director', 'Director', NULL);
INSERT INTO catalog.tmdb_authoritative_records (entity_kind, tmdb_id, season_number, episode_number, endpoint, locale, scope_key, fetched_at, response_sha256, response)
VALUES ('movie', 603, -1, -1, 'movie', 'fa-IR', '', now(), repeat('a', 64), '{"id":603,"title":"ماتریکس","overview":"برنامه‌نویسی متوجه می‌شود جهان شبیه‌سازی است."}'::jsonb);`); err != nil {
		t.Fatal(err)
	}

	s := &server{pool: pool, store: newFakeStore(), log: discardLogger(), hits: newHitMap()}
	mux := newMux(s)

	// 1. Movie Persian lookup with tmdb: prefix
	wFa := httptest.NewRecorder()
	mux.ServeHTTP(wFa, httptest.NewRequest(http.MethodGet, "/api/title/movie/tmdb:603?lang=fa", nil))
	if wFa.Code != http.StatusOK {
		t.Fatalf("fa movie status=%d body=%s", wFa.Code, wFa.Body.String())
	}
	var movieFa TitleAggregateResponse
	if err := json.Unmarshal(wFa.Body.Bytes(), &movieFa); err != nil {
		t.Fatal(err)
	}
	if movieFa.TMDBID != 603 || movieFa.IMDbID != "tt0133093" || movieFa.PosterPath != "/repaired_matrix_poster.jpg" || movieFa.BackdropPath != "/repaired_matrix_backdrop.jpg" || movieFa.LocalizedPosterPath != "/fa_matrix_poster.jpg" {
		t.Fatalf("movie artwork/identity mismatch: %+v", movieFa)
	}
	if movieFa.OverviewLang != "fa" || movieFa.LocalizedTitle != "ماتریکس" || movieFa.LocalizedOverview == "" {
		t.Fatalf("expected Persian overview/title: %+v", movieFa)
	}
	if movieFa.Collection == nil || movieFa.Collection.ID != 2344 || movieFa.Collection.Name != "The Matrix Collection" {
		t.Fatalf("expected Matrix collection: %+v", movieFa.Collection)
	}
	if movieFa.Ratings.IMDbRating == nil || *movieFa.Ratings.IMDbRating < 8.6 || movieFa.Ratings.RTScore == nil || *movieFa.Ratings.RTScore != 83 || movieFa.Ratings.MetaScore == nil || *movieFa.Ratings.MetaScore != 73 {
		t.Fatalf("ratings mismatch: %+v", movieFa.Ratings)
	}
	if len(movieFa.Credits.Cast) != 1 || movieFa.Credits.Cast[0].TMDBPersonID != 6384 || movieFa.Credits.Cast[0].ProfilePath != "/keanu.jpg" || movieFa.Credits.Cast[0].Character != "Neo" {
		t.Fatalf("cast mismatch: %+v", movieFa.Credits.Cast)
	}
	if len(movieFa.Credits.Directors) != 1 || movieFa.Credits.Directors[0].Name != "Lana Wachowski" {
		t.Fatalf("directors mismatch: %+v", movieFa.Credits.Directors)
	}
	if gotCC := wFa.Header().Get("Cache-Control"); gotCC != catalogueTitleCacheControl {
		t.Fatalf("Cache-Control=%q, want %q", gotCC, catalogueTitleCacheControl)
	}
	if !s.titleTables.checked {
		t.Fatal("expected titleAggregateTables cache to be populated after first request")
	}
	etagFa := wFa.Header().Get("ETag")
	if etagFa == "" {
		t.Fatal("expected ETag header on /api/title")
	}

	// 2. Conditional 304 Not Modified on matching ETag
	req304 := httptest.NewRequest(http.MethodGet, "/api/title/movie/tmdb:603?lang=fa", nil)
	req304.Header.Set("If-None-Match", etagFa)
	w304 := httptest.NewRecorder()
	mux.ServeHTTP(w304, req304)
	if w304.Code != http.StatusNotModified || w304.Body.Len() != 0 {
		t.Fatalf("expected 304 empty body, got status=%d len=%d", w304.Code, w304.Body.Len())
	}

	// 3. English request must NOT collide with Persian ETag
	reqEn := httptest.NewRequest(http.MethodGet, "/api/title/movie/603?lang=en", nil)
	reqEn.Header.Set("If-None-Match", etagFa)
	wEn := httptest.NewRecorder()
	mux.ServeHTTP(wEn, reqEn)
	if wEn.Code != http.StatusOK || wEn.Header().Get("ETag") == etagFa {
		t.Fatalf("en request collided with fa ETag: status=%d etag=%q fa=%q", wEn.Code, wEn.Header().Get("ETag"), etagFa)
	}

	// 4. TV lookup by IMDb ID
	wTV := httptest.NewRecorder()
	mux.ServeHTTP(wTV, httptest.NewRequest(http.MethodGet, "/api/title/tv/tt0903747?lang=en", nil))
	if wTV.Code != http.StatusOK {
		t.Fatalf("tv status=%d body=%s", wTV.Code, wTV.Body.String())
	}
	var tvResp TitleAggregateResponse
	if err := json.Unmarshal(wTV.Body.Bytes(), &tvResp); err != nil {
		t.Fatal(err)
	}
	if tvResp.Kind != "tv" || tvResp.TMDBID != 1396 || tvResp.NumberOfSeasons == nil || *tvResp.NumberOfSeasons != 5 || tvResp.ContentClass != "scripted_series" {
		t.Fatalf("tv aggregate mismatch: %+v", tvResp)
	}
}

func TestTitleAggregateLiveTMDBFallbackWhenMissingFromDB(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/movie/969681" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"id":969681,"title":"Spider-Man: Brand New Day","original_language":"en","overview":"Live overview","release_date":"2026-07-31","poster_path":"/spidey.jpg","backdrop_path":"/spidey_b.jpg","vote_average":8.1,"vote_count":500,"genres":[{"id":28,"name":"Action"}],"external_ids":{"imdb_id":"tt22084616"},"credits":{"cast":[{"id":1136406,"name":"Tom Holland","character":"Peter Parker","profile_path":"/tom.jpg","order":0}],"crew":[{"id":123,"name":"Destin Daniel Cretton","job":"Director"}]}}`))
	}))
	defer upstream.Close()

	s := &server{
		store: newFakeStore(),
		tmdb:  newTmdbClient("test-token", upstream.URL, discardLogger()),
		log:   discardLogger(),
		hits:  newHitMap(),
	}
	mux := newMux(s)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/title/movie/969681?lang=en", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	var got TitleAggregateResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Source != "tmdb_live" || got.IMDbID != "tt22084616" || got.PosterPath != "/spidey.jpg" || len(got.Credits.Cast) != 1 || len(got.Credits.Directors) != 1 {
		t.Fatalf("unexpected live fallback response: %+v", got)
	}
}

func TestTitleAggregateEnrichesCastProfilesAndDeduplicatesCredits(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE catalog.titles (
  kind text NOT NULL, tmdb_id integer NOT NULL, imdb_id text, tvdb_id integer,
  title text, original_title text, original_language text, overview text, tagline text,
  status text, type text, release_date date, last_air_date date, year smallint,
  runtime integer, number_of_seasons integer, number_of_episodes integer,
  in_production boolean, adult boolean DEFAULT false, softcore boolean DEFAULT false,
  content_class text DEFAULT 'feature_film', genres text[], tags text[] DEFAULT '{}',
  keywords text[], production_companies text[], production_countries text[],
  origin_countries text[], spoken_languages text[], networks text[], created_by text[],
  directors text[], writers text[], cast_names text[], homepage text,
  budget bigint, revenue bigint, popularity real, tmdb_rating real, tmdb_votes integer,
  projected_sha256 text, tmdb_api_fetched_at timestamptz,
  PRIMARY KEY (kind, tmdb_id)
);
CREATE TABLE catalog.people (person_id text PRIMARY KEY, name text);
CREATE TABLE catalog.credits (imdb_id text, ordering integer, person_id text, category text, job text, characters text[]);
CREATE TABLE public.people_search_catalog (id text PRIMARY KEY, name text, tmdb_person_id bigint, profile_path text);`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	if _, err := pool.Exec(ctx, `
INSERT INTO catalog.titles (kind, tmdb_id, imdb_id, title, original_language, overview, release_date, year)
VALUES ('movie', 550, 'tt0137523', 'Fight Club', 'en', 'First rule.', '1999-10-15', 1999);
INSERT INTO catalog.people VALUES
  ('nm0000093', 'Brad Pitt'),
  ('nm0287825', 'Gloria Foster'),
  ('nm0037118', 'Richmond Arquette');
-- Brad Pitt is in people_search_catalog with profile_path; Gloria is absent from
-- people_search_catalog but present in tmdb_authoritative_records; Richmond has
-- tmdb_person_id in people_search_catalog without profile_path, hydrated from
-- catalog.tmdb_artwork_paths.
-- Also insert duplicate credit rows for Brad Pitt (two characters) to verify dedupe.
INSERT INTO public.people_search_catalog VALUES
  ('nm0000093', 'Brad Pitt', 287, '/brad.jpg'),
  ('nm0037118', 'Richmond Arquette', 7472, NULL);
INSERT INTO catalog.credits VALUES
  ('tt0137523', 1, 'nm0000093', 'actor', NULL, ARRAY['Tyler Durden']),
  ('tt0137523', 2, 'nm0000093', 'actor', NULL, ARRAY['Narrator Alter Ego']),
  ('tt0137523', 3, 'nm0287825', 'actor', NULL, ARRAY['Oracle']),
  ('tt0137523', 4, 'nm0037118', 'actor', NULL, ARRAY['Intern']);
INSERT INTO catalog.tmdb_authoritative_records (entity_kind, tmdb_id, season_number, episode_number, endpoint, locale, scope_key, fetched_at, response_sha256, response)
VALUES ('movie', 550, -1, -1, 'movie', 'en-US', '', now(), repeat('b', 64),
  '{"id":550,"credits":{"cast":[{"id":287,"name":"Brad Pitt","profile_path":"/brad.jpg"},{"id":9991,"name":"Gloria Foster","profile_path":"/gloria.jpg"},{"id":7472,"name":"Richmond Arquette","profile_path":null}],"crew":[]}}'::jsonb);
INSERT INTO catalog.tmdb_artwork_paths (entity_kind, tmdb_id, season_number, episode_number, role, path, language, source_scope, preferred, rank, observed_at)
VALUES ('person', 7472, -1, -1, 'profile', '/richmond_art.jpg', '', '', true, 0, now());`); err != nil {
		t.Fatal(err)
	}

	s := &server{pool: pool, store: newFakeStore(), log: discardLogger(), hits: newHitMap()}
	mux := newMux(s)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/title/movie/550?lang=en", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	var got TitleAggregateResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Credits.Cast) != 3 {
		t.Fatalf("expected 3 deduplicated cast members, got %d: %+v", len(got.Credits.Cast), got.Credits.Cast)
	}
	byName := make(map[string]TitleAggregateCredit)
	for _, c := range got.Credits.Cast {
		byName[c.Name] = c
	}
	if brad := byName["Brad Pitt"]; brad.ProfilePath != "/brad.jpg" || brad.TMDBPersonID != 287 || brad.Character != "Narrator Alter Ego, Tyler Durden" {
		t.Fatalf("unexpected Brad Pitt entry: %+v", brad)
	}
	if gloria := byName["Gloria Foster"]; gloria.ProfilePath != "/gloria.jpg" || gloria.TMDBPersonID != 9991 {
		t.Fatalf("expected Gloria Foster hydrated from authoritative credits: %+v", gloria)
	}
	if rich := byName["Richmond Arquette"]; rich.ProfilePath != "/richmond_art.jpg" || rich.TMDBPersonID != 7472 {
		t.Fatalf("expected Richmond Arquette hydrated from tmdb_artwork_paths: %+v", rich)
	}
}
