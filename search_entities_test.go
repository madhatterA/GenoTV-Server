package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

type entityRepoStub struct {
	filmography   EntityPage
	media         EntityPage
	collection    EntityPage
	gotPerson     string
	gotEntity     string
	gotLabel      string
	gotCollection int64
	gotSort       string
	gotPage       int
	gotSize       int
	err           error
}

func (s *entityRepoStub) Filmography(_ context.Context, personID, sort string, page, pageSize int) (EntityPage, error) {
	s.gotPerson, s.gotSort, s.gotPage, s.gotSize = personID, sort, page, pageSize
	return s.filmography, s.err
}

func (s *entityRepoStub) Media(_ context.Context, entity, label, sort string, page, pageSize int) (EntityPage, error) {
	s.gotEntity, s.gotLabel, s.gotSort, s.gotPage, s.gotSize = entity, label, sort, page, pageSize
	return s.media, s.err
}

func (s *entityRepoStub) Collection(_ context.Context, collectionID int64, page, pageSize int) (EntityPage, error) {
	s.gotCollection, s.gotPage, s.gotSize = collectionID, page, pageSize
	return s.collection, s.err
}

func entityTestMux(repo EntityRepository) *http.ServeMux {
	mux := http.NewServeMux()
	h := NewEntityHandler(repo)
	mux.Handle("GET /api/person/{id}/filmography", h)
	mux.Handle("GET /api/{entity}/{name}/media", h)
	mux.Handle("GET /api/collection/{id}", h)
	return mux
}

func TestEntityFilmographyUsesIMDbPersonIDAndPagination(t *testing.T) {
	repo := &entityRepoStub{filmography: EntityPage{Groups: map[string][]SearchHit{"Acting": {{ID: "tt0133093", Title: "The Matrix"}}}, Total: 1}}
	w := httptest.NewRecorder()
	entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/person/nm0000142/filmography?sort=year&page=2&page_size=10", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if repo.gotPerson != "nm0000142" || repo.gotSort != "year" || repo.gotPage != 2 || repo.gotSize != 10 {
		t.Fatalf("repository args = person %q sort %q page %d size %d", repo.gotPerson, repo.gotSort, repo.gotPage, repo.gotSize)
	}
	var got entityResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Entity != "person" || got.Name != "nm0000142" || len(got.Groups["Acting"]) != 1 || got.Groups["Acting"][0].ID != "tt0133093" {
		t.Fatalf("response = %+v", got)
	}
}

func TestEntityNamedMediaUsesOriginalLabelAndDefaults(t *testing.T) {
	repo := &entityRepoStub{media: EntityPage{Results: []SearchHit{}, Total: 0}}
	w := httptest.NewRecorder()
	entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/company/Warner%20Bros.%20Pictures/media", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if repo.gotEntity != "company" || repo.gotLabel != "Warner Bros. Pictures" || repo.gotSort != "popular" || repo.gotPage != 1 || repo.gotSize != entityDefaultPageSize {
		t.Fatalf("repository args = entity %q label %q sort %q page %d size %d", repo.gotEntity, repo.gotLabel, repo.gotSort, repo.gotPage, repo.gotSize)
	}
}

func TestEntityMediaSupportsNetworkAndKeywordLabels(t *testing.T) {
	for _, target := range []struct{ path, entity, label string }{
		{"/api/network/HBO/media", "network", "HBO"},
		{"/api/keyword/time%20travel/media", "keyword", "time travel"},
	} {
		t.Run(target.entity, func(t *testing.T) {
			repo := &entityRepoStub{media: EntityPage{Results: []SearchHit{}}}
			w := httptest.NewRecorder()
			entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, target.path, nil))
			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			if repo.gotEntity != target.entity || repo.gotLabel != target.label {
				t.Fatalf("got %q %q", repo.gotEntity, repo.gotLabel)
			}
		})
	}
}

func TestKeywordMediaNormalizesLookupLabelAndPreservesDisplayName(t *testing.T) {
	repo := &entityRepoStub{media: EntityPage{Results: []SearchHit{}}}
	w := httptest.NewRecorder()
	entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/keyword/Greek%20Mythology/media", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if repo.gotLabel != "greek mythology" {
		t.Fatalf("repository keyword label = %q, want normalized label", repo.gotLabel)
	}
	var got entityResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "Greek Mythology" {
		t.Fatalf("response name = %q, want original display label", got.Name)
	}
}

func TestEntityRejectsInvalidInputAndUnavailableCollections(t *testing.T) {
	tests := []struct {
		path string
		want int
		code string
	}{
		{"/api/person/tt0133093/filmography", http.StatusBadRequest, "invalid_person_id"},
		{"/api/company/%20/media", http.StatusBadRequest, "invalid_entity_name"},
		{"/api/unknown/value/media", http.StatusNotFound, "entity_not_found"},
		{"/api/collection/value/media", http.StatusNotFound, "entity_not_found"},
		{"/api/collection/0", http.StatusBadRequest, "invalid_collection_id"},
		{"/api/collection/abc", http.StatusBadRequest, "invalid_collection_id"},
		{"/api/keyword/foo/media?page=0", http.StatusBadRequest, "invalid_pagination"},
		{"/api/network/HBO/media?sort=unknown", http.StatusBadRequest, "invalid_sort"},
	}
	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			repo := &entityRepoStub{media: EntityPage{Results: []SearchHit{}}}
			w := httptest.NewRecorder()
			entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d; body=%s", w.Code, tc.want, w.Body)
			}
			var got entityError
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Error.Code != tc.code {
				t.Fatalf("error code = %q, want %q", got.Error.Code, tc.code)
			}
		})
	}
}

func TestEntityBackendFailureIsServiceUnavailable(t *testing.T) {
	repo := &entityRepoStub{err: errors.New("database error details")}
	w := httptest.NewRecorder()
	entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/person/nm0000142/filmography", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if got := w.Body.String(); got == "" || containsEntityTest(got, "database error details") {
		t.Fatalf("backend error leaked: %s", got)
	}
}

func TestEntityUnknownPersonIDIsNotFound(t *testing.T) {
	repo := &entityRepoStub{err: errEntityNotFound}
	w := httptest.NewRecorder()
	entityTestMux(repo).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/person/nm0000142/filmography", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if !containsEntityTest(w.Body.String(), `"code":"entity_not_found"`) {
		t.Fatalf("body = %s", w.Body)
	}
}

func TestNewMuxRegistersEntityRoutes(t *testing.T) {
	mux := newMux(&server{})
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/api/person/nm0000142/filmography", http.StatusServiceUnavailable},
		{"/api/company/Warner%20Bros./media", http.StatusServiceUnavailable},
		{"/api/network/HBO/media", http.StatusServiceUnavailable},
		{"/api/keyword/time%20travel/media", http.StatusServiceUnavailable},
		{"/api/collection/1", http.StatusServiceUnavailable},
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != tc.want {
			t.Errorf("%s: status = %d, body = %s; want %d", tc.path, w.Code, w.Body, tc.want)
		}
	}
}

func containsEntityTest(value, part string) bool {
	for i := 0; i+len(part) <= len(value); i++ {
		if value[i:i+len(part)] == part {
			return true
		}
	}
	return false
}

func TestEntityCollectionEndpointReturnsChronologicalItemsAnd404WhenMissing(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
CREATE TABLE public.media_search_catalog (
  media_uid text PRIMARY KEY, media_type text NOT NULL, tmdb_id integer NOT NULL,
  imdb_id text, title text NOT NULL, release_year smallint, release_date date,
  poster_path text, backdrop_path text, genres text[] NOT NULL DEFAULT '{}',
  original_language text, imdb_rating real, rt_score smallint, meta_score smallint,
  tmdb_rating real, tmdb_votes integer NOT NULL DEFAULT 0, consensus_quality_score real, search_rank_score real NOT NULL DEFAULT 0,
  content_class text NOT NULL DEFAULT 'feature_film', tags text[] NOT NULL DEFAULT '{}',
  collection_id bigint, collection_name text,
  is_active boolean NOT NULL DEFAULT true, is_shadow_duplicate boolean NOT NULL DEFAULT false
);
INSERT INTO public.media_search_catalog
  (media_uid, media_type, tmdb_id, imdb_id, title, release_year, release_date, poster_path, backdrop_path, genres, original_language, collection_id, collection_name, is_active, is_shadow_duplicate)
VALUES
  ('movie_605', 'movie', 605, 'tt0242653', 'The Matrix Revolutions', 2003, '2003-11-05', '/p3.jpg', '/b3.jpg', '{Action,Science Fiction}', 'en', 2344, 'The Matrix Collection', true, false),
  ('movie_603', 'movie', 603, 'tt0133093', 'The Matrix', 1999, '1999-03-31', '/p1.jpg', '/b1.jpg', '{Action,Science Fiction}', 'en', 2344, 'The Matrix Collection', true, false),
  ('movie_604', 'movie', 604, 'tt0234215', 'The Matrix Reloaded', 2003, '2003-05-15', '/p2.jpg', '/b2.jpg', '{Action,Science Fiction}', 'en', 2344, 'The Matrix Collection', true, false),
  ('movie_9991', 'movie', 9991, NULL, 'Shadow Matrix Dup', 1999, '1999-03-31', '/px.jpg', '/bx.jpg', '{Action}', 'en', 2344, 'The Matrix Collection', true, true),
  ('movie_9992', 'movie', 9992, NULL, 'Inactive Matrix Row', 2001, '2001-01-01', '/py.jpg', '/by.jpg', '{Action}', 'en', 2344, 'The Matrix Collection', false, false);`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO catalog.tmdb_artwork_paths(entity_kind,tmdb_id,season_number,episode_number,role,path,language,source_scope,preferred,rank,observed_at)
		VALUES ('collection',2344,-1,-1,'poster','/coll_p.jpg','','',true,0,now()),
		       ('collection',2344,-1,-1,'backdrop','/coll_b.jpg','','',true,0,now())`); err != nil {
		t.Fatal(err)
	}

	mux := entityTestMux(newPostgresEntityRepository(pool))

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/collection/2344", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body.String())
	}
	var got entityResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != 2344 || got.Entity != "collection" || got.Name != "The Matrix Collection" || got.PosterPath != "/coll_p.jpg" || got.BackdropPath != "/coll_b.jpg" || got.Total != 3 {
		t.Fatalf("unexpected collection metadata: %+v", got)
	}
	if len(got.Items) != 3 || len(got.Results) != 3 {
		t.Fatalf("expected 3 active non-shadow items, got results=%d items=%d", len(got.Results), len(got.Items))
	}
	// Verify chronological ordering: 1999 -> May 2003 -> Nov 2003.
	if got.Items[0].ID != "movie_603" || got.Items[1].ID != "movie_604" || got.Items[2].ID != "movie_605" {
		t.Fatalf("chronological order wrong: %+v", got.Items)
	}
	if got.Items[0].BackdropPath != "/b1.jpg" || got.Items[0].CollectionID != 2344 {
		t.Fatalf("expected backdrop_path and collection_id on item: %+v", got.Items[0])
	}

	// Unknown collection must return 404 entity_not_found.
	w404 := httptest.NewRecorder()
	mux.ServeHTTP(w404, httptest.NewRequest(http.MethodGet, "/api/collection/999999", nil))
	if w404.Code != http.StatusNotFound || !containsEntityTest(w404.Body.String(), `"code":"entity_not_found"`) {
		t.Fatalf("unknown collection status=%d body=%s", w404.Code, w404.Body.String())
	}
}
