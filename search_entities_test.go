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
	filmography EntityPage
	media       EntityPage
	gotPerson   string
	gotEntity   string
	gotLabel    string
	gotSort     string
	gotPage     int
	gotSize     int
	err         error
}

func (s *entityRepoStub) Filmography(_ context.Context, personID, sort string, page, pageSize int) (EntityPage, error) {
	s.gotPerson, s.gotSort, s.gotPage, s.gotSize = personID, sort, page, pageSize
	return s.filmography, s.err
}

func (s *entityRepoStub) Media(_ context.Context, entity, label, sort string, page, pageSize int) (EntityPage, error) {
	s.gotEntity, s.gotLabel, s.gotSort, s.gotPage, s.gotSize = entity, label, sort, page, pageSize
	return s.media, s.err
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
		{"/api/collection/1", http.StatusNotImplemented, "entity_unavailable"},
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
		{"/api/collection/1", http.StatusNotImplemented},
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
