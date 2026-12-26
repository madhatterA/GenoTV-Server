package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestVersionEndpointWithoutPool(t *testing.T) {
	origCommit, origTime := buildCommit, buildTime
	buildCommit = "abc1234"
	buildTime = "2026-12-26T17:00:00Z"
	defer func() {
		buildCommit = origCommit
		buildTime = origTime
	}()

	s := &server{store: newFakeStore(), log: discardLogger(), hits: newHitMap()}
	mux := newMux(s)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/version", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if cc := w.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control=%q, want %q", cc, "no-store")
	}
	var got versionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v body=%s", err, w.Body.String())
	}
	if got.Commit != "abc1234" || got.BuildTime != "2026-12-26T17:00:00Z" || got.SchemaVersion != 0 {
		t.Fatalf("unexpected version response: %+v", got)
	}
}

func TestVersionEndpointWithPoolSchemaVersion(t *testing.T) {
	pool := startTempPG(t)
	if err := migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	var wantSchema int
	if err := pool.QueryRow(context.Background(), `SELECT COALESCE(MAX(version), 0) FROM schema_version`).Scan(&wantSchema); err != nil {
		t.Fatal(err)
	}
	if wantSchema <= 0 {
		t.Fatalf("expected positive schema version after migrate, got %d", wantSchema)
	}

	origCommit, origTime := buildCommit, buildTime
	buildCommit = "def5678"
	buildTime = "2026-12-26T17:05:00Z"
	defer func() {
		buildCommit = origCommit
		buildTime = origTime
	}()

	s := &server{pool: pool, store: newFakeStore(), log: discardLogger(), hits: newHitMap()}
	mux := newMux(s)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/version", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if cc := w.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control=%q, want %q", cc, "no-store")
	}
	var got versionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if got.Commit != "def5678" || got.BuildTime != "2026-12-26T17:05:00Z" || got.SchemaVersion != wantSchema {
		t.Fatalf("got %+v, want schemaVersion=%d", got, wantSchema)
	}
}
