package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// Build metadata injected at link time via:
//   -ldflags "-X main.buildCommit=<sha> -X main.buildTime=<utc-iso>"
var (
	buildCommit = "dev"
	buildTime   = "unknown"
)

type versionResponse struct {
	Commit        string `json:"commit"`
	BuildTime     string `json:"buildTime"`
	SchemaVersion int    `json:"schemaVersion"`
}

func (s *server) versionHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Cache-Control", "no-store")
		writeCatalogueError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	schemaVersion := 0
	if s.pool != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		var v int
		if err := s.pool.QueryRow(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_version`).Scan(&v); err == nil {
			schemaVersion = v
		} else if s.log != nil {
			s.log.Debug("version schema lookup failed", "err", err)
		}
	}
	commit := buildCommit
	if commit == "" {
		commit = "dev"
	}
	built := buildTime
	if built == "" {
		built = "unknown"
	}
	resp := versionResponse{
		Commit:        commit,
		BuildTime:     built,
		SchemaVersion: schemaVersion,
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_ = json.NewEncoder(w).Encode(resp)
	}
}
