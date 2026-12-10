package main

import (
	"embed"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

//go:embed admin_ui/* branding/official_logo.png
var adminAssetsFS embed.FS

const maxConcurrentSSEStreams = 5

func (a *adminAuth) ensureMonitor() *monitorMetrics {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.monitor == nil {
		m := newMonitorMetrics(a.pool, a.log)
		m.persist = false
		a.monitor = m
	}
	return a.monitor
}

func (a *adminAuth) dashboardRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /admin", a.handleAdminPage)
	mux.HandleFunc("GET /admin/", a.handleAdminPage)
	mux.HandleFunc("GET /admin/assets/app.css", a.handleAdminAsset("admin_ui/app.css", "text/css; charset=utf-8"))
	mux.HandleFunc("GET /admin/assets/app.js", a.handleAdminAsset("admin_ui/app.js", "application/javascript; charset=utf-8"))
	mux.HandleFunc("GET /admin/assets/logo.png", a.handleAdminAsset("branding/official_logo.png", "image/png"))
	mux.Handle("GET /admin/api/snapshot", a.requireSession(http.HandlerFunc(a.handleSnapshot)))
	mux.Handle("GET /admin/api/history", a.requireSession(http.HandlerFunc(a.handleHistory)))
	mux.Handle("GET /admin/api/usage", a.requireSession(http.HandlerFunc(a.handleUsage)))
	mux.Handle("GET /admin/api/diagnostics", a.requireSession(http.HandlerFunc(a.handleDiagnostics)))
	mux.Handle("GET /admin/api/stream", a.requireSession(http.HandlerFunc(a.handleStream)))
}

func setAdminSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("X-Frame-Options", "DENY")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'self'; form-action 'self'")
}

func (a *adminAuth) handleAdminPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/admin" && r.URL.Path != "/admin/" {
		http.NotFound(w, r)
		return
	}
	data, err := adminAssetsFS.ReadFile("admin_ui/index.html")
	if err != nil {
		http.Error(w, "dashboard unavailable", http.StatusInternalServerError)
		return
	}
	setAdminSecurityHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

func (a *adminAuth) handleAdminAsset(name, contentType string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := adminAssetsFS.ReadFile(name)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		setAdminSecurityHeaders(w)
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(data)
	}
}

func (a *adminAuth) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	m := a.ensureMonitor()
	payload := m.latestSnapshot(r.Context())
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

func (a *adminAuth) handleHistory(w http.ResponseWriter, r *http.Request) {
	m := a.ensureMonitor()
	rng := r.URL.Query().Get("range")
	payload, err := m.historyPayload(r.Context(), rng)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

func (a *adminAuth) handleUsage(w http.ResponseWriter, r *http.Request) {
	m := a.ensureMonitor()
	days := 30
	if raw := r.URL.Query().Get("days"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 365 {
			http.Error(w, "days must be between 1 and 365", http.StatusBadRequest)
			return
		}
		days = parsed
	}
	payload, err := m.usagePayload(r.Context(), days)
	if err != nil {
		http.Error(w, "usage unavailable", http.StatusInternalServerError)
		return
	}
	if r.URL.Query().Get("format") == "csv" {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="genometa-usage.csv"`)
		cw := csv.NewWriter(w)
		_ = cw.Write([]string{
			"date", "net_rx_bytes", "net_tx_bytes", "http_resp_bytes",
			"total_requests", "hot_queries", "cold_queries", "zero_result_queries",
			"tmdb_calls", "omdb_calls",
		})
		if rows, ok := payload["rows"].([]dailyUsageRow); ok {
			for _, row := range rows {
				_ = cw.Write([]string{
					row.Date,
					strconv.FormatInt(row.NetRxBytes, 10),
					strconv.FormatInt(row.NetTxBytes, 10),
					strconv.FormatInt(row.HTTPRespBytes, 10),
					strconv.FormatInt(row.TotalRequests, 10),
					strconv.FormatInt(row.HotQueries, 10),
					strconv.FormatInt(row.ColdQueries, 10),
					strconv.FormatInt(row.ZeroResultQueries, 10),
					strconv.FormatInt(row.TMDBCalls, 10),
					strconv.FormatInt(row.OMDbCalls, 10),
				})
			}
		}
		cw.Flush()
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

func (a *adminAuth) handleDiagnostics(w http.ResponseWriter, r *http.Request) {
	m := a.ensureMonitor()
	payload := m.diagnosticsPayload(r.Context())
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

func (a *adminAuth) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	m := a.ensureMonitor()
	tokenHash, hasToken := currentTokenHash(r)
	if !hasToken {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	ch, bootstrap, admitted := m.subscribe(maxConcurrentSSEStreams)
	if !admitted {
		http.Error(w, "too many active streams", http.StatusTooManyRequests)
		return
	}
	defer m.unsubscribe(ch)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("X-Accel-Buffering", "no")

	revID, revCh := a.registerRevocationListener(tokenHash)
	defer a.unregisterRevocationListener(revID)

	bootstrapJSON, err := json.Marshal(map[string]any{
		"ticks":                   bootstrap,
		"metrics_capture_enabled": m.persist,
	})
	if err != nil {
		return
	}
	if _, err := fmt.Fprintf(w, "event: bootstrap\ndata: %s\n\n", bootstrapJSON); err != nil {
		return
	}
	flusher.Flush()

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	sessionCheck := time.NewTicker(5 * time.Second)
	defer sessionCheck.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-revCh:
			_, _ = fmt.Fprint(w, "event: revoked\ndata: {\"reason\":\"session_revoked\"}\n\n")
			flusher.Flush()
			return
		case <-sessionCheck.C:
			if !a.checkSessionAlive(r.Context(), tokenHash) {
				_, _ = fmt.Fprint(w, "event: revoked\ndata: {\"reason\":\"session_expired\"}\n\n")
				flusher.Flush()
				return
			}
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case tick, open := <-ch:
			if !open {
				return
			}
			data, err := json.Marshal(tick)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "event: tick\ndata: %s\n\n", data); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
