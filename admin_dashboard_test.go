package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	altcha "github.com/altcha-org/altcha-lib-go/v2"
)

func readSSEEvent(r *bufio.Reader, timeout time.Duration) (event string, data string, err error) {
	type res struct {
		event string
		data  string
		err   error
	}
	ch := make(chan res, 1)
	go func() {
		var ev, dt string
		for {
			line, readErr := r.ReadString('\n')
			if readErr != nil {
				ch <- res{err: readErr}
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if ev != "" || dt != "" {
					ch <- res{event: ev, data: dt}
					return
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			if strings.HasPrefix(line, "event:") {
				ev = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			} else if strings.HasPrefix(line, "data:") {
				dt = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
	}()
	select {
	case out := <-ch:
		return out.event, out.data, out.err
	case <-time.After(timeout):
		return "", "", context.DeadlineExceeded
	}
}

func TestAdminDashboardEndToEndHTTPSAndSSE(t *testing.T) {
	pool := startTempPG(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	meiliFake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = io.WriteString(w, `{"status":"available"}`)
		case "/stats":
			_, _ = io.WriteString(w, `{"databaseSize":1048576,"usedDatabaseSize":786432,"indexes":{"media":{"numberOfDocuments":120,"isIndexing":false},"people":{"numberOfDocuments":40,"isIndexing":false}}}`)
		case "/tasks":
			_, _ = io.WriteString(w, `{"total":0}`)
		case "/multi-search":
			_, _ = io.WriteString(w, `{"results":[{"hits":[]},{"hits":[]}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer meiliFake.Close()

	meiliClient, err := NewMeiliHTTPClient(meiliFake.URL, "synthetic-search-key")
	if err != nil {
		t.Fatal(err)
	}

	password := "synthetic-tls-password-789"
	hash, err := makeArgon2idHash(password)
	if err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("c3", 32)
	a, err := newAdminAuth("synthetic-admin", hash, secret, "https://127.0.0.1", pool, discardLogger())
	if err != nil {
		t.Fatal(err)
	}

	mon := newMonitorMetrics(pool, discardLogger())
	tmdb := newTmdbClient("", "https://127.0.0.1", discardLogger(), pool)
	omdb := newOmdbState("", pool, discardLogger())
	mon.attachSources(tmdb, omdb, meiliClient)
	a.monitor = mon

	srv := &server{
		pool:    pool,
		tmdb:    tmdb,
		omdb:    omdb,
		log:     discardLogger(),
		hits:    newHitMap(),
		monitor: mon,
		admin:   a,
		meili:   meiliClient,
	}
	mux := newMux(srv)
	handler := mon.middleware(srv.limited(mux))

	var tlsSrv *httptest.Server
	tlsSrv = httptest.NewTLSServer(handler)
	t.Cleanup(func() {
		cancel()
		tlsSrv.CloseClientConnections()
		tlsSrv.Close()
	})
	a.origin = tlsSrv.URL

	go mon.run(ctx)

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := tlsSrv.Client()
	client.Jar = jar

	// Verify /metrics stays 404 over HTTPS.
	metricsResp, err := client.Get(tlsSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /metrics = %d, want 404", metricsResp.StatusCode)
	}

	// Verify /admin UI shell over HTTPS with security headers.
	pageResp, err := client.Get(tlsSrv.URL + "/admin")
	if err != nil {
		t.Fatal(err)
	}
	pageBody, _ := io.ReadAll(pageResp.Body)
	pageResp.Body.Close()
	if pageResp.StatusCode != http.StatusOK || !strings.Contains(string(pageBody), "GenoMeta Admin") {
		t.Fatalf("GET /admin = %d", pageResp.StatusCode)
	}
	if pageResp.Header.Get("X-Frame-Options") != "DENY" || pageResp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing security headers: %+v", pageResp.Header)
	}

	// Verify embedded JS & CSS assets.
	for _, asset := range []string{"/admin/assets/app.js", "/admin/assets/app.css", "/admin/assets/logo.png"} {
		ar, err := client.Get(tlsSrv.URL + asset)
		if err != nil {
			t.Fatal(err)
		}
		ar.Body.Close()
		if ar.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", asset, ar.StatusCode)
		}
	}

	// Solve ALTCHA challenge and login over HTTPS.
	capResp, err := client.Get(tlsSrv.URL + "/admin/api/captcha")
	if err != nil {
		t.Fatal(err)
	}
	var challenge altcha.Challenge
	if err := json.NewDecoder(capResp.Body).Decode(&challenge); err != nil {
		capResp.Body.Close()
		t.Fatal(err)
	}
	capResp.Body.Close()

	sol, err := altcha.SolveChallenge(altcha.SolveChallengeOptions{
		Challenge: challenge, DeriveKey: altcha.DeriveKeyPBKDF2(), Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	loginBody, _ := json.Marshal(adminLoginRequest{
		Username: "synthetic-admin",
		Password: password,
		Captcha:  altcha.Payload{Challenge: challenge, Solution: *sol},
	})
	loginReq, _ := http.NewRequest(http.MethodPost, tlsSrv.URL+"/admin/api/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("Content-Type", "application/json")
	loginReq.Header.Set("Origin", tlsSrv.URL)
	loginResp, err := client.Do(loginReq)
	if err != nil {
		t.Fatal(err)
	}
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusNoContent {
		t.Fatalf("HTTPS login = %d, want 204", loginResp.StatusCode)
	}
	setCookies := loginResp.Cookies()
	if len(setCookies) != 1 || setCookies[0].Name != adminCookieName || !setCookies[0].Secure || !setCookies[0].HttpOnly || setCookies[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("HTTPS cookie flags invalid: %+v", setCookies)
	}

	// Generate some HTTP + search traffic so panels capture real telemetry.
	hr, err := client.Get(tlsSrv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	hr.Body.Close()
	mon.recordSearch("hot", false)
	mon.recordSearch("cold", true)

	// Verify snapshot, history (all ranges), usage (JSON + CSV), diagnostics.
	snapResp, err := client.Get(tlsSrv.URL + "/admin/api/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	var snap struct {
		Tick liveTick `json:"tick"`
	}
	if err := json.NewDecoder(snapResp.Body).Decode(&snap); err != nil {
		snapResp.Body.Close()
		t.Fatal(err)
	}
	snapResp.Body.Close()
	if snap.Tick.Host.CPUCores < 1 || snap.Tick.Postgres.Status != "ok" || snap.Tick.Meilisearch.Status != "available" {
		t.Fatalf("unexpected snapshot: host=%+v pg=%+v meili=%+v", snap.Tick.Host, snap.Tick.Postgres, snap.Tick.Meilisearch)
	}

	// Flush a minute & rollup an hour to verify 1m/1h history and usage rollups.
	nowMin := time.Now().UTC().Truncate(time.Minute)
	mon.recordAt(nowMin, "search", http.StatusOK, 512, 12*time.Millisecond)
	if err := mon.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mon.rollupHour(ctx, nowMin); err != nil {
		t.Fatal(err)
	}
	for _, rng := range []string{"15m", "1h", "24h", "7d", "30d", "90d"} {
		hResp, err := client.Get(tlsSrv.URL + "/admin/api/history?range=" + rng)
		if err != nil {
			t.Fatal(err)
		}
		hResp.Body.Close()
		if hResp.StatusCode != http.StatusOK {
			t.Fatalf("history range=%s status=%d", rng, hResp.StatusCode)
		}
	}
	uResp, err := client.Get(tlsSrv.URL + "/admin/api/usage?days=30&format=csv")
	if err != nil {
		t.Fatal(err)
	}
	uBytes, _ := io.ReadAll(uResp.Body)
	uResp.Body.Close()
	if uResp.StatusCode != http.StatusOK || !strings.Contains(string(uBytes), "date,net_rx_bytes,net_tx_bytes") {
		t.Fatalf("usage csv status=%d body=%q", uResp.StatusCode, string(uBytes))
	}
	dResp, err := client.Get(tlsSrv.URL + "/admin/api/diagnostics")
	if err != nil {
		t.Fatal(err)
	}
	dResp.Body.Close()
	if dResp.StatusCode != http.StatusOK {
		t.Fatalf("diagnostics status=%d", dResp.StatusCode)
	}

	// Exercise 1-second SSE stream over HTTPS + disconnect/reconnect recovery.
	sseResp1, err := client.Get(tlsSrv.URL + "/admin/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	if sseResp1.StatusCode != http.StatusOK || !strings.Contains(sseResp1.Header.Get("Content-Type"), "text/event-stream") {
		sseResp1.Body.Close()
		t.Fatalf("SSE stream status=%d ct=%q", sseResp1.StatusCode, sseResp1.Header.Get("Content-Type"))
	}
	reader1 := bufio.NewReader(sseResp1.Body)
	ev, _, err := readSSEEvent(reader1, 3*time.Second)
	if err != nil || ev != "bootstrap" {
		sseResp1.Body.Close()
		t.Fatalf("expected bootstrap SSE event, got %q err=%v", ev, err)
	}
	for i := 0; i < 2; i++ {
		ev, data, err := readSSEEvent(reader1, 2500*time.Millisecond)
		if err != nil || ev != "tick" || !strings.Contains(data, `"host"`) {
			sseResp1.Body.Close()
			t.Fatalf("expected 1s tick #%d, got ev=%q err=%v", i+1, ev, err)
		}
	}
	// Simulate tab disconnect and reconnect recovery.
	sseResp1.Body.Close()
	deadline := time.Now().Add(2 * time.Second)
	for mon.activeStreams.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	sseResp2, err := client.Get(tlsSrv.URL + "/admin/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp2.Body.Close()
	reader2 := bufio.NewReader(sseResp2.Body)
	ev, _, err = readSSEEvent(reader2, 3*time.Second)
	if err != nil || ev != "bootstrap" {
		t.Fatalf("reconnect expected bootstrap, got %q err=%v", ev, err)
	}

	// Enforce max 5 concurrent SSE streams (1 already open -> open 4 more -> 6th returns 429).
	var extraStreams []*http.Response
	defer func() {
		for _, sr := range extraStreams {
			sr.Body.Close()
		}
	}()
	for i := 0; i < 4; i++ {
		sr, err := client.Get(tlsSrv.URL + "/admin/api/stream")
		if err != nil {
			t.Fatal(err)
		}
		if sr.StatusCode != http.StatusOK {
			sr.Body.Close()
			t.Fatalf("stream #%d status=%d, want 200 (active=%d)", i+2, sr.StatusCode, mon.activeStreams.Load())
		}
		extraStreams = append(extraStreams, sr)
	}
	sixthResp, err := client.Get(tlsSrv.URL + "/admin/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	sixthResp.Body.Close()
	if sixthResp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("6th concurrent SSE stream = %d, want 429", sixthResp.StatusCode)
	}
	for _, sr := range extraStreams {
		sr.Body.Close()
	}

	// Revoke all sessions while sseResp2 is open -> active stream receives revoked event & subsequent API calls return 401.
	revAllReq, _ := http.NewRequest(http.MethodPost, tlsSrv.URL+"/admin/api/sessions/revoke-all", nil)
	revAllReq.Header.Set("Origin", tlsSrv.URL)
	revAllResp, err := client.Do(revAllReq)
	if err != nil {
		t.Fatal(err)
	}
	revAllResp.Body.Close()
	if revAllResp.StatusCode != http.StatusOK {
		t.Fatalf("revoke-all status=%d", revAllResp.StatusCode)
	}

	gotRevoked := false
	for i := 0; i < 5; i++ {
		ev, _, err := readSSEEvent(reader2, 2*time.Second)
		if err != nil {
			gotRevoked = true
			break
		}
		if ev == "revoked" {
			gotRevoked = true
			break
		}
	}
	sseResp2.Body.Close()
	if !gotRevoked {
		t.Fatal("active SSE stream did not terminate after session revocation")
	}

	deniedResp, err := client.Get(tlsSrv.URL + "/admin/api/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	deniedResp.Body.Close()
	if deniedResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("post-revocation snapshot = %d, want 401", deniedResp.StatusCode)
	}
}

func TestMonitorIncrementalOverheadAndTableFootprint(t *testing.T) {
	pool := startTempPG(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	mon := newMonitorMetrics(pool, discardLogger())
	go mon.run(ctx)

	ch, _, admitted := mon.subscribe(maxConcurrentSSEStreams)
	if !admitted {
		t.Fatal("expected subscribe to succeed")
	}
	defer mon.unsubscribe(ch)

	var ruStart, ruEnd syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ruStart)
	wallStart := time.Now()

	// Exercise 3 seconds of 1s ticks + 60 simulated HTTP requests + PG minute flush + hourly rollup.
	wrapped := mon.middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	for i := 0; i < 60; i++ {
		wrapped.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/search?q=test", nil))
	}
	ticks := 0
	for ticks < 3 {
		select {
		case <-ch:
			ticks++
		case <-time.After(4 * time.Second):
			t.Fatal("timed out waiting for 1s monitor ticks")
		}
	}
	if err := mon.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mon.rollupHour(ctx, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	wallElapsed := time.Since(wallStart)
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ruEnd)

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	var heapDeltaMB float64
	if memAfter.HeapAlloc > memBefore.HeapAlloc {
		heapDeltaMB = float64(memAfter.HeapAlloc-memBefore.HeapAlloc) / (1024 * 1024)
	}
	cpuDelta := (time.Duration(ruEnd.Utime.Sec-ruStart.Utime.Sec)*time.Second +
		time.Duration(ruEnd.Utime.Usec-ruStart.Utime.Usec)*time.Microsecond +
		time.Duration(ruEnd.Stime.Sec-ruStart.Stime.Sec)*time.Second +
		time.Duration(ruEnd.Stime.Usec-ruStart.Stime.Usec)*time.Microsecond).Seconds()
	cpuPct := cpuDelta / wallElapsed.Seconds() * 100

	pgStats := mon.probePostgres(ctx)
	tablesMB := float64(pgStats.MetricsTablesBytes) / (1024 * 1024)

	t.Logf("OVERHEAD_MEASUREMENT heap_before_mb=%.3f heap_after_mb=%.3f heap_delta_mb=%.3f cpu_pct=%.3f metrics_tables_bytes=%d metrics_tables_mb=%.4f",
		float64(memBefore.HeapAlloc)/(1024*1024), float64(memAfter.HeapAlloc)/(1024*1024),
		heapDeltaMB, cpuPct, pgStats.MetricsTablesBytes, tablesMB)

	if heapDeltaMB >= 35.0 {
		t.Fatalf("incremental heap RAM %.3f MB exceeds 35 MB budget", heapDeltaMB)
	}
	if cpuPct >= 1.5 {
		t.Fatalf("incremental CPU %.3f%% exceeds 1.5%% budget", cpuPct)
	}
	if tablesMB >= 15.0 {
		t.Fatalf("metrics tables %.4f MB exceeds 15 MB budget", tablesMB)
	}
}

func TestAdminUIAltchaSolverInteroperability(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	password := "synthetic-interop-password-123"
	hash, err := makeArgon2idHash(password)
	if err != nil {
		t.Fatal(err)
	}
	a, err := newAdminAuth("synthetic-admin", hash, strings.Repeat("d5", 32), "https://admin.example.invalid", pool, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	mux := newMux(&server{pool: pool, admin: a, log: discardLogger()})

	capW := httptest.NewRecorder()
	mux.ServeHTTP(capW, httptest.NewRequest(http.MethodGet, "/admin/api/captcha", nil))
	if capW.Code != http.StatusOK {
		t.Fatalf("captcha status = %d", capW.Code)
	}

	jsScript := `
const fs = require('fs');
const { webcrypto } = require('crypto');
const ui = require('./admin_ui/app.js');
const challenge = JSON.parse(fs.readFileSync(0, 'utf8'));
ui.solveAltchaChallenge(challenge, webcrypto.subtle, 100000).then((sol) => {
  process.stdout.write(JSON.stringify(sol));
}).catch((err) => {
  console.error(err);
  process.exit(1);
});
`
	cmd := exec.Command("node", "-e", jsScript)
	cmd.Stdin = bytes.NewReader(capW.Body.Bytes())
	solOut, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node solver failed: %v\n%s", err, solOut)
	}

	var challenge altcha.Challenge
	if err := json.Unmarshal(capW.Body.Bytes(), &challenge); err != nil {
		t.Fatal(err)
	}
	var solution altcha.Solution
	if err := json.Unmarshal(solOut, &solution); err != nil {
		t.Fatalf("invalid solver JSON %q: %v", solOut, err)
	}
	loginBody, _ := json.Marshal(adminLoginRequest{
		Username: "synthetic-admin",
		Password: password,
		Captcha:  altcha.Payload{Challenge: challenge, Solution: solution},
	})
	loginReq := httptest.NewRequest(http.MethodPost, "/admin/api/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("Content-Type", "application/json")
	loginReq.Header.Set("Origin", a.origin)
	loginW := httptest.NewRecorder()
	mux.ServeHTTP(loginW, loginReq)
	if loginW.Code != http.StatusNoContent {
		t.Fatalf("login with embedded JS ALTCHA solution = %d, want 204: %s", loginW.Code, loginW.Body.String())
	}
}

func TestRouteInventoryAdminAndMonitorFlags(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	hash, err := makeArgon2idHash("synthetic-inventory-pass-123")
	if err != nil {
		t.Fatal(err)
	}
	adminCfg, err := newAdminAuth("synthetic-admin", hash, strings.Repeat("e1", 32), "https://admin.example.invalid", pool, discardLogger())
	if err != nil {
		t.Fatal(err)
	}

	adminRoutes := []struct {
		method string
		path   string
		onCode int
	}{
		{http.MethodGet, "/admin", http.StatusOK},
		{http.MethodGet, "/admin/", http.StatusOK},
		{http.MethodGet, "/admin/assets/app.css", http.StatusOK},
		{http.MethodGet, "/admin/assets/app.js", http.StatusOK},
		{http.MethodGet, "/admin/assets/logo.png", http.StatusOK},
		{http.MethodGet, "/admin/api/captcha", http.StatusOK},
		{http.MethodPost, "/admin/api/login", http.StatusForbidden}, // Origin mismatch without Origin header
		{http.MethodGet, "/admin/api/session", http.StatusUnauthorized},
		{http.MethodPost, "/admin/api/logout", http.StatusUnauthorized},
		{http.MethodGet, "/admin/api/sessions", http.StatusUnauthorized},
		{http.MethodPost, "/admin/api/sessions/revoke", http.StatusUnauthorized},
		{http.MethodPost, "/admin/api/sessions/revoke-other", http.StatusUnauthorized},
		{http.MethodPost, "/admin/api/sessions/revoke-all", http.StatusUnauthorized},
		{http.MethodGet, "/admin/api/snapshot", http.StatusUnauthorized},
		{http.MethodGet, "/admin/api/history?range=15m", http.StatusUnauthorized},
		{http.MethodGet, "/admin/api/usage?days=30", http.StatusUnauthorized},
		{http.MethodGet, "/admin/api/diagnostics", http.StatusUnauthorized},
		{http.MethodGet, "/admin/api/stream", http.StatusUnauthorized},
	}

	for _, tc := range []struct {
		name      string
		adminOn   bool
		monitorOn bool
	}{
		{"admin_off_monitor_off", false, false},
		{"admin_off_monitor_on", false, true},
		{"admin_on_monitor_off", true, false},
		{"admin_on_monitor_on", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &server{pool: pool, store: newPGStore(pool), log: discardLogger(), hits: newHitMap()}
			if tc.monitorOn {
				s.monitor = newMonitorMetrics(pool, discardLogger())
			}
			if tc.adminOn {
				s.admin = adminCfg
			}
			mux := newMux(s)
			var handler http.Handler = s.limited(mux)
			if s.monitor != nil {
				handler = s.monitor.middleware(handler)
			}

			// /metrics MUST always be 404.
			mw := httptest.NewRecorder()
			handler.ServeHTTP(mw, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if mw.Code != http.StatusNotFound {
				t.Fatalf("GET /metrics = %d, want 404", mw.Code)
			}

			// /healthz MUST always be 200.
			hw := httptest.NewRecorder()
			handler.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if hw.Code != http.StatusOK {
				t.Fatalf("GET /healthz = %d, want 200", hw.Code)
			}

			for _, r := range adminRoutes {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequest(r.method, r.path, nil))
				want := http.StatusNotFound
				if tc.adminOn {
					want = r.onCode
				}
				if w.Code != want {
					t.Errorf("%s %s = %d, want %d", r.method, r.path, w.Code, want)
				}
			}
		})
	}
}
