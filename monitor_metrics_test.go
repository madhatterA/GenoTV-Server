package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestMonitorMetricsMiddlewareCapturesLowCardinalityRequestData(t *testing.T) {
	m := newMonitorMetrics(nil, nil)
	wrapped := m.middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("abc"))
	}))
	wrapped.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet,
		"/api/search?q=private-query", nil))

	if len(m.pending) != 1 {
		t.Fatalf("pending metric groups = %d, want 1", len(m.pending))
	}
	for key, got := range m.pending {
		if key.group != "search" || got.requests != 1 || got.responseBytes != 3 || got.status4xx != 1 {
			t.Fatalf("captured metric = %+v for %q, want one search 4xx / 3 bytes", got, key.group)
		}
		if got.latencySumMs < 0 || got.latencyMaxMs < got.latencySumMs || sumBuckets(got.latencyCounts) != 1 {
			t.Fatalf("invalid latency capture: %+v", got)
		}
	}
}

func TestMonitorMetricsFlushAndHourlyRollup(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	m := newMonitorMetrics(pool, nil)
	minute := time.Date(2026, time.January, 2, 3, 4, 0, 0, time.UTC)
	m.recordAt(minute.Add(time.Second), "search", http.StatusOK, 10, 21*time.Millisecond)
	m.recordAt(minute.Add(2*time.Second), "search", http.StatusBadGateway, 3, 101*time.Millisecond)
	if err := m.flush(ctx); err != nil {
		t.Fatal(err)
	}
	var requests, bytes, status2xx, status5xx, latencySum, latencyMax int64
	err := pool.QueryRow(ctx, `SELECT request_count, response_bytes, status_2xx, status_5xx,
		latency_sum_ms, latency_max_ms FROM monitor_metrics_1m WHERE bucket_start=$1 AND route_group='search'`, minute).
		Scan(&requests, &bytes, &status2xx, &status5xx, &latencySum, &latencyMax)
	if err != nil {
		t.Fatal(err)
	}
	if requests != 2 || bytes != 13 || status2xx != 1 || status5xx != 1 || latencySum != 122 || latencyMax != 101 {
		t.Fatalf("minute aggregate = %d req / %d bytes / statuses %d,%d / latency %d,%d",
			requests, bytes, status2xx, status5xx, latencySum, latencyMax)
	}
	var histogramSamples int64
	if err := pool.QueryRow(ctx, `SELECT sum(sample_count) FROM monitor_latency_1m
		WHERE bucket_start=$1 AND route_group='search'`, minute).Scan(&histogramSamples); err != nil || histogramSamples != 2 {
		t.Fatalf("minute latency histogram = %d samples, err=%v", histogramSamples, err)
	}
	var dailyRequests, dailyBytes int64
	if err := pool.QueryRow(ctx, `SELECT request_count, response_bytes FROM monitor_daily_usage
		WHERE usage_date=$1 AND route_group='search'`, minute).Scan(&dailyRequests, &dailyBytes); err != nil || dailyRequests != 2 || dailyBytes != 13 {
		t.Fatalf("daily usage = %d requests / %d bytes, err=%v", dailyRequests, dailyBytes, err)
	}
	if err := m.rollupHour(ctx, minute); err != nil {
		t.Fatal(err)
	}
	var hourlyRequests, hourlyBytes int64
	if err := pool.QueryRow(ctx, `SELECT request_count, response_bytes FROM monitor_metrics_1h
		WHERE bucket_start=$1 AND route_group='search'`, minute.Truncate(time.Hour)).Scan(&hourlyRequests, &hourlyBytes); err != nil || hourlyRequests != 2 || hourlyBytes != 13 {
		t.Fatalf("hourly aggregate = %d requests / %d bytes, err=%v", hourlyRequests, hourlyBytes, err)
	}
}

func TestMonitorMetricsDisabledByDefaultAndNoDashboardRoute(t *testing.T) {
	t.Setenv("MONITOR_METRICS_ENABLED", "")
	if monitorMetricsEnabled() {
		t.Fatal("metrics must be disabled when the flag is unset")
	}
	t.Setenv("MONITOR_METRICS_ENABLED", "true")
	if !monitorMetricsEnabled() {
		t.Fatal("explicit true flag should enable local metrics capture")
	}
	t.Setenv("MONITOR_METRICS_ENABLED", "yes")
	if monitorMetricsEnabled() {
		t.Fatal("non-boolean opt-in must remain disabled")
	}
	server := &server{log: discardLogger()}
	w := httptest.NewRecorder()
	newMux(server).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("/admin status = %d, want 404", w.Code)
	}
}

func sumBuckets(counts [len(latencyBoundsMs) + 1]int64) int64 {
	var total int64
	for _, count := range counts {
		total += count
	}
	return total
}

func TestMonitorMetricsRestartSafeAccountingAndRetentionPurge(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Minute)
	m1 := newMonitorMetrics(pool, nil)
	m1.recordAt(now.Add(2*time.Second), "search", http.StatusOK, 120, 15*time.Millisecond)
	m1.sysPending[now] = &systemMinuteAccum{
		cpuSum: 25, cpuSamples: 2, load1mLast: 0.8, ramUsedLast: 1024, ramTotLast: 8192,
		netRxBytes: 5000, netTxBytes: 2500, hotQueries: 4, coldQueries: 1, zeroQueries: 1,
		tmdbCalls: 3, omdbCalls: 2,
	}
	if err := m1.flush(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate process restart with a fresh monitorMetrics instance adding to the same minute and day.
	m2 := newMonitorMetrics(pool, nil)
	m2.recordAt(now.Add(30*time.Second), "search", http.StatusOK, 80, 25*time.Millisecond)
	m2.sysPending[now] = &systemMinuteAccum{
		cpuSum: 15, cpuSamples: 1, load1mLast: 0.9, ramUsedLast: 1100, ramTotLast: 8192,
		netRxBytes: 3000, netTxBytes: 1500, hotQueries: 6, coldQueries: 2, zeroQueries: 0,
		tmdbCalls: 4, omdbCalls: 1,
	}
	if err := m2.flush(ctx); err != nil {
		t.Fatal(err)
	}

	var reqCount, respBytes int64
	if err := pool.QueryRow(ctx, `SELECT request_count, response_bytes FROM monitor_metrics_1m WHERE bucket_start=$1 AND route_group='search'`, now).Scan(&reqCount, &respBytes); err != nil {
		t.Fatal(err)
	}
	if reqCount != 2 || respBytes != 200 {
		t.Fatalf("restart-safe 1m HTTP = %d/%d, want 2/200", reqCount, respBytes)
	}

	var rxSum, txSum, hotSum, coldSum, tmdbSum, omdbSum int64
	if err := pool.QueryRow(ctx, `SELECT net_rx_bytes, net_tx_bytes, hot_queries, cold_queries, tmdb_calls, omdb_calls
		FROM monitor_system_daily_usage WHERE usage_date=$1`, now.Truncate(24*time.Hour)).
		Scan(&rxSum, &txSum, &hotSum, &coldSum, &tmdbSum, &omdbSum); err != nil {
		t.Fatal(err)
	}
	if rxSum != 8000 || txSum != 4000 || hotSum != 10 || coldSum != 3 || tmdbSum != 7 || omdbSum != 3 {
		t.Fatalf("restart-safe daily usage = rx:%d tx:%d hot:%d cold:%d tmdb:%d omdb:%d", rxSum, txSum, hotSum, coldSum, tmdbSum, omdbSum)
	}

	// Verify 7-day minute, 180-day hourly, 90-day audit log, and expired session retention.
	ref := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	oldMin := ref.Add(-8 * 24 * time.Hour)
	keepMin := ref.Add(-2 * 24 * time.Hour)
	oldHour := ref.Add(-181 * 24 * time.Hour)
	keepHour := ref.Add(-30 * 24 * time.Hour)
	oldAudit := ref.Add(-91 * 24 * time.Hour)
	keepAudit := ref.Add(-10 * 24 * time.Hour)

	for _, ts := range []time.Time{oldMin, keepMin} {
		_, _ = pool.Exec(ctx, `INSERT INTO monitor_metrics_1m(bucket_start,route_group,request_count) VALUES($1,'search',1)`, ts)
		_, _ = pool.Exec(ctx, `INSERT INTO monitor_latency_1m(bucket_start,route_group,upper_bound_ms,sample_count) VALUES($1,'search',10,1)`, ts)
		_, _ = pool.Exec(ctx, `INSERT INTO monitor_system_1m(bucket_start,cpu_pct) VALUES($1,10)`, ts)
	}
	for _, ts := range []time.Time{oldHour, keepHour} {
		_, _ = pool.Exec(ctx, `INSERT INTO monitor_metrics_1h(bucket_start,route_group,request_count) VALUES($1,'search',1)`, ts)
		_, _ = pool.Exec(ctx, `INSERT INTO monitor_latency_1h(bucket_start,route_group,upper_bound_ms,sample_count) VALUES($1,'search',10,1)`, ts)
		_, _ = pool.Exec(ctx, `INSERT INTO monitor_system_1h(bucket_start,cpu_avg_pct) VALUES($1,10)`, ts)
	}
	_, _ = pool.Exec(ctx, `INSERT INTO admin_audit_log(event_type,ip_address,created_at) VALUES('login_fail','192.0.2.1',$1),('login_ok','192.0.2.1',$2)`, oldAudit, keepAudit)
	_, _ = pool.Exec(ctx, `INSERT INTO admin_sessions(token_hash,username,ip_address,created_at,expires_at) VALUES($1,'a','192.0.2.1',$2,$3),($4,'a','192.0.2.1',$5,$6)`,
		[]byte("expired-hash-0000000000000000000"), ref.Add(-25*time.Hour), ref.Add(-time.Hour),
		[]byte("valid-hash-000000000000000000000"), ref.Add(-time.Hour), ref.Add(11*time.Hour))

	if err := m2.purge(ctx, ref); err != nil {
		t.Fatal(err)
	}

	assertCount := func(query string, want int) {
		t.Helper()
		var got int
		if err := pool.QueryRow(ctx, query).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("%s = %d, want %d", query, got, want)
		}
	}
	assertCount(`SELECT count(*) FROM monitor_metrics_1m WHERE bucket_start < '2026-12-03T12:00:00Z'::timestamptz`, 0)
	assertCount(`SELECT count(*) FROM monitor_metrics_1m WHERE bucket_start = '2026-12-08T12:00:00Z'::timestamptz`, 1)
	assertCount(`SELECT count(*) FROM monitor_latency_1m WHERE bucket_start = '2026-12-02T12:00:00Z'::timestamptz`, 0)
	assertCount(`SELECT count(*) FROM monitor_system_1m WHERE bucket_start = '2026-12-02T12:00:00Z'::timestamptz`, 0)
	assertCount(`SELECT count(*) FROM monitor_system_1m WHERE bucket_start = '2026-12-08T12:00:00Z'::timestamptz`, 1)
	assertCount(`SELECT count(*) FROM monitor_metrics_1h WHERE bucket_start = '2026-06-12T12:00:00Z'::timestamptz`, 0)
	assertCount(`SELECT count(*) FROM monitor_metrics_1h WHERE bucket_start = '2026-11-10T12:00:00Z'::timestamptz`, 1)
	assertCount(`SELECT count(*) FROM monitor_system_1h WHERE bucket_start = '2026-06-12T12:00:00Z'::timestamptz`, 0)
	assertCount(`SELECT count(*) FROM monitor_system_1h WHERE bucket_start = '2026-11-10T12:00:00Z'::timestamptz`, 1)
	assertCount(`SELECT count(*) FROM admin_audit_log WHERE event_type='login_fail'`, 0)
	assertCount(`SELECT count(*) FROM admin_audit_log WHERE event_type='login_ok'`, 1)
	assertCount(`SELECT count(*) FROM admin_sessions`, 1)
}

func TestHostCollectorAndWraparoundDeltas(t *testing.T) {
	if got := counterDelta(150, 100, false); got != 50 {
		t.Fatalf("normal delta = %d, want 50", got)
	}
	if got := counterDelta(40, 100, false); got != 40 {
		t.Fatalf("reboot reset delta = %d, want 40", got)
	}
	if got := counterDelta(10, 0xFFFFFFF0, true); got != 26 {
		t.Fatalf("32-bit wraparound delta = %d, want 26", got)
	}
	hc := newHostCollector()
	s1, _, _ := hc.sample(time.Now().UTC())
	if s1.CPUCores < 1 || s1.RAMTotalMB <= 0 || s1.DiskTotalGB <= 0 || s1.Platform == "" {
		t.Fatalf("host sample missing core fields: %+v", s1)
	}
}

func TestMonitorMiddlewareSkipsSSEAndRedactsSlowQueryStrings(t *testing.T) {
	m := newMonitorMetrics(nil, nil)
	wrapped := m.middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(310 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	wrapped.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/admin/api/stream", nil))
	if len(m.pending) != 0 {
		t.Fatalf("SSE stream must not be recorded in pending HTTP metrics, got %d", len(m.pending))
	}
	wrapped.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/slow?token=secret123", nil))
	m.slowMu.Lock()
	defer m.slowMu.Unlock()
	if len(m.slowRequests) != 1 || m.slowRequests[0].Path != "/slow" {
		t.Fatalf("slow request sanitization failed: %+v", m.slowRequests)
	}
}
