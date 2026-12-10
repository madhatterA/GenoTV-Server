package main

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var latencyBoundsMs = [...]int64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000}

type monitorMetrics struct {
	pool    *pgxpool.Pool
	log     interface{ Error(string, ...any) }
	persist bool

	tmdb  *tmdbClient
	omdb  *omdbState
	meili *MeiliHTTPClient

	mu      sync.Mutex
	pending map[metricKey]metricTotals

	secMu        sync.Mutex
	secReq       int64
	secBytes     int64
	sec2xx       int64
	sec3xx       int64
	sec4xx       int64
	sec5xx       int64
	sec429       int64
	secLat       [len(latencyBoundsMs) + 1]int64
	secHot       int64
	secCold      int64
	secID        int64
	secZero      int64
	secRoutes    map[string]routeStatDelta
	slowMu       sync.Mutex
	slowRequests []slowRequestEntry

	sysMu         sync.Mutex
	sysPending    map[time.Time]*systemMinuteAccum
	lastTMDBCalls int64
	lastOMDBCalls int64

	liveMu        sync.RWMutex
	ring          []liveTick
	ringCap       int
	peak24hRPS    float64
	peak24hAt     time.Time
	serviceState  serviceHealthSnapshot
	host          *hostCollector
	startedAt     time.Time
	lastGCCycles  uint32
	lastGCTime    time.Time
	activeStreams atomic.Int64

	subMu       sync.Mutex
	subscribers map[chan liveTick]struct{}
}

type metricKey struct {
	minute time.Time
	group  string
}

type metricTotals struct {
	requests, responseBytes                    int64
	status2xx, status3xx, status4xx, status5xx int64
	latencySumMs, latencyMaxMs                 int64
	latencyCounts                              [len(latencyBoundsMs) + 1]int64
}

type routeStatDelta struct {
	requests, bytes          int64
	s2xx, s3xx, s4xx, s5xx   int64
	latencySumMs, latencyMax int64
	latencyCounts            [len(latencyBoundsMs) + 1]int64
}

type systemMinuteAccum struct {
	cpuSum      float64
	cpuSamples  int
	load1mLast  float64
	ramUsedLast int64
	ramTotLast  int64
	swapUsed    int64
	diskUsedGB  float64
	diskTotalGB float64
	netRxBytes  int64
	netTxBytes  int64
	hotQueries  int64
	coldQueries int64
	zeroQueries int64
	pgActive    int
	goroutines  int
	goHeapMB    float64
	tmdbCalls   int64
	omdbCalls   int64
}

func newMonitorMetrics(pool *pgxpool.Pool, log interface{ Error(string, ...any) }) *monitorMetrics {
	return &monitorMetrics{
		pool:        pool,
		log:         log,
		persist:     true,
		pending:     make(map[metricKey]metricTotals),
		secRoutes:   make(map[string]routeStatDelta),
		sysPending:  make(map[time.Time]*systemMinuteAccum),
		ringCap:     900,
		host:        newHostCollector(),
		startedAt:   time.Now(),
		subscribers: make(map[chan liveTick]struct{}),
	}
}

func (m *monitorMetrics) attachSources(tmdb *tmdbClient, omdb *omdbState, meili *MeiliHTTPClient) {
	m.tmdb = tmdb
	m.omdb = omdb
	m.meili = meili
}

func (m *monitorMetrics) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/api/stream" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		tracked := &metricResponseWriter{ResponseWriter: w}
		defer func() {
			if recovered := recover(); recovered != nil {
				if tracked.status == 0 {
					tracked.status = http.StatusInternalServerError
				}
				elapsed := time.Since(start)
				group := routeGroup(r.URL.Path)
				if m.persist {
					m.recordAt(start, group, tracked.status, tracked.bytes, elapsed)
				}
				m.recordLiveHTTP(start, r.Method, r.URL.Path, group, tracked.status, tracked.bytes, elapsed)
				panic(recovered)
			}
			status := tracked.status
			if status == 0 {
				status = http.StatusOK
			}
			elapsed := time.Since(start)
			group := routeGroup(r.URL.Path)
			if m.persist {
				m.recordAt(start, group, status, tracked.bytes, elapsed)
			}
			m.recordLiveHTTP(start, r.Method, r.URL.Path, group, status, tracked.bytes, elapsed)
		}()
		next.ServeHTTP(tracked, r)
	})
}

type metricResponseWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (w *metricResponseWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *metricResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func (w *metricResponseWriter) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *metricResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func routeGroup(path string) string {
	switch {
	case path == "/api/search":
		return "search"
	case path == "/api/discover" || path == "/api/catalogue/discover/movie" || path == "/api/catalogue/discover/tv":
		return "discover"
	case path == "/omdb/" || strings.HasPrefix(path, "/api/catalogue/omdb/"):
		return "ratings"
	case strings.HasPrefix(path, "/api/person/") || strings.HasPrefix(path, "/api/company/") ||
		strings.HasPrefix(path, "/api/network/") || strings.HasPrefix(path, "/api/keyword/") ||
		strings.HasPrefix(path, "/api/collection/"):
		return "entity"
	case strings.HasPrefix(path, "/3/") || strings.HasPrefix(path, "/api/catalogue/"):
		return "metadata"
	case path == "/healthz":
		return "health"
	case strings.HasPrefix(path, "/admin"):
		return "admin"
	default:
		return "other"
	}
}

func latencyBucketIndex(ms int64) int {
	if ms < 0 {
		ms = 0
	}
	for i, bound := range latencyBoundsMs {
		if ms <= bound {
			return i
		}
	}
	return len(latencyBoundsMs)
}

func (m *monitorMetrics) recordAt(at time.Time, group string, status int, responseBytes int64, elapsed time.Duration) {
	minute := at.UTC().Truncate(time.Minute)
	if group == "" {
		group = "other"
	}
	ms := max(elapsed.Milliseconds(), 0)
	index := latencyBucketIndex(ms)
	m.mu.Lock()
	key := metricKey{minute: minute, group: group}
	totals := m.pending[key]
	totals.requests++
	totals.responseBytes += responseBytes
	totals.latencySumMs += ms
	if ms > totals.latencyMaxMs {
		totals.latencyMaxMs = ms
	}
	totals.latencyCounts[index]++
	switch status / 100 {
	case 2:
		totals.status2xx++
	case 3:
		totals.status3xx++
	case 4:
		totals.status4xx++
	case 5:
		totals.status5xx++
	}
	m.pending[key] = totals
	m.mu.Unlock()
}

func (m *monitorMetrics) take() map[metricKey]metricTotals {
	m.mu.Lock()
	defer m.mu.Unlock()
	batch := m.pending
	m.pending = make(map[metricKey]metricTotals)
	return batch
}

func (m *monitorMetrics) restore(batch map[metricKey]metricTotals) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, previous := range batch {
		current := m.pending[key]
		current.requests += previous.requests
		current.responseBytes += previous.responseBytes
		current.status2xx += previous.status2xx
		current.status3xx += previous.status3xx
		current.status4xx += previous.status4xx
		current.status5xx += previous.status5xx
		current.latencySumMs += previous.latencySumMs
		if previous.latencyMaxMs > current.latencyMaxMs {
			current.latencyMaxMs = previous.latencyMaxMs
		}
		for i, count := range previous.latencyCounts {
			current.latencyCounts[i] += count
		}
		m.pending[key] = current
	}
}

func (m *monitorMetrics) takeSystem() map[time.Time]*systemMinuteAccum {
	m.sysMu.Lock()
	defer m.sysMu.Unlock()
	batch := m.sysPending
	m.sysPending = make(map[time.Time]*systemMinuteAccum)
	return batch
}

func (m *monitorMetrics) restoreSystem(batch map[time.Time]*systemMinuteAccum) {
	m.sysMu.Lock()
	defer m.sysMu.Unlock()
	for minute, prev := range batch {
		cur, ok := m.sysPending[minute]
		if !ok {
			m.sysPending[minute] = prev
			continue
		}
		cur.cpuSum += prev.cpuSum
		cur.cpuSamples += prev.cpuSamples
		cur.netRxBytes += prev.netRxBytes
		cur.netTxBytes += prev.netTxBytes
		cur.hotQueries += prev.hotQueries
		cur.coldQueries += prev.coldQueries
		cur.zeroQueries += prev.zeroQueries
		cur.tmdbCalls += prev.tmdbCalls
		cur.omdbCalls += prev.omdbCalls
	}
}

func (m *monitorMetrics) flush(ctx context.Context) error {
	if m.pool == nil || !m.persist {
		return nil
	}
	batch := m.take()
	sysBatch := m.takeSystem()
	if len(batch) == 0 && len(sysBatch) == 0 {
		return nil
	}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		m.restore(batch)
		m.restoreSystem(sysBatch)
		return err
	}
	rollback := func(err error) error {
		_ = tx.Rollback(ctx)
		m.restore(batch)
		m.restoreSystem(sysBatch)
		return err
	}
	for key, totals := range batch {
		_, err := tx.Exec(ctx, `INSERT INTO monitor_metrics_1m
			(bucket_start, route_group, request_count, response_bytes, status_2xx, status_3xx,
			 status_4xx, status_5xx, latency_sum_ms, latency_max_ms)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
			ON CONFLICT (bucket_start, route_group) DO UPDATE SET
			request_count=monitor_metrics_1m.request_count+EXCLUDED.request_count,
			response_bytes=monitor_metrics_1m.response_bytes+EXCLUDED.response_bytes,
			status_2xx=monitor_metrics_1m.status_2xx+EXCLUDED.status_2xx,
			status_3xx=monitor_metrics_1m.status_3xx+EXCLUDED.status_3xx,
			status_4xx=monitor_metrics_1m.status_4xx+EXCLUDED.status_4xx,
			status_5xx=monitor_metrics_1m.status_5xx+EXCLUDED.status_5xx,
			latency_sum_ms=monitor_metrics_1m.latency_sum_ms+EXCLUDED.latency_sum_ms,
			latency_max_ms=GREATEST(monitor_metrics_1m.latency_max_ms, EXCLUDED.latency_max_ms)`,
			key.minute, key.group, totals.requests, totals.responseBytes, totals.status2xx,
			totals.status3xx, totals.status4xx, totals.status5xx, totals.latencySumMs,
			totals.latencyMaxMs)
		if err != nil {
			return rollback(err)
		}
		for i, count := range totals.latencyCounts {
			if count == 0 {
				continue
			}
			upper := int64(-1)
			if i < len(latencyBoundsMs) {
				upper = latencyBoundsMs[i]
			}
			if _, err := tx.Exec(ctx, `INSERT INTO monitor_latency_1m
				(bucket_start, route_group, upper_bound_ms, sample_count) VALUES ($1,$2,$3,$4)
				ON CONFLICT (bucket_start, route_group, upper_bound_ms) DO UPDATE
				SET sample_count=monitor_latency_1m.sample_count+EXCLUDED.sample_count`,
				key.minute, key.group, upper, count); err != nil {
				return rollback(err)
			}
		}
		usageDate := key.minute.UTC().Truncate(24 * time.Hour)
		if _, err := tx.Exec(ctx, `INSERT INTO monitor_daily_usage
			(usage_date, route_group, request_count, response_bytes) VALUES ($1,$2,$3,$4)
			ON CONFLICT (usage_date, route_group) DO UPDATE SET
			request_count=monitor_daily_usage.request_count+EXCLUDED.request_count,
			response_bytes=monitor_daily_usage.response_bytes+EXCLUDED.response_bytes`,
			usageDate, key.group, totals.requests, totals.responseBytes); err != nil {
			return rollback(err)
		}
	}
	for minute, sys := range sysBatch {
		cpuAvg := float64(0)
		if sys.cpuSamples > 0 {
			cpuAvg = sys.cpuSum / float64(sys.cpuSamples)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO monitor_system_1m
			(bucket_start, cpu_pct, load_1m, ram_used_mb, ram_total_mb, swap_used_mb,
			 disk_used_gb, disk_total_gb, net_rx_bytes, net_tx_bytes,
			 hot_queries, cold_queries, zero_result_queries, pg_active_conns, go_goroutines, go_heap_mb)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
			ON CONFLICT (bucket_start) DO UPDATE SET
			cpu_pct=EXCLUDED.cpu_pct,
			load_1m=EXCLUDED.load_1m,
			ram_used_mb=EXCLUDED.ram_used_mb,
			ram_total_mb=EXCLUDED.ram_total_mb,
			swap_used_mb=EXCLUDED.swap_used_mb,
			disk_used_gb=EXCLUDED.disk_used_gb,
			disk_total_gb=EXCLUDED.disk_total_gb,
			net_rx_bytes=monitor_system_1m.net_rx_bytes+EXCLUDED.net_rx_bytes,
			net_tx_bytes=monitor_system_1m.net_tx_bytes+EXCLUDED.net_tx_bytes,
			hot_queries=monitor_system_1m.hot_queries+EXCLUDED.hot_queries,
			cold_queries=monitor_system_1m.cold_queries+EXCLUDED.cold_queries,
			zero_result_queries=monitor_system_1m.zero_result_queries+EXCLUDED.zero_result_queries,
			pg_active_conns=EXCLUDED.pg_active_conns,
			go_goroutines=EXCLUDED.go_goroutines,
			go_heap_mb=EXCLUDED.go_heap_mb`,
			minute, cpuAvg, sys.load1mLast, int32(sys.ramUsedLast), int32(sys.ramTotLast), int32(sys.swapUsed),
			sys.diskUsedGB, sys.diskTotalGB, sys.netRxBytes, sys.netTxBytes,
			int32(sys.hotQueries), int32(sys.coldQueries), int32(sys.zeroQueries),
			int16(sys.pgActive), int32(sys.goroutines), sys.goHeapMB); err != nil {
			return rollback(err)
		}
		usageDate := minute.UTC().Truncate(24 * time.Hour)
		if _, err := tx.Exec(ctx, `INSERT INTO monitor_system_daily_usage
			(usage_date, net_rx_bytes, net_tx_bytes, hot_queries, cold_queries, zero_result_queries, tmdb_calls, omdb_calls)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT (usage_date) DO UPDATE SET
			net_rx_bytes=monitor_system_daily_usage.net_rx_bytes+EXCLUDED.net_rx_bytes,
			net_tx_bytes=monitor_system_daily_usage.net_tx_bytes+EXCLUDED.net_tx_bytes,
			hot_queries=monitor_system_daily_usage.hot_queries+EXCLUDED.hot_queries,
			cold_queries=monitor_system_daily_usage.cold_queries+EXCLUDED.cold_queries,
			zero_result_queries=monitor_system_daily_usage.zero_result_queries+EXCLUDED.zero_result_queries,
			tmdb_calls=monitor_system_daily_usage.tmdb_calls+EXCLUDED.tmdb_calls,
			omdb_calls=monitor_system_daily_usage.omdb_calls+EXCLUDED.omdb_calls`,
			usageDate, sys.netRxBytes, sys.netTxBytes, sys.hotQueries, sys.coldQueries,
			sys.zeroQueries, sys.tmdbCalls, sys.omdbCalls); err != nil {
			return rollback(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(ctx)
		m.restore(batch)
		m.restoreSystem(sysBatch)
		return err
	}
	return nil
}

func (m *monitorMetrics) rollupHour(ctx context.Context, hour time.Time) error {
	if m.pool == nil || !m.persist {
		return nil
	}
	hour = hour.UTC().Truncate(time.Hour)
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return err
	}
	rollback := func(err error) error { _ = tx.Rollback(ctx); return err }
	_, err = tx.Exec(ctx, `INSERT INTO monitor_metrics_1h
		(bucket_start, route_group, request_count, response_bytes, status_2xx, status_3xx,
		 status_4xx, status_5xx, latency_sum_ms, latency_max_ms)
		SELECT $1, route_group, sum(request_count), sum(response_bytes), sum(status_2xx), sum(status_3xx),
		       sum(status_4xx), sum(status_5xx), sum(latency_sum_ms), max(latency_max_ms)
		FROM monitor_metrics_1m WHERE bucket_start >= $1 AND bucket_start < $1 + interval '1 hour'
		GROUP BY route_group
		ON CONFLICT (bucket_start, route_group) DO UPDATE SET
		request_count=EXCLUDED.request_count, response_bytes=EXCLUDED.response_bytes,
		status_2xx=EXCLUDED.status_2xx, status_3xx=EXCLUDED.status_3xx,
		status_4xx=EXCLUDED.status_4xx, status_5xx=EXCLUDED.status_5xx,
		latency_sum_ms=EXCLUDED.latency_sum_ms, latency_max_ms=EXCLUDED.latency_max_ms`, hour)
	if err != nil {
		return rollback(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO monitor_latency_1h
		(bucket_start, route_group, upper_bound_ms, sample_count)
		SELECT $1, route_group, upper_bound_ms, sum(sample_count)
		FROM monitor_latency_1m WHERE bucket_start >= $1 AND bucket_start < $1 + interval '1 hour'
		GROUP BY route_group, upper_bound_ms
		ON CONFLICT (bucket_start, route_group, upper_bound_ms) DO UPDATE
		SET sample_count=EXCLUDED.sample_count`, hour)
	if err != nil {
		return rollback(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO monitor_system_1h
		(bucket_start, cpu_avg_pct, cpu_max_pct, ram_avg_mb, ram_max_mb, disk_used_gb,
		 net_rx_bytes, net_tx_bytes, hot_queries, cold_queries, zero_result_queries)
		SELECT $1, coalesce(avg(cpu_pct),0), coalesce(max(cpu_pct),0),
		       coalesce(avg(ram_used_mb),0)::integer, coalesce(max(ram_used_mb),0)::integer,
		       coalesce(max(disk_used_gb),0),
		       coalesce(sum(net_rx_bytes),0), coalesce(sum(net_tx_bytes),0),
		       coalesce(sum(hot_queries),0), coalesce(sum(cold_queries),0), coalesce(sum(zero_result_queries),0)
		FROM monitor_system_1m WHERE bucket_start >= $1 AND bucket_start < $1 + interval '1 hour'
		HAVING count(*) > 0
		ON CONFLICT (bucket_start) DO UPDATE SET
		cpu_avg_pct=EXCLUDED.cpu_avg_pct, cpu_max_pct=EXCLUDED.cpu_max_pct,
		ram_avg_mb=EXCLUDED.ram_avg_mb, ram_max_mb=EXCLUDED.ram_max_mb,
		disk_used_gb=EXCLUDED.disk_used_gb,
		net_rx_bytes=EXCLUDED.net_rx_bytes, net_tx_bytes=EXCLUDED.net_tx_bytes,
		hot_queries=EXCLUDED.hot_queries, cold_queries=EXCLUDED.cold_queries,
		zero_result_queries=EXCLUDED.zero_result_queries`, hour)
	if err != nil {
		return rollback(err)
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return nil
}

func (m *monitorMetrics) purge(ctx context.Context, now time.Time) error {
	if m.pool == nil {
		return nil
	}
	utcNow := now.UTC()
	queries := []string{
		`DELETE FROM monitor_metrics_1m WHERE bucket_start < $1::timestamptz - interval '7 days'`,
		`DELETE FROM monitor_latency_1m WHERE bucket_start < $1::timestamptz - interval '7 days'`,
		`DELETE FROM monitor_system_1m WHERE bucket_start < $1::timestamptz - interval '7 days'`,
		`DELETE FROM monitor_metrics_1h WHERE bucket_start < $1::timestamptz - interval '180 days'`,
		`DELETE FROM monitor_latency_1h WHERE bucket_start < $1::timestamptz - interval '180 days'`,
		`DELETE FROM monitor_system_1h WHERE bucket_start < $1::timestamptz - interval '180 days'`,
		`DELETE FROM admin_audit_log WHERE created_at < $1::timestamptz - interval '90 days'`,
		`DELETE FROM admin_sessions WHERE expires_at < $1::timestamptz OR created_at < $1::timestamptz - interval '24 hours'`,
	}
	for _, q := range queries {
		if _, err := m.pool.Exec(ctx, q, utcNow); err != nil {
			return err
		}
	}
	return nil
}

func (m *monitorMetrics) run(ctx context.Context) {
	m.probeServices(ctx)
	m.collectSecond(time.Now().UTC())

	secTicker := time.NewTicker(time.Second)
	defer secTicker.Stop()
	probeTicker := time.NewTicker(15 * time.Second)
	defer probeTicker.Stop()
	minTicker := time.NewTicker(time.Minute)
	defer minTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := m.flush(flushCtx); err != nil && m.log != nil {
				m.log.Error("monitor metrics flush failed", "err", err)
			}
			cancel()
			return
		case <-secTicker.C:
			m.collectSecond(time.Now().UTC())
		case <-probeTicker.C:
			m.probeServices(ctx)
		case <-minTicker.C:
			now := time.Now().UTC()
			if err := m.flush(ctx); err != nil && m.log != nil {
				m.log.Error("monitor metrics flush failed", "err", err)
			}
			if now.Minute() == 0 {
				if err := m.rollupHour(ctx, now.Truncate(time.Hour).Add(-time.Hour)); err != nil && m.log != nil {
					m.log.Error("monitor metrics rollup failed", "err", err)
				}
				if err := m.purge(ctx, now); err != nil && m.log != nil {
					m.log.Error("monitor metrics purge failed", "err", err)
				}
			}
		}
	}
}
