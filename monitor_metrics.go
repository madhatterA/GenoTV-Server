package main

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var latencyBoundsMs = [...]int64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000}

type monitorMetrics struct {
	pool    *pgxpool.Pool
	log     interface{ Error(string, ...any) }
	mu      sync.Mutex
	pending map[metricKey]metricTotals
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

func newMonitorMetrics(pool *pgxpool.Pool, log interface{ Error(string, ...any) }) *monitorMetrics {
	return &monitorMetrics{pool: pool, log: log, pending: make(map[metricKey]metricTotals)}
}

func (m *monitorMetrics) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		tracked := &metricResponseWriter{ResponseWriter: w}
		defer func() {
			if recovered := recover(); recovered != nil {
				if tracked.status == 0 {
					tracked.status = http.StatusInternalServerError
				}
				m.recordAt(start, routeGroup(r.URL.Path), tracked.status, tracked.bytes, time.Since(start))
				panic(recovered)
			}
			status := tracked.status
			if status == 0 {
				status = http.StatusOK
			}
			m.recordAt(start, routeGroup(r.URL.Path), status, tracked.bytes, time.Since(start))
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
	default:
		return "other"
	}
}

func (m *monitorMetrics) recordAt(at time.Time, group string, status int, responseBytes int64, elapsed time.Duration) {
	minute := at.UTC().Truncate(time.Minute)
	if group == "" {
		group = "other"
	}
	ms := elapsed.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	index := len(latencyBoundsMs)
	for i, bound := range latencyBoundsMs {
		if ms <= bound {
			index = i
			break
		}
	}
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

func (m *monitorMetrics) flush(ctx context.Context) error {
	batch := m.take()
	if len(batch) == 0 {
		return nil
	}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		m.restore(batch)
		return err
	}
	rollback := func(err error) error {
		_ = tx.Rollback(ctx)
		m.restore(batch)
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
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(ctx)
		m.restore(batch)
		return err
	}
	return nil
}

func (m *monitorMetrics) rollupHour(ctx context.Context, hour time.Time) error {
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
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return nil
}

func (m *monitorMetrics) purge(ctx context.Context, now time.Time) error {
	_, err := m.pool.Exec(ctx, `DELETE FROM monitor_metrics_1m WHERE bucket_start < $1 - interval '7 days'`, now.UTC())
	if err != nil {
		return err
	}
	if _, err := m.pool.Exec(ctx, `DELETE FROM monitor_latency_1m WHERE bucket_start < $1 - interval '7 days'`, now.UTC()); err != nil {
		return err
	}
	if _, err := m.pool.Exec(ctx, `DELETE FROM monitor_metrics_1h WHERE bucket_start < $1 - interval '180 days'`, now.UTC()); err != nil {
		return err
	}
	_, err = m.pool.Exec(ctx, `DELETE FROM monitor_latency_1h WHERE bucket_start < $1 - interval '180 days'`, now.UTC())
	return err
}

func (m *monitorMetrics) run(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := m.flush(flushCtx); err != nil && m.log != nil {
				m.log.Error("monitor metrics flush failed", "err", err)
			}
			cancel()
			return
		case <-ticker.C:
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
