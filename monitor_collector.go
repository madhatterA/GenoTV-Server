package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"runtime"
	"runtime/debug"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

type slowRequestEntry struct {
	Timestamp  time.Time `json:"timestamp"`
	Method     string    `json:"method"`
	Path       string    `json:"path"`
	RouteGroup string    `json:"route_group"`
	Status     int       `json:"status"`
	LatencyMS  int64     `json:"latency_ms"`
}

type routeGroupLiveStat struct {
	Group         string  `json:"group"`
	Requests      int64   `json:"requests"`
	ResponseBytes int64   `json:"response_bytes"`
	Status2xx     int64   `json:"status_2xx"`
	Status3xx     int64   `json:"status_3xx"`
	Status4xx     int64   `json:"status_4xx"`
	Status5xx     int64   `json:"status_5xx"`
	P50MS         float64 `json:"p50_ms"`
	P95MS         float64 `json:"p95_ms"`
	P99MS         float64 `json:"p99_ms"`
}

type httpTickStats struct {
	RPS1s         float64              `json:"rps_1s"`
	RPS1mAvg      float64              `json:"rps_1m_avg"`
	RPS24hPeak    float64              `json:"rps_24h_peak"`
	Requests1s    int64                `json:"requests_1s"`
	Bytes1s       int64                `json:"bytes_1s"`
	Status2xx1s   int64                `json:"status_2xx_1s"`
	Status3xx1s   int64                `json:"status_3xx_1s"`
	Status4xx1s   int64                `json:"status_4xx_1s"`
	Status5xx1s   int64                `json:"status_5xx_1s"`
	Status4291s   int64                `json:"status_429_1s"`
	Requests1m    int64                `json:"requests_1m"`
	Bytes1m       int64                `json:"bytes_1m"`
	Status2xx1m   int64                `json:"status_2xx_1m"`
	Status3xx1m   int64                `json:"status_3xx_1m"`
	Status4xx1m   int64                `json:"status_4xx_1m"`
	Status5xx1m   int64                `json:"status_5xx_1m"`
	Status4291m   int64                `json:"status_429_1m"`
	ErrorRatePct  float64              `json:"error_rate_pct"`
	LatencyP50MS  float64              `json:"latency_p50_ms"`
	LatencyP95MS  float64              `json:"latency_p95_ms"`
	LatencyP99MS  float64              `json:"latency_p99_ms"`
	SlowCount     int                  `json:"slow_count"`
	RouteGroups1m []routeGroupLiveStat `json:"route_groups_1m"`
}

type searchTickStats struct {
	HotQueries1s      int64   `json:"hot_queries_1s"`
	ColdQueries1s     int64   `json:"cold_queries_1s"`
	IDShortcut1s      int64   `json:"id_shortcut_1s"`
	ZeroResult1s      int64   `json:"zero_result_1s"`
	HotQueries1m      int64   `json:"hot_queries_1m"`
	ColdQueries1m     int64   `json:"cold_queries_1m"`
	IDShortcut1m      int64   `json:"id_shortcut_1m"`
	ZeroResult1m      int64   `json:"zero_result_1m"`
	HotHitRatePct     float64 `json:"hot_hit_rate_pct"`
	ZeroResultRatePct float64 `json:"zero_result_rate_pct"`
	HotIndexDocs      int64   `json:"hot_index_docs"`
	ColdCatalogDocs   int64   `json:"cold_catalog_docs"`
	PromotionPending  int64   `json:"promotion_pending"`
	ClicksToday       int64   `json:"clicks_today"`
}

type networkTickStats struct {
	Interface          string `json:"interface"`
	RxBPS              int64  `json:"rx_bps"`
	TxBPS              int64  `json:"tx_bps"`
	ActiveSSEStreams   int64  `json:"active_sse_streams"`
	TodayRxBytes       int64  `json:"today_rx_bytes"`
	TodayTxBytes       int64  `json:"today_tx_bytes"`
	TodayHTTPRespBytes int64  `json:"today_http_resp_bytes"`
	WeekRxBytes        int64  `json:"week_rx_bytes"`
	WeekTxBytes        int64  `json:"week_tx_bytes"`
	WeekHTTPRespBytes  int64  `json:"week_http_resp_bytes"`
	MonthRxBytes       int64  `json:"month_rx_bytes"`
	MonthTxBytes       int64  `json:"month_tx_bytes"`
	MonthHTTPRespBytes int64  `json:"month_http_resp_bytes"`
}

type runtimeTickStats struct {
	HeapAllocMB    float64 `json:"heap_alloc_mb"`
	HeapSysMB      float64 `json:"heap_sys_mb"`
	Goroutines     int     `json:"goroutines"`
	GCPauseP99MS   float64 `json:"gc_pause_p99_ms"`
	GCCyclesPerMin float64 `json:"gc_cycles_per_min"`
	GCTotalCycles  uint32  `json:"gc_total_cycles"`
	ProcessUptimeS int64   `json:"process_uptime_sec"`
}

type pgHealthStats struct {
	Status             string  `json:"status"`
	PoolAcquired       int32   `json:"pool_acquired"`
	PoolIdle           int32   `json:"pool_idle"`
	PoolTotal          int32   `json:"pool_total"`
	PoolMax            int32   `json:"pool_max"`
	ActiveConns        int     `json:"active_conns"`
	IdleConns          int     `json:"idle_conns"`
	WaitingConns       int     `json:"waiting_conns"`
	LongestQuerySec    float64 `json:"longest_query_sec"`
	CacheHitRatioPct   float64 `json:"cache_hit_ratio_pct"`
	DatabaseSizeBytes  int64   `json:"database_size_bytes"`
	MetricsTablesBytes int64   `json:"metrics_tables_bytes"`
	CatalogTableBytes  int64   `json:"catalog_table_bytes"`
	DeadTuples         int64   `json:"dead_tuples"`
}

type meiliIndexStat struct {
	Documents  int64 `json:"documents"`
	IsIndexing bool  `json:"is_indexing"`
}

type meiliHealthStats struct {
	Enabled          bool                      `json:"enabled"`
	Status           string                    `json:"status"`
	DatabaseSize     int64                     `json:"database_size_bytes"`
	UsedDatabaseSize int64                     `json:"used_database_size_bytes"`
	FragmentationPct float64                   `json:"fragmentation_pct"`
	PendingTasks     int64                     `json:"pending_tasks"`
	Indexes          map[string]meiliIndexStat `json:"indexes,omitempty"`
}

type queueStatusCount struct {
	Queue  string `json:"queue"`
	Status string `json:"status"`
	Count  int64  `json:"count"`
}

type omdbBacklogRow struct {
	Provider string `json:"provider"`
	Status   string `json:"status"`
	Priority int    `json:"priority"`
	Count    int64  `json:"count"`
}

type providerHealthStats struct {
	OMDbLiveUsed         int                `json:"omdb_live_used"`
	OMDbBackfillUsed     int                `json:"omdb_backfill_used"`
	OMDbDailyLimit       int                `json:"omdb_daily_limit"`
	OMDbBackfillCap      int                `json:"omdb_backfill_cap"`
	OMDbSafetyBuffer     int                `json:"omdb_safety_buffer"`
	OMDbLiveFloor        int                `json:"omdb_live_floor"`
	OMDbRemainingUsable  int                `json:"omdb_remaining_usable"`
	OMDbSpilloverActive  bool               `json:"omdb_spillover_active"`
	OMDbCircuitOpen      bool               `json:"omdb_circuit_open"`
	OMDbCircuitUntil     *time.Time         `json:"omdb_circuit_open_until,omitempty"`
	OMDbNegativeCache    int64              `json:"omdb_negative_cache"`
	OMDbTotalCalls       int64              `json:"omdb_total_calls"`
	OMDbTotalErrors      int64              `json:"omdb_total_errors"`
	OMDbTotalRateLimited int64              `json:"omdb_total_rate_limited"`
	OMDbBacklog          []omdbBacklogRow   `json:"omdb_backlog"`
	TMDBTotalCalls       int64              `json:"tmdb_total_calls"`
	TMDBLiveCalls        int64              `json:"tmdb_live_calls"`
	TMDBBackgroundCalls  int64              `json:"tmdb_background_calls"`
	TMDBTotalErrors      int64              `json:"tmdb_total_errors"`
	TMDBTotal429         int64              `json:"tmdb_total_429"`
	TMDBAuthBlocked      bool               `json:"tmdb_auth_blocked"`
	TMDBAuthStatusCode   *int               `json:"tmdb_auth_status_code,omitempty"`
	TMDBCooldownActive   bool               `json:"tmdb_cooldown_active"`
	TMDBCooldownUntil    *time.Time         `json:"tmdb_cooldown_until,omitempty"`
	TMDBQueues           []queueStatusCount `json:"tmdb_queues"`
}

type usageRollupBase struct {
	TodayRx       int64
	TodayTx       int64
	TodayHTTPByte int64
	WeekRx        int64
	WeekTx        int64
	WeekHTTPByte  int64
	MonthRx       int64
	MonthTx       int64
	MonthHTTPByte int64
}

type serviceHealthSnapshot struct {
	ProbedAt        time.Time
	PG              pgHealthStats
	Meili           meiliHealthStats
	Providers       providerHealthStats
	HotIndexDocs    int64
	ColdCatalogDocs int64
	PromotionPend   int64
	ClicksToday     int64
	Usage           usageRollupBase
}

type liveTick struct {
	Timestamp     time.Time           `json:"timestamp"`
	Host          hostSample          `json:"host"`
	DiskBufferLow bool                `json:"disk_buffer_low"`
	Network       networkTickStats    `json:"network"`
	HTTP          httpTickStats       `json:"http"`
	Search        searchTickStats     `json:"search"`
	Runtime       runtimeTickStats    `json:"runtime"`
	Postgres      pgHealthStats       `json:"postgres"`
	Meilisearch   meiliHealthStats    `json:"meilisearch"`
	Providers     providerHealthStats `json:"providers"`
	CaptureActive bool                `json:"metrics_capture_enabled"`
	routeBuckets  map[string]routeStatDelta
	latBuckets    [len(latencyBoundsMs) + 1]int64
}

func (m *monitorMetrics) recordLiveHTTP(at time.Time, method, path, group string, status int, bytes int64, elapsed time.Duration) {
	if group == "" {
		group = "other"
	}
	ms := max(elapsed.Milliseconds(), 0)
	idx := latencyBucketIndex(ms)

	m.secMu.Lock()
	m.secReq++
	m.secBytes += bytes
	m.secLat[idx]++
	switch status / 100 {
	case 2:
		m.sec2xx++
	case 3:
		m.sec3xx++
	case 4:
		m.sec4xx++
	case 5:
		m.sec5xx++
	}
	if status == http.StatusTooManyRequests {
		m.sec429++
	}
	rs := m.secRoutes[group]
	rs.requests++
	rs.bytes += bytes
	rs.latencySumMs += ms
	if ms > rs.latencyMax {
		rs.latencyMax = ms
	}
	rs.latencyCounts[idx]++
	switch status / 100 {
	case 2:
		rs.s2xx++
	case 3:
		rs.s3xx++
	case 4:
		rs.s4xx++
	case 5:
		rs.s5xx++
	}
	m.secRoutes[group] = rs
	m.secMu.Unlock()

	if ms >= 300 {
		m.slowMu.Lock()
		if len(m.slowRequests) >= 50 {
			copy(m.slowRequests, m.slowRequests[1:])
			m.slowRequests[len(m.slowRequests)-1] = slowRequestEntry{
				Timestamp:  at.UTC(),
				Method:     method,
				Path:       path,
				RouteGroup: group,
				Status:     status,
				LatencyMS:  ms,
			}
		} else {
			m.slowRequests = append(m.slowRequests, slowRequestEntry{
				Timestamp:  at.UTC(),
				Method:     method,
				Path:       path,
				RouteGroup: group,
				Status:     status,
				LatencyMS:  ms,
			})
		}
		m.slowMu.Unlock()
	}
}

func (m *monitorMetrics) recordSearch(tier string, zeroResults bool) {
	m.secMu.Lock()
	switch tier {
	case "hot":
		m.secHot++
	case "cold":
		m.secCold++
	case "id_shortcut":
		m.secID++
	}
	if zeroResults {
		m.secZero++
	}
	m.secMu.Unlock()
}

func (m *monitorMetrics) collectSecond(now time.Time) {
	host, rxDelta, txDelta := m.host.sample(now)

	m.secMu.Lock()
	req1s := m.secReq
	bytes1s := m.secBytes
	s2xx := m.sec2xx
	s3xx := m.sec3xx
	s4xx := m.sec4xx
	s5xx := m.sec5xx
	s429 := m.sec429
	lat1s := m.secLat
	hot1s := m.secHot
	cold1s := m.secCold
	id1s := m.secID
	zero1s := m.secZero
	routes1s := m.secRoutes

	m.secReq = 0
	m.secBytes = 0
	m.sec2xx = 0
	m.sec3xx = 0
	m.sec4xx = 0
	m.sec5xx = 0
	m.sec429 = 0
	m.secLat = [len(latencyBoundsMs) + 1]int64{}
	m.secHot = 0
	m.secCold = 0
	m.secID = 0
	m.secZero = 0
	m.secRoutes = make(map[string]routeStatDelta)
	m.secMu.Unlock()

	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	gcPauseP99 := computeGCPauseP99(&memStats)
	gcCyclesPerMin := 0.0
	if !m.lastGCTime.IsZero() && now.After(m.lastGCTime) && memStats.NumGC >= m.lastGCCycles {
		mins := now.Sub(m.lastGCTime).Minutes()
		if mins > 0 {
			gcCyclesPerMin = float64(memStats.NumGC-m.lastGCCycles) / mins
		}
	}
	if m.lastGCTime.IsZero() || now.Sub(m.lastGCTime) >= time.Minute {
		m.lastGCCycles = memStats.NumGC
		m.lastGCTime = now
	}
	rtStats := runtimeTickStats{
		HeapAllocMB:    round2(float64(memStats.HeapAlloc) / (1024 * 1024)),
		HeapSysMB:      round2(float64(memStats.HeapSys) / (1024 * 1024)),
		Goroutines:     runtime.NumGoroutine(),
		GCPauseP99MS:   round2(gcPauseP99),
		GCCyclesPerMin: round2(gcCyclesPerMin),
		GCTotalCycles:  memStats.NumGC,
		ProcessUptimeS: int64(now.Sub(m.startedAt).Seconds()),
	}

	var tmdbDelta, omdbDelta int64
	var tmdbTotal, tmdbLive, tmdbBg, tmdbErrs, tmdb429 int64
	if m.tmdb != nil {
		tmdbTotal = m.tmdb.totalCalls.Load()
		tmdbLive = m.tmdb.totalLiveCalls.Load()
		tmdbBg = m.tmdb.totalBgCalls.Load()
		tmdbErrs = m.tmdb.totalErrs.Load()
		tmdb429 = m.tmdb.totalFour29.Load()
		if tmdbTotal >= m.lastTMDBCalls {
			tmdbDelta = tmdbTotal - m.lastTMDBCalls
		}
		m.lastTMDBCalls = tmdbTotal
	}
	var omdbTotal, omdbErrs, omdbLimited int64
	if m.omdb != nil {
		omdbTotal = m.omdb.totalCalls.Load()
		omdbErrs = m.omdb.totalErrs.Load()
		omdbLimited = m.omdb.totalRateLimited.Load()
		if omdbTotal >= m.lastOMDBCalls {
			omdbDelta = omdbTotal - m.lastOMDBCalls
		}
		m.lastOMDBCalls = omdbTotal
	}

	m.liveMu.Lock()
	svc := m.serviceState
	if m.pool != nil {
		st := m.pool.Stat()
		svc.PG.PoolAcquired = st.AcquiredConns()
		svc.PG.PoolIdle = st.IdleConns()
		svc.PG.PoolTotal = st.TotalConns()
		svc.PG.PoolMax = st.MaxConns()
		svc.PG.Status = "ok"
	} else if svc.PG.Status == "" {
		svc.PG.Status = "disabled"
	}
	m.liveMu.Unlock()

	if m.persist {
		minute := now.UTC().Truncate(time.Minute)
		m.sysMu.Lock()
		acc := m.sysPending[minute]
		if acc == nil {
			acc = &systemMinuteAccum{}
			m.sysPending[minute] = acc
		}
		acc.cpuSum += host.CPUPct
		acc.cpuSamples++
		acc.load1mLast = host.Load1m
		acc.ramUsedLast = host.RAMUsedMB
		acc.ramTotLast = host.RAMTotalMB
		acc.swapUsed = host.SwapUsedMB
		acc.diskUsedGB = host.DiskUsedGB
		acc.diskTotalGB = host.DiskTotalGB
		acc.netRxBytes += int64(rxDelta)
		acc.netTxBytes += int64(txDelta)
		acc.hotQueries += hot1s
		acc.coldQueries += cold1s
		acc.zeroQueries += zero1s
		acc.pgActive = svc.PG.ActiveConns
		acc.goroutines = rtStats.Goroutines
		acc.goHeapMB = rtStats.HeapAllocMB
		acc.tmdbCalls += tmdbDelta
		acc.omdbCalls += omdbDelta
		m.sysMu.Unlock()
	}

	unflushedRx, unflushedTx, unflushedHTTP := m.unflushedTodayDeltas(now)

	m.liveMu.Lock()
	if m.peak24hAt.IsZero() || now.Sub(m.peak24hAt) >= 24*time.Hour || float64(req1s) > m.peak24hRPS {
		if float64(req1s) >= m.peak24hRPS || now.Sub(m.peak24hAt) >= 24*time.Hour {
			m.peak24hRPS = float64(req1s)
			m.peak24hAt = now
		}
	}
	peakRPS := m.peak24hRPS

	var req1m, bytes1m, s2xx1m, s3xx1m, s4xx1m, s5xx1m, s4291m int64
	var hot1m, cold1m, id1m, zero1m int64
	var lat1m [len(latencyBoundsMs) + 1]int64
	routeAgg := make(map[string]routeStatDelta)

	windowStart := len(m.ring) - 59
	if windowStart < 0 {
		windowStart = 0
	}
	for _, prev := range m.ring[windowStart:] {
		req1m += prev.HTTP.Requests1s
		bytes1m += prev.HTTP.Bytes1s
		s2xx1m += prev.HTTP.Status2xx1s
		s3xx1m += prev.HTTP.Status3xx1s
		s4xx1m += prev.HTTP.Status4xx1s
		s5xx1m += prev.HTTP.Status5xx1s
		s4291m += prev.HTTP.Status4291s
		hot1m += prev.Search.HotQueries1s
		cold1m += prev.Search.ColdQueries1s
		id1m += prev.Search.IDShortcut1s
		zero1m += prev.Search.ZeroResult1s
		for i, c := range prev.latBuckets {
			lat1m[i] += c
		}
		for g, rs := range prev.routeBuckets {
			cur := routeAgg[g]
			cur.requests += rs.requests
			cur.bytes += rs.bytes
			cur.s2xx += rs.s2xx
			cur.s3xx += rs.s3xx
			cur.s4xx += rs.s4xx
			cur.s5xx += rs.s5xx
			for i, c := range rs.latencyCounts {
				cur.latencyCounts[i] += c
			}
			routeAgg[g] = cur
		}
	}
	req1m += req1s
	bytes1m += bytes1s
	s2xx1m += s2xx
	s3xx1m += s3xx
	s4xx1m += s4xx
	s5xx1m += s5xx
	s4291m += s429
	hot1m += hot1s
	cold1m += cold1s
	id1m += id1s
	zero1m += zero1s
	for i, c := range lat1s {
		lat1m[i] += c
	}
	for g, rs := range routes1s {
		cur := routeAgg[g]
		cur.requests += rs.requests
		cur.bytes += rs.bytes
		cur.s2xx += rs.s2xx
		cur.s3xx += rs.s3xx
		cur.s4xx += rs.s4xx
		cur.s5xx += rs.s5xx
		for i, c := range rs.latencyCounts {
			cur.latencyCounts[i] += c
		}
		routeAgg[g] = cur
	}
	windowSecs := float64(min(len(m.ring)+1, 60))
	if windowSecs < 1 {
		windowSecs = 1
	}

	routeList := make([]routeGroupLiveStat, 0, len(routeAgg))
	for g, rs := range routeAgg {
		routeList = append(routeList, routeGroupLiveStat{
			Group:         g,
			Requests:      rs.requests,
			ResponseBytes: rs.bytes,
			Status2xx:     rs.s2xx,
			Status3xx:     rs.s3xx,
			Status4xx:     rs.s4xx,
			Status5xx:     rs.s5xx,
			P50MS:         round2(histogramPercentile(rs.latencyCounts, 0.50)),
			P95MS:         round2(histogramPercentile(rs.latencyCounts, 0.95)),
			P99MS:         round2(histogramPercentile(rs.latencyCounts, 0.99)),
		})
	}
	sort.Slice(routeList, func(i, j int) bool { return routeList[i].Group < routeList[j].Group })

	errRate := 0.0
	if req1m > 0 {
		errRate = round2(float64(s5xx1m) * 100 / float64(req1m))
	}
	hotRate := 0.0
	if hot1m+cold1m > 0 {
		hotRate = round2(float64(hot1m) * 100 / float64(hot1m+cold1m))
	}
	zeroRate := 0.0
	if hot1m+cold1m+id1m > 0 {
		zeroRate = round2(float64(zero1m) * 100 / float64(hot1m+cold1m+id1m))
	}

	m.slowMu.Lock()
	slowCount := len(m.slowRequests)
	m.slowMu.Unlock()

	prov := svc.Providers
	prov.OMDbTotalCalls = omdbTotal
	prov.OMDbTotalErrors = omdbErrs
	prov.OMDbTotalRateLimited = omdbLimited
	prov.TMDBTotalCalls = tmdbTotal
	prov.TMDBLiveCalls = tmdbLive
	prov.TMDBBackgroundCalls = tmdbBg
	prov.TMDBTotalErrors = tmdbErrs
	prov.TMDBTotal429 = tmdb429
	if m.tmdb != nil && m.tmdb.authBlocked.Load() {
		prov.TMDBAuthBlocked = true
	}
	if m.tmdb != nil {
		if untilNano := m.tmdb.cooldownUntil.Load(); untilNano > now.UnixNano() {
			until := time.Unix(0, untilNano).UTC()
			prov.TMDBCooldownActive = true
			prov.TMDBCooldownUntil = &until
		}
	}
	if prov.OMDbDailyLimit == 0 {
		prov.OMDbDailyLimit = omdbDailyLimitDefault
		prov.OMDbBackfillCap = omdbBackfillDefault
		if m.omdb != nil {
			prov.OMDbDailyLimit = m.omdb.dailyLimit
			prov.OMDbBackfillCap = m.omdb.backfillCap
		}
		prov.OMDbSafetyBuffer = omdbSafetyBuffer
		prov.OMDbLiveFloor = omdbLiveFloor
		prov.OMDbRemainingUsable = max(prov.OMDbDailyLimit-prov.OMDbSafetyBuffer-prov.OMDbLiveUsed-prov.OMDbBackfillUsed, 0)
	}
	utcNow := now.UTC()
	prov.OMDbSpilloverActive = utcNow.Hour() >= 22 && (utcNow.Hour() < 23 || utcNow.Minute() < 45)

	tick := liveTick{
		Timestamp:     utcNow,
		Host:          host,
		DiskBufferLow: host.DiskTotalGB > 0 && host.DiskFreeGB < 15.0,
		Network: networkTickStats{
			Interface:          host.NetInterface,
			RxBPS:              int64(rxDelta),
			TxBPS:              int64(txDelta),
			ActiveSSEStreams:   m.activeStreams.Load(),
			TodayRxBytes:       svc.Usage.TodayRx + unflushedRx,
			TodayTxBytes:       svc.Usage.TodayTx + unflushedTx,
			TodayHTTPRespBytes: svc.Usage.TodayHTTPByte + unflushedHTTP,
			WeekRxBytes:        svc.Usage.WeekRx + unflushedRx,
			WeekTxBytes:        svc.Usage.WeekTx + unflushedTx,
			WeekHTTPRespBytes:  svc.Usage.WeekHTTPByte + unflushedHTTP,
			MonthRxBytes:       svc.Usage.MonthRx + unflushedRx,
			MonthTxBytes:       svc.Usage.MonthTx + unflushedTx,
			MonthHTTPRespBytes: svc.Usage.MonthHTTPByte + unflushedHTTP,
		},
		HTTP: httpTickStats{
			RPS1s:         float64(req1s),
			RPS1mAvg:      round2(float64(req1m) / windowSecs),
			RPS24hPeak:    peakRPS,
			Requests1s:    req1s,
			Bytes1s:       bytes1s,
			Status2xx1s:   s2xx,
			Status3xx1s:   s3xx,
			Status4xx1s:   s4xx,
			Status5xx1s:   s5xx,
			Status4291s:   s429,
			Requests1m:    req1m,
			Bytes1m:       bytes1m,
			Status2xx1m:   s2xx1m,
			Status3xx1m:   s3xx1m,
			Status4xx1m:   s4xx1m,
			Status5xx1m:   s5xx1m,
			Status4291m:   s4291m,
			ErrorRatePct:  errRate,
			LatencyP50MS:  round2(histogramPercentile(lat1m, 0.50)),
			LatencyP95MS:  round2(histogramPercentile(lat1m, 0.95)),
			LatencyP99MS:  round2(histogramPercentile(lat1m, 0.99)),
			SlowCount:     slowCount,
			RouteGroups1m: routeList,
		},
		Search: searchTickStats{
			HotQueries1s:      hot1s,
			ColdQueries1s:     cold1s,
			IDShortcut1s:      id1s,
			ZeroResult1s:      zero1s,
			HotQueries1m:      hot1m,
			ColdQueries1m:     cold1m,
			IDShortcut1m:      id1m,
			ZeroResult1m:      zero1m,
			HotHitRatePct:     hotRate,
			ZeroResultRatePct: zeroRate,
			HotIndexDocs:      svc.HotIndexDocs,
			ColdCatalogDocs:   svc.ColdCatalogDocs,
			PromotionPending:  svc.PromotionPend,
			ClicksToday:       svc.ClicksToday,
		},
		Runtime:       rtStats,
		Postgres:      svc.PG,
		Meilisearch:   svc.Meili,
		Providers:     prov,
		CaptureActive: m.persist,
		routeBuckets:  routes1s,
		latBuckets:    lat1s,
	}

	if len(m.ring) >= m.ringCap {
		copy(m.ring, m.ring[1:])
		m.ring[len(m.ring)-1] = tick
	} else {
		m.ring = append(m.ring, tick)
	}
	m.liveMu.Unlock()

	m.broadcastTick(tick)
}

func (m *monitorMetrics) unflushedTodayDeltas(now time.Time) (rx, tx, httpBytes int64) {
	today := now.UTC().Truncate(24 * time.Hour)
	m.sysMu.Lock()
	for minute, acc := range m.sysPending {
		if minute.UTC().Truncate(24 * time.Hour).Equal(today) {
			rx += acc.netRxBytes
			tx += acc.netTxBytes
		}
	}
	m.sysMu.Unlock()

	m.mu.Lock()
	for key, totals := range m.pending {
		if key.minute.UTC().Truncate(24 * time.Hour).Equal(today) {
			httpBytes += totals.responseBytes
		}
	}
	m.mu.Unlock()
	return rx, tx, httpBytes
}

func (m *monitorMetrics) probeServices(ctx context.Context) {
	probeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	var snap serviceHealthSnapshot
	snap.ProbedAt = time.Now().UTC()
	snap.PG = m.probePostgres(probeCtx)
	snap.Meili = m.probeMeili(probeCtx)
	snap.Providers = m.probeProviders(probeCtx)
	snap.HotIndexDocs, snap.ColdCatalogDocs, snap.PromotionPend, snap.ClicksToday = m.probeSearchCatalog(probeCtx)
	snap.Usage = m.probeUsageBase(probeCtx)

	m.liveMu.Lock()
	m.serviceState = snap
	m.liveMu.Unlock()
}

func (m *monitorMetrics) probePostgres(ctx context.Context) pgHealthStats {
	var pg pgHealthStats
	if m.pool == nil {
		pg.Status = "disabled"
		return pg
	}
	st := m.pool.Stat()
	pg.PoolAcquired = st.AcquiredConns()
	pg.PoolIdle = st.IdleConns()
	pg.PoolTotal = st.TotalConns()
	pg.PoolMax = st.MaxConns()
	if err := m.pool.Ping(ctx); err != nil {
		pg.Status = "down"
		return pg
	}
	pg.Status = "ok"

	_ = m.pool.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE state='active')::integer,
		count(*) FILTER (WHERE state='idle')::integer,
		count(*) FILTER (WHERE wait_event_type IS NOT NULL AND state='active')::integer,
		coalesce(extract(epoch from max(now()-query_start)) FILTER (WHERE state='active' AND query_start IS NOT NULL), 0)::double precision
		FROM pg_stat_activity WHERE datname=current_database()`).
		Scan(&pg.ActiveConns, &pg.IdleConns, &pg.WaitingConns, &pg.LongestQuerySec)

	var hitRatio float64
	_ = m.pool.QueryRow(ctx, `SELECT CASE WHEN (blks_hit + blks_read) > 0
		THEN (blks_hit::double precision * 100.0) / (blks_hit + blks_read)
		ELSE 100.0 END
		FROM pg_stat_database WHERE datname=current_database()`).Scan(&hitRatio)
	pg.CacheHitRatioPct = round2(hitRatio)

	_ = m.pool.QueryRow(ctx, `SELECT pg_database_size(current_database())::bigint`).Scan(&pg.DatabaseSizeBytes)
	_ = m.pool.QueryRow(ctx, `SELECT coalesce(sum(n_dead_tup),0)::bigint FROM pg_stat_user_tables`).Scan(&pg.DeadTuples)
	_ = m.pool.QueryRow(ctx, `SELECT coalesce(sum(pg_total_relation_size(c)),0)::bigint FROM (
		SELECT to_regclass('monitor_metrics_1m') AS c UNION ALL
		SELECT to_regclass('monitor_latency_1m') UNION ALL
		SELECT to_regclass('monitor_metrics_1h') UNION ALL
		SELECT to_regclass('monitor_latency_1h') UNION ALL
		SELECT to_regclass('monitor_daily_usage') UNION ALL
		SELECT to_regclass('monitor_system_1m') UNION ALL
		SELECT to_regclass('monitor_system_1h') UNION ALL
		SELECT to_regclass('monitor_system_daily_usage') UNION ALL
		SELECT to_regclass('admin_sessions') UNION ALL
		SELECT to_regclass('admin_audit_log')
	) t WHERE c IS NOT NULL`).Scan(&pg.MetricsTablesBytes)
	_ = m.pool.QueryRow(ctx, `SELECT CASE WHEN to_regclass('public.media_search_catalog') IS NOT NULL
		THEN pg_total_relation_size('public.media_search_catalog')::bigint ELSE 0 END`).Scan(&pg.CatalogTableBytes)

	return pg
}

func (m *monitorMetrics) probeMeili(ctx context.Context) meiliHealthStats {
	if m.meili == nil || m.meili.baseURL == "" {
		return meiliHealthStats{Enabled: false, Status: "disabled"}
	}
	res := meiliHealthStats{
		Enabled: true,
		Status:  "unavailable",
		Indexes: make(map[string]meiliIndexStat),
	}
	client := m.meili.http
	if client == nil {
		client = &http.Client{Timeout: searchMeiliTimeout}
	}
	healthReq, err := http.NewRequestWithContext(ctx, http.MethodGet, m.meili.baseURL+"/health", nil)
	if err == nil {
		if healthResp, err := client.Do(healthReq); err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(healthResp.Body, 4096))
			healthResp.Body.Close()
			if healthResp.StatusCode == http.StatusOK {
				res.Status = "available"
			}
		}
	}
	statsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, m.meili.baseURL+"/stats", nil)
	if err == nil {
		if m.meili.apiKey != "" {
			statsReq.Header.Set("Authorization", "Bearer "+m.meili.apiKey)
		}
		if statsResp, err := client.Do(statsReq); err == nil {
			body, _ := io.ReadAll(io.LimitReader(statsResp.Body, 256*1024))
			statsResp.Body.Close()
			if statsResp.StatusCode == http.StatusOK {
				var parsed struct {
					DatabaseSize     int64 `json:"databaseSize"`
					UsedDatabaseSize int64 `json:"usedDatabaseSize"`
					Indexes          map[string]struct {
						NumberOfDocuments int64 `json:"numberOfDocuments"`
						IsIndexing        bool  `json:"isIndexing"`
					} `json:"indexes"`
				}
				if json.Unmarshal(body, &parsed) == nil {
					res.DatabaseSize = parsed.DatabaseSize
					res.UsedDatabaseSize = parsed.UsedDatabaseSize
					if parsed.DatabaseSize > 0 && parsed.DatabaseSize >= parsed.UsedDatabaseSize {
						res.FragmentationPct = round2(float64(parsed.DatabaseSize-parsed.UsedDatabaseSize) * 100 / float64(parsed.DatabaseSize))
					}
					for name, idx := range parsed.Indexes {
						res.Indexes[name] = meiliIndexStat{
							Documents:  idx.NumberOfDocuments,
							IsIndexing: idx.IsIndexing,
						}
					}
				}
			} else if (statsResp.StatusCode == http.StatusForbidden || statsResp.StatusCode == http.StatusUnauthorized) && res.Status == "available" {
				res.Status = "available_search_key_only"
			}
		}
	}
	tasksReq, err := http.NewRequestWithContext(ctx, http.MethodGet, m.meili.baseURL+"/tasks?statuses=enqueued,processing&limit=0", nil)
	if err == nil {
		if m.meili.apiKey != "" {
			tasksReq.Header.Set("Authorization", "Bearer "+m.meili.apiKey)
		}
		if tasksResp, err := client.Do(tasksReq); err == nil {
			body, _ := io.ReadAll(io.LimitReader(tasksResp.Body, 64*1024))
			tasksResp.Body.Close()
			if tasksResp.StatusCode == http.StatusOK {
				var parsed struct {
					Total int64 `json:"total"`
				}
				if json.Unmarshal(body, &parsed) == nil {
					res.PendingTasks = parsed.Total
				}
			}
		}
	}
	return res
}

func (m *monitorMetrics) probeProviders(ctx context.Context) providerHealthStats {
	p := providerHealthStats{
		OMDbDailyLimit:   omdbDailyLimitDefault,
		OMDbBackfillCap:  omdbBackfillDefault,
		OMDbSafetyBuffer: omdbSafetyBuffer,
		OMDbLiveFloor:    omdbLiveFloor,
		OMDbBacklog:      []omdbBacklogRow{},
		TMDBQueues:       []queueStatusCount{},
	}
	if m.omdb != nil {
		p.OMDbDailyLimit = m.omdb.dailyLimit
		p.OMDbBackfillCap = m.omdb.backfillCap
	}
	if m.pool == nil {
		p.OMDbRemainingUsable = max(p.OMDbDailyLimit-p.OMDbSafetyBuffer, 0)
		return p
	}
	err := m.pool.QueryRow(ctx, `SELECT live_used, backfill_used, circuit_open_until
		FROM api_quota_ledger WHERE provider='omdb' AND quota_date=(now() AT TIME ZONE 'UTC')::date`).
		Scan(&p.OMDbLiveUsed, &p.OMDbBackfillUsed, &p.OMDbCircuitUntil)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		_ = err
	}
	if p.OMDbCircuitUntil != nil && p.OMDbCircuitUntil.After(time.Now().UTC()) {
		p.OMDbCircuitOpen = true
	}
	p.OMDbRemainingUsable = max(p.OMDbDailyLimit-p.OMDbSafetyBuffer-p.OMDbLiveUsed-p.OMDbBackfillUsed, 0)
	_ = m.pool.QueryRow(ctx, `SELECT count(*)::bigint FROM upstream_negative_cache WHERE provider='omdb' AND expires_at > now()`).
		Scan(&p.OMDbNegativeCache)

	if rows, err := m.pool.Query(ctx, `SELECT provider, status, priority, count(*)::bigint
		FROM ingestion_queue GROUP BY provider, status, priority ORDER BY provider, status, priority`); err == nil {
		for rows.Next() {
			var row omdbBacklogRow
			if rows.Scan(&row.Provider, &row.Status, &row.Priority, &row.Count) == nil {
				p.OMDbBacklog = append(p.OMDbBacklog, row)
			}
		}
		rows.Close()
	}

	var authBlocked bool
	var authStatus *int
	if err := m.pool.QueryRow(ctx, `SELECT blocked, status_code FROM tmdb_provider_auth_status WHERE singleton=true`).
		Scan(&authBlocked, &authStatus); err == nil {
		p.TMDBAuthBlocked = authBlocked
		p.TMDBAuthStatusCode = authStatus
	}
	var cooldownUntil time.Time
	if err := m.pool.QueryRow(ctx, `SELECT cooldown_until FROM tmdb_provider_cooldown WHERE singleton=true`).
		Scan(&cooldownUntil); err == nil && cooldownUntil.After(time.Now().UTC()) {
		utc := cooldownUntil.UTC()
		p.TMDBCooldownActive = true
		p.TMDBCooldownUntil = &utc
	}

	if rows, err := m.pool.Query(ctx, `SELECT status, count(*)::bigint FROM tmdb_catalogue_queue GROUP BY status ORDER BY status`); err == nil {
		for rows.Next() {
			var qc queueStatusCount
			qc.Queue = "tmdb_catalogue_queue"
			if rows.Scan(&qc.Status, &qc.Count) == nil {
				p.TMDBQueues = append(p.TMDBQueues, qc)
			}
		}
		rows.Close()
	}
	for _, pair := range []struct{ name, table string }{
		{"authoritative_response_queue", "catalog.tmdb_authoritative_response_queue"},
		{"authoritative_fetch_queue", "catalog.tmdb_authoritative_fetch_queue"},
		{"identity_resolution_queue", "catalog.tmdb_identity_resolution_queue"},
	} {
		var exists bool
		if m.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, pair.table).Scan(&exists) == nil && exists {
			if rows, err := m.pool.Query(ctx, `SELECT status, count(*)::bigint FROM `+pair.table+` GROUP BY status ORDER BY status`); err == nil {
				for rows.Next() {
					var qc queueStatusCount
					qc.Queue = pair.name
					if rows.Scan(&qc.Status, &qc.Count) == nil {
						p.TMDBQueues = append(p.TMDBQueues, qc)
					}
				}
				rows.Close()
			}
		}
	}
	return p
}

func (m *monitorMetrics) probeSearchCatalog(ctx context.Context) (hotDocs, coldDocs, promotionPending, clicksToday int64) {
	if m.pool == nil {
		return 0, 0, 0, 0
	}
	var hasCatalog bool
	if m.pool.QueryRow(ctx, `SELECT to_regclass('public.media_search_catalog') IS NOT NULL`).Scan(&hasCatalog) == nil && hasCatalog {
		_ = m.pool.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE in_hot_index)::bigint,
			count(*)::bigint,
			count(*) FILTER (WHERE promotion_pending)::bigint
			FROM public.media_search_catalog`).Scan(&hotDocs, &coldDocs, &promotionPending)
	}
	var hasClicks bool
	if m.pool.QueryRow(ctx, `SELECT to_regclass('public.search_click_events') IS NOT NULL`).Scan(&hasClicks) == nil && hasClicks {
		_ = m.pool.QueryRow(ctx, `SELECT count(*)::bigint FROM public.search_click_events
			WHERE created_at >= ((now() AT TIME ZONE 'UTC')::date)::timestamptz`).Scan(&clicksToday)
	}
	return hotDocs, coldDocs, promotionPending, clicksToday
}

func (m *monitorMetrics) probeUsageBase(ctx context.Context) usageRollupBase {
	var base usageRollupBase
	if m.pool == nil {
		return base
	}
	_ = m.pool.QueryRow(ctx, `SELECT
		coalesce(sum(net_rx_bytes) FILTER (WHERE usage_date = (now() AT TIME ZONE 'UTC')::date),0)::bigint,
		coalesce(sum(net_tx_bytes) FILTER (WHERE usage_date = (now() AT TIME ZONE 'UTC')::date),0)::bigint,
		coalesce(sum(net_rx_bytes) FILTER (WHERE usage_date >= (now() AT TIME ZONE 'UTC')::date - 6),0)::bigint,
		coalesce(sum(net_tx_bytes) FILTER (WHERE usage_date >= (now() AT TIME ZONE 'UTC')::date - 6),0)::bigint,
		coalesce(sum(net_rx_bytes) FILTER (WHERE usage_date >= date_trunc('month', (now() AT TIME ZONE 'UTC')::date)::date),0)::bigint,
		coalesce(sum(net_tx_bytes) FILTER (WHERE usage_date >= date_trunc('month', (now() AT TIME ZONE 'UTC')::date)::date),0)::bigint
		FROM monitor_system_daily_usage`).
		Scan(&base.TodayRx, &base.TodayTx, &base.WeekRx, &base.WeekTx, &base.MonthRx, &base.MonthTx)

	_ = m.pool.QueryRow(ctx, `SELECT
		coalesce(sum(response_bytes) FILTER (WHERE usage_date = (now() AT TIME ZONE 'UTC')::date),0)::bigint,
		coalesce(sum(response_bytes) FILTER (WHERE usage_date >= (now() AT TIME ZONE 'UTC')::date - 6),0)::bigint,
		coalesce(sum(response_bytes) FILTER (WHERE usage_date >= date_trunc('month', (now() AT TIME ZONE 'UTC')::date)::date),0)::bigint
		FROM monitor_daily_usage`).
		Scan(&base.TodayHTTPByte, &base.WeekHTTPByte, &base.MonthHTTPByte)
	return base
}

func (m *monitorMetrics) subscribe(maxStreams int) (chan liveTick, []liveTick, bool) {
	ch := make(chan liveTick, 16)
	m.subMu.Lock()
	if maxStreams > 0 && len(m.subscribers) >= maxStreams {
		m.subMu.Unlock()
		return nil, nil, false
	}
	m.subscribers[ch] = struct{}{}
	count := int64(len(m.subscribers))
	m.subMu.Unlock()
	m.activeStreams.Store(count)

	m.liveMu.RLock()
	start := len(m.ring) - 300
	if start < 0 {
		start = 0
	}
	bootstrap := make([]liveTick, len(m.ring[start:]))
	copy(bootstrap, m.ring[start:])
	m.liveMu.RUnlock()

	return ch, bootstrap, true
}

func (m *monitorMetrics) unsubscribe(ch chan liveTick) {
	m.subMu.Lock()
	_, ok := m.subscribers[ch]
	if ok {
		delete(m.subscribers, ch)
	}
	count := int64(len(m.subscribers))
	m.subMu.Unlock()
	if ok {
		m.activeStreams.Store(count)
		close(ch)
	}
}

func (m *monitorMetrics) broadcastTick(tick liveTick) {
	m.subMu.Lock()
	for ch := range m.subscribers {
		select {
		case ch <- tick:
		default:
			// Drop slow client tick rather than blocking the 1-second collector.
		}
	}
	m.subMu.Unlock()
}

func (m *monitorMetrics) latestSnapshot(ctx context.Context) map[string]any {
	m.liveMu.RLock()
	n := len(m.ring)
	var latest liveTick
	if n > 0 {
		latest = m.ring[n-1]
	}
	m.liveMu.RUnlock()

	if n == 0 {
		m.probeServices(ctx)
		m.collectSecond(time.Now().UTC())
		m.liveMu.RLock()
		if len(m.ring) > 0 {
			latest = m.ring[len(m.ring)-1]
		}
		m.liveMu.RUnlock()
	}

	return map[string]any{
		"tick":                    latest,
		"metrics_capture_enabled": m.persist,
	}
}

type historyPoint struct {
	Timestamp         time.Time `json:"timestamp"`
	CPUPct            float64   `json:"cpu_pct"`
	CPUMaxPct         float64   `json:"cpu_max_pct,omitempty"`
	RAMUsedMB         int64     `json:"ram_used_mb"`
	RAMMaxMB          int64     `json:"ram_max_mb,omitempty"`
	NetRxBytes        int64     `json:"net_rx_bytes"`
	NetTxBytes        int64     `json:"net_tx_bytes"`
	HTTPRespBytes     int64     `json:"http_resp_bytes"`
	Requests          int64     `json:"requests"`
	Status4xx         int64     `json:"status_4xx"`
	Status5xx         int64     `json:"status_5xx"`
	RPS               float64   `json:"rps"`
	LatencyAvgMS      float64   `json:"latency_avg_ms"`
	LatencyP95MS      float64   `json:"latency_p95_ms"`
	HotQueries        int64     `json:"hot_queries"`
	ColdQueries       int64     `json:"cold_queries"`
	ZeroResultQueries int64     `json:"zero_result_queries"`
}

func (m *monitorMetrics) historyPayload(ctx context.Context, rng string) (map[string]any, error) {
	switch rng {
	case "", "15m":
		m.liveMu.RLock()
		points := make([]historyPoint, 0, len(m.ring))
		for _, t := range m.ring {
			points = append(points, historyPoint{
				Timestamp:         t.Timestamp,
				CPUPct:            round2(t.Host.CPUPct),
				RAMUsedMB:         t.Host.RAMUsedMB,
				NetRxBytes:        t.Network.RxBPS,
				NetTxBytes:        t.Network.TxBPS,
				HTTPRespBytes:     t.HTTP.Bytes1s,
				Requests:          t.HTTP.Requests1s,
				Status4xx:         t.HTTP.Status4xx1s,
				Status5xx:         t.HTTP.Status5xx1s,
				RPS:               t.HTTP.RPS1s,
				LatencyP95MS:      t.HTTP.LatencyP95MS,
				HotQueries:        t.Search.HotQueries1s,
				ColdQueries:       t.Search.ColdQueries1s,
				ZeroResultQueries: t.Search.ZeroResult1s,
			})
		}
		m.liveMu.RUnlock()
		return map[string]any{"range": "15m", "resolution": "1s", "points": points, "metrics_capture_enabled": m.persist}, nil
	case "1h", "24h", "7d":
		if m.pool == nil {
			return map[string]any{"range": rng, "resolution": "1m", "points": []historyPoint{}, "metrics_capture_enabled": m.persist}, nil
		}
		interval := "1 hour"
		if rng == "24h" {
			interval = "24 hours"
		} else if rng == "7d" {
			interval = "7 days"
		}
		points, err := m.queryHistoryMinutes(ctx, interval)
		if err != nil {
			return nil, err
		}
		return map[string]any{"range": rng, "resolution": "1m", "points": points, "metrics_capture_enabled": m.persist}, nil
	case "30d", "90d":
		if m.pool == nil {
			return map[string]any{"range": rng, "resolution": "1h", "points": []historyPoint{}, "metrics_capture_enabled": m.persist}, nil
		}
		interval := "30 days"
		if rng == "90d" {
			interval = "90 days"
		}
		points, err := m.queryHistoryHours(ctx, interval)
		if err != nil {
			return nil, err
		}
		return map[string]any{"range": rng, "resolution": "1h", "points": points, "metrics_capture_enabled": m.persist}, nil
	default:
		return nil, errors.New("invalid history range")
	}
}

func (m *monitorMetrics) queryHistoryMinutes(ctx context.Context, interval string) ([]historyPoint, error) {
	rows, err := m.pool.Query(ctx, `
		WITH http_1m AS (
			SELECT bucket_start,
			       coalesce(sum(request_count),0)::bigint AS reqs,
			       coalesce(sum(response_bytes),0)::bigint AS bytes,
			       coalesce(sum(status_4xx),0)::bigint AS s4xx,
			       coalesce(sum(status_5xx),0)::bigint AS s5xx,
			       coalesce(sum(latency_sum_ms),0)::bigint AS lat_sum
			FROM monitor_metrics_1m
			WHERE bucket_start >= now() - $1::interval
			GROUP BY bucket_start
		),
		all_ts AS (
			SELECT bucket_start FROM http_1m
			UNION
			SELECT bucket_start FROM monitor_system_1m WHERE bucket_start >= now() - $1::interval
		)
		SELECT a.bucket_start,
		       coalesce(s.cpu_pct,0)::double precision,
		       coalesce(s.ram_used_mb,0)::bigint,
		       coalesce(s.net_rx_bytes,0)::bigint,
		       coalesce(s.net_tx_bytes,0)::bigint,
		       coalesce(h.bytes,0)::bigint,
		       coalesce(h.reqs,0)::bigint,
		       coalesce(h.s4xx,0)::bigint,
		       coalesce(h.s5xx,0)::bigint,
		       CASE WHEN coalesce(h.reqs,0) > 0 THEN h.lat_sum::double precision / h.reqs ELSE 0 END,
		       coalesce(s.hot_queries,0)::bigint,
		       coalesce(s.cold_queries,0)::bigint,
		       coalesce(s.zero_result_queries,0)::bigint
		FROM all_ts a
		LEFT JOIN http_1m h ON h.bucket_start = a.bucket_start
		LEFT JOIN monitor_system_1m s ON s.bucket_start = a.bucket_start
		ORDER BY a.bucket_start ASC`, interval)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]historyPoint, 0)
	for rows.Next() {
		var p historyPoint
		if err := rows.Scan(&p.Timestamp, &p.CPUPct, &p.RAMUsedMB, &p.NetRxBytes, &p.NetTxBytes,
			&p.HTTPRespBytes, &p.Requests, &p.Status4xx, &p.Status5xx, &p.LatencyAvgMS,
			&p.HotQueries, &p.ColdQueries, &p.ZeroResultQueries); err != nil {
			return nil, err
		}
		p.CPUPct = round2(p.CPUPct)
		p.RPS = round2(float64(p.Requests) / 60.0)
		p.LatencyAvgMS = round2(p.LatencyAvgMS)
		points = append(points, p)
	}
	return points, rows.Err()
}

func (m *monitorMetrics) queryHistoryHours(ctx context.Context, interval string) ([]historyPoint, error) {
	rows, err := m.pool.Query(ctx, `
		WITH http_1h AS (
			SELECT bucket_start,
			       coalesce(sum(request_count),0)::bigint AS reqs,
			       coalesce(sum(response_bytes),0)::bigint AS bytes,
			       coalesce(sum(status_4xx),0)::bigint AS s4xx,
			       coalesce(sum(status_5xx),0)::bigint AS s5xx,
			       coalesce(sum(latency_sum_ms),0)::bigint AS lat_sum
			FROM monitor_metrics_1h
			WHERE bucket_start >= now() - $1::interval
			GROUP BY bucket_start
		),
		all_ts AS (
			SELECT bucket_start FROM http_1h
			UNION
			SELECT bucket_start FROM monitor_system_1h WHERE bucket_start >= now() - $1::interval
		)
		SELECT a.bucket_start,
		       coalesce(s.cpu_avg_pct,0)::double precision,
		       coalesce(s.cpu_max_pct,0)::double precision,
		       coalesce(s.ram_avg_mb,0)::bigint,
		       coalesce(s.ram_max_mb,0)::bigint,
		       coalesce(s.net_rx_bytes,0)::bigint,
		       coalesce(s.net_tx_bytes,0)::bigint,
		       coalesce(h.bytes,0)::bigint,
		       coalesce(h.reqs,0)::bigint,
		       coalesce(h.s4xx,0)::bigint,
		       coalesce(h.s5xx,0)::bigint,
		       CASE WHEN coalesce(h.reqs,0) > 0 THEN h.lat_sum::double precision / h.reqs ELSE 0 END,
		       coalesce(s.hot_queries,0)::bigint,
		       coalesce(s.cold_queries,0)::bigint,
		       coalesce(s.zero_result_queries,0)::bigint
		FROM all_ts a
		LEFT JOIN http_1h h ON h.bucket_start = a.bucket_start
		LEFT JOIN monitor_system_1h s ON s.bucket_start = a.bucket_start
		ORDER BY a.bucket_start ASC`, interval)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]historyPoint, 0)
	for rows.Next() {
		var p historyPoint
		if err := rows.Scan(&p.Timestamp, &p.CPUPct, &p.CPUMaxPct, &p.RAMUsedMB, &p.RAMMaxMB,
			&p.NetRxBytes, &p.NetTxBytes, &p.HTTPRespBytes, &p.Requests, &p.Status4xx, &p.Status5xx,
			&p.LatencyAvgMS, &p.HotQueries, &p.ColdQueries, &p.ZeroResultQueries); err != nil {
			return nil, err
		}
		p.CPUPct = round2(p.CPUPct)
		p.CPUMaxPct = round2(p.CPUMaxPct)
		p.RPS = round2(float64(p.Requests) / 3600.0)
		p.LatencyAvgMS = round2(p.LatencyAvgMS)
		points = append(points, p)
	}
	return points, rows.Err()
}

type dailyUsageRow struct {
	Date              string `json:"date"`
	NetRxBytes        int64  `json:"net_rx_bytes"`
	NetTxBytes        int64  `json:"net_tx_bytes"`
	HTTPRespBytes     int64  `json:"http_resp_bytes"`
	TotalRequests     int64  `json:"total_requests"`
	HotQueries        int64  `json:"hot_queries"`
	ColdQueries       int64  `json:"cold_queries"`
	ZeroResultQueries int64  `json:"zero_result_queries"`
	TMDBCalls         int64  `json:"tmdb_calls"`
	OMDbCalls         int64  `json:"omdb_calls"`
}

func (m *monitorMetrics) usagePayload(ctx context.Context, days int) (map[string]any, error) {
	if days < 1 {
		days = 30
	}
	if days > 365 {
		days = 365
	}
	rowsOut := []dailyUsageRow{}
	if m.pool != nil {
		rows, err := m.pool.Query(ctx, `
			WITH http_d AS (
				SELECT usage_date,
				       coalesce(sum(request_count),0)::bigint AS reqs,
				       coalesce(sum(response_bytes),0)::bigint AS bytes
				FROM monitor_daily_usage
				WHERE usage_date >= (now() AT TIME ZONE 'UTC')::date - ($1::integer - 1)
				GROUP BY usage_date
			),
			all_d AS (
				SELECT usage_date FROM http_d
				UNION
				SELECT usage_date FROM monitor_system_daily_usage
				WHERE usage_date >= (now() AT TIME ZONE 'UTC')::date - ($1::integer - 1)
			)
			SELECT to_char(a.usage_date, 'YYYY-MM-DD'),
			       coalesce(s.net_rx_bytes,0)::bigint,
			       coalesce(s.net_tx_bytes,0)::bigint,
			       coalesce(h.bytes,0)::bigint,
			       coalesce(h.reqs,0)::bigint,
			       coalesce(s.hot_queries,0)::bigint,
			       coalesce(s.cold_queries,0)::bigint,
			       coalesce(s.zero_result_queries,0)::bigint,
			       coalesce(s.tmdb_calls,0)::bigint,
			       coalesce(s.omdb_calls,0)::bigint
			FROM all_d a
			LEFT JOIN http_d h ON h.usage_date = a.usage_date
			LEFT JOIN monitor_system_daily_usage s ON s.usage_date = a.usage_date
			ORDER BY a.usage_date DESC`, days)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var r dailyUsageRow
			if err := rows.Scan(&r.Date, &r.NetRxBytes, &r.NetTxBytes, &r.HTTPRespBytes, &r.TotalRequests,
				&r.HotQueries, &r.ColdQueries, &r.ZeroResultQueries, &r.TMDBCalls, &r.OMDbCalls); err != nil {
				return nil, err
			}
			rowsOut = append(rowsOut, r)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	var sumRx, sumTx, sumHTTP, sumReqs, sumHot, sumCold, sumTMDB, sumOMDb int64
	for _, r := range rowsOut {
		sumRx += r.NetRxBytes
		sumTx += r.NetTxBytes
		sumHTTP += r.HTTPRespBytes
		sumReqs += r.TotalRequests
		sumHot += r.HotQueries
		sumCold += r.ColdQueries
		sumTMDB += r.TMDBCalls
		sumOMDb += r.OMDbCalls
	}
	return map[string]any{
		"days": days,
		"rows": rowsOut,
		"totals": map[string]any{
			"net_rx_bytes":    sumRx,
			"net_tx_bytes":    sumTx,
			"http_resp_bytes": sumHTTP,
			"total_requests":  sumReqs,
			"hot_queries":     sumHot,
			"cold_queries":    sumCold,
			"tmdb_calls":      sumTMDB,
			"omdb_calls":      sumOMDb,
		},
		"metrics_capture_enabled": m.persist,
	}, nil
}

type auditLogRow struct {
	ID        int64     `json:"id"`
	EventType string    `json:"event_type"`
	Username  string    `json:"username"`
	IPAddress string    `json:"ip_address"`
	UserAgent string    `json:"user_agent"`
	Detail    string    `json:"detail"`
	CreatedAt time.Time `json:"created_at"`
}

func (m *monitorMetrics) diagnosticsPayload(ctx context.Context) map[string]any {
	m.slowMu.Lock()
	slow := make([]slowRequestEntry, len(m.slowRequests))
	for i := range m.slowRequests {
		slow[i] = m.slowRequests[len(m.slowRequests)-1-i]
	}
	m.slowMu.Unlock()

	audits := []auditLogRow{}
	if m.pool != nil {
		if rows, err := m.pool.Query(ctx, `SELECT id, event_type, coalesce(username,''), host(ip_address), coalesce(user_agent,''), coalesce(detail,''), created_at
			FROM admin_audit_log ORDER BY created_at DESC, id DESC LIMIT 25`); err == nil {
			for rows.Next() {
				var a auditLogRow
				if rows.Scan(&a.ID, &a.EventType, &a.Username, &a.IPAddress, &a.UserAgent, &a.Detail, &a.CreatedAt) == nil {
					audits = append(audits, a)
				}
			}
			rows.Close()
		}
	}

	m.liveMu.RLock()
	svc := m.serviceState
	m.liveMu.RUnlock()

	return map[string]any{
		"slow_requests":  slow,
		"audit_log":      audits,
		"postgres":       svc.PG,
		"meilisearch":    svc.Meili,
		"providers":      svc.Providers,
		"probed_at":      svc.ProbedAt,
		"capture_active": m.persist,
	}
}

func histogramPercentile(counts [len(latencyBoundsMs) + 1]int64, q float64) float64 {
	var total int64
	for _, c := range counts {
		total += c
	}
	if total == 0 {
		return 0
	}
	target := q * float64(total)
	var cum int64
	prevBound := 0.0
	for i, c := range counts {
		if c == 0 {
			if i < len(latencyBoundsMs) {
				prevBound = float64(latencyBoundsMs[i])
			}
			continue
		}
		nextCum := cum + c
		if float64(nextCum) >= target {
			upper := float64(latencyBoundsMs[len(latencyBoundsMs)-1])
			if i < len(latencyBoundsMs) {
				upper = float64(latencyBoundsMs[i])
			}
			frac := (target - float64(cum)) / float64(c)
			if frac < 0 {
				frac = 0
			}
			if frac > 1 {
				frac = 1
			}
			return prevBound + frac*(upper-prevBound)
		}
		cum = nextCum
		if i < len(latencyBoundsMs) {
			prevBound = float64(latencyBoundsMs[i])
		}
	}
	return float64(latencyBoundsMs[len(latencyBoundsMs)-1])
}

func computeGCPauseP99(ms *runtime.MemStats) float64 {
	var gcStats debug.GCStats
	gcStats.PauseQuantiles = make([]time.Duration, 5)
	debug.ReadGCStats(&gcStats)
	if len(gcStats.PauseQuantiles) == 5 && gcStats.NumGC > 0 {
		return float64(gcStats.PauseQuantiles[4].Microseconds()) / 1000.0
	}
	if ms.NumGC == 0 {
		return 0
	}
	n := int(min(ms.NumGC, uint32(len(ms.PauseNs))))
	pauses := make([]uint64, n)
	copy(pauses, ms.PauseNs[:n])
	sort.Slice(pauses, func(i, j int) bool { return pauses[i] < pauses[j] })
	idx := int(math.Ceil(0.99*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	return float64(pauses[idx]) / 1000.0
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
