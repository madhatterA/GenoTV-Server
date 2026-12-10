package main

import (
	"net"
	"os"
	"runtime"
	"strings"
	"time"
)

type hostSample struct {
	CPUPct         float64 `json:"cpu_pct"`
	CPUUserPct     float64 `json:"cpu_user_pct"`
	CPUSystemPct   float64 `json:"cpu_system_pct"`
	CPUIOWaitPct   float64 `json:"cpu_iowait_pct"`
	CPUCores       int     `json:"cpu_cores"`
	Load1m         float64 `json:"load_1m"`
	Load5m         float64 `json:"load_5m"`
	Load15m        float64 `json:"load_15m"`
	RAMUsedMB      int64   `json:"ram_used_mb"`
	RAMAvailableMB int64   `json:"ram_available_mb"`
	RAMTotalMB     int64   `json:"ram_total_mb"`
	RAMPageCacheMB int64   `json:"ram_page_cache_mb"`
	SwapUsedMB     int64   `json:"swap_used_mb"`
	SwapTotalMB    int64   `json:"swap_total_mb"`
	ProcessRSSMB   float64 `json:"process_rss_mb"`
	DiskUsedGB     float64 `json:"disk_used_gb"`
	DiskFreeGB     float64 `json:"disk_free_gb"`
	DiskTotalGB    float64 `json:"disk_total_gb"`
	DiskUsedPct    float64 `json:"disk_used_pct"`
	DiskReadBytes  uint64  `json:"-"`
	DiskWriteBytes uint64  `json:"-"`
	DiskReadBPS    float64 `json:"disk_read_bps"`
	DiskWriteBPS   float64 `json:"disk_write_bps"`
	HostUptimeSec  int64   `json:"host_uptime_sec"`
	NetInterface   string  `json:"net_interface"`
	NetRxBytes     uint64  `json:"-"`
	NetTxBytes     uint64  `json:"-"`
	Net32BitWrap   bool    `json:"-"`
	Platform       string  `json:"platform"`
}

type hostCollector struct {
	netIface     string
	startedAt    time.Time
	hasPrev      bool
	prevSampleAt time.Time
	prevSample   hostSample
	osState      platformHostState
}

func newHostCollector() *hostCollector {
	return &hostCollector{
		netIface:  strings.TrimSpace(os.Getenv("METRICS_NET_INTERFACE")),
		startedAt: time.Now(),
	}
}

func (c *hostCollector) sample(now time.Time) (hostSample, uint64, uint64) {
	s := c.readPlatformSample(now)
	s.CPUCores = runtime.NumCPU()
	s.Platform = runtime.GOOS + "/" + runtime.GOARCH
	var rxDelta, txDelta uint64
	if c.hasPrev && s.NetInterface != "" && s.NetInterface == c.prevSample.NetInterface {
		rxDelta = counterDelta(s.NetRxBytes, c.prevSample.NetRxBytes, s.Net32BitWrap)
		txDelta = counterDelta(s.NetTxBytes, c.prevSample.NetTxBytes, s.Net32BitWrap)
		elapsed := now.Sub(c.prevSampleAt).Seconds()
		if elapsed > 0 {
			readDelta := counterDelta(s.DiskReadBytes, c.prevSample.DiskReadBytes, false)
			writeDelta := counterDelta(s.DiskWriteBytes, c.prevSample.DiskWriteBytes, false)
			s.DiskReadBPS = float64(readDelta) / elapsed
			s.DiskWriteBPS = float64(writeDelta) / elapsed
		}
	}
	c.prevSample = s
	c.prevSampleAt = now
	c.hasPrev = true
	return s, rxDelta, txDelta
}

func counterDelta(now, prev uint64, wrap32 bool) uint64 {
	if now >= prev {
		return now - prev
	}
	if wrap32 {
		wrapped := uint64(uint32(now) - uint32(prev))
		if wrapped < (1 << 30) {
			return wrapped
		}
	}
	return now
}

func isExcludedInterface(name string) bool {
	if name == "" || name == "lo" || name == "lo0" {
		return true
	}
	for _, prefix := range []string{"docker", "veth", "br-", "virbr", "utun", "awdl", "llw", "anpi", "ap", "bridge", "gif", "stf"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func pickPreferredInterface(candidates []string, preferred string) string {
	if preferred != "" && !strings.EqualFold(preferred, "auto") {
		for _, c := range candidates {
			if c == preferred {
				return c
			}
		}
	}
	ifaces, err := net.Interfaces()
	if err == nil {
		upSet := make(map[string]bool, len(ifaces))
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp != 0 && iface.Flags&net.FlagLoopback == 0 && !isExcludedInterface(iface.Name) {
				upSet[iface.Name] = true
			}
		}
		for _, c := range candidates {
			if upSet[c] {
				return c
			}
		}
	}
	for _, c := range candidates {
		if !isExcludedInterface(c) {
			return c
		}
	}
	if len(candidates) > 0 {
		return candidates[0]
	}
	return ""
}
