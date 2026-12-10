//go:build darwin

package main

import (
	"encoding/binary"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type platformHostState struct {
	hasPrevRusage bool
	prevProcCPU   time.Duration
	prevUserCPU   time.Duration
	prevSysCPU    time.Duration
	prevProcAt    time.Time
	lastSlowProbe time.Time
	lastDiskProbe time.Time
	ramTotalMB    int64
	ramUsedMB     int64
	ramAvailMB    int64
	ramCacheMB    int64
	swapUsedMB    int64
	swapTotalMB   int64
	diskUsedGB    float64
	diskFreeGB    float64
	diskTotalGB   float64
	diskUsedPct   float64
}

func (c *hostCollector) readPlatformSample(now time.Time) hostSample {
	var s hostSample
	c.readDarwinCPUAndRSS(now, &s)
	readDarwinLoadAndUptime(now, &s)
	c.readDarwinMem(now, &s)
	c.readDarwinDisk(now, &s)
	c.readDarwinNet(&s)
	return s
}

func sysctlBytes(name string, minLen int) ([]byte, bool) {
	raw, err := syscall.Sysctl(name)
	if err != nil || raw == "" {
		return nil, false
	}
	b := []byte(raw)
	if len(b) < minLen {
		padded := make([]byte, minLen)
		copy(padded, b)
		b = padded
	}
	return b, true
}

func (c *hostCollector) readDarwinCPUAndRSS(now time.Time, s *hostSample) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return
	}
	userCPU := time.Duration(ru.Utime.Sec)*time.Second + time.Duration(ru.Utime.Usec)*time.Microsecond
	sysCPU := time.Duration(ru.Stime.Sec)*time.Second + time.Duration(ru.Stime.Usec)*time.Microsecond
	procCPU := userCPU + sysCPU
	// On macOS, ru.Maxrss is in bytes.
	if ru.Maxrss > 0 {
		s.ProcessRSSMB = float64(ru.Maxrss) / (1024 * 1024)
	}
	if c.osState.hasPrevRusage {
		elapsed := now.Sub(c.osState.prevProcAt)
		if elapsed > 0 && procCPU >= c.osState.prevProcCPU {
			cores := float64(max(runtime.NumCPU(), 1))
			denom := elapsed.Seconds() * cores
			s.CPUPct = min((procCPU-c.osState.prevProcCPU).Seconds()/denom*100, 100)
			if userCPU >= c.osState.prevUserCPU {
				s.CPUUserPct = min((userCPU-c.osState.prevUserCPU).Seconds()/denom*100, 100)
			}
			if sysCPU >= c.osState.prevSysCPU {
				s.CPUSystemPct = min((sysCPU-c.osState.prevSysCPU).Seconds()/denom*100, 100)
			}
		}
	}
	c.osState.prevProcCPU = procCPU
	c.osState.prevUserCPU = userCPU
	c.osState.prevSysCPU = sysCPU
	c.osState.prevProcAt = now
	c.osState.hasPrevRusage = true
}

func readDarwinLoadAndUptime(now time.Time, s *hostSample) {
	if b, ok := sysctlBytes("vm.loadavg", 24); ok {
		l1 := binary.LittleEndian.Uint32(b[0:4])
		l5 := binary.LittleEndian.Uint32(b[4:8])
		l15 := binary.LittleEndian.Uint32(b[8:12])
		fscale := binary.LittleEndian.Uint64(b[16:24])
		if fscale > 0 {
			s.Load1m = float64(l1) / float64(fscale)
			s.Load5m = float64(l5) / float64(fscale)
			s.Load15m = float64(l15) / float64(fscale)
		}
	}
	if b, ok := sysctlBytes("kern.boottime", 16); ok {
		bootSec := int64(binary.LittleEndian.Uint64(b[0:8]))
		if bootSec > 0 && now.Unix() >= bootSec {
			s.HostUptimeSec = now.Unix() - bootSec
		}
	}
}

func (c *hostCollector) readDarwinMem(now time.Time, s *hostSample) {
	if c.osState.ramTotalMB == 0 {
		if b, ok := sysctlBytes("hw.memsize", 8); ok {
			c.osState.ramTotalMB = int64(binary.LittleEndian.Uint64(b[0:8]) / (1024 * 1024))
		}
	}
	if b, ok := sysctlBytes("vm.swapusage", 24); ok {
		c.osState.swapTotalMB = int64(binary.LittleEndian.Uint64(b[0:8]) / (1024 * 1024))
		c.osState.swapUsedMB = int64(binary.LittleEndian.Uint64(b[16:24]) / (1024 * 1024))
	}
	if c.osState.lastSlowProbe.IsZero() || now.Sub(c.osState.lastSlowProbe) >= 10*time.Second {
		c.osState.lastSlowProbe = now
		pageSize := int64(os.Getpagesize())
		if out, err := exec.Command("vm_stat").Output(); err == nil {
			pages := map[string]int64{}
			for _, line := range strings.Split(string(out), "\n") {
				if strings.Contains(line, "page size of") {
					fields := strings.Fields(line)
					for i, f := range fields {
						if f == "of" && i+1 < len(fields) {
							if ps, err := strconv.ParseInt(fields[i+1], 10, 64); err == nil && ps > 0 {
								pageSize = ps
							}
						}
					}
					continue
				}
				colon := strings.IndexByte(line, ':')
				if colon < 0 {
					continue
				}
				key := strings.TrimSpace(line[:colon])
				valStr := strings.TrimSuffix(strings.TrimSpace(line[colon+1:]), ".")
				if val, err := strconv.ParseInt(valStr, 10, 64); err == nil {
					pages[key] = val
				}
			}
			active := pages["Pages active"]
			wired := pages["Pages wired down"]
			compressed := pages["Pages occupied by compressor"]
			free := pages["Pages free"]
			inactive := pages["Pages inactive"]
			fileBacked := pages["File-backed pages"]
			usedMB := (active + wired + compressed) * pageSize / (1024 * 1024)
			availMB := (free + inactive) * pageSize / (1024 * 1024)
			cacheMB := fileBacked * pageSize / (1024 * 1024)
			if usedMB > 0 || availMB > 0 {
				c.osState.ramUsedMB = usedMB
				c.osState.ramAvailMB = availMB
				c.osState.ramCacheMB = cacheMB
			}
		}
	}
	s.RAMTotalMB = c.osState.ramTotalMB
	s.RAMUsedMB = c.osState.ramUsedMB
	s.RAMAvailableMB = c.osState.ramAvailMB
	s.RAMPageCacheMB = c.osState.ramCacheMB
	s.SwapTotalMB = c.osState.swapTotalMB
	s.SwapUsedMB = c.osState.swapUsedMB
}

func (c *hostCollector) readDarwinDisk(now time.Time, s *hostSample) {
	if c.osState.lastDiskProbe.IsZero() || now.Sub(c.osState.lastDiskProbe) >= 15*time.Second {
		c.osState.lastDiskProbe = now
		var st syscall.Statfs_t
		if err := syscall.Statfs("/", &st); err == nil {
			bsize := float64(st.Bsize)
			total := float64(st.Blocks) * bsize
			avail := float64(st.Bavail) * bsize
			free := float64(st.Bfree) * bsize
			used := total - free
			const gb = 1024 * 1024 * 1024
			c.osState.diskTotalGB = total / gb
			c.osState.diskFreeGB = avail / gb
			c.osState.diskUsedGB = used / gb
			if total > 0 {
				c.osState.diskUsedPct = (used / total) * 100
			}
		}
	}
	s.DiskTotalGB = c.osState.diskTotalGB
	s.DiskFreeGB = c.osState.diskFreeGB
	s.DiskUsedGB = c.osState.diskUsedGB
	s.DiskUsedPct = c.osState.diskUsedPct
}

func (c *hostCollector) readDarwinNet(s *hostSample) {
	rib, err := syscall.RouteRIB(0, syscall.NET_RT_IFLIST)
	if err != nil {
		return
	}
	msgs, err := syscall.ParseRoutingMessage(rib)
	if err != nil {
		return
	}
	type ifaceStats struct {
		rx, tx uint64
	}
	stats := make(map[string]ifaceStats)
	var names []string
	for _, msg := range msgs {
		ifm, ok := msg.(*syscall.InterfaceMessage)
		if !ok {
			continue
		}
		iface, err := net.InterfaceByIndex(int(ifm.Header.Index))
		if err != nil {
			continue
		}
		if _, exists := stats[iface.Name]; !exists {
			names = append(names, iface.Name)
		}
		stats[iface.Name] = ifaceStats{
			rx: uint64(ifm.Header.Data.Ibytes),
			tx: uint64(ifm.Header.Data.Obytes),
		}
	}
	chosen := pickPreferredInterface(names, c.netIface)
	if chosen != "" {
		st := stats[chosen]
		s.NetInterface = chosen
		s.NetRxBytes = st.rx
		s.NetTxBytes = st.tx
		s.Net32BitWrap = true
	}
}
