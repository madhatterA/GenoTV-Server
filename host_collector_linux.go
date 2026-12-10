//go:build linux

package main

import (
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type cpuJiffies struct {
	user, nice, system, idle, iowait, irq, softirq, steal uint64
}

type platformHostState struct {
	hasCPU    bool
	prevCPU   cpuJiffies
	lastDisk  time.Time
	diskUsed  float64
	diskFree  float64
	diskTotal float64
	diskPct   float64
}

func (c *hostCollector) readPlatformSample(now time.Time) hostSample {
	var s hostSample
	c.readLinuxCPU(&s)
	readLinuxLoad(&s)
	readLinuxMem(&s)
	c.readLinuxDisk(now, &s)
	readLinuxDiskIO(&s)
	readLinuxUptime(&s)
	readLinuxProcessRSS(&s)
	c.readLinuxNet(&s)
	return s
}

func (c *hostCollector) readLinuxCPU(s *hostSample) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "cpu ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 5 {
			return
		}
		parse := func(idx int) uint64 {
			if idx >= len(fields) {
				return 0
			}
			v, _ := strconv.ParseUint(fields[idx], 10, 64)
			return v
		}
		cur := cpuJiffies{
			user:    parse(1),
			nice:    parse(2),
			system:  parse(3),
			idle:    parse(4),
			iowait:  parse(5),
			irq:     parse(6),
			softirq: parse(7),
			steal:   parse(8),
		}
		if c.osState.hasCPU {
			prev := c.osState.prevCPU
			userD := counterDelta(cur.user+cur.nice, prev.user+prev.nice, false)
			sysD := counterDelta(cur.system+cur.irq+cur.softirq, prev.system+prev.irq+prev.softirq, false)
			idleD := counterDelta(cur.idle, prev.idle, false)
			ioD := counterDelta(cur.iowait, prev.iowait, false)
			stealD := counterDelta(cur.steal, prev.steal, false)
			total := userD + sysD + idleD + ioD + stealD
			if total > 0 {
				s.CPUUserPct = float64(userD) * 100 / float64(total)
				s.CPUSystemPct = float64(sysD) * 100 / float64(total)
				s.CPUIOWaitPct = float64(ioD) * 100 / float64(total)
				s.CPUPct = float64(total-idleD-ioD) * 100 / float64(total)
			}
		}
		c.osState.prevCPU = cur
		c.osState.hasCPU = true
		return
	}
}

func readLinuxLoad(s *hostSample) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return
	}
	fields := strings.Fields(string(data))
	if len(fields) >= 3 {
		s.Load1m, _ = strconv.ParseFloat(fields[0], 64)
		s.Load5m, _ = strconv.ParseFloat(fields[1], 64)
		s.Load15m, _ = strconv.ParseFloat(fields[2], 64)
	}
}

func readLinuxMem(s *hostSample) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}
	vals := make(map[string]int64, 8)
	for _, line := range strings.Split(string(data), "\n") {
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		key := line[:colon]
		fields := strings.Fields(line[colon+1:])
		if len(fields) == 0 {
			continue
		}
		kb, err := strconv.ParseInt(fields[0], 10, 64)
		if err == nil {
			vals[key] = kb
		}
	}
	totalKB := vals["MemTotal"]
	availKB := vals["MemAvailable"]
	if availKB == 0 {
		availKB = vals["MemFree"] + vals["Buffers"] + vals["Cached"]
	}
	usedKB := totalKB - availKB
	if usedKB < 0 {
		usedKB = 0
	}
	s.RAMTotalMB = totalKB / 1024
	s.RAMAvailableMB = availKB / 1024
	s.RAMUsedMB = usedKB / 1024
	s.RAMPageCacheMB = (vals["Buffers"] + vals["Cached"] + vals["SReclaimable"]) / 1024
	swapTotalKB := vals["SwapTotal"]
	swapFreeKB := vals["SwapFree"]
	s.SwapTotalMB = swapTotalKB / 1024
	if swapTotalKB >= swapFreeKB {
		s.SwapUsedMB = (swapTotalKB - swapFreeKB) / 1024
	}
}

func (c *hostCollector) readLinuxDisk(now time.Time, s *hostSample) {
	if c.osState.lastDisk.IsZero() || now.Sub(c.osState.lastDisk) >= 15*time.Second {
		var st syscall.Statfs_t
		if err := syscall.Statfs("/", &st); err == nil {
			bsize := float64(st.Bsize)
			total := float64(st.Blocks) * bsize
			avail := float64(st.Bavail) * bsize
			free := float64(st.Bfree) * bsize
			used := total - free
			const gb = 1024 * 1024 * 1024
			c.osState.diskTotal = total / gb
			c.osState.diskFree = avail / gb
			c.osState.diskUsed = used / gb
			if total > 0 {
				c.osState.diskPct = (used / total) * 100
			}
		}
		c.osState.lastDisk = now
	}
	s.DiskTotalGB = c.osState.diskTotal
	s.DiskFreeGB = c.osState.diskFree
	s.DiskUsedGB = c.osState.diskUsed
	s.DiskUsedPct = c.osState.diskPct
}

func readLinuxDiskIO(s *hostSample) {
	data, err := os.ReadFile("/proc/diskstats")
	if err != nil {
		return
	}
	var readSectors, writeSectors uint64
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		name := fields[2]
		if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "ram") || strings.HasPrefix(name, "dm-") {
			continue
		}
		// Only whole disks (sda, vda, nvme0n1), skip partitions (sda1, nvme0n1p1)
		if isPartitionName(name) {
			continue
		}
		r, _ := strconv.ParseUint(fields[5], 10, 64)
		w, _ := strconv.ParseUint(fields[9], 10, 64)
		readSectors += r
		writeSectors += w
	}
	s.DiskReadBytes = readSectors * 512
	s.DiskWriteBytes = writeSectors * 512
}

func isPartitionName(name string) bool {
	if strings.HasPrefix(name, "nvme") {
		if idx := strings.LastIndexByte(name, 'p'); idx > 0 && idx+1 < len(name) {
			_, err := strconv.Atoi(name[idx+1:])
			return err == nil
		}
		return false
	}
	last := name[len(name)-1]
	return last >= '0' && last <= '9'
}

func readLinuxUptime(s *hostSample) {
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return
	}
	fields := strings.Fields(string(data))
	if len(fields) > 0 {
		v, _ := strconv.ParseFloat(fields[0], 64)
		s.HostUptimeSec = int64(v)
	}
}

func readLinuxProcessRSS(s *hostSample) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return
	}
	fields := strings.Fields(string(data))
	if len(fields) >= 2 {
		pages, _ := strconv.ParseInt(fields[1], 10, 64)
		s.ProcessRSSMB = float64(pages*int64(os.Getpagesize())) / (1024 * 1024)
	}
}

func (c *hostCollector) readLinuxNet(s *hostSample) {
	data, err := os.ReadFile("/proc/net/dev")
	if err != nil {
		return
	}
	type ifaceBytes struct {
		rx, tx uint64
	}
	stats := make(map[string]ifaceBytes)
	var names []string
	for _, line := range strings.Split(string(data), "\n") {
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		name := strings.TrimSpace(line[:colon])
		fields := strings.Fields(line[colon+1:])
		if len(fields) < 10 {
			continue
		}
		rx, _ := strconv.ParseUint(fields[0], 10, 64)
		tx, _ := strconv.ParseUint(fields[8], 10, 64)
		stats[name] = ifaceBytes{rx: rx, tx: tx}
		names = append(names, name)
	}
	chosen := pickPreferredInterface(names, c.netIface)
	if chosen != "" {
		st := stats[chosen]
		s.NetInterface = chosen
		s.NetRxBytes = st.rx
		s.NetTxBytes = st.tx
	}
}
