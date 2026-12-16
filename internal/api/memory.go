package api

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

func hostname() string {
	name, err := os.Hostname()
	if err != nil {
		return ""
	}
	return name
}

// loadAvg5And15 mirrors os.loadavg().slice(1) from Node: the 5 and 15 minute
// averages, or zeros on platforms without loadavg.
func loadAvg5And15() []float64 {
	out := []float64{0, 0}
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return out
	}
	fields := strings.Fields(string(data))
	for i := 1; i <= 2 && i < len(fields); i++ {
		if value, err := strconv.ParseFloat(fields[i], 64); err == nil {
			out[i-1] = value
		}
	}
	return out
}

// rssBytes reads the resident set size from procfs when available and falls
// back to the Go runtime's total memory.
func rssBytes() uint64 {
	if data, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
						return kb * 1024
					}
				}
			}
		}
	}
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.Sys
}
