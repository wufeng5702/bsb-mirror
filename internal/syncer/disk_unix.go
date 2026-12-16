//go:build !windows

package syncer

import (
	"math"
	"syscall"
)

// availableDiskMB reports free space for the filesystem holding dir.
func availableDiskMB(dir string) float64 {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		return math.Inf(1)
	}
	return float64(stat.Bavail) * float64(stat.Bsize) / (1024 * 1024)
}
