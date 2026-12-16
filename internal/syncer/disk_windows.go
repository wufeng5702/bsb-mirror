//go:build windows

package syncer

import (
	"math"

	"golang.org/x/sys/windows"
)

// availableDiskMB reports free space for the volume holding dir.
func availableDiskMB(dir string) float64 {
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return math.Inf(1)
	}
	var freeToCaller, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeToCaller, &total, &totalFree); err != nil {
		return math.Inf(1)
	}
	return float64(freeToCaller) / (1024 * 1024)
}
