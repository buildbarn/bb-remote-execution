//go:build linux && !386 && !arm && !mips && !mipsle
// +build linux,!386,!arm,!mips,!mipsle

package clock

import (
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

func getCoarseRealtimeClock() time.Time {
	// clock_gettime() never blocks, meaning it can be invoked
	// without informing the Go scheduler.
	var ts unix.Timespec
	if _, _, errno := unix.RawSyscall(unix.SYS_CLOCK_GETTIME, unix.CLOCK_REALTIME_COARSE, uintptr(unsafe.Pointer(&ts)), 0); errno != 0 {
		panic("Failed to read CLOCK_REALTIME_COARSE: " + errno.Error())
	}
	return time.Unix(ts.Unix())
}
