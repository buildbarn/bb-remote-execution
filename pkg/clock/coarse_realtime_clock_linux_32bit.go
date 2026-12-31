//go:build linux && (386 || arm || mips || mipsle)
// +build linux
// +build 386 arm mips mipsle

package clock

import (
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// kernelTimespec corresponds to Linux's struct __kernel_timespec.
// Unlike unix.Timespec on 32-bit platforms, it is capable of
// representing times after 2038.
type kernelTimespec struct {
	sec  int64
	nsec int64
}

// clockGettime64Errno is set to the error returned by
// clock_gettime64() if it turns out to be unavailable, for example
// because the kernel predates Linux 5.1, or because a seccomp filter
// predating it denies its use.
var clockGettime64Errno atomic.Uintptr

func getCoarseRealtimeClock() time.Time {
	// Neither clock_gettime64() nor clock_gettime() blocks, meaning
	// they can be invoked without informing the Go scheduler.
	errno64 := unix.Errno(clockGettime64Errno.Load())
	if errno64 == 0 {
		var ts kernelTimespec
		_, _, errno := unix.RawSyscall(unix.SYS_CLOCK_GETTIME64, unix.CLOCK_REALTIME_COARSE, uintptr(unsafe.Pointer(&ts)), 0)
		switch errno {
		case 0:
			return time.Unix(ts.sec, ts.nsec)
		case unix.ENOSYS, unix.EPERM, unix.EACCES:
			clockGettime64Errno.Store(uintptr(errno))
			errno64 = errno
		default:
			panic("Failed to read CLOCK_REALTIME_COARSE using clock_gettime64(): " + errno.Error())
		}
	}

	// Fall back to clock_gettime(). As the seconds are returned as a
	// 32-bit integer, it overflows after 2038.
	var ts unix.Timespec
	if _, _, errno := unix.RawSyscall(unix.SYS_CLOCK_GETTIME, unix.CLOCK_REALTIME_COARSE, uintptr(unsafe.Pointer(&ts)), 0); errno != 0 {
		panic("Failed to read CLOCK_REALTIME_COARSE using clock_gettime64(): " + errno64.Error() + ", and using clock_gettime(): " + errno.Error())
	}
	return time.Unix(ts.Unix())
}
