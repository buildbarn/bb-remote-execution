//go:build linux
// +build linux

package clock

import (
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
)

// FileTimestampClock is a clock.Clock that should be used to obtain the
// timestamps of files in virtual file systems that are exposed through
// FUSE, such as the modification times of newly created files.
//
// When the FUSE writeback cache is enabled, the kernel sets the
// modification times of regular files itself, using its coarse-grained
// clock (see current_time() in fs/inode.c). Timestamps obtained from
// the system clock may be ahead of it by up to one tick. A file
// created by the virtual file system could then appear to be newer
// than a file that is written afterwards. This clock therefore returns
// the value of CLOCK_REALTIME_COARSE, which is never ahead of the
// kernel's timestamps. All other methods are provided by
// clock.SystemClock.
//
// Reading this clock requires a system call, which normally makes it
// slower than clock.SystemClock. The latter should be used by servers
// that maintain modification times themselves, such as NFSv4.
var FileTimestampClock clock.Clock = fileTimestampClock{
	Clock: clock.SystemClock,
}

type fileTimestampClock struct {
	clock.Clock
}

func (fileTimestampClock) Now() time.Time {
	return getCoarseRealtimeClock()
}
