//go:build !linux
// +build !linux

package clock

import (
	"github.com/buildbarn/bb-storage/pkg/clock"
)

// FileTimestampClock is a clock.Clock that should be used to obtain the
// timestamps of files in virtual file systems that are exposed through
// FUSE, such as the modification times of newly created files. On
// operating systems other than Linux, it is identical to
// clock.SystemClock.
var FileTimestampClock = clock.SystemClock
