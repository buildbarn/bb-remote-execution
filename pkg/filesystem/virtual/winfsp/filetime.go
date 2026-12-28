package winfsp

import (
	"math"
	"time"
)

const (
	// The number of FILETIME intervals of 100 nanoseconds in a
	// second.
	filetimeIntervalsPerSecond = 10_000_000
	// The Unix Epoch as a Windows FILETIME.
	unixEpochAsFiletime = 116444736000000000

	// The range of seconds since the Unix Epoch that a FILETIME
	// can represent, being 1601-01-01 to 30828-09-14.
	minimumFiletimeUnixSeconds = -unixEpochAsFiletime / filetimeIntervalsPerSecond
	maximumFiletimeUnixSeconds = (math.MaxInt64 - unixEpochAsFiletime) / filetimeIntervalsPerSecond
)

// filetimeToTime converts a Windows FILETIME to a time.Time. Unlike
// time.Unix(0, nanoseconds), this is not limited to the years 1678 to
// 2262. Even though FILETIME is unsigned, values that don't fit in a
// signed 64-bit integer are invalid. These are clamped.
func filetimeToTime(ft uint64) time.Time {
	if ft > math.MaxInt64 {
		ft = math.MaxInt64
	}
	intervals := int64(ft) - unixEpochAsFiletime
	return time.Unix(
		intervals/filetimeIntervalsPerSecond,
		intervals%filetimeIntervalsPerSecond*100,
	).UTC()
}

// timeToFiletime converts a time.Time to a Windows FILETIME. Unlike
// conversions that go through UnixNano(), this is not limited to the
// years 1678 to 2262. Times outside the range of FILETIME are clamped.
func timeToFiletime(t time.Time) uint64 {
	seconds := t.Unix()
	if seconds < minimumFiletimeUnixSeconds {
		return 0
	}
	if seconds > maximumFiletimeUnixSeconds {
		return math.MaxInt64
	}
	// As the number of seconds is bounded, this cannot overflow.
	// Within the last second of the range of FILETIME, the
	// nanoseconds may still cause the result to exceed it.
	intervals := seconds*filetimeIntervalsPerSecond + int64(t.Nanosecond()/100)
	if intervals > math.MaxInt64-unixEpochAsFiletime {
		return math.MaxInt64
	}
	return uint64(unixEpochAsFiletime + intervals)
}
