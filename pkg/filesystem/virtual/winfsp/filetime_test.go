package winfsp

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFiletime(t *testing.T) {
	for name, tc := range map[string]struct {
		filetime uint64
		time     time.Time
	}{
		"Minimum":    {0, time.Date(1601, 1, 1, 0, 0, 0, 0, time.UTC)},
		"Before1678": {300, time.Date(1601, 1, 1, 0, 0, 0, 30000, time.UTC)},
		"Before1970": {116444735980000003, time.Date(1969, 12, 31, 23, 59, 58, 300, time.UTC)},
		"UnixEpoch":  {116444736000000000, time.Unix(0, 0).UTC()},
		"After2262":  {math.MaxInt64 - 4775807, time.Date(30828, 9, 14, 2, 48, 5, 0, time.UTC)},
		"Maximum":    {math.MaxInt64, time.Date(30828, 9, 14, 2, 48, 5, 477580700, time.UTC)},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.time, filetimeToTime(tc.filetime))
			require.Equal(t, tc.filetime, timeToFiletime(tc.time))
		})
	}

	t.Run("SubIntervalPrecision", func(t *testing.T) {
		// FILETIME has a precision of 100 nanoseconds. Any
		// remainder should be discarded.
		require.Equal(t, uint64(116444735980000003), timeToFiletime(time.Unix(-2, 399)))
	})

	t.Run("OutOfRange", func(t *testing.T) {
		// Times outside the range of FILETIME are clamped.
		require.Equal(t, uint64(0), timeToFiletime(time.Date(1600, 12, 31, 23, 59, 59, 999999999, time.UTC)))
		require.Equal(t, uint64(math.MaxInt64), timeToFiletime(time.Date(30828, 9, 14, 2, 48, 5, 477580800, time.UTC)))
		require.Equal(t, uint64(math.MaxInt64), timeToFiletime(time.Date(30828, 9, 14, 2, 48, 5, 999999999, time.UTC)))
		require.Equal(t, uint64(math.MaxInt64), timeToFiletime(time.Date(30829, 1, 1, 0, 0, 0, 0, time.UTC)))

		// FILETIME values that don't fit in a signed 64-bit
		// integer are invalid, and are clamped as well.
		maximumTime := time.Date(30828, 9, 14, 2, 48, 5, 477580700, time.UTC)
		require.Equal(t, maximumTime, filetimeToTime(math.MaxInt64+1))
		require.Equal(t, maximumTime, filetimeToTime(math.MaxUint64))
	})
}
