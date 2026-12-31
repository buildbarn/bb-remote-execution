//go:build linux
// +build linux

package clock_test

import (
	"testing"
	"time"

	re_clock "github.com/buildbarn/bb-remote-execution/pkg/clock"
	"github.com/stretchr/testify/require"
)

func TestFileTimestampClock(t *testing.T) {
	// The time returned by FileTimestampClock should correspond to
	// CLOCK_REALTIME_COARSE, which is never ahead of the system
	// clock. It lags behind it by at most one tick, which is far
	// less than the margin used here.
	before := time.Now()
	now := re_clock.FileTimestampClock.Now()
	after := time.Now()
	require.False(t, now.After(after))
	require.True(t, now.After(before.Add(-time.Second)))
}
