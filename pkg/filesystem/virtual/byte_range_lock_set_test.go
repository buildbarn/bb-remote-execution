package virtual_test

import (
	"math"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/stretchr/testify/require"
)

// lockCounter is a simple implementation of ByteRangeLockOwnerFile that
// tracks the number of locks held.
type lockCounter struct {
	count int
}

func (lc *lockCounter) AdjustLockCount(delta int) {
	lc.count += delta
	if lc.count < 0 {
		panic("Negative lock count")
	}
}

type testByteRangeLock = virtual.ByteRangeLock[rune, *lockCounter]

func TestByteRangeLockSet(t *testing.T) {
	t.Run("SingleOwnerFile", func(t *testing.T) {
		var ls virtual.ByteRangeLockSet[rune, *lockCounter]
		ls.Initialize()
		var a lockCounter

		// Create two locks that are disjoint.
		ls.Set(&testByteRangeLock{
			Start:     0,
			End:       10,
			Owner:     'A',
			OwnerFile: &a,
			Type:      virtual.ByteRangeLockTypeLockedExclusive,
		})
		require.Equal(t, 1, a.count)

		ls.Set(&testByteRangeLock{
			Start:     20,
			End:       30,
			Owner:     'A',
			OwnerFile: &a,
			Type:      virtual.ByteRangeLockTypeLockedExclusive,
		})
		require.Equal(t, 2, a.count)

		// Placing a third lock in between should cause the
		// locks to be merged into one.
		ls.Set(&testByteRangeLock{
			Start:     10,
			End:       20,
			Owner:     'A',
			OwnerFile: &a,
			Type:      virtual.ByteRangeLockTypeLockedExclusive,
		})
		require.Equal(t, 1, a.count)

		// Downgrading a range in the middle to a shared lock
		// should cause the exclusive lock to be split and a new
		// shared lock to be inserted in between.
		ls.Set(&testByteRangeLock{
			Start:     10,
			End:       20,
			Owner:     'A',
			OwnerFile: &a,
			Type:      virtual.ByteRangeLockTypeLockedShared,
		})
		require.Equal(t, 3, a.count)

		// Now that locks have been set up, check whether
		// querying locks through Test() works as expected.
		require.Equal(
			t,
			&testByteRangeLock{
				Start:     10,
				End:       20,
				Owner:     'A',
				OwnerFile: &a,
				Type:      virtual.ByteRangeLockTypeLockedShared,
			},
			ls.Test(&testByteRangeLock{
				Start: 14,
				End:   16,
				Owner: 'B',
				Type:  virtual.ByteRangeLockTypeLockedExclusive,
			}),
		)
		require.Equal(
			t,
			&testByteRangeLock{
				Start:     0,
				End:       10,
				Owner:     'A',
				OwnerFile: &a,
				Type:      virtual.ByteRangeLockTypeLockedExclusive,
			},
			ls.Test(&testByteRangeLock{
				Start: 8,
				End:   12,
				Owner: 'B',
				Type:  virtual.ByteRangeLockTypeLockedShared,
			}),
		)
		require.Nil(t, ls.Test(&testByteRangeLock{
			Start: 14,
			End:   16,
			Owner: 'B',
			Type:  virtual.ByteRangeLockTypeLockedShared,
		}))
		require.Nil(t, ls.Test(&testByteRangeLock{
			Start: 14,
			End:   16,
			Owner: 'A',
			Type:  virtual.ByteRangeLockTypeLockedExclusive,
		}))

		// Fully unlocking the file should cause all locks to be
		// dropped.
		for range 2 {
			ls.Set(&testByteRangeLock{
				Start: 0,
				End:   math.MaxUint64,
				Owner: 'A',
				Type:  virtual.ByteRangeLockTypeUnlocked,
			})
			require.Equal(t, 0, a.count)
		}
	})

	// The remaining tests acquire exclusive locks with the same
	// owner, but through different owner files.
	exclusive := func(start, end uint64, ownerFile *lockCounter) *testByteRangeLock {
		return &testByteRangeLock{
			Start:     start,
			End:       end,
			Owner:     'A',
			OwnerFile: ownerFile,
			Type:      virtual.ByteRangeLockTypeLockedExclusive,
		}
	}
	unlock := func(start, end uint64) *testByteRangeLock {
		return &testByteRangeLock{
			Start: start,
			End:   end,
			Owner: 'A',
			Type:  virtual.ByteRangeLockTypeUnlocked,
		}
	}
	// getLocks obtains all locks in the set by repeatedly searching
	// for the first conflict.
	getLocks := func(ls *virtual.ByteRangeLockSet[rune, *lockCounter]) (locks []*testByteRangeLock) {
		start := uint64(0)
		for {
			l := ls.Test(&testByteRangeLock{
				Start: start,
				End:   math.MaxUint64,
				Owner: 'B',
				Type:  virtual.ByteRangeLockTypeLockedExclusive,
			})
			if l == nil {
				return locks
			}
			locks = append(locks, l)
			start = l.End
		}
	}

	// requireLocks checks the locks in the set. Owner files need to
	// be compared by address, as require.Equal() follows pointers.
	requireLocks := func(t *testing.T, ls *virtual.ByteRangeLockSet[rune, *lockCounter], expected ...*testByteRangeLock) {
		t.Helper()
		actual := getLocks(ls)
		require.Len(t, actual, len(expected))
		for i := range expected {
			require.Equal(t, *expected[i], *actual[i])
			require.Same(t, expected[i].OwnerFile, actual[i].OwnerFile)
		}
	}

	t.Run("AdjacentNotMerged", func(t *testing.T) {
		var ls virtual.ByteRangeLockSet[rune, *lockCounter]
		ls.Initialize()
		var a1, a2 lockCounter

		ls.Set(exclusive(10, 20, &a1))
		ls.Set(exclusive(20, 30, &a2))
		ls.Set(exclusive(0, 10, &a2))
		requireLocks(t, &ls, exclusive(0, 10, &a2), exclusive(10, 20, &a1), exclusive(20, 30, &a2))
		require.Equal(t, lockCounter{count: 1}, a1)
		require.Equal(t, lockCounter{count: 2}, a2)

		// Replacing the one in the middle should allow all of
		// them to be merged.
		ls.Set(exclusive(10, 20, &a2))
		requireLocks(t, &ls, exclusive(0, 30, &a2))
		require.Equal(t, lockCounter{count: 0}, a1)
		require.Equal(t, lockCounter{count: 1}, a2)
	})

	t.Run("OverlappingTruncated", func(t *testing.T) {
		var ls virtual.ByteRangeLockSet[rune, *lockCounter]
		ls.Initialize()
		var a1, a2 lockCounter

		// Overlap both the end of the first lock and the start
		// of the second.
		ls.Set(exclusive(0, 20, &a1))
		ls.Set(exclusive(30, 50, &a1))
		ls.Set(exclusive(10, 40, &a2))
		requireLocks(t, &ls, exclusive(0, 10, &a1), exclusive(10, 40, &a2), exclusive(40, 50, &a1))
		require.Equal(t, lockCounter{count: 2}, a1)
		require.Equal(t, lockCounter{count: 1}, a2)
	})

	t.Run("Split", func(t *testing.T) {
		var ls virtual.ByteRangeLockSet[rune, *lockCounter]
		ls.Initialize()
		var a1, a2 lockCounter

		ls.Set(exclusive(0, 30, &a1))
		ls.Set(exclusive(10, 20, &a2))
		requireLocks(t, &ls, exclusive(0, 10, &a1), exclusive(10, 20, &a2), exclusive(20, 30, &a1))
		require.Equal(t, lockCounter{count: 2}, a1)
		require.Equal(t, lockCounter{count: 1}, a2)
	})

	t.Run("UnlockAcrossOwnerFiles", func(t *testing.T) {
		var ls virtual.ByteRangeLockSet[rune, *lockCounter]
		ls.Initialize()
		var a1, a2, b lockCounter

		ls.Set(exclusive(0, 10, &a1))
		ls.Set(exclusive(10, 20, &a2))
		ls.Set(exclusive(20, 30, &a1))
		lockB := testByteRangeLock{
			Start:     40,
			End:       50,
			Owner:     'B',
			OwnerFile: &b,
			Type:      virtual.ByteRangeLockTypeLockedExclusive,
		}
		ls.Set(&lockB)

		// Unlocking should apply to both owner files, but leave
		// locks held by other owners alone.
		ls.Set(unlock(5, 25))
		require.Equal(t, lockCounter{count: 2}, a1)
		require.Equal(t, lockCounter{count: 0}, a2)
		require.Equal(t, lockCounter{count: 1}, b)
		requireLocks(t, &ls, exclusive(0, 5, &a1), exclusive(25, 30, &a1))
		ls.Set(unlock(0, math.MaxUint64))
		require.Equal(t, lockCounter{count: 0}, a1)
		require.Equal(t, lockCounter{count: 1}, b)
	})

	t.Run("RemoveOwnerFile", func(t *testing.T) {
		var ls virtual.ByteRangeLockSet[rune, *lockCounter]
		ls.Initialize()
		var a1, a2 lockCounter

		ls.Set(exclusive(0, 30, &a1))
		ls.Set(exclusive(10, 20, &a2))
		ls.RemoveOwnerFile(&a1)
		requireLocks(t, &ls, exclusive(10, 20, &a2))
		require.Equal(t, lockCounter{count: 0}, a1)
		require.Equal(t, lockCounter{count: 1}, a2)
		ls.RemoveOwnerFile(&a2)
		requireLocks(t, &ls)
		require.Equal(t, lockCounter{count: 0}, a2)
	})
}
