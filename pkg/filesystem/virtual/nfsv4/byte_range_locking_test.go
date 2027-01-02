package nfsv4_test

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/nfsv4"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	nfsv4_xdr "github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

// lockingFixture is a client that has opened the same file through two
// different open-owners. It can be used to acquire locks through each
// of these, all belonging to the same lock-owner. It abstracts over the
// differences between NFSv4.0 and NFSv4.1, so that byte-range locking
// behavior of both can be validated with the same tests.
type lockingFixture struct {
	t            *testing.T
	ctx          context.Context
	program      nfsv4_xdr.Nfs4Program
	minorVersion uint32
	clientID     nfsv4_xdr.Clientid4
	sessionID    nfsv4_xdr.Sessionid4
	sequenceID   nfsv4_xdr.Sequenceid4
	lockSeqID    nfsv4_xdr.Seqid4
	opens        [2]openForLocking
}

// openForLocking contains the state IDs that were most recently
// returned by the server for a given open-owner.
type openForLocking struct {
	seqID       nfsv4_xdr.Seqid4
	openStateID nfsv4_xdr.Stateid4
	lockStateID *nfsv4_xdr.Stateid4
}

var (
	lockingFileHandle     = nfsv4_xdr.NfsFh4{0x5c, 0x1f, 0x9e, 0x02, 0x77, 0xd4, 0x3a, 0xb8}
	lockingLockOwner      = []byte{0x61, 0x0b, 0xc3, 0x5e, 0x94, 0x28, 0xfd, 0x17}
	lockingOtherLockOwner = []byte{0xd2, 0x86, 0x4f, 0x39, 0x0a, 0xe1, 0x75, 0xbc}
)

// runLockingTest runs a test against both NFSv4.0 and NFSv4.1.
func runLockingTest(t *testing.T, test func(t *testing.T, f *lockingFixture)) {
	t.Run("NFSv4.0", func(t *testing.T) {
		test(t, newLockingFixture(t, 0))
	})
	t.Run("NFSv4.1", func(t *testing.T) {
		test(t, newLockingFixture(t, 1))
	})
}

func newLockingFixture(t *testing.T, minorVersion uint32) *lockingFixture {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	rootDirectory := mock.NewMockVirtualDirectory(ctrl)
	rootDirectory.EXPECT().VirtualGetAttributes(gomock.Any(), virtual.AttributesMaskFileHandle, gomock.Any()).
		Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetFileHandle([]byte{0x9b, 0x44, 0x10, 0xee, 0x23, 0x6c, 0x81, 0xf5})
		})
	handleResolver := mock.NewMockHandleResolver(ctrl)
	randomNumberGenerator := mock.NewMockSingleThreadedGenerator(ctrl)
	rebootVerifier := nfsv4_xdr.Verifier4{0x3e, 0x71, 0xa8, 0x0d, 0xc6, 0x52, 0x9f, 0x14}
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0)).AnyTimes()
	openedFilesPool := nfsv4.NewOpenedFilesPool(handleResolver.Call)
	secInfo := []nfsv4_xdr.Secinfo4{&nfsv4_xdr.Secinfo4_default{Flavor: rpcv2.AUTH_NONE}}

	f := &lockingFixture{
		t:            t,
		ctx:          ctx,
		minorVersion: minorVersion,
		lockSeqID:    500,
	}
	if minorVersion == 0 {
		f.program = nfsv4.NewNFS40Program(
			rootDirectory,
			openedFilesPool,
			randomNumberGenerator,
			rebootVerifier,
			/* stateIDOtherPrefix = */ [...]byte{0x18, 0xe5, 0x7a, 0xc0},
			clock,
			/* enforcedLeaseTime = */ 2*time.Minute,
			/* announcedLeaseTime = */ time.Minute,
			path.UNIXFormat,
			secInfo,
		)
		f.clientID = 0x2b8d06f15ea394c7
		setClientIDForTesting(ctx, t, randomNumberGenerator, f.program, f.clientID)

		// Hand out sequential state IDs.
		nextStateID := uint64(0)
		randomNumberGenerator.EXPECT().Read(gomock.Len(8)).
			DoAndReturn(func(p []byte) (int, error) {
				nextStateID++
				binary.LittleEndian.PutUint64(p, nextStateID)
				return len(p), nil
			}).
			AnyTimes()
	} else {
		serverOwner := nfsv4_xdr.ServerOwner4{
			SoMinorId: 0x70f2196bd84ea35c,
			SoMajorId: []byte{0xb1, 0x5d, 0x02, 0xe8, 0x4c, 0x97, 0x3f, 0x6a},
		}
		serverScope := []byte{0x85, 0x2e, 0xd0, 0x7b, 0x16, 0xf9, 0x43, 0xac}
		f.program = nfsv4.NewNFS41Program(
			rootDirectory,
			openedFilesPool,
			serverOwner,
			serverScope,
			&nfsv4_xdr.ChannelAttrs4{
				CaHeaderpadsize:         0,
				CaMaxrequestsize:        1 * 1024 * 1024,
				CaMaxresponsesize:       2 * 1024 * 1024,
				CaMaxresponsesizeCached: 64 * 1024,
				CaMaxoperations:         100,
				CaMaxrequests:           100,
			},
			randomNumberGenerator,
			rebootVerifier,
			clock,
			/* enforcedLeaseTime = */ 2*time.Minute,
			/* announcedLeaseTime = */ time.Minute,
			path.UNIXFormat,
			secInfo,
		)
		f.sessionID = [...]byte{
			0x4d, 0xa9, 0x37, 0xe2, 0x08, 0x5b, 0xc4, 0x7e,
			0xf6, 0x13, 0x90, 0x2c, 0xdb, 0x65, 0x1a, 0x88,
		}
		exchangeIDAndCreateSessionForTesting(ctx, t, serverOwner, serverScope, randomNumberGenerator, f.program, f.sessionID)
	}

	// Open the file through both open-owners. Each of the opens
	// should be closed exactly once.
	leaf := mock.NewMockVirtualLeaf(ctrl)
	shareAccess := virtual.ShareMaskRead | virtual.ShareMaskWrite
	rootDirectory.EXPECT().VirtualOpenChild(
		ctx,
		path.MustNewComponent("Hello"),
		shareAccess,
		nil,
		&virtual.OpenExistingOptions{},
		virtual.AttributesMaskFileHandle,
		gomock.Any(),
	).DoAndReturn(func(ctx context.Context, name path.Component, shareAccess virtual.ShareMask, createAttributes *virtual.Attributes, existingOptions *virtual.OpenExistingOptions, requested virtual.AttributesMask, openedFileAttributes *virtual.Attributes) (virtual.Leaf, virtual.AttributesMask, virtual.ChangeInfo, virtual.Status) {
		openedFileAttributes.SetFileHandle(lockingFileHandle)
		return leaf, 0, virtual.ChangeInfo{}, virtual.StatusOK
	}).Times(2)
	leaf.EXPECT().VirtualClose(shareAccess).Times(2)
	for i := range f.opens {
		o := &f.opens[i]
		o.seqID = 100
		o.openStateID = f.performAt(&nfsv4_xdr.NfsArgop4_OP_PUTROOTFH{}, &nfsv4_xdr.NfsArgop4_OP_OPEN{
			Opopen: nfsv4_xdr.Open4args{
				Seqid:       o.seqID,
				ShareAccess: nfsv4_xdr.OPEN4_SHARE_ACCESS_BOTH,
				ShareDeny:   nfsv4_xdr.OPEN4_SHARE_DENY_NONE,
				Owner: nfsv4_xdr.OpenOwner4{
					Clientid: f.clientID,
					Owner:    []byte{byte(i)},
				},
				Openhow: &nfsv4_xdr.Openflag4_default{},
				Claim: &nfsv4_xdr.OpenClaim4_CLAIM_NULL{
					File: "Hello",
				},
			},
		}).(*nfsv4_xdr.NfsResop4_OP_OPEN).Opopen.(*nfsv4_xdr.Open4res_NFS4_OK).Resok4.Stateid
		if minorVersion == 0 {
			o.seqID++
			openConfirmForTesting(ctx, t, randomNumberGenerator, f.program, lockingFileHandle, o.seqID, o.openStateID.Other)
			o.openStateID.Seqid = 2
		}
	}
	return f
}

// perform a single operation against the file, returning its result.
func (f *lockingFixture) perform(op nfsv4_xdr.NfsArgop4) nfsv4_xdr.NfsResop4 {
	return f.performAt(&nfsv4_xdr.NfsArgop4_OP_PUTFH{
		Opputfh: nfsv4_xdr.Putfh4args{Object: lockingFileHandle},
	}, op)
}

// performAt performs a single operation, preceded by one that sets the
// current file handle.
func (f *lockingFixture) performAt(putFileHandle, op nfsv4_xdr.NfsArgop4) nfsv4_xdr.NfsResop4 {
	var ops []nfsv4_xdr.NfsArgop4
	if f.minorVersion > 0 {
		f.sequenceID++
		ops = append(ops, &nfsv4_xdr.NfsArgop4_OP_SEQUENCE{
			Opsequence: nfsv4_xdr.Sequence4args{
				SaSessionid:  f.sessionID,
				SaSequenceid: f.sequenceID,
			},
		})
	}
	ops = append(ops, putFileHandle, op)
	res, err := f.program.NfsV4Nfsproc4Compound(f.ctx, &nfsv4_xdr.Compound4args{
		Tag:          "locking",
		Minorversion: f.minorVersion,
		Argarray:     ops,
	})
	require.NoError(f.t, err)
	require.Len(f.t, res.Resarray, len(ops))
	return res.Resarray[len(ops)-1]
}

// lock a range of the file through a given open-owner.
func (f *lockingFixture) lock(open int, lockType nfsv4_xdr.NfsLockType4, start, end uint64) {
	f.t.Helper()
	o := &f.opens[open]
	f.lockSeqID++

	var locker nfsv4_xdr.Locker4
	var expectedStateIDSeqID nfsv4_xdr.Seqid4
	if o.lockStateID == nil {
		o.seqID++
		locker = &nfsv4_xdr.Locker4_TRUE{
			OpenOwner: nfsv4_xdr.OpenToLockOwner4{
				OpenSeqid:   o.seqID,
				OpenStateid: o.openStateID,
				LockSeqid:   f.lockSeqID,
				LockOwner: nfsv4_xdr.LockOwner4{
					Clientid: f.clientID,
					Owner:    lockingLockOwner,
				},
			},
		}
		expectedStateIDSeqID = 1
	} else {
		locker = &nfsv4_xdr.Locker4_FALSE{
			LockOwner: nfsv4_xdr.ExistLockOwner4{
				LockStateid: *o.lockStateID,
				LockSeqid:   f.lockSeqID,
			},
		}
		expectedStateIDSeqID = o.lockStateID.Seqid + 1
	}

	res := f.perform(&nfsv4_xdr.NfsArgop4_OP_LOCK{
		Oplock: nfsv4_xdr.Lock4args{
			Locktype: lockType,
			Offset:   start,
			Length:   end - start,
			Locker:   locker,
		},
	}).(*nfsv4_xdr.NfsResop4_OP_LOCK).Oplock
	require.Equal(f.t, nfsv4_xdr.NFS4_OK, res.GetStatus())
	stateID := res.(*nfsv4_xdr.Lock4res_NFS4_OK).Resok4.LockStateid
	require.Equal(f.t, expectedStateIDSeqID, stateID.Seqid)
	if o.lockStateID != nil {
		require.Equal(f.t, o.lockStateID.Other, stateID.Other)
	}
	o.lockStateID = &stateID
}

// unlock a range of the file, using the lock state ID that was obtained
// through a given open-owner.
func (f *lockingFixture) unlock(open int, start, end uint64) {
	f.t.Helper()
	o := &f.opens[open]
	f.lockSeqID++
	res := f.perform(&nfsv4_xdr.NfsArgop4_OP_LOCKU{
		Oplocku: nfsv4_xdr.Locku4args{
			Locktype:    nfsv4_xdr.WRITE_LT,
			Seqid:       f.lockSeqID,
			LockStateid: *o.lockStateID,
			Offset:      start,
			Length:      end - start,
		},
	}).(*nfsv4_xdr.NfsResop4_OP_LOCKU).Oplocku
	o.lockStateID.Seqid++
	require.Equal(f.t, &nfsv4_xdr.Locku4res_NFS4_OK{LockStateid: *o.lockStateID}, res)
}

// close the file belonging to a given open-owner.
func (f *lockingFixture) close(open int) {
	f.t.Helper()
	o := &f.opens[open]
	o.seqID++
	require.Equal(
		f.t,
		nfsv4_xdr.NFS4_OK,
		f.perform(&nfsv4_xdr.NfsArgop4_OP_CLOSE{
			Opclose: nfsv4_xdr.Close4args{
				Seqid:       o.seqID,
				OpenStateid: o.openStateID,
			},
		}).(*nfsv4_xdr.NfsResop4_OP_CLOSE).Opclose.GetStatus(),
	)
}

// freeLockState releases the lock state IDs of all open-owners.
// RELEASE_LOCKOWNER releases all state IDs of the lock-owner at once,
// while FREE_STATEID needs to be called for each of them.
func (f *lockingFixture) freeLockState() {
	f.t.Helper()
	if f.minorVersion == 0 {
		require.Equal(f.t, nfsv4_xdr.NFS4_OK, f.releaseLockOwner())
	} else {
		for i := range f.opens {
			require.Equal(f.t, nfsv4_xdr.NFS4_OK, f.freeStateID(i))
		}
	}
}

func (f *lockingFixture) releaseLockOwner() nfsv4_xdr.Nfsstat4 {
	return f.perform(&nfsv4_xdr.NfsArgop4_OP_RELEASE_LOCKOWNER{
		OpreleaseLockowner: nfsv4_xdr.ReleaseLockowner4args{
			LockOwner: nfsv4_xdr.LockOwner4{
				Clientid: f.clientID,
				Owner:    lockingLockOwner,
			},
		},
	}).(*nfsv4_xdr.NfsResop4_OP_RELEASE_LOCKOWNER).OpreleaseLockowner.Status
}

func (f *lockingFixture) freeStateID(open int) nfsv4_xdr.Nfsstat4 {
	return f.perform(&nfsv4_xdr.NfsArgop4_OP_FREE_STATEID{
		OpfreeStateid: nfsv4_xdr.FreeStateid4args{
			FsaStateid: *f.opens[open].lockStateID,
		},
	}).(*nfsv4_xdr.NfsResop4_OP_FREE_STATEID).OpfreeStateid.FsrStatus
}

// testLock calls LOCKT to test whether an exclusive lock can be placed.
func (f *lockingFixture) testLock(lockOwner []byte, start, end uint64) nfsv4_xdr.Lockt4res {
	return f.perform(&nfsv4_xdr.NfsArgop4_OP_LOCKT{
		Oplockt: nfsv4_xdr.Lockt4args{
			Locktype: nfsv4_xdr.WRITE_LT,
			Offset:   start,
			Length:   end - start,
			Owner: nfsv4_xdr.LockOwner4{
				Clientid: f.clientID,
				Owner:    lockOwner,
			},
		},
	}).(*nfsv4_xdr.NfsResop4_OP_LOCKT).Oplockt
}

// requireUnlocked checks that no locks are held on a range, from the
// perspective of another lock-owner.
func (f *lockingFixture) requireUnlocked(start, end uint64) {
	f.t.Helper()
	require.Equal(f.t, &nfsv4_xdr.Lockt4res_NFS4_OK{}, f.testLock(lockingOtherLockOwner, start, end))
}

// requireLocked checks that a lock is held with exactly the provided
// range, from the perspective of another lock-owner. The locks should
// not conflict with other ones held by the same lock-owner.
func (f *lockingFixture) requireLocked(lockType nfsv4_xdr.NfsLockType4, start, end uint64) {
	f.t.Helper()
	res := f.testLock(lockingOtherLockOwner, start, end)
	require.Equal(f.t, nfsv4_xdr.NFS4ERR_DENIED, res.GetStatus())
	denied := res.(*nfsv4_xdr.Lockt4res_NFS4ERR_DENIED).Denied
	require.Equal(f.t, start, denied.Offset)
	require.Equal(f.t, end-start, denied.Length)
	require.Equal(f.t, lockType, denied.Locktype)
	require.Equal(f.t, lockingLockOwner, denied.Owner.Owner)

	require.Equal(f.t, &nfsv4_xdr.Lockt4res_NFS4_OK{}, f.testLock(lockingLockOwner, start, end))
}

// A single lock-owner may lock the same file through multiple
// open-owners. Each of these has its own lock state ID.
//
// More details: RFC 8881, section 9.5.
func TestByteRangeLockingMultipleOpenOwners(t *testing.T) {
	t.Run("OverlappingUnlockThroughFirst", func(t *testing.T) {
		runLockingTest(t, func(t *testing.T, f *lockingFixture) {
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
			f.lock(1, nfsv4_xdr.WRITE_LT, 50, 150)
			require.NotEqual(t, f.opens[0].lockStateID.Other, f.opens[1].lockStateID.Other)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 0, 50)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 50, 150)

			f.unlock(0, 0, 150)
			f.requireUnlocked(0, 1000)
			f.freeLockState()
			f.close(0)
			f.close(1)
		})
	})

	t.Run("OverlappingUnlockThroughSecond", func(t *testing.T) {
		runLockingTest(t, func(t *testing.T, f *lockingFixture) {
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
			f.lock(1, nfsv4_xdr.WRITE_LT, 50, 150)

			f.unlock(1, 0, 150)
			f.requireUnlocked(0, 1000)
			f.freeLockState()
			f.close(0)
			f.close(1)
		})
	})

	t.Run("DisjointUnlockThroughOther", func(t *testing.T) {
		runLockingTest(t, func(t *testing.T, f *lockingFixture) {
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
			f.lock(1, nfsv4_xdr.WRITE_LT, 200, 300)

			// Release each of the locks using the state ID
			// of the other.
			f.unlock(1, 0, 100)
			f.requireUnlocked(0, 200)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 200, 300)
			f.unlock(0, 200, 300)
			f.requireUnlocked(0, 1000)
			f.freeLockState()
			f.close(0)
			f.close(1)
		})
	})

	t.Run("FullyReplaced", func(t *testing.T) {
		runLockingTest(t, func(t *testing.T, f *lockingFixture) {
			// Let the second lock fully replace the first.
			// Even though no locks remain for the first
			// lock state ID, it must remain usable.
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
			f.lock(1, nfsv4_xdr.READ_LT, 0, 100)
			f.requireLocked(nfsv4_xdr.READ_LT, 0, 100)
			f.unlock(0, 0, 50)
			f.requireUnlocked(0, 50)
			f.requireLocked(nfsv4_xdr.READ_LT, 50, 100)
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 50)

			f.close(1)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 0, 50)
			f.requireUnlocked(50, 1000)
			f.close(0)
		})
	})

	t.Run("OverlappingClose", func(t *testing.T) {
		for first := range 2 {
			runLockingTest(t, func(t *testing.T, f *lockingFixture) {
				f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
				f.lock(1, nfsv4_xdr.WRITE_LT, 50, 150)

				// Closing the file should only release
				// the locks acquired through that open.
				f.close(first)
				if first == 0 {
					f.requireUnlocked(0, 50)
					f.requireLocked(nfsv4_xdr.WRITE_LT, 50, 150)
				} else {
					f.requireLocked(nfsv4_xdr.WRITE_LT, 0, 50)
					f.requireUnlocked(50, 1000)
				}
				f.close(1 - first)
			})
		}
	})

	t.Run("DisjointClose", func(t *testing.T) {
		runLockingTest(t, func(t *testing.T, f *lockingFixture) {
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
			f.lock(1, nfsv4_xdr.WRITE_LT, 200, 300)

			f.close(0)
			f.requireUnlocked(0, 200)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 200, 300)

			// The remaining lock state ID must stay usable.
			f.unlock(1, 200, 250)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 250, 300)
			f.close(1)
		})
	})

	t.Run("Split", func(t *testing.T) {
		runLockingTest(t, func(t *testing.T, f *lockingFixture) {
			// Punch a hole in the lock of the first open.
			// This causes it to hold two locks.
			f.lock(0, nfsv4_xdr.WRITE_LT, 0, 300)
			f.lock(1, nfsv4_xdr.WRITE_LT, 100, 200)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 0, 100)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 100, 200)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 200, 300)

			f.close(0)
			f.requireUnlocked(0, 100)
			f.requireLocked(nfsv4_xdr.WRITE_LT, 100, 200)
			f.requireUnlocked(200, 1000)
			f.close(1)
		})
	})
}

// In the case of NFSv4.1, clients may provide an open state ID to LOCK,
// even if the lock-owner already has a lock state ID for that open. The
// existing lock state ID should be reused.
func TestByteRangeLockingRepeatedOpenToLockOwner(t *testing.T) {
	f := newLockingFixture(t, 1)
	f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
	initialLockStateID := *f.opens[0].lockStateID

	res := f.perform(&nfsv4_xdr.NfsArgop4_OP_LOCK{
		Oplock: nfsv4_xdr.Lock4args{
			Locktype: nfsv4_xdr.WRITE_LT,
			Offset:   50,
			Length:   100,
			Locker: &nfsv4_xdr.Locker4_TRUE{
				OpenOwner: nfsv4_xdr.OpenToLockOwner4{
					OpenStateid: f.opens[0].openStateID,
					LockOwner: nfsv4_xdr.LockOwner4{
						Owner: lockingLockOwner,
					},
				},
			},
		},
	}).(*nfsv4_xdr.NfsResop4_OP_LOCK).Oplock
	require.Equal(t, &nfsv4_xdr.Lock4res_NFS4_OK{
		Resok4: nfsv4_xdr.Lock4resok{
			LockStateid: nfsv4_xdr.Stateid4{
				Seqid: initialLockStateID.Seqid + 1,
				Other: initialLockStateID.Other,
			},
		},
	}, res)
	f.requireLocked(nfsv4_xdr.WRITE_LT, 0, 150)

	f.close(0)
	f.close(1)
}

// Lock state IDs can't be freed while locks are still held.
//
// More details: RFC 8881, section 18.38.3.
func TestByteRangeLockingFreeStateIDLocksHeld(t *testing.T) {
	f := newLockingFixture(t, 1)
	f.lock(0, nfsv4_xdr.WRITE_LT, 0, 100)
	require.Equal(t, nfsv4_xdr.NFS4ERR_LOCKS_HELD, f.freeStateID(0))

	// The failed attempt should not have any effect on the lock or
	// its state ID.
	f.requireLocked(nfsv4_xdr.WRITE_LT, 0, 100)
	f.unlock(0, 0, 100)
	require.Equal(t, nfsv4_xdr.NFS4_OK, f.freeStateID(0))

	f.close(0)
	f.close(1)
}
