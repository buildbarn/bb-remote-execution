package virtual_test

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func TestNFSHandleAllocator(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	randomNumberGenerator := mock.NewMockSingleThreadedGenerator(ctrl)
	handleAllocator := virtual.NewNFSHandleAllocator(randomNumberGenerator)
	attributesMask := virtual.AttributesMaskChangeID |
		virtual.AttributesMaskFileHandle |
		virtual.AttributesMaskInodeNumber |
		virtual.AttributesMaskLinkCount |
		virtual.AttributesMaskSizeBytes

	t.Run("StatefulDirectory", func(t *testing.T) {
		// Create a stateful directory. The handle that is
		// returned should add a file handle and inode number to
		// the attributes.
		baseDirectory := mock.NewMockVirtualDirectory(ctrl)

		randomNumberGenerator.EXPECT().Uint64().Return(uint64(0xfccd1fc99a8c3425))
		directoryHandle := handleAllocator.New().AsStatefulDirectory(baseDirectory)

		fileHandle := []byte{0x25, 0x34, 0x8c, 0x9a, 0xc9, 0x1f, 0xcd, 0xfc}
		var attr virtual.Attributes
		directoryHandle.GetAttributes(attributesMask, &attr)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetFileHandle(fileHandle).
				SetInodeNumber(0xfccd1fc99a8c3425),
			&attr,
		)

		// The directory should be resolvable.
		resolvedChild, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.DirectoryChild{}.FromDirectory(baseDirectory), resolvedChild)

		// After releasing the directory, it should no longer be
		// resolvable.
		directoryHandle.Release()

		_, s = handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusErrStale, s)
	})

	t.Run("StatelessDirectory", func(t *testing.T) {
		// Create a stateless directory and wrap it. Only a file
		// handle and inode number should be added, as the
		// directory is still responsible for providing its own
		// link count. The link count is based on the number of
		// child directories.
		baseDirectory := mock.NewMockVirtualDirectory(ctrl)
		baseDirectory.EXPECT().VirtualGetAttributes(ctx, virtual.AttributesMaskChangeID|virtual.AttributesMaskLinkCount|virtual.AttributesMaskSizeBytes, gomock.Any()).
			Do(func(ctx context.Context, attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetChangeID(0)
				attributes.SetLinkCount(17)
				attributes.SetSizeBytes(42)
			}).AnyTimes()

		randomNumberGenerator.EXPECT().Uint64().Return(uint64(0xa44671c491369d36))
		wrappedDirectory := handleAllocator.New().AsStatelessDirectory(baseDirectory)

		fileHandle := []byte{0x36, 0x9d, 0x36, 0x91, 0xc4, 0x71, 0x46, 0xa4}
		var attr virtual.Attributes
		wrappedDirectory.VirtualGetAttributes(ctx, attributesMask, &attr)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileHandle(fileHandle).
				SetInodeNumber(0xa44671c491369d36).
				SetLinkCount(17).
				SetSizeBytes(42),
			&attr,
		)

		// The directory should be resolvable.
		resolvedChild, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.DirectoryChild{}.FromDirectory(wrappedDirectory), resolvedChild)
	})

	t.Run("StatefulLinkableLeaf", func(t *testing.T) {
		// Create a stateful file and wrap it. A file handle, link
		// count and inode number should be added.
		baseLeaf := mock.NewMockLinkableLeaf(ctrl)
		baseLeaf.EXPECT().VirtualGetAttributes(ctx, virtual.AttributesMaskChangeID|virtual.AttributesMaskSizeBytes, gomock.Any()).
			Do(func(ctx context.Context, attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetChangeID(7)
				attributes.SetSizeBytes(42)
			}).AnyTimes()

		randomNumberGenerator.EXPECT().Uint64().Return(uint64(0xf999bb2fd22421d8))
		wrappedLeaf := handleAllocator.New().AsLinkableLeaf(baseLeaf)

		fileHandle := []byte{0xd8, 0x21, 0x24, 0xd2, 0x2f, 0xbb, 0x99, 0xf9}
		var attr1 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr1)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(7).
				SetFileHandle(fileHandle).
				SetInodeNumber(0xf999bb2fd22421d8).
				SetLinkCount(1).
				SetSizeBytes(42),
			&attr1,
		)

		// The leaf should be resolvable.
		resolvedChild, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.DirectoryChild{}.FromLeaf(wrappedLeaf), resolvedChild)

		// Hardlinking it should cause the link count to be
		// increased.
		require.Equal(t, virtual.StatusOK, wrappedLeaf.Link())

		var attr2 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr2)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(8).
				SetFileHandle(fileHandle).
				SetInodeNumber(0xf999bb2fd22421d8).
				SetLinkCount(2).
				SetSizeBytes(42),
			&attr2,
		)

		// Unlinking it twice should cause the underlying leaf
		// node to be unlinked. It should then no longer be
		// resolvable.
		wrappedLeaf.Unlink()
		baseLeaf.EXPECT().Unlink()
		wrappedLeaf.Unlink()

		var attr3 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr3)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(10).
				SetFileHandle(fileHandle).
				SetInodeNumber(0xf999bb2fd22421d8).
				SetLinkCount(0).
				SetSizeBytes(42),
			&attr3,
		)

		_, s = handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusErrStale, s)

		// Attempting to link it again should fail, as files
		// cannot be brought back after being unlinked.
		require.Equal(t, virtual.StatusErrStale, wrappedLeaf.Link())

		var attr4 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr4)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(10).
				SetFileHandle(fileHandle).
				SetInodeNumber(0xf999bb2fd22421d8).
				SetLinkCount(0).
				SetSizeBytes(42),
			&attr4,
		)
	})

	t.Run("StatelessLinkableLeaf", func(t *testing.T) {
		// Create a stateless file and wrap it. A link count and
		// inode number should be added. As the file is
		// stateless, the reported link count uses a placeholder
		// value. It does have a link count under the hood to
		// determine when the file no longer needs to be
		// resolvable.
		//
		// The inode number of the leaf corresponds with the
		// FNV-1a hash of "Hello", using 0x6aae40a05f45b861 as
		// the offset basis.
		baseLeaf := mock.NewMockLinkableLeaf(ctrl)
		baseLeaf.EXPECT().VirtualGetAttributes(ctx, virtual.AttributesMaskChangeID|virtual.AttributesMaskSizeBytes, gomock.Any()).
			Do(func(ctx context.Context, attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetChangeID(0)
				attributes.SetSizeBytes(123)
			}).AnyTimes()

		randomNumberGenerator.EXPECT().Uint64().Return(uint64(0x6aae40a05f45b861))
		wrappedLeaf := handleAllocator.
			New().
			AsStatelessAllocator().
			New(bytes.NewBuffer([]byte("Hello"))).
			AsLinkableLeaf(baseLeaf)

		fileHandle := []byte{0x0f, 0x81, 0x5c, 0x1c, 0xc7, 0x04, 0xac, 0x2f}
		var attr1 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr1)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileHandle(fileHandle).
				SetInodeNumber(0x2fac04c71c5c810f).
				SetLinkCount(virtual.StatelessLeafLinkCount).
				SetSizeBytes(123),
			&attr1,
		)

		// The leaf should be resolvable.
		resolvedChild, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.DirectoryChild{}.FromLeaf(wrappedLeaf), resolvedChild)

		// Hardlinking should have no visible effect, even
		// though a link count under the hood is adjusted.
		require.Equal(t, virtual.StatusOK, wrappedLeaf.Link())

		var attr2 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr2)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileHandle(fileHandle).
				SetInodeNumber(0x2fac04c71c5c810f).
				SetLinkCount(virtual.StatelessLeafLinkCount).
				SetSizeBytes(123),
			&attr2,
		)

		// Unlinking it twice should cause the underlying leaf
		// node to be unlinked. It should then no longer be
		// resolvable.
		wrappedLeaf.Unlink()
		baseLeaf.EXPECT().Unlink()
		wrappedLeaf.Unlink()

		var attr3 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr3)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileHandle(fileHandle).
				SetInodeNumber(0x2fac04c71c5c810f).
				SetLinkCount(virtual.StatelessLeafLinkCount).
				SetSizeBytes(123),
			&attr3,
		)

		_, s = handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusErrStale, s)

		// Attempting to link it again should fail, as files
		// cannot be brought back after being unlinked.
		require.Equal(t, virtual.StatusErrStale, wrappedLeaf.Link())

		var attr4 virtual.Attributes
		wrappedLeaf.VirtualGetAttributes(ctx, attributesMask, &attr4)
		require.Equal(
			t,
			(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileHandle(fileHandle).
				SetInodeNumber(0x2fac04c71c5c810f).
				SetLinkCount(virtual.StatelessLeafLinkCount).
				SetSizeBytes(123),
			&attr4,
		)
	})
}

// stubLinkableLeaf is a minimal implementation of LinkableLeaf. Unlike
// mocks, it does not serialize calls, making it suitable for testing
// and benchmarking concurrent access. Only the methods called by
// nfsStatefulLinkableLeaf in the tests below are implemented.
type stubLinkableLeaf struct {
	virtual.LinkableLeaf
	unlinkCount atomic.Uint32
}

func (*stubLinkableLeaf) VirtualGetAttributes(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
	attributes.SetChangeID(7)
}

func (l *stubLinkableLeaf) Unlink() {
	l.unlinkCount.Add(1)
}

func TestNFSHandleAllocatorStatefulLinkableLeafConcurrency(t *testing.T) {
	ctx := context.Background()
	handleAllocator := virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())

	getLinkCountAndChangeID := func(leaf virtual.Node) (uint32, uint64) {
		var attributes virtual.Attributes
		leaf.VirtualGetAttributes(ctx, virtual.AttributesMaskChangeID|virtual.AttributesMaskLinkCount, &attributes)
		return attributes.GetLinkCount(), attributes.GetChangeID()
	}
	getFileHandle := func(leaf virtual.Node) []byte {
		var attributes virtual.Attributes
		leaf.VirtualGetAttributes(ctx, virtual.AttributesMaskFileHandle, &attributes)
		return attributes.GetFileHandle()
	}

	t.Run("LinkUnlinkGetAttributes", func(t *testing.T) {
		// Concurrently add and remove links, while getting the
		// attributes of the file. As the file keeps its
		// original link, its link count should never drop to
		// zero, and the change ID should never decrease.
		baseLeaf := &stubLinkableLeaf{}
		wrappedLeaf := handleAllocator.New().AsLinkableLeaf(baseLeaf)
		fileHandle := getFileHandle(wrappedLeaf)

		const goroutines = 8
		const iterations = 20000
		var wg sync.WaitGroup
		for i := 0; i < goroutines; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for j := 0; j < iterations; j++ {
					if s := wrappedLeaf.Link(); s != virtual.StatusOK {
						t.Errorf("Link() returned %d", s)
					}
					wrappedLeaf.Unlink()
				}
			}()
			go func() {
				defer wg.Done()
				previousChangeID := uint64(0)
				for j := 0; j < iterations; j++ {
					linkCount, changeID := getLinkCountAndChangeID(wrappedLeaf)
					if linkCount < 1 || linkCount > goroutines+1 {
						t.Errorf("Link count %d is out of range", linkCount)
					}
					if changeID < previousChangeID {
						t.Errorf("Change ID decreased from %d to %d", previousChangeID, changeID)
					}
					previousChangeID = changeID
				}
			}()
		}
		wg.Wait()

		// Every call to Link() and Unlink() should have
		// incremented the change ID.
		linkCount, changeID := getLinkCountAndChangeID(wrappedLeaf)
		require.Equal(t, uint32(1), linkCount)
		require.Equal(t, uint64(7+2*goroutines*iterations), changeID)
		resolvedChild, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.DirectoryChild{}.FromLeaf(wrappedLeaf), resolvedChild)
		require.Equal(t, uint32(0), baseLeaf.unlinkCount.Load())

		// Removing the last link should cause the underlying
		// file to be unlinked, and cause the file to no longer
		// be resolvable. It should not be possible to link it
		// once again.
		wrappedLeaf.Unlink()
		require.Equal(t, uint32(1), baseLeaf.unlinkCount.Load())
		_, s = handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
		require.Equal(t, virtual.StatusErrStale, s)
		require.Equal(t, virtual.StatusErrStale, wrappedLeaf.Link())
		linkCount, changeID = getLinkCountAndChangeID(wrappedLeaf)
		require.Equal(t, uint32(0), linkCount)
		require.Equal(t, uint64(7+2*goroutines*iterations+1), changeID)
	})

	t.Run("LastUnlinkRacingLink", func(t *testing.T) {
		// Let the removal of the last link race with attempts
		// to add links and to resolve the file. Regardless of
		// the order in which these happen, the underlying file
		// should be unlinked exactly once, and resolving should
		// never yield a file whose link count is zero.
		for i := 0; i < 1000; i++ {
			baseLeaf := &stubLinkableLeaf{}
			wrappedLeaf := handleAllocator.New().AsLinkableLeaf(baseLeaf)
			fileHandle := getFileHandle(wrappedLeaf)

			const goroutines = 4
			var wg sync.WaitGroup
			wg.Add(2*goroutines + 1)
			go func() {
				defer wg.Done()
				wrappedLeaf.Unlink()
			}()
			for j := 0; j < goroutines; j++ {
				go func() {
					defer wg.Done()
					if wrappedLeaf.Link() == virtual.StatusOK {
						wrappedLeaf.Unlink()
					}
				}()
				// A resolved file may only have a link
				// count of zero if its last link was removed
				// after resolving it. It should then no
				// longer be resolvable.
				go func() {
					defer wg.Done()
					if resolvedChild, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle)); s == virtual.StatusOK {
						_, resolvedLeaf := resolvedChild.GetPair()
						if linkCount, _ := getLinkCountAndChangeID(resolvedLeaf); linkCount == 0 {
							if _, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle)); s != virtual.StatusErrStale {
								t.Errorf("File with link count zero is still resolvable")
							}
						}
					}
				}()
			}
			wg.Wait()

			require.Equal(t, uint32(1), baseLeaf.unlinkCount.Load())
			_, s := handleAllocator.ResolveHandle(bytes.NewBuffer(fileHandle))
			require.Equal(t, virtual.StatusErrStale, s)
			require.Equal(t, virtual.StatusErrStale, wrappedLeaf.Link())
		}
	})
}

// BenchmarkNFSHandleAllocatorStatefulLinkableLeafGetAttributes measures
// the cost of getting the attributes of stateful files that are
// allocated by the same NFS handle allocator, as is the case for files
// in build directories that share the same mount. Run it with:
//
//	bazel test //pkg/filesystem/virtual:virtual_test \
//	    --test_arg=-test.run='^$' \
//	    --test_arg=-test.bench=StatefulLinkableLeaf \
//	    --test_arg=-test.cpu=1,4 --test_output=all
func BenchmarkNFSHandleAllocatorStatefulLinkableLeafGetAttributes(b *testing.B) {
	handleAllocator := virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	b.RunParallel(func(pb *testing.PB) {
		leaf := handleAllocator.New().AsLinkableLeaf(&stubLinkableLeaf{})
		ctx := context.Background()
		var attributes virtual.Attributes
		for pb.Next() {
			leaf.VirtualGetAttributes(ctx, virtual.AttributesMaskChangeID|virtual.AttributesMaskLinkCount, &attributes)
		}
	})
}
