package virtual_test

import (
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func TestDirectoryRefreshingHandleAllocator(t *testing.T) {
	ctrl := gomock.NewController(t)

	baseHandleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	var refreshedPaths []string
	handleAllocator := virtual.NewDirectoryRefreshingHandleAllocator(baseHandleAllocator, func(directoryPath string) {
		refreshedPaths = append(refreshedPaths, filepath.ToSlash(directoryPath))
	})
	newHandle := func(directory virtual.Directory) (*mock.MockStatefulDirectoryHandle, virtual.StatefulDirectoryHandle) {
		baseHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
		baseHandleAllocator.EXPECT().New().Return(baseHandleAllocation)
		baseHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
		baseHandleAllocation.EXPECT().AsStatefulDirectory(directory).Return(baseHandle)
		return baseHandle, handleAllocator.New().AsStatefulDirectory(directory)
	}

	rootDirectory := mock.NewMockVirtualDirectory(ctrl)
	rootDirectory.EXPECT().VirtualLookupParent().DoAndReturn(virtual.LookupRootDirectoryParent).AnyTimes()
	baseRootHandle, rootHandle := newHandle(rootDirectory)
	directoryA := mock.NewMockVirtualDirectory(ctrl)
	directoryB := mock.NewMockVirtualDirectory(ctrl)
	baseHandleB, handleB := newHandle(directoryB)

	expectLocation := func(directory *mock.MockVirtualDirectory, parent virtual.Directory, name string) {
		directory.EXPECT().VirtualLookupParent().Return(parent, path.MustNewComponent(name), virtual.StatusOK)
	}
	requireRefreshed := func(t *testing.T, baseHandle *mock.MockStatefulDirectoryHandle, handle virtual.StatefulDirectoryHandle, expectedPaths ...string) {
		refreshedPaths = nil
		names := []path.Component{path.MustNewComponent("entry1"), path.MustNewComponent("entry2")}
		baseHandle.EXPECT().NotifyEntries(names)
		handle.NotifyEntries(names)
		require.Equal(t, expectedPaths, refreshedPaths)
	}

	t.Run("NotCached", func(t *testing.T) {
		// If the file handle has not been requested, the client
		// can't have cached the directory.
		var attributes virtual.Attributes
		baseHandleB.EXPECT().GetAttributes(virtual.AttributesMaskInodeNumber, &attributes)
		handleB.GetAttributes(virtual.AttributesMaskInodeNumber, &attributes)
		requireRefreshed(t, baseHandleB, handleB)
	})

	var attributes virtual.Attributes
	baseRootHandle.EXPECT().GetAttributes(virtual.AttributesMaskFileHandle, &attributes)
	rootHandle.GetAttributes(virtual.AttributesMaskFileHandle, &attributes)
	baseHandleB.EXPECT().GetAttributes(virtual.AttributesMaskFileHandle, &attributes)
	handleB.GetAttributes(virtual.AttributesMaskFileHandle, &attributes)

	t.Run("Root", func(t *testing.T) {
		requireRefreshed(t, baseRootHandle, rootHandle, "")
	})

	t.Run("Child", func(t *testing.T) {
		// Regardless of the number of entries, the directory
		// only needs to be refreshed once.
		expectLocation(directoryB, directoryA, "b")
		expectLocation(directoryA, rootDirectory, "a")
		expectLocation(directoryB, directoryA, "b")
		expectLocation(directoryA, rootDirectory, "a")
		requireRefreshed(t, baseHandleB, handleB, "a/b")
	})

	t.Run("RenamedWhileRefreshing", func(t *testing.T) {
		// The directory should be refreshed once more, using
		// its new path.
		expectLocation(directoryB, directoryA, "b")
		expectLocation(directoryA, rootDirectory, "a")
		expectLocation(directoryB, rootDirectory, "c")
		expectLocation(directoryB, rootDirectory, "c")
		requireRefreshed(t, baseHandleB, handleB, "a/b", "c")
	})

	t.Run("UnknownParent", func(t *testing.T) {
		expectLocation(directoryB, directoryA, "b")
		directoryA.EXPECT().VirtualLookupParent().Return(nil, path.Component{}, virtual.StatusErrNoEnt)
		requireRefreshed(t, baseHandleB, handleB)
	})
}
