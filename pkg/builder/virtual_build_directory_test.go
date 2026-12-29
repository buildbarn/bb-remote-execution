package builder_test

import (
	"context"
	"syscall"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

// failingPrepopulatedDirectory is a PrepopulatedDirectory in which no
// children can be created.
type failingPrepopulatedDirectory struct {
	virtual.PrepopulatedDirectory
}

func (failingPrepopulatedDirectory) CreateChildren(children map[path.Component]virtual.InitialChild, overwrite bool) error {
	return syscall.EEXIST
}

func TestVirtualBuildDirectoryMergeDirectoryContentsFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Leaves should be unlinked if they cannot be placed in the
	// build directory.
	rootDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	directoryFetcher.EXPECT().GetDirectory(ctx, rootDigest).Return(&remoteexecution.Directory{
		Directories: []*remoteexecution.DirectoryNode{
			{
				Name: "directory",
				Digest: &remoteexecution.Digest{
					Hash:      "6fc422233a40a75a1f028e11c3cd1140",
					SizeBytes: 7,
				},
			},
		},
		Symlinks: []*remoteexecution.SymlinkNode{
			{Name: "symlink", Target: "target"},
		},
	}, nil)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	symlink := mock.NewMockLinkableLeaf(ctrl)
	symlinkFactory.EXPECT().LookupSymlink(gomock.Any()).Return(symlink, nil)
	symlink.EXPECT().Unlink()

	buildDirectory := builder.NewVirtualBuildDirectory(
		failingPrepopulatedDirectory{},
		directoryFetcher,
		cas.ReadInfo{},
		/* blobUploader = */ nil,
		symlinkFactory,
		/* characterDeviceFactory = */ nil,
		virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator),
		/* defaultAttributesSetter = */ nil,
		/* clock = */ nil,
	)
	require.Equal(t, syscall.EEXIST, buildDirectory.MergeDirectoryContents(ctx, mock.NewMockErrorLogger(ctrl), rootDigest, nil))
}
