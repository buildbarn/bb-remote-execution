package virtual_test

import (
	"context"
	"os"
	"regexp"
	"sort"
	"syscall"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

const inMemoryPrepopulatedDirectoryAttributesMask = virtual.AttributesMaskChangeID |
	virtual.AttributesMaskFileType |
	virtual.AttributesMaskHasNamedAttributes |
	virtual.AttributesMaskInodeNumber |
	virtual.AttributesMaskIsInNamedAttributeDirectory |
	virtual.AttributesMaskLastDataModificationTime |
	virtual.AttributesMaskLinkCount |
	virtual.AttributesMaskPermissions |
	virtual.AttributesMaskSizeBytes

const specialFileAttributesMask = virtual.AttributesMaskChangeID |
	virtual.AttributesMaskFileType |
	virtual.AttributesMaskHasNamedAttributes |
	virtual.AttributesMaskInodeNumber |
	virtual.AttributesMaskLinkCount |
	virtual.AttributesMaskPermissions |
	virtual.AttributesMaskSizeBytes

func inMemoryPrepopulatedDirectoryExpectMkdir(ctrl *gomock.Controller, handleAllocator *mock.MockStatefulHandleAllocator) *mock.MockStatefulDirectoryHandle {
	handleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(handleAllocation)
	directoryHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	handleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(directoryHandle)
	return directoryHandle
}

var hiddenFilesPatternForTesting = regexp.MustCompile("^\\._")

func TestInMemoryPrepopulatedDirectoryLookupChildNonExistent(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	_, err := d.LookupChild(path.MustNewComponent("nonexistent"))
	require.True(t, os.IsNotExist(err))
}

func TestInMemoryPrepopulatedDirectoryLookupChildFile(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))

	child, err := d.LookupChild(path.MustNewComponent("file"))
	require.NoError(t, err)
	require.Equal(t, virtual.PrepopulatedDirectoryChild{}.FromLeaf(leaf), child)
}

func TestInMemoryPrepopulatedDirectoryLookupChildDirectory(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("subdir"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))

	child, err := d.LookupChild(path.MustNewComponent("subdir"))
	require.NoError(t, err)

	childDirectory, childLeaf := child.GetPair()
	require.NotNil(t, childDirectory)
	require.Nil(t, childLeaf)
}

func TestInMemoryPrepopulatedDirectoryLookupAllChildrenFailure(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("subdir"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
	}, false))

	child, err := d.LookupChild(path.MustNewComponent("subdir"))
	require.NoError(t, err)

	childDirectory, childLeaf := child.GetPair()
	require.NotNil(t, childDirectory)
	require.Nil(t, childLeaf)

	// When LookupAllChildren() is called in an uninitialized
	// directory and initialization fails, the error should be
	// propagated to the caller.
	initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).
		Return(nil, status.Error(codes.Internal, "Network error"))
	_, _, err = childDirectory.LookupAllChildren()
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Network error"), err)
}

func TestInMemoryPrepopulatedDirectoryLookupAllChildrenSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Populate the directory with files and directories.
	leaf1 := mock.NewMockLinkableLeaf(ctrl)
	leaf2 := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("leaf1"):   virtual.InitialChild{}.FromLeaf(leaf1),
		path.MustNewComponent("._leaf2"): virtual.InitialChild{}.FromLeaf(leaf2),
	}, false))

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	subdir1, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("subdir1"))
	require.NoError(t, err)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	subdir2, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("subdir2"))
	require.NoError(t, err)

	// All children should be returned in sorted order. Hidden
	// entries should be omitted.
	directories, leaves, err := d.LookupAllChildren()
	require.NoError(t, err)
	require.Equal(t, []virtual.DirectoryPrepopulatedDirEntry{
		{Name: path.MustNewComponent("subdir1"), Child: subdir1},
		{Name: path.MustNewComponent("subdir2"), Child: subdir2},
	}, directories)
	require.Equal(t, []virtual.LeafPrepopulatedDirEntry{
		{Name: path.MustNewComponent("leaf1"), Child: leaf1},
	}, leaves)
}

func TestInMemoryPrepopulatedDirectoryReadDir(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Prepare file system.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	leaf1 := mock.NewMockLinkableLeaf(ctrl)
	leaf2 := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("directory"):     virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
		path.MustNewComponent("file"):          virtual.InitialChild{}.FromLeaf(leaf1),
		path.MustNewComponent("._hidden_file"): virtual.InitialChild{}.FromLeaf(leaf2),
	}, false))

	// Validate directory listing.
	leaf1.EXPECT().VirtualGetAttributes(
		gomock.Any(),
		virtual.AttributesMaskFileType|virtual.AttributesMaskPermissions,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetPermissions(virtual.PermissionsRead)
	})
	files, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, files,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("directory"), filesystem.FileTypeDirectory, false),
			filesystem.NewFileInfo(path.MustNewComponent("file"), filesystem.FileTypeRegularFile, false),
		})
}

func TestInMemoryPrepopulatedDirectoryRemoveNonExistent(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	require.True(t, os.IsNotExist(d.Remove(path.MustNewComponent("nonexistent"))))
}

func TestInMemoryPrepopulatedDirectoryRemoveDirectory(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	subdirHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("directory"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))

	// Test that removing a directory through filesystem.Directory
	// also triggers FUSE invalidations.
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("directory"))
	subdirHandle.EXPECT().Release()
	require.NoError(t, d.Remove(path.MustNewComponent("directory")))
}

func TestInMemoryPrepopulatedDirectoryRemoveDirectoryNotEmpty(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("directory"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
	}, false))
	leaf := mock.NewMockLinkableLeaf(ctrl)
	initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(leaf),
	}, nil)

	require.Equal(t, syscall.ENOTEMPTY, d.Remove(path.MustNewComponent("directory")))
}

func TestInMemoryPrepopulatedDirectoryRemoveFile(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))

	leaf.EXPECT().Unlink()
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("file"))
	require.NoError(t, d.Remove(path.MustNewComponent("file")))
}

// TODO: Add testing coverage for RemoveAll().

func TestInMemoryPrepopulatedDirectoryCreateChildrenSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)

	// Initial parent directory.
	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Merge another directory and file into it.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	subdirectoryFetcher := mock.NewMockInitialContentsFetcher(ctrl)
	topLevelFile := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("dir"):  virtual.InitialChild{}.FromDirectory(subdirectoryFetcher),
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(topLevelFile),
	}, false))

	// Validate top-level directory listing.
	topLevelFile.EXPECT().VirtualGetAttributes(
		gomock.Any(),
		virtual.AttributesMaskFileType|virtual.AttributesMaskPermissions,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite)
	})
	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("dir"), filesystem.FileTypeDirectory, false),
			filesystem.NewFileInfo(path.MustNewComponent("file"), filesystem.FileTypeRegularFile, false),
		})

	// Validate subdirectory listing.
	child, err := d.LookupChild(path.MustNewComponent("dir"))
	require.NoError(t, err)
	subdirectoryFile := mock.NewMockLinkableLeaf(ctrl)
	subdirectoryFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(subdirectoryFile),
	}, nil)
	subdirectoryFile.EXPECT().VirtualGetAttributes(
		gomock.Any(),
		virtual.AttributesMaskFileType|virtual.AttributesMaskPermissions,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite)
	})
	subdirectory, _ := child.GetPair()
	entries, err = subdirectory.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("file"), filesystem.FileTypeRegularFile, false),
		})
}

func TestInMemoryPrepopulatedDirectoryCreateChildrenInRemovedDirectory(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a reference to a removed child directory.
	childHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("directory"))
	require.NoError(t, err)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("directory"))
	childHandle.EXPECT().Release()
	require.NoError(t, d.Remove(path.MustNewComponent("directory")))

	// Merging files into the removed directory should fail.
	require.Equal(t, syscall.ENOENT, child.CreateChildren(map[path.Component]virtual.InitialChild{}, false))
}

func TestInMemoryPrepopulatedDirectoryInstallHooks(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Initial top-level directory with custom hooks installed.
	fileAllocator1 := mock.NewMockFileAllocator(ctrl)
	symlinkFactory1 := mock.NewMockSymlinkFactory(ctrl)
	errorLogger1 := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter1 := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator1, symlinkFactory1, errorLogger1, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter1.Call, virtual.NoNamedAttributesFactory)
	fileAllocator2 := mock.NewMockFileAllocator(ctrl)
	symlinkFactory2 := mock.NewMockSymlinkFactory(ctrl)
	errorLogger2 := mock.NewMockErrorLogger(ctrl)
	defaultAttributesSetter2 := mock.NewMockDefaultAttributesSetter(ctrl)
	d.InstallHooks(fileAllocator2, symlinkFactory2, errorLogger2, defaultAttributesSetter2.Call, virtual.NoNamedAttributesFactory)

	// Validate that the top-level directory uses both the new file
	// allocator and error logger.
	errorLogger2.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to create new file: Disk is full")))
	fileAllocator2.EXPECT().NewFile(pool.ZeroHoleSource, false, uint64(0), virtual.ShareMaskWrite).
		Return(nil, status.Error(codes.Internal, "Disk is full"))
	var attr virtual.Attributes
	_, _, _, s := d.VirtualOpenChild(
		ctx,
		path.MustNewComponent("foo"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMask(0),
		&attr,
	)
	require.Equal(t, virtual.StatusErrIO, s)

	// Validate that symlinks uses the new symlink allocator
	// and error logger as well.
	symlinkLeaf := mock.NewMockLinkableLeaf(ctrl)
	symlinkFactory2.EXPECT().LookupSymlink(path.UNIXFormat.NewParser("target")).Return(symlinkLeaf, nil)
	symlinkLeaf.EXPECT().VirtualGetAttributes(
		ctx,
		virtual.AttributesMaskInodeNumber,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetInodeNumber(3)
	})
	var out virtual.Attributes
	actualLeaf, changeInfo, s := d.VirtualMknod(
		ctx,
		path.MustNewComponent("symlink"),
		(&virtual.Attributes{}).
			SetFileType(filesystem.FileTypeSymlink).
			SetSymlinkTarget(path.UNIXFormat.NewParser("target")),
		virtual.AttributesMaskInodeNumber,
		&out,
	)
	require.Equal(t, virtual.StatusOK, s)
	require.NotNil(t, actualLeaf)
	require.Equal(t, virtual.ChangeInfo{
		Before: 0,
		After:  1,
	}, changeInfo)
	require.Equal(t, (&virtual.Attributes{}).SetInodeNumber(3), &out)

	// Validate that a subdirectory uses the new file allocator
	// and error logger as well.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("dir"))
	require.NoError(t, err)
	errorLogger2.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to create new file: Disk is full")))
	fileAllocator2.EXPECT().NewFile(pool.ZeroHoleSource, false, uint64(0), virtual.ShareMaskWrite).
		Return(nil, status.Error(codes.Internal, "Disk is full"))
	_, _, _, s = child.VirtualOpenChild(
		ctx,
		path.MustNewComponent("foo"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMask(0),
		&attr,
	)
	require.Equal(t, virtual.StatusErrIO, s)
}

func TestInMemoryPrepopulatedDirectoryFilterChildren(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// In the initial state, InMemoryPrepopulatedDirectory will have
	// an EmptyInitialContentsFetcher associated with it.
	childFilter1 := mock.NewMockChildFilter(ctrl)
	childFilter1.EXPECT().Call(virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher), gomock.Any()).Return(true)
	require.NoError(t, d.FilterChildren(childFilter1.Call))

	// After attempting to access the directory's contents, the
	// InitialContentsFetcher should be evaluated. Successive
	// FilterChildren() calls will no longer report it.
	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Empty(t, entries)

	childFilter2 := mock.NewMockChildFilter(ctrl)
	require.NoError(t, d.FilterChildren(childFilter2.Call))

	// Create some children and call FilterChildren() again. All
	// children should be reported. Remove some of them.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	directory1 := mock.NewMockInitialContentsFetcher(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	directory2 := mock.NewMockInitialContentsFetcher(ctrl)
	leaf1 := mock.NewMockLinkableLeaf(ctrl)
	leaf2 := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("directory1"): virtual.InitialChild{}.FromDirectory(directory1),
		path.MustNewComponent("directory2"): virtual.InitialChild{}.FromDirectory(directory2),
		path.MustNewComponent("leaf1"):      virtual.InitialChild{}.FromLeaf(leaf1),
		path.MustNewComponent("leaf2"):      virtual.InitialChild{}.FromLeaf(leaf2),
	}, false))

	childFilter3 := mock.NewMockChildFilter(ctrl)
	childFilter3.EXPECT().Call(virtual.InitialChild{}.FromDirectory(directory1), gomock.Any()).
		DoAndReturn(func(initialChild virtual.InitialChild, remove func() error) bool {
			require.NoError(t, remove())
			return true
		})
	childFilter3.EXPECT().Call(virtual.InitialChild{}.FromDirectory(directory2), gomock.Any()).Return(true)
	childFilter3.EXPECT().Call(virtual.InitialChild{}.FromLeaf(leaf1), gomock.Any()).
		DoAndReturn(func(initialChild virtual.InitialChild, remove func() error) bool {
			leaf1.EXPECT().Unlink()
			dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("leaf1"))
			require.NoError(t, remove())
			return true
		})
	childFilter3.EXPECT().Call(virtual.InitialChild{}.FromLeaf(leaf2), gomock.Any()).Return(true)
	require.NoError(t, d.FilterChildren(childFilter3.Call))

	// Another call to FilterChildren() should only report the
	// children that were not removed previously.
	childFilter4 := mock.NewMockChildFilter(ctrl)
	childFilter4.EXPECT().Call(virtual.InitialChild{}.FromDirectory(directory2), gomock.Any()).Return(true)
	childFilter4.EXPECT().Call(virtual.InitialChild{}.FromLeaf(leaf2), gomock.Any()).Return(true)
	require.NoError(t, d.FilterChildren(childFilter4.Call))
}

// recordingChangeObserver records the calls made against a
// ChangeObserver as strings.
type recordingChangeObserver struct {
	names  map[virtual.PrepopulatedDirectory]string
	events []string
}

func newRecordingChangeObserver() *recordingChangeObserver {
	return &recordingChangeObserver{names: map[virtual.PrepopulatedDirectory]string{}}
}

func (o *recordingChangeObserver) name(d virtual.PrepopulatedDirectory) string {
	if name, ok := o.names[d]; ok {
		return name
	}
	return "?"
}

func (o *recordingChangeObserver) EntryAdded(directory virtual.PrepopulatedDirectory, name path.Component, child virtual.PrepopulatedDirectoryChild, reason virtual.EntryAddedReason) {
	event := "add " + o.name(directory) + "/" + name.String()
	switch reason {
	case virtual.EntryLinked:
		event += " linked"
	case virtual.EntryMoved:
		event += " moved"
	case virtual.EntryMovedFromOtherHierarchy:
		event += " from other hierarchy"
	}
	o.events = append(o.events, event)
}

func (o *recordingChangeObserver) EntryRemoved(directory virtual.PrepopulatedDirectory, name path.Component, child virtual.PrepopulatedDirectoryChild, moved bool) {
	event := "remove " + o.name(directory) + "/" + name.String()
	if moved {
		event += " moved"
	}
	o.events = append(o.events, event)
}

func (o *recordingChangeObserver) InitialContentsDiscarded(directory virtual.PrepopulatedDirectory) {
	o.events = append(o.events, "discard "+o.name(directory))
}

func (o *recordingChangeObserver) takeEvents() []string {
	events := o.events
	o.events = nil
	return events
}

func TestInMemoryPrepopulatedDirectoryChangeObserver(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)
	observer := newRecordingChangeObserver()
	observer.names[d] = "root"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	// Creating children is reported.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	subdirectoryFetcher := mock.NewMockInitialContentsFetcher(ctrl)
	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("subdirectory"): virtual.InitialChild{}.FromDirectory(subdirectoryFetcher),
		path.MustNewComponent("file"):         virtual.InitialChild{}.FromLeaf(leaf),
	}, false))
	require.ElementsMatch(t, []string{"add root/file", "add root/subdirectory"}, observer.takeEvents())

	// Loading the initial contents of a directory is not.
	nestedLeaf := mock.NewMockLinkableLeaf(ctrl)
	subdirectoryFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("nested"): virtual.InitialChild{}.FromLeaf(nestedLeaf),
	}, nil)
	child, err := d.LookupChild(path.MustNewComponent("subdirectory"))
	require.NoError(t, err)
	subdirectory, _ := child.GetPair()
	require.NotNil(t, subdirectory)
	observer.names[subdirectory] = "subdirectory"
	nested, err := subdirectory.LookupChild(path.MustNewComponent("nested"))
	require.NoError(t, err)
	require.Equal(t, virtual.PrepopulatedDirectoryChild{}.FromLeaf(nestedLeaf), nested)
	require.Empty(t, observer.takeEvents())

	// Changes anywhere in the hierarchy are reported, with the
	// directory in which they are made.
	require.NoError(t, subdirectory.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("added"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
	}, false))
	require.Equal(t, []string{"add subdirectory/added"}, observer.takeEvents())

	// Removing a child is reported.
	leaf.EXPECT().Unlink()
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("file"))
	require.NoError(t, d.Remove(path.MustNewComponent("file")))
	require.Equal(t, []string{"remove root/file"}, observer.takeEvents())
}

func TestInMemoryPrepopulatedDirectoryChangeObserverUnloadedContentsDiscarded(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)
	observer := newRecordingChangeObserver()
	observer.names[d] = "root"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("tree"): virtual.InitialChild{}.FromDirectory(mock.NewMockInitialContentsFetcher(ctrl)),
	}, false))
	observer.takeEvents()

	// Remove the contents of a directory whose initial contents
	// were never loaded, as bb_clientd does with a tree artifact
	// whose Tree is no longer present in the CAS. The directory
	// loses its children without them being reported one by one.
	require.NoError(t, d.FilterChildren(func(node virtual.InitialChild, remove virtual.ChildRemover) bool {
		if directory, _ := node.GetPair(); directory != nil {
			require.NoError(t, remove())
		}
		return true
	}))
	// The directory has no name in the observer, as naming it
	// would require loading it.
	require.Equal(t, []string{"discard ?"}, observer.takeEvents())

	child, err := d.LookupChild(path.MustNewComponent("tree"))
	require.NoError(t, err)
	tree, _ := child.GetPair()
	directories, leaves, err := tree.LookupAllChildren()
	require.NoError(t, err)
	require.Empty(t, directories)
	require.Empty(t, leaves)
}

func TestInMemoryPrepopulatedDirectoryChangeObserverRename(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	newDirectory := func() virtual.PrepopulatedDirectory {
		handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		return virtual.NewInMemoryPrepopulatedDirectory(mock.NewMockFileAllocator(ctrl), mock.NewMockSymlinkFactory(ctrl), mock.NewMockErrorLogger(ctrl), handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, mock.NewMockDefaultAttributesSetter(ctrl).Call, virtual.NoNamedAttributesFactory)
	}
	d1 := newDirectory()
	d2 := newDirectory()
	observer1 := newRecordingChangeObserver()
	observer1.names[d1] = "d1"
	d1.(virtual.ChangeObservingDirectory).SetChangeObserver(observer1)
	observer2 := newRecordingChangeObserver()
	observer2.names[d2] = "d2"
	d2.(virtual.ChangeObservingDirectory).SetChangeObserver(observer2)

	replaced := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d2.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("replaced"): virtual.InitialChild{}.FromLeaf(replaced),
	}, false))
	require.NoError(t, d1.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("a"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
		path.MustNewComponent("b"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
		path.MustNewComponent("c"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
	}, false))
	observer1.takeEvents()
	observer2.takeEvents()

	// A rename within a hierarchy is reported as a move.
	_, _, s := d1.VirtualRename(ctx, path.MustNewComponent("c"), d1, path.MustNewComponent("renamed"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, []string{"remove d1/c moved", "add d1/renamed moved"}, observer1.takeEvents())

	// Moving a file into another hierarchy is reported to the
	// observers of both, each with its own side of the change.
	_, _, s = d1.VirtualRename(ctx, path.MustNewComponent("a"), d2, path.MustNewComponent("added"))
	require.Equal(t, virtual.StatusOK, s)
	// The file is gone from the first hierarchy, so it is reported
	// there as removed, not as moved.
	require.Equal(t, []string{"remove d1/a"}, observer1.takeEvents())
	require.Equal(t, []string{"add d2/added from other hierarchy"}, observer2.takeEvents())

	// The same holds when the file replaces another one, which is
	// reported as removed.
	replaced.EXPECT().Unlink()
	_, _, s = d1.VirtualRename(ctx, path.MustNewComponent("b"), d2, path.MustNewComponent("replaced"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, []string{"remove d1/b"}, observer1.takeEvents())
	require.Equal(t, []string{"remove d2/replaced", "add d2/replaced from other hierarchy"}, observer2.takeEvents())
}

func TestInMemoryPrepopulatedDirectoryChangeObserverLink(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	d := virtual.NewInMemoryPrepopulatedDirectory(mock.NewMockFileAllocator(ctrl), mock.NewMockSymlinkFactory(ctrl), mock.NewMockErrorLogger(ctrl), handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, mock.NewMockDefaultAttributesSetter(ctrl).Call, virtual.NoNamedAttributesFactory)
	observer := newRecordingChangeObserver()
	observer.names[d] = "d"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	// A hard link may refer to a leaf of any hierarchy, so it is
	// reported as linked, not as created.
	leaf := mock.NewMockLinkableLeaf(ctrl)
	leaf.EXPECT().Link().Return(virtual.StatusOK)
	leaf.EXPECT().VirtualGetAttributes(gomock.Any(), gomock.Any(), gomock.Any())
	var out virtual.Attributes
	_, s := d.VirtualLink(ctx, path.MustNewComponent("link"), leaf, 0, &out)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, []string{"add d/link linked"}, observer.takeEvents())

	// Operations that fail report nothing.
	_, _, s = d.VirtualRename(ctx, path.MustNewComponent("nonexistent"), d, path.MustNewComponent("renamed"))
	require.Equal(t, virtual.StatusErrNoEnt, s)
	_, s = d.VirtualLink(ctx, path.MustNewComponent("link"), leaf, 0, &out)
	require.Equal(t, virtual.StatusErrExist, s)
	require.Empty(t, observer.takeEvents())
}

func TestInMemoryPrepopulatedDirectoryCaseInsensitive(t *testing.T) {
	ctrl := gomock.NewController(t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseInsensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("MyFile"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	_, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("MyDir"))
	require.NoError(t, err)

	t.Run("LookupChildFileWithDifferentCase", func(t *testing.T) {
		child, err := d.LookupChild(path.MustNewComponent("myfile"))
		require.NoError(t, err)
		require.Equal(t, virtual.PrepopulatedDirectoryChild{}.FromLeaf(leaf), child)
	})

	t.Run("LookupChildDirectoryWithDifferentCase", func(t *testing.T) {
		child, err := d.LookupChild(path.MustNewComponent("MYDIR"))
		require.NoError(t, err)

		childDirectory, childLeaf := child.GetPair()
		require.NotNil(t, childDirectory)
		require.Nil(t, childLeaf)
	})

	t.Run("CreateChildrenCollision", func(t *testing.T) {
		// Existing children should be left in place, even if
		// overwriting is enabled.
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Children \"MyFile\" and \"myfile\" have the same name on this file system"), d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("MyFile"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
			path.MustNewComponent("myfile"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
		}, true))

		child, err := d.LookupChild(path.MustNewComponent("MyFile"))
		require.NoError(t, err)
		require.Equal(t, virtual.PrepopulatedDirectoryChild{}.FromLeaf(leaf), child)
	})

	t.Run("InitialContentsCollision", func(t *testing.T) {
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("Subdir"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))
		child, err := d.LookupChild(path.MustNewComponent("Subdir"))
		require.NoError(t, err)
		childDirectory, _ := child.GetPair()

		leaf1 := mock.NewMockLinkableLeaf(ctrl)
		leaf2 := mock.NewMockLinkableLeaf(ctrl)
		initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("Foo"): virtual.InitialChild{}.FromLeaf(leaf1),
			path.MustNewComponent("foo"): virtual.InitialChild{}.FromLeaf(leaf2),
		}, nil)
		leaf1.EXPECT().Unlink()
		leaf2.EXPECT().Unlink()

		_, err = childDirectory.ReadDir()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Children \"Foo\" and \"foo\" have the same name on this file system"), err)
	})
}

func TestInMemoryPrepopulatedDirectoryVirtualOpenChildFileExists(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a file at the desired target location.
	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("target"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))

	// Trying to create the file through FUSE should fail.
	var attr virtual.Attributes
	_, _, _, s := d.VirtualOpenChild(
		ctx,
		path.MustNewComponent("target"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMask(0),
		&attr,
	)
	require.Equal(t, virtual.StatusErrExist, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualOpenChildDirectoryExists(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a directory at the desired target location.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("target"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))

	// Trying to create the file through FUSE should fail.
	var attr virtual.Attributes
	_, _, _, s := d.VirtualOpenChild(
		ctx,
		path.MustNewComponent("target"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMask(0),
		&attr,
	)
	require.Equal(t, virtual.StatusErrExist, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualOpenChildAllocationFailure(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	fileAllocator.EXPECT().NewFile(pool.ZeroHoleSource, false, uint64(0), virtual.ShareMaskWrite).
		Return(nil, status.Error(codes.Internal, "Disk is full"))
	errorLogger := mock.NewMockErrorLogger(ctrl)
	errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to create new file: Disk is full")))
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// File allocation errors should translate to EIO. The actual
	// error should get forwarded to the error logger.
	var attr virtual.Attributes
	_, _, _, s := d.VirtualOpenChild(
		ctx,
		path.MustNewComponent("target"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMask(0),
		&attr,
	)
	require.Equal(t, virtual.StatusErrIO, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualOpenChildInRemovedDirectory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a reference to a removed child directory.
	childHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("directory"))
	require.NoError(t, err)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("directory"))
	childHandle.EXPECT().Release()
	require.NoError(t, d.Remove(path.MustNewComponent("directory")))

	// Trying to create the file through FUSE should return ENOENT.
	var attr virtual.Attributes
	_, _, _, s := child.VirtualOpenChild(
		ctx,
		path.MustNewComponent("target"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMask(0),
		&attr,
	)
	require.Equal(t, virtual.StatusErrNoEnt, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualOpenChildSuccess(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	child := mock.NewMockLinkableLeaf(ctrl)
	fileAllocator.EXPECT().NewFile(pool.ZeroHoleSource, false, uint64(0), virtual.ShareMaskWrite).
		Return(child, nil)
	child.EXPECT().VirtualGetAttributes(
		ctx,
		virtual.AttributesMaskInodeNumber,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetInodeNumber(123)
	})
	child.EXPECT().VirtualGetAttributes(
		gomock.Any(),
		virtual.AttributesMaskFileType|virtual.AttributesMaskPermissions,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetPermissions(virtual.PermissionsRead)
	})
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Creation of the directory should fully succeed. The file
	// should be present within the directory afterwards.
	var attr virtual.Attributes
	newChild, respected, changeInfo, s := d.VirtualOpenChild(
		ctx,
		path.MustNewComponent("target"),
		virtual.ShareMaskWrite,
		(&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite),
		nil,
		virtual.AttributesMaskInodeNumber,
		&attr,
	)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, child, newChild)
	require.Equal(t, virtual.AttributesMaskPermissions, respected)
	require.Equal(t, virtual.ChangeInfo{
		Before: 0,
		After:  1,
	}, changeInfo)
	require.Equal(t, *(&virtual.Attributes{}).SetInodeNumber(123), attr)

	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("target"), filesystem.FileTypeRegularFile, false),
		})
}

func TestInMemoryPrepopulatedDirectoryVirtualGetAttributes(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	defaultAttributesSetter.EXPECT().Call(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
		Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetOwnerUserID(1000)
		})
	dHandle.EXPECT().GetAttributes(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
		Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetInodeNumber(100)
		})
	var attr1 virtual.Attributes
	d.VirtualGetAttributes(ctx, inMemoryPrepopulatedDirectoryAttributesMask, &attr1)
	require.Equal(
		t,
		*(&virtual.Attributes{}).
			SetChangeID(0).
			SetFileType(filesystem.FileTypeDirectory).
			SetHasNamedAttributes(false).
			SetInodeNumber(100).
			SetIsInNamedAttributeDirectory(false).
			SetLastDataModificationTime(time.Unix(1000, 0)).
			SetLinkCount(virtual.ImplicitDirectoryLinkCount).
			SetOwnerUserID(1000).
			SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite | virtual.PermissionsExecute).
			SetSizeBytes(0),
		attr1,
	)
}

func TestInMemoryPrepopulatedDirectoryVirtualLinkExists(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	child := mock.NewMockLinkableLeaf(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Attempting to link to a file that already exists should fail.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("dir"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	var attr virtual.Attributes
	_, s := d.VirtualLink(ctx, path.MustNewComponent("dir"), child, virtual.AttributesMask(0), &attr)
	require.Equal(t, virtual.StatusErrExist, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualLinkInRemovedDirectory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	target := mock.NewMockLinkableLeaf(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a reference to a removed child directory.
	childHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("directory"))
	require.NoError(t, err)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("directory"))
	childHandle.EXPECT().Release()
	require.NoError(t, d.Remove(path.MustNewComponent("directory")))

	// Linking a file into it should fail with ENOENT.
	var attr virtual.Attributes
	_, s := child.VirtualLink(ctx, path.MustNewComponent("target"), target, virtual.AttributesMask(0), &attr)
	require.Equal(t, virtual.StatusErrNoEnt, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualLinkNotLinkableLeaf(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Trying to link a file that does not implement LinkableLeaf is
	// not possible. We can only store leaf nodes that implement
	// this interface.
	child := mock.NewMockVirtualLeaf(ctrl)
	var attr virtual.Attributes
	_, s := d.VirtualLink(ctx, path.MustNewComponent("target"), child, virtual.AttributesMask(0), &attr)
	require.Equal(t, virtual.StatusErrXDev, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualLinkStale(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Attempting to link a file that has already been removed
	// should fail.
	child := mock.NewMockLinkableLeaf(ctrl)
	child.EXPECT().Link().Return(virtual.StatusErrStale)

	var attr virtual.Attributes
	_, s := d.VirtualLink(ctx, path.MustNewComponent("target"), child, virtual.AttributesMaskInodeNumber, &attr)
	require.Equal(t, virtual.StatusErrStale, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualLinkSuccess(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	child := mock.NewMockLinkableLeaf(ctrl)
	child.EXPECT().Link()
	child.EXPECT().VirtualGetAttributes(
		ctx,
		virtual.AttributesMaskInodeNumber,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetInodeNumber(123)
	})
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// We should return the attributes of the existing leaf.
	var attr virtual.Attributes
	changeInfo, s := d.VirtualLink(ctx, path.MustNewComponent("target"), child, virtual.AttributesMaskInodeNumber, &attr)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 0,
		After:  1,
	}, changeInfo)
	require.Equal(t, *(&virtual.Attributes{}).SetInodeNumber(123), attr)
}

func TestInMemoryPrepopulatedDirectoryVirtualLookup(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create an example directory and file that we'll try to look up.
	subdirHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	file := mock.NewMockLinkableLeaf(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1001, 0)).Times(3)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("dir"):  virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(file),
	}, false))

	t.Run("NotFound", func(*testing.T) {
		var attr virtual.Attributes
		_, s := d.VirtualLookup(ctx, path.MustNewComponent("missing"), virtual.AttributesMask(0), &attr)
		require.Equal(t, virtual.StatusErrNoEnt, s)
	})

	t.Run("FoundDirectory", func(*testing.T) {
		defaultAttributesSetter.EXPECT().Call(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
			Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetOwnerUserID(1000)
			})
		subdirHandle.EXPECT().GetAttributes(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
			Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetInodeNumber(101)
			})

		var attr virtual.Attributes
		newChild, s := d.VirtualLookup(ctx, path.MustNewComponent("dir"), inMemoryPrepopulatedDirectoryAttributesMask, &attr)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(
			t,
			*(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileType(filesystem.FileTypeDirectory).
				SetHasNamedAttributes(false).
				SetInodeNumber(101).
				SetIsInNamedAttributeDirectory(false).
				SetLastDataModificationTime(time.Unix(1001, 0)).
				SetLinkCount(virtual.ImplicitDirectoryLinkCount).
				SetOwnerUserID(1000).
				SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite | virtual.PermissionsExecute).
				SetSizeBytes(0),
			attr,
		)

		newDirectory, newLeaf := newChild.GetPair()
		require.NotNil(t, newDirectory)
		require.Nil(t, newLeaf)
	})

	t.Run("FoundFile", func(*testing.T) {
		file.EXPECT().VirtualGetAttributes(
			ctx,
			virtual.AttributesMaskInodeNumber,
			gomock.Any(),
		).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetInodeNumber(3)
		})

		var attr virtual.Attributes
		newChild, s := d.VirtualLookup(ctx, path.MustNewComponent("file"), virtual.AttributesMaskInodeNumber, &attr)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.DirectoryChild{}.FromLeaf(file), newChild)
		require.Equal(t, *(&virtual.Attributes{}).SetInodeNumber(3), attr)
	})
}

func TestInMemoryPrepopulatedDirectoryVirtualMkdir(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	t.Run("FailureInitialContentsFetcher", func(t *testing.T) {
		// Create a subdirectory that has an initial contents fetcher.
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		clock.EXPECT().Now().Return(time.Unix(1001, 0)).Times(2)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("subdir"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))

		child, err := d.LookupChild(path.MustNewComponent("subdir"))
		require.NoError(t, err)

		childDirectory, childLeaf := child.GetPair()
		require.NotNil(t, childDirectory)
		require.Nil(t, childLeaf)

		// Creating a directory in a directory whose initial
		// contents cannot be fetched, should fail. The reason
		// being that we can't accurately determine whether a
		// file under that name is already present.
		initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).
			Return(nil, status.Error(codes.Internal, "Network error"))
		errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to initialize directory: Network error")))

		_, _, s := childDirectory.VirtualMkdir(ctx, path.MustNewComponent("subsubdir"), &virtual.Attributes{}, 0, &virtual.Attributes{})
		require.Equal(t, virtual.StatusErrIO, s)
	})

	t.Run("FailureExist", func(t *testing.T) {
		// The operation should fail if a file or directory
		// already exists under the provided name.
		existingFile := mock.NewMockLinkableLeaf(ctrl)
		clock.EXPECT().Now().Return(time.Unix(1002, 0))
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("existing_file"): virtual.InitialChild{}.FromLeaf(existingFile),
		}, false))

		_, _, s := d.VirtualMkdir(ctx, path.MustNewComponent("existing_file"), &virtual.Attributes{}, 0, &virtual.Attributes{})
		require.Equal(t, virtual.StatusErrExist, s)
	})

	t.Run("Success", func(t *testing.T) {
		clock.EXPECT().Now().Return(time.Unix(1003, 0)).Times(2)
		defaultAttributesSetter.EXPECT().Call(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
			Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetOwnerUserID(1000)
			})
		subdirHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		subdirHandle.EXPECT().GetAttributes(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
			Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
				attributes.SetInodeNumber(101)
			})

		var out virtual.Attributes
		leaf, changeInfo, s := d.VirtualMkdir(ctx, path.MustNewComponent("dir"), &virtual.Attributes{}, inMemoryPrepopulatedDirectoryAttributesMask, &out)
		require.Equal(t, virtual.StatusOK, s)
		require.NotNil(t, leaf)
		require.Equal(t, virtual.ChangeInfo{
			Before: 2,
			After:  3,
		}, changeInfo)
		require.Equal(
			t,
			*(&virtual.Attributes{}).
				SetChangeID(0).
				SetFileType(filesystem.FileTypeDirectory).
				SetHasNamedAttributes(false).
				SetInodeNumber(101).
				SetIsInNamedAttributeDirectory(false).
				SetLastDataModificationTime(time.Unix(1003, 0)).
				SetLinkCount(virtual.ImplicitDirectoryLinkCount).
				SetOwnerUserID(1000).
				SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite | virtual.PermissionsExecute).
				SetSizeBytes(0),
			out,
		)
	})
}

func TestInMemoryPrepopulatedDirectoryVirtualMknod(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	t.Run("FailureInitialContentsFetcher", func(t *testing.T) {
		// Create a subdirectory that has an initial contents fetcher.
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("subdir"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))

		child, err := d.LookupChild(path.MustNewComponent("subdir"))
		require.NoError(t, err)

		childDirectory, childLeaf := child.GetPair()
		require.NotNil(t, childDirectory)
		require.Nil(t, childLeaf)

		// Creating a symlink in a directory whose initial
		// contents cannot be fetched, should fail. The reason
		// being that we can't accurately determine whether a
		// file under that name is already present.
		initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).
			Return(nil, status.Error(codes.Internal, "Network error"))
		errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to initialize directory: Network error")))

		_, _, s := childDirectory.VirtualMknod(
			ctx,
			path.MustNewComponent("symlink"),
			(&virtual.Attributes{}).
				SetFileType(filesystem.FileTypeSymlink).
				SetSymlinkTarget(path.UNIXFormat.NewParser("target")),
			0,
			&virtual.Attributes{},
		)
		require.Equal(t, virtual.StatusErrIO, s)
	})

	t.Run("FailureExist", func(t *testing.T) {
		// The operation should fail if a file or directory
		// already exists under the provided name.
		existingFile := mock.NewMockLinkableLeaf(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("existing_file"): virtual.InitialChild{}.FromLeaf(existingFile),
		}, false))

		_, _, s := d.VirtualMknod(
			ctx,
			path.MustNewComponent("existing_file"),
			(&virtual.Attributes{}).
				SetFileType(filesystem.FileTypeSymlink).
				SetSymlinkTarget(path.UNIXFormat.NewParser("target")),
			0,
			&virtual.Attributes{},
		)
		require.Equal(t, virtual.StatusErrExist, s)
	})

	t.Run("FailingSymlinkFactory", func(t *testing.T) {
		targetPathParser := path.UNIXFormat.NewParser("target")
		symlinkFactory.EXPECT().LookupSymlink(targetPathParser).Return(nil, status.Error(codes.Internal, "Not allowed"))
		errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to create new symlink: Not allowed")))
		_, _, s := d.VirtualMknod(
			ctx,
			path.MustNewComponent("symlink"),
			(&virtual.Attributes{}).
				SetFileType(filesystem.FileTypeSymlink).
				SetSymlinkTarget(targetPathParser),
			0,
			&virtual.Attributes{},
		)
		require.Equal(t, virtual.StatusErrIO, s)
	})

	t.Run("SuccessSymlink", func(t *testing.T) {
		leaf := mock.NewMockLinkableLeaf(ctrl)
		targetPathParser := path.UNIXFormat.NewParser("target")
		symlinkFactory.EXPECT().LookupSymlink(targetPathParser).Return(leaf, nil)
		leaf.EXPECT().VirtualGetAttributes(
			ctx,
			virtual.AttributesMaskInodeNumber,
			gomock.Any(),
		).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetInodeNumber(3)
		})

		var out virtual.Attributes
		actualLeaf, changeInfo, s := d.VirtualMknod(
			ctx,
			path.MustNewComponent("symlink"),
			(&virtual.Attributes{}).
				SetFileType(filesystem.FileTypeSymlink).
				SetSymlinkTarget(targetPathParser),
			virtual.AttributesMaskInodeNumber,
			&out,
		)
		require.Equal(t, virtual.StatusOK, s)
		require.NotNil(t, actualLeaf)
		require.Equal(t, virtual.ChangeInfo{
			Before: 2,
			After:  3,
		}, changeInfo)
		require.Equal(t, (&virtual.Attributes{}).SetInodeNumber(3), &out)
	})

	t.Run("FailureBlockCharacterDevice", func(t *testing.T) {
		// Block and character device creation is not supported on
		// loopback in-memory directories.
		for _, ft := range []filesystem.FileType{
			filesystem.FileTypeBlockDevice,
			filesystem.FileTypeCharacterDevice,
		} {
			var createAttr virtual.Attributes
			createAttr.SetFileType(ft)
			var attr virtual.Attributes
			_, _, s := d.VirtualMknod(ctx, path.MustNewComponent("dev"), &createAttr, virtual.AttributesMask(0), &attr)
			require.Equal(t, virtual.StatusErrPerm, s)
		}
	})

	t.Run("SuccessFIFOAndSocket", func(t *testing.T) {
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

		// Create a FIFO and a UNIX domain socket.
		fifoHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
		handleAllocator.EXPECT().New().Return(fifoHandleAllocation)
		fifoHandleAllocation.EXPECT().AsLinkableLeaf(gomock.Any()).
			DoAndReturn(func(leaf virtual.LinkableLeaf) virtual.LinkableLeaf { return leaf })
		var fifoCreateAttr virtual.Attributes
		fifoCreateAttr.SetFileType(filesystem.FileTypeFIFO)
		var fifoAttr virtual.Attributes
		fifoNode, changeInfo, s := d.VirtualMknod(ctx, path.MustNewComponent("fifo"), &fifoCreateAttr, specialFileAttributesMask, &fifoAttr)
		require.Equal(t, virtual.StatusOK, s)
		require.NotNil(t, fifoNode)
		require.Equal(t, virtual.ChangeInfo{
			Before: 0,
			After:  1,
		}, changeInfo)
		require.Equal(
			t,
			*(&virtual.Attributes{}).
				SetChangeID(0).
				SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite).
				SetFileType(filesystem.FileTypeFIFO).
				SetHasNamedAttributes(false).
				SetSizeBytes(0),
			fifoAttr,
		)

		socketHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
		handleAllocator.EXPECT().New().Return(socketHandleAllocation)
		socketHandleAllocation.EXPECT().AsLinkableLeaf(gomock.Any()).
			DoAndReturn(func(leaf virtual.LinkableLeaf) virtual.LinkableLeaf { return leaf })
		var socketCreateAttr virtual.Attributes
		socketCreateAttr.SetFileType(filesystem.FileTypeSocket)
		var socketAttr virtual.Attributes
		socketNode, changeInfo, s := d.VirtualMknod(ctx, path.MustNewComponent("socket"), &socketCreateAttr, specialFileAttributesMask, &socketAttr)
		require.Equal(t, virtual.StatusOK, s)
		require.NotNil(t, socketNode)
		require.Equal(t, virtual.ChangeInfo{
			Before: 1,
			After:  2,
		}, changeInfo)
		require.Equal(
			t,
			*(&virtual.Attributes{}).
				SetChangeID(0).
				SetPermissions(virtual.PermissionsRead | virtual.PermissionsWrite).
				SetFileType(filesystem.FileTypeSocket).
				SetHasNamedAttributes(false).
				SetSizeBytes(0),
			socketAttr,
		)

		// Check whether the devices are reported properly using the
		// native ReadDir() method.
		entries, err := d.ReadDir()
		require.NoError(t, err)
		require.Equal(t,
			[]filesystem.FileInfo{
				filesystem.NewFileInfo(path.MustNewComponent("fifo"), filesystem.FileTypeFIFO, false),
				filesystem.NewFileInfo(path.MustNewComponent("socket"), filesystem.FileTypeSocket, false),
			}, entries)

		// Check whether the devices are reported properly using the
		// VirtualReadDir() method.
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)
		reporter.EXPECT().ReportEntry(uint64(1), path.MustNewComponent("fifo"), virtual.DirectoryChild{}.FromLeaf(fifoNode), &fifoAttr).Return(true)
		reporter.EXPECT().ReportEntry(uint64(2), path.MustNewComponent("socket"), virtual.DirectoryChild{}.FromLeaf(socketNode), &socketAttr).Return(true)
		require.Equal(t, virtual.StatusOK, d.VirtualReadDir(ctx, 0, specialFileAttributesMask, reporter))
	})
}

func TestInMemoryPrepopulatedDirectoryVirtualReadDir(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Populate the directory with subdirectory that is
	// uninitialized and a file.
	childDirectoryHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	childDirectory := mock.NewMockInitialContentsFetcher(ctrl)
	childFile1 := mock.NewMockLinkableLeaf(ctrl)
	childFile2 := mock.NewMockLinkableLeaf(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1001, 0)).Times(4)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("directory"):     virtual.InitialChild{}.FromDirectory(childDirectory),
		path.MustNewComponent("file"):          virtual.InitialChild{}.FromLeaf(childFile1),
		path.MustNewComponent("._hidden_file"): virtual.InitialChild{}.FromLeaf(childFile2),
	}, false))

	// Obtaining the directory listing through VirtualReadDir() should
	// not cause the child directory to be initialized. We don't
	// depend on any of its properties to populate its DirEntry, nor
	// are we returning a handle to it. A successive VirtualLookup()
	// call will initialize the directory.
	defaultAttributesSetter.EXPECT().Call(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
		Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetOwnerUserID(1000)
		})
	childDirectoryHandle.EXPECT().GetAttributes(inMemoryPrepopulatedDirectoryAttributesMask, gomock.Any()).
		Do(func(attributesMask virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetInodeNumber(101)
		})
	childFile1.EXPECT().VirtualGetAttributes(
		ctx,
		inMemoryPrepopulatedDirectoryAttributesMask,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetInodeNumber(123)
	})
	reporter := mock.NewMockDirectoryEntryReporter(ctrl)
	reporter.EXPECT().ReportEntry(
		uint64(2),
		path.MustNewComponent("directory"),
		gomock.Any(),
		(&virtual.Attributes{}).
			SetChangeID(0).
			SetFileType(filesystem.FileTypeDirectory).
			SetHasNamedAttributes(false).
			SetInodeNumber(101).
			SetIsInNamedAttributeDirectory(false).
			SetLastDataModificationTime(time.Unix(1001, 0)).
			SetLinkCount(virtual.ImplicitDirectoryLinkCount).
			SetOwnerUserID(1000).
			SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute).
			SetSizeBytes(0),
	).Return(true)
	reporter.EXPECT().ReportEntry(
		uint64(3),
		path.MustNewComponent("file"),
		virtual.DirectoryChild{}.FromLeaf(childFile1),
		(&virtual.Attributes{}).
			SetFileType(filesystem.FileTypeRegularFile).
			SetInodeNumber(123),
	).Return(true)

	require.Equal(t, virtual.StatusOK, d.VirtualReadDir(ctx, 0, inMemoryPrepopulatedDirectoryAttributesMask, reporter))
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameSelfDirectory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Renaming a directory to itself should be permitted, even when
	// it is not empty.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("dir"))
	require.NoError(t, err)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, child.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("subdir"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	changeInfo1, changeInfo2, s := d.VirtualRename(ctx, path.MustNewComponent("dir"), d, path.MustNewComponent("dir"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 1,
		After:  1,
	}, changeInfo1)
	require.Equal(t, virtual.ChangeInfo{
		Before: 1,
		After:  1,
	}, changeInfo2)

	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("dir"), filesystem.FileTypeDirectory, false),
		})
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameSelfFile(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("a"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))

	leaf.EXPECT().VirtualGetAttributes(
		ctx,
		virtual.AttributesMaskInodeNumber,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetInodeNumber(3)
	})
	var out virtual.Attributes
	leaf.EXPECT().Link()
	changeInfo, s := d.VirtualLink(ctx, path.MustNewComponent("b"), leaf, virtual.AttributesMaskInodeNumber, &out)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 1,
		After:  2,
	}, changeInfo)
	require.Equal(t, *(&virtual.Attributes{}).SetInodeNumber(3), out)

	// Renaming a file to itself should have no effect. This even
	// applies to hard links. Though not intuitive, this means that
	// the source file may continue to exist.
	changeInfo1, changeInfo2, s := d.VirtualRename(ctx, path.MustNewComponent("a"), d, path.MustNewComponent("b"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 2,
		After:  2,
	}, changeInfo1)
	require.Equal(t, virtual.ChangeInfo{
		Before: 2,
		After:  2,
	}, changeInfo2)

	leaf.EXPECT().VirtualGetAttributes(
		gomock.Any(),
		virtual.AttributesMaskFileType|virtual.AttributesMaskPermissions,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetPermissions(0)
	}).Times(2)
	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("a"), filesystem.FileTypeRegularFile, false),
			filesystem.NewFileInfo(path.MustNewComponent("b"), filesystem.FileTypeRegularFile, false),
		})
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameDirectoryInRemovedDirectory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a reference to a removed child directory.
	childHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("removed"))
	require.NoError(t, err)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("removed"))
	childHandle.EXPECT().Release()
	require.NoError(t, d.Remove(path.MustNewComponent("removed")))

	// Moving a directory into it should fail with ENOENT.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("dir"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	_, _, s := d.VirtualRename(ctx, path.MustNewComponent("dir"), child, path.MustNewComponent("dir"))
	require.Equal(t, virtual.StatusErrNoEnt, s)

	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("dir"), filesystem.FileTypeDirectory, false),
		})
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameFileInRemovedDirectory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create a reference to a removed child directory.
	childHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("removed"))
	require.NoError(t, err)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("removed"))
	childHandle.EXPECT().Release()
	require.NoError(t, d.Remove(path.MustNewComponent("removed")))

	// Moving a file into it should fail with ENOENT.
	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))
	_, _, s := d.VirtualRename(ctx, path.MustNewComponent("file"), child, path.MustNewComponent("file"))
	require.Equal(t, virtual.StatusErrNoEnt, s)

	leaf.EXPECT().VirtualGetAttributes(
		gomock.Any(),
		virtual.AttributesMaskFileType|virtual.AttributesMaskPermissions,
		gomock.Any(),
	).Do(func(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetPermissions(0)
	})
	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("file"), filesystem.FileTypeRegularFile, false),
		})
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameDirectoryTwice(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	// Create two empty directories.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	childA, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("a"))
	require.NoError(t, err)
	childBHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	childB, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("b"))
	require.NoError(t, err)

	// Move "a" to "b" to "c". Afterwards, only "c" should remain.
	childBHandle.EXPECT().Release()
	changeInfo1, changeInfo2, s := d.VirtualRename(ctx, path.MustNewComponent("a"), d, path.MustNewComponent("b"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 2,
		After:  5,
	}, changeInfo1)
	require.Equal(t, virtual.ChangeInfo{
		Before: 2,
		After:  5,
	}, changeInfo2)
	changeInfo1, changeInfo2, s = d.VirtualRename(ctx, path.MustNewComponent("b"), d, path.MustNewComponent("c"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 5,
		After:  7,
	}, changeInfo1)
	require.Equal(t, virtual.ChangeInfo{
		Before: 5,
		After:  7,
	}, changeInfo2)

	entries, err := d.ReadDir()
	require.NoError(t, err)
	require.Equal(t, entries,
		[]filesystem.FileInfo{
			filesystem.NewFileInfo(path.MustNewComponent("c"), filesystem.FileTypeDirectory, false),
		})

	// Directory "a" got moved over "b", meaning that only the
	// former should still be usable. The latter has been deleted.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	require.NoError(t, childA.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("subdirectory"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	require.Equal(t, syscall.ENOENT, childB.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("subdirectory"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameCrossDevice1(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d1 := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	d2 := mock.NewMockVirtualDirectory(ctrl)

	// Attempting to rename a file to a directory that is of a
	// completely different type is not possible. We can only rename
	// objects between instances of InMemoryPrepopulatedDirectory.
	_, _, s := d1.VirtualRename(ctx, path.MustNewComponent("src"), d2, path.MustNewComponent("dst"))
	require.Equal(t, virtual.StatusErrXDev, s)
}

func TestInMemoryPrepopulatedDirectoryVirtualRenameCrossDevice2(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator1 := mock.NewMockFileAllocator(ctrl)
	symlinkFactory1 := mock.NewMockSymlinkFactory(ctrl)
	errorLogger1 := mock.NewMockErrorLogger(ctrl)
	handleAllocator1 := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator1)
	defaultAttributesSetter1 := mock.NewMockDefaultAttributesSetter(ctrl)
	d1 := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator1, symlinkFactory1, errorLogger1, handleAllocator1, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter1.Call, virtual.NoNamedAttributesFactory)

	fileAllocator2 := mock.NewMockFileAllocator(ctrl)
	symlinkFactory2 := mock.NewMockSymlinkFactory(ctrl)
	errorLogger2 := mock.NewMockErrorLogger(ctrl)
	handleAllocator2 := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator2)
	defaultAttributesSetter2 := mock.NewMockDefaultAttributesSetter(ctrl)
	d2 := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator2, symlinkFactory2, errorLogger2, handleAllocator2, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter2.Call, virtual.NoNamedAttributesFactory)

	// It should not be possible to rename directories from one
	// hierarchy to another, as this completely messes up
	// InMemoryPrepopulatedDirectory's internal bookkeeping.
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator1)
	require.NoError(t, d1.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("src"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator2)
	require.NoError(t, d2.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("dst"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	_, _, s := d1.VirtualRename(ctx, path.MustNewComponent("src"), d2, path.MustNewComponent("dst"))
	require.Equal(t, virtual.StatusErrXDev, s)
	_, _, s = d1.VirtualRename(ctx, path.MustNewComponent("src"), d2, path.MustNewComponent("nonexistent"))
	require.Equal(t, virtual.StatusErrXDev, s)

	// Renaming files leaf files between directory hierarchies is
	// completely safe. It's generally not useful to do this, but
	// even if we disallowed this explicitly, it would still be
	// possible to achieve this by hardlinking.
	leaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d1.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("leaf"): virtual.InitialChild{}.FromLeaf(leaf),
	}, false))
	changeInfo1, changeInfo2, s := d1.VirtualRename(ctx, path.MustNewComponent("leaf"), d2, path.MustNewComponent("leaf"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, virtual.ChangeInfo{
		Before: 2,
		After:  3,
	}, changeInfo1)
	require.Equal(t, virtual.ChangeInfo{
		Before: 1,
		After:  2,
	}, changeInfo2)
}

func TestInMemoryPrepopulatedDirectoryVirtualRemove(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	defaultAttributesSetter := mock.NewMockDefaultAttributesSetter(ctrl)
	d := virtual.NewInMemoryPrepopulatedDirectory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, defaultAttributesSetter.Call, virtual.NoNamedAttributesFactory)

	t.Run("NotFound", func(t *testing.T) {
		// Attempting to remove a file that does not exist.
		_, s := d.VirtualRemove(ctx, path.MustNewComponent("nonexistent"), true, true)
		require.Equal(t, virtual.StatusErrNoEnt, s)
	})

	t.Run("NoDirectoryRemoval", func(t *testing.T) {
		// Attempting to remove a directory, even though
		// directory removal should not be performed.
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("no_directory_removal"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))

		_, s := d.VirtualRemove(ctx, path.MustNewComponent("no_directory_removal"), false, true)
		require.Equal(t, virtual.StatusErrPerm, s)
	})

	t.Run("NoLeafRemoval", func(t *testing.T) {
		// Attempting to remove a leaf, even though leaf removal
		// should not be performed.
		leaf := mock.NewMockLinkableLeaf(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("no_file_removal"): virtual.InitialChild{}.FromLeaf(leaf),
		}, false))

		_, s := d.VirtualRemove(ctx, path.MustNewComponent("no_file_removal"), true, false)
		require.Equal(t, virtual.StatusErrNotDir, s)
	})

	t.Run("ChildDirectoryInitializationFailure", func(t *testing.T) {
		// If we cannot load the directory contents, we don't
		// know whether the directory is empty and can be
		// removed.
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("broken_directory"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))
		initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).
			Return(nil, status.Error(codes.Internal, "Network error"))
		errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Internal, "Failed to initialize directory: Network error")))

		_, s := d.VirtualRemove(ctx, path.MustNewComponent("broken_directory"), true, false)
		require.Equal(t, virtual.StatusErrIO, s)
	})

	t.Run("ChildDirectoryNotEmpty", func(t *testing.T) {
		inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("non_empty_directory"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))
		leaf := mock.NewMockLinkableLeaf(ctrl)
		initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(leaf),
		}, nil)

		_, s := d.VirtualRemove(ctx, path.MustNewComponent("non_empty_directory"), true, false)
		require.Equal(t, virtual.StatusErrNotEmpty, s)
	})

	t.Run("SuccessFile", func(t *testing.T) {
		leaf := mock.NewMockLinkableLeaf(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("success"): virtual.InitialChild{}.FromLeaf(leaf),
		}, false))
		leaf.EXPECT().Unlink()

		changeInfo, s := d.VirtualRemove(ctx, path.MustNewComponent("success"), true, true)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.ChangeInfo{
			Before: 5,
			After:  6,
		}, changeInfo)
	})

	t.Run("SuccessDirectory", func(t *testing.T) {
		// Directories may be removed, even if they are not
		// empty. In that case they should exclusively consist
		// of hidden files.
		dHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
		initialContentsFetcher := mock.NewMockInitialContentsFetcher(ctrl)
		require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("directory_with_hidden_files"): virtual.InitialChild{}.FromDirectory(initialContentsFetcher),
		}, false))
		leaf1 := mock.NewMockLinkableLeaf(ctrl)
		leaf2 := mock.NewMockLinkableLeaf(ctrl)
		initialContentsFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
			path.MustNewComponent("._hidden_file1"): virtual.InitialChild{}.FromLeaf(leaf1),
			path.MustNewComponent("._hidden_file2"): virtual.InitialChild{}.FromLeaf(leaf2),
		}, nil)
		leaf1.EXPECT().Unlink()
		leaf2.EXPECT().Unlink()
		dHandle.EXPECT().Release()

		changeInfo, s := d.VirtualRemove(ctx, path.MustNewComponent("directory_with_hidden_files"), true, true)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.ChangeInfo{
			Before: 7,
			After:  8,
		}, changeInfo)
	})
}

func newChangeObserverTestDirectory(ctrl *gomock.Controller, handleAllocator *mock.MockStatefulHandleAllocator) virtual.PrepopulatedDirectory {
	return virtual.NewInMemoryPrepopulatedDirectory(mock.NewMockFileAllocator(ctrl), mock.NewMockSymlinkFactory(ctrl), mock.NewMockErrorLogger(ctrl), handleAllocator, sort.Sort, hiddenFilesPatternForTesting.MatchString, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, func(virtual.AttributesMask, *virtual.Attributes) {}, virtual.NoNamedAttributesFactory)
}

// A directory created with VirtualMkdir() has no initial contents, so
// removing it before it is ever read reports no discarded contents.
func TestInMemoryPrepopulatedDirectoryChangeObserverMkdirThenRemoveAllReportsNoDiscard(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	rootHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	d := newChangeObserverTestDirectory(ctrl, handleAllocator)
	observer := newRecordingChangeObserver()
	observer.names[d] = "root"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	childHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	childHandle.EXPECT().GetAttributes(gomock.Any(), gomock.Any()).AnyTimes()
	var out virtual.Attributes
	_, _, s := d.VirtualMkdir(ctx, path.MustNewComponent("empty"), &virtual.Attributes{}, 0, &out)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, []string{"add root/empty"}, observer.takeEvents())

	rootHandle.EXPECT().NotifyRemoval(path.MustNewComponent("empty"))
	childHandle.EXPECT().Release()
	require.NoError(t, d.RemoveAll(path.MustNewComponent("empty")))
	require.Equal(t, []string{"remove root/empty"}, observer.takeEvents())
}

// The same holds for CreateAndEnterPrepopulatedDirectory() and
// RemoveAllChildren().
func TestInMemoryPrepopulatedDirectoryChangeObserverCreateAndEnterThenRemoveAllChildrenReportsNoDiscard(t *testing.T) {
	ctrl := gomock.NewController(t)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	d := newChangeObserverTestDirectory(ctrl, handleAllocator)
	observer := newRecordingChangeObserver()
	observer.names[d] = "root"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	child, err := d.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("out"))
	require.NoError(t, err)
	observer.names[child] = "out"
	require.Equal(t, []string{"add root/out"}, observer.takeEvents())

	require.NoError(t, child.RemoveAllChildren(false))
	require.Empty(t, observer.takeEvents())
}

// Renaming a directory over an empty one reports the replaced directory
// and the hidden files it still contained as removed.
func TestInMemoryPrepopulatedDirectoryChangeObserverRenameDirectoryOverDirectory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	d := newChangeObserverTestDirectory(ctrl, handleAllocator)
	observer := newRecordingChangeObserver()
	observer.names[d] = "root"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	// Children are created in sorted order: "dst", then "src".
	dstHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	hidden := mock.NewMockLinkableLeaf(ctrl)
	dstFetcher := mock.NewMockInitialContentsFetcher(ctrl)
	dstFetcher.EXPECT().FetchContents(gomock.Any()).Return(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("._hidden"): virtual.InitialChild{}.FromLeaf(hidden),
	}, nil)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("src"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
		path.MustNewComponent("dst"): virtual.InitialChild{}.FromDirectory(dstFetcher),
	}, false))
	dstChild, err := d.LookupChild(path.MustNewComponent("dst"))
	require.NoError(t, err)
	dst, _ := dstChild.GetPair()
	observer.names[dst] = "dst"
	observer.takeEvents()

	hidden.EXPECT().Unlink()
	dstHandle.EXPECT().Release()
	_, _, s := d.VirtualRename(ctx, path.MustNewComponent("src"), d, path.MustNewComponent("dst"))
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, []string{"remove root/src moved", "remove root/dst", "remove dst/._hidden", "add root/dst moved"}, observer.takeEvents())
}

// Renames that fail or change nothing report nothing.
func TestInMemoryPrepopulatedDirectoryChangeObserverRenameFailuresAndNoOps(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	handleAllocator1 := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator1)
	d1 := newChangeObserverTestDirectory(ctrl, handleAllocator1)
	handleAllocator2 := mock.NewMockStatefulHandleAllocator(ctrl)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator2)
	d2 := newChangeObserverTestDirectory(ctrl, handleAllocator2)
	observer1 := newRecordingChangeObserver()
	d1.(virtual.ChangeObservingDirectory).SetChangeObserver(observer1)
	observer2 := newRecordingChangeObserver()
	d2.(virtual.ChangeObservingDirectory).SetChangeObserver(observer2)

	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator1)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator1)
	inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator2)
	fileLeaf := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d1.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("dir"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
		path.MustNewComponent("full"): virtual.InitialChild{}.FromDirectory(&changeObserverTestFetcher{children: map[path.Component]virtual.InitialChild{
			path.MustNewComponent("x"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
		}}),
		path.MustNewComponent("file"): virtual.InitialChild{}.FromLeaf(fileLeaf),
	}, false))
	require.NoError(t, d2.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("other"): virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false))
	observer1.takeEvents()
	observer2.takeEvents()

	for _, c := range []struct {
		oldName string
		newDir  virtual.PrepopulatedDirectory
		newName string
		status  virtual.Status
	}{
		{"dir", d2, "moved", virtual.StatusErrXDev},
		{"dir", d2, "other", virtual.StatusErrXDev},
		{"dir", d1, "full", virtual.StatusErrNotEmpty},
		{"file", d1, "dir", virtual.StatusErrIsDir},
		{"dir", d1, "file", virtual.StatusErrNotDir},
		{"dir", d1, "dir", virtual.StatusOK},
		{"file", d1, "file", virtual.StatusOK},
	} {
		_, _, s := d1.VirtualRename(ctx, path.MustNewComponent(c.oldName), c.newDir, path.MustNewComponent(c.newName))
		require.Equal(t, c.status, s, "%s -> %s", c.oldName, c.newName)
		require.Empty(t, observer1.takeEvents(), "%s -> %s", c.oldName, c.newName)
		require.Empty(t, observer2.takeEvents(), "%s -> %s", c.oldName, c.newName)
	}

	// "touch a; ln a b; mv a b" changes nothing.
	fileLeaf.EXPECT().Link().Return(virtual.StatusOK)
	fileLeaf.EXPECT().VirtualGetAttributes(gomock.Any(), gomock.Any(), gomock.Any())
	var out virtual.Attributes
	_, s := d1.VirtualLink(ctx, path.MustNewComponent("link"), fileLeaf, 0, &out)
	require.Equal(t, virtual.StatusOK, s)
	observer1.takeEvents()
	_, _, s = d1.VirtualRename(ctx, path.MustNewComponent("file"), d1, path.MustNewComponent("link"))
	require.Equal(t, virtual.StatusOK, s)
	require.Empty(t, observer1.takeEvents())
}

type changeObserverTestFetcher struct {
	children map[path.Component]virtual.InitialChild
}

func (f *changeObserverTestFetcher) FetchContents(virtual.FileReadMonitorFactory) (map[path.Component]virtual.InitialChild, error) {
	return f.children, nil
}

func (f *changeObserverTestFetcher) VirtualApply(data any) bool { return false }

// CreateChildren() with overwrite set reports the replaced directory and
// the new entry, followed by the contents of the replaced directory.
func TestInMemoryPrepopulatedDirectoryChangeObserverCreateChildrenOverwrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	rootHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	d := newChangeObserverTestDirectory(ctrl, handleAllocator)
	observer := newRecordingChangeObserver()
	observer.names[d] = "root"
	d.(virtual.ChangeObservingDirectory).SetChangeObserver(observer)

	oldHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	inner := mock.NewMockLinkableLeaf(ctrl)
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("x"): virtual.InitialChild{}.FromDirectory(&changeObserverTestFetcher{children: map[path.Component]virtual.InitialChild{
			path.MustNewComponent("inner"): virtual.InitialChild{}.FromLeaf(inner),
		}}),
	}, false))
	oldChild, err := d.LookupChild(path.MustNewComponent("x"))
	require.NoError(t, err)
	oldDir, _ := oldChild.GetPair()
	_, _, err = oldDir.LookupAllChildren()
	require.NoError(t, err)
	observer.names[oldDir] = "oldx"
	observer.takeEvents()

	rootHandle.EXPECT().NotifyRemoval(path.MustNewComponent("x"))
	oldHandle.EXPECT().NotifyRemoval(path.MustNewComponent("inner"))
	oldHandle.EXPECT().Release()
	inner.EXPECT().Unlink()
	require.NoError(t, d.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("x"): virtual.InitialChild{}.FromLeaf(mock.NewMockLinkableLeaf(ctrl)),
	}, true))
	require.Equal(t, []string{"remove root/x", "add root/x", "remove oldx/inner"}, observer.takeEvents())
}
