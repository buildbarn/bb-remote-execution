package pool_test

import (
	"io"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

// testRemainingQuota is a helper function for the
// QuotaEnforcingFilePool tests to check that a certain amount of space
// is available within the pool.
func testRemainingQuota(t *testing.T, ctrl *gomock.Controller, underlyingPool *mock.MockFilePool, filePool pool.FilePool, filesRemaining int, bytesRemaining int64) {
	// Check that the remaining number of files is available by
	// allocating all of them.
	underlyingFiles := make([]*mock.MockFileReadWriter, filesRemaining)
	files := make([]filesystem.FileReadWriter, filesRemaining)
	for i := 0; i < filesRemaining; i++ {
		underlyingFiles[i] = mock.NewMockFileReadWriter(ctrl)
		underlyingPool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFiles[i], nil)
		var err error
		files[i], err = filePool.NewFile(pool.ZeroHoleSource, 0)
		require.NoError(t, err)
	}
	holeSource := mock.NewMockHoleSource(ctrl)
	holeSource.EXPECT().Close()
	_, err := filePool.NewFile(holeSource, 0)
	require.Equal(t, err, status.Error(codes.InvalidArgument, "File count quota reached"))
	for i := 0; i < filesRemaining; i++ {
		underlyingFiles[i].EXPECT().Close()
		require.NoError(t, files[i].Close())
	}

	// Check that the remaining amount of space is available by
	// allocating one file and truncating it to the exact size.
	underlyingFile := mock.NewMockFileReadWriter(ctrl)
	underlyingPool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile, nil)
	f, err := filePool.NewFile(pool.ZeroHoleSource, 0)
	require.NoError(t, err)
	if bytesRemaining != 0 {
		underlyingFile.EXPECT().Truncate(bytesRemaining)
	}
	require.NoError(t, f.Truncate(bytesRemaining))
	require.Equal(t, f.Truncate(bytesRemaining+1), status.Error(codes.InvalidArgument, "File size quota reached"))
	underlyingFile.EXPECT().Close()
	require.NoError(t, f.Close())
}

func TestQuotaEnforcingFilePoolExample(t *testing.T) {
	ctrl := gomock.NewController(t)

	// An empty pool should have the advertised amount of space available.
	underlyingPool := mock.NewMockFilePool(ctrl)
	filePool := pool.NewQuotaEnforcingFilePool(underlyingPool, 10, 1000)
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 10, 1000)

	// Failure to allocate a file from the underlying pool should
	// not affect the quota.
	underlyingPool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(nil, status.Error(codes.Internal, "I/O error"))
	_, err := filePool.NewFile(pool.ZeroHoleSource, 0)
	require.Equal(t, err, status.Error(codes.Internal, "I/O error"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 10, 1000)

	// Successfully allocate a file.
	underlyingFile1 := mock.NewMockFileReadWriter(ctrl)
	underlyingPool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(underlyingFile1, nil)
	f1, err := filePool.NewFile(pool.ZeroHoleSource, 0)
	require.NoError(t, err)
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 1000)

	// Read calls should be forwarded properly.
	var p [10]byte
	underlyingFile1.EXPECT().ReadAt(p[:], int64(123)).Return(0, io.EOF)
	n, err := f1.ReadAt(p[:], 123)
	require.Equal(t, 0, n)
	require.Equal(t, io.EOF, err)
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 1000)

	// Writes that would cause the file to grow beyond the maximum
	// size should be disallowed.
	n, err = f1.WriteAt(p[:], 991)
	require.Equal(t, 0, n)
	require.Equal(t, err, status.Error(codes.InvalidArgument, "File size quota reached"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 1000)

	// A failed write should initially allocate all of the required
	// space, but release the full amount once more.
	underlyingFile1.EXPECT().WriteAt(p[:], int64(990)).Return(0, status.Error(codes.Internal, "Cannot write data at all"))
	n, err = f1.WriteAt(p[:], 990)
	require.Equal(t, 0, n)
	require.Equal(t, err, status.Error(codes.Internal, "Cannot write data at all"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 1000)

	// A short write should initially allocate all of the required
	// space, but release the amount of data that was not written.
	underlyingFile1.EXPECT().WriteAt(p[:], int64(990)).Return(7, status.Error(codes.Internal, "Disk died in the middle of the write"))
	n, err = f1.WriteAt(p[:], 990)
	require.Equal(t, 7, n)
	require.Equal(t, err, status.Error(codes.Internal, "Disk died in the middle of the write"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 3)

	// I/O error while shrinking file should not cause the quotas to
	// be affected.
	underlyingFile1.EXPECT().Truncate(int64(123)).Return(status.Error(codes.Internal, "Failed to adjust inode"))
	require.Equal(t, f1.Truncate(123), status.Error(codes.Internal, "Failed to adjust inode"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 3)

	// Successfully shrinking the file.
	underlyingFile1.EXPECT().Truncate(int64(123))
	require.NoError(t, f1.Truncate(123))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 877)

	// Growing the file past the permitted size should not be
	// allowed.
	require.Equal(t, f1.Truncate(1001), status.Error(codes.InvalidArgument, "File size quota reached"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 877)

	// I/O error while growing file should not cause the quotas to
	// be affected.
	underlyingFile1.EXPECT().Truncate(int64(1000)).Return(status.Error(codes.Internal, "Failed to adjust inode"))
	require.Equal(t, f1.Truncate(1000), status.Error(codes.Internal, "Failed to adjust inode"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 877)

	// Successfully growing the file.
	underlyingFile1.EXPECT().Truncate(int64(1000))
	require.NoError(t, f1.Truncate(1000))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 0)

	// Closing the file should bring the pool back in the initial
	// state.
	underlyingFile1.EXPECT().Close()
	require.NoError(t, f1.Close())
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 10, 1000)

	// Allocating a file with an initially provided size should
	// cause the remaining size to be adjusted as well.
	underlyingFile2 := mock.NewMockFileReadWriter(ctrl)
	underlyingPool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(100)).Return(underlyingFile2, nil)
	f2, err := filePool.NewFile(pool.ZeroHoleSource, 100)
	require.NoError(t, err)
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 900)

	underlyingFile2.EXPECT().Truncate(int64(0))
	require.NoError(t, f2.Truncate(0))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 9, 1000)

	underlyingFile2.EXPECT().Close()
	require.NoError(t, f2.Close())
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 10, 1000)

	// It shouldn't be possible to create a file whose size exceeds
	// the remaining file size quota.
	holeSource := mock.NewMockHoleSource(ctrl)
	holeSource.EXPECT().Close()
	_, err = filePool.NewFile(holeSource, 1001)
	require.Equal(t, err, status.Error(codes.InvalidArgument, "File size quota reached"))
	testRemainingQuota(t, ctrl, underlyingPool, filePool, 10, 1000)
}
