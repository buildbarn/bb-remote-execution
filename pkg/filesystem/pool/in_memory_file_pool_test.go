package pool_test

import (
	"io"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestInMemoryFilePool(t *testing.T) {
	ctrl := gomock.NewController(t)

	fp := pool.InMemoryFilePool

	t.Run("EmptyFile", func(t *testing.T) {
		f, err := fp.NewFile(pool.ZeroHoleSource, 0)
		require.NoError(t, err)

		var p [10]byte
		n, err := f.ReadAt(p[:], 0)
		require.Equal(t, 0, n)
		require.Equal(t, io.EOF, err)

		require.NoError(t, f.Close())
	})

	t.Run("NonEmptyFile", func(t *testing.T) {
		f, err := fp.NewFile(pool.ZeroHoleSource, 0)
		require.NoError(t, err)

		// Write a piece of text into the file.
		n, err := f.WriteAt([]byte("Hello, world"), 123)
		require.Equal(t, 12, n)
		require.NoError(t, err)

		// Truncate a part of it.
		require.NoError(t, f.Truncate(128))
		size, err := f.Len()
		require.NoError(t, err)
		require.Equal(t, int64(128), size)

		// Read back the end of the file.
		var p [10]byte
		n, err = f.ReadAt(p[:], 120)
		require.Equal(t, 8, n)
		require.Equal(t, io.EOF, err)
		require.Equal(t, []byte("\x00\x00\x00Hello"), p[:8])

		// Growing the file should not bring back old data.
		require.NoError(t, f.Truncate(130))
		n, err = f.ReadAt(p[:], 120)
		require.Equal(t, 10, n)
		require.NoError(t, err)
		require.Equal(t, []byte("\x00\x00\x00Hello\x00\x00"), p[:])

		require.NoError(t, f.Close())
	})

	t.Run("ZeroSizedWrite", func(t *testing.T) {
		f, err := fp.NewFile(pool.ZeroHoleSource, 0)
		require.NoError(t, err)

		// A zero-sized write should not cause the file to
		// actually grow. The read should still return EOF.
		n, err := f.WriteAt(nil, 123)
		require.Equal(t, 0, n)
		require.NoError(t, err)

		var p [10]byte
		n, err = f.ReadAt(p[:], 0)
		require.Equal(t, 0, n)
		require.Equal(t, io.EOF, err)

		require.NoError(t, f.Close())
	})

	t.Run("HoleSource", func(t *testing.T) {
		// The initial contents of the file should be obtained
		// from the hole source, which can be closed immediately.
		holeSource := mock.NewMockHoleSource(ctrl)
		holeSource.EXPECT().ReadAt(gomock.Len(5), int64(0)).
			DoAndReturn(func(p []byte, off int64) (int, error) {
				return copy(p, "Hello"), nil
			})
		holeSource.EXPECT().Close()
		f, err := fp.NewFile(holeSource, 5)
		require.NoError(t, err)

		n, err := f.WriteAt([]byte("y!"), 4)
		require.Equal(t, 2, n)
		require.NoError(t, err)

		var p [10]byte
		n, err = f.ReadAt(p[:], 0)
		require.Equal(t, 6, n)
		require.Equal(t, io.EOF, err)
		require.Equal(t, []byte("Helly!"), p[:6])

		require.NoError(t, f.Close())
	})

	t.Run("HoleSourceReadFailure", func(t *testing.T) {
		holeSource := mock.NewMockHoleSource(ctrl)
		holeSource.EXPECT().ReadAt(gomock.Len(5), int64(0)).
			Return(0, status.Error(codes.Internal, "Disk on fire"))
		_, err := fp.NewFile(holeSource, 5)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Disk on fire"), err)
	})

	t.Run("HoleSourceCloseFailure", func(t *testing.T) {
		holeSource := mock.NewMockHoleSource(ctrl)
		holeSource.EXPECT().Close().Return(status.Error(codes.Internal, "Disk on fire"))
		_, err := fp.NewFile(holeSource, 0)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Disk on fire"), err)
	})
}
