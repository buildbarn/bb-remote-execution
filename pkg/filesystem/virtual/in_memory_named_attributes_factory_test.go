package virtual_test

import (
	"context"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func TestInMemoryNamedAttributesFactoryVirtualOpenNamedAttributes(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	fileAllocator := mock.NewMockFileAllocator(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	clock := mock.NewMockClock(ctrl)
	namedAttributes := virtual.NewInMemoryNamedAttributesFactory(fileAllocator, symlinkFactory, errorLogger, handleAllocator, clock).
		NewNamedAttributes()

	t.Run("NotCreated", func(t *testing.T) {
		// The named attribute directory should only be created
		// if requested.
		_, s := namedAttributes.VirtualOpenNamedAttributes(ctx, false, 0, &virtual.Attributes{})
		require.Equal(t, virtual.StatusErrNoEnt, s)
	})

	// Like directories created through mkdir(), the named
	// attribute directory should report the time at which it was
	// created, as opposed to the default time.
	directoryHandle := inMemoryPrepopulatedDirectoryExpectMkdir(ctrl, handleAllocator)
	directoryHandle.EXPECT().GetAttributes(gomock.Any(), gomock.Any()).AnyTimes()
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	var attributes1 virtual.Attributes
	directory1, s := namedAttributes.VirtualOpenNamedAttributes(ctx, true, virtual.AttributesMaskLastDataModificationTime, &attributes1)
	require.Equal(t, virtual.StatusOK, s)
	lastDataModificationTime, ok := attributes1.GetLastDataModificationTime()
	require.True(t, ok)
	require.Equal(t, time.Unix(1000, 0), lastDataModificationTime)

	t.Run("Existing", func(t *testing.T) {
		// Opening the named attribute directory once more
		// should return the existing directory, without
		// altering its modification time.
		var attributes2 virtual.Attributes
		directory2, s := namedAttributes.VirtualOpenNamedAttributes(ctx, true, virtual.AttributesMaskLastDataModificationTime, &attributes2)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, directory1, directory2)
		lastDataModificationTime, ok := attributes2.GetLastDataModificationTime()
		require.True(t, ok)
		require.Equal(t, time.Unix(1000, 0), lastDataModificationTime)
	})
}
