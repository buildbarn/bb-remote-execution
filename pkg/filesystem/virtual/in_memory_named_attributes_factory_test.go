package virtual_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func TestInMemoryNamedAttributesFactory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	handleAllocator := virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	namedAttributes := virtual.NewInMemoryNamedAttributesFactory(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				util.DefaultErrorLogger,
				func(requested virtual.AttributesMask, attributes *virtual.Attributes) {},
				virtual.InNamedAttributeDirectoryNamedAttributesFactory,
			),
			handleAllocator,
		),
		/* symlinkFactory = */ nil,
		util.DefaultErrorLogger,
		handleAllocator,
		clock.SystemClock,
	).NewNamedAttributes()

	hasNamedAttributes := func() bool {
		var attributes virtual.Attributes
		namedAttributes.VirtualGetAttributes(virtual.AttributesMaskHasNamedAttributes, &attributes)
		return attributes.GetHasNamedAttributes()
	}
	lookup := func(directory virtual.Directory, name string) virtual.Status {
		_, s := directory.VirtualLookup(ctx, path.MustNewComponent(name), 0, &virtual.Attributes{})
		return s
	}

	// Creating the named attribute directory should not cause any
	// named attributes to be reported.
	require.False(t, hasNamedAttributes())
	var directoryAttributes virtual.Attributes
	_, s := namedAttributes.VirtualOpenNamedAttributes(ctx, true, virtual.AttributesMaskFileHandle, &directoryAttributes)
	require.Equal(t, virtual.StatusOK, s)
	require.False(t, hasNamedAttributes())

	// The remainder of the test accesses the directory by handle, as
	// that's what NFS clients do.
	child, s := handleAllocator.ResolveHandle(bytes.NewBuffer(directoryAttributes.GetFileHandle()))
	require.Equal(t, virtual.StatusOK, s)
	directory, _ := child.GetPair()

	var provenanceHandle []byte
	t.Run("Provenance", func(t *testing.T) {
		// It should be possible to open and write the attribute,
		// both with and without creating it. This should not
		// allocate any files, nor add it to the directory.
		truncate := (&virtual.Attributes{}).SetSizeBytes(0)
		for _, test := range []struct {
			createAttributes  *virtual.Attributes
			existingOptions   *virtual.OpenExistingOptions
			expectedRespected virtual.AttributesMask
		}{
			{truncate, &virtual.OpenExistingOptions{Truncate: true}, virtual.AttributesMaskSizeBytes},
			{&virtual.Attributes{}, nil, 0},
			{nil, &virtual.OpenExistingOptions{}, 0},
		} {
			var attributes virtual.Attributes
			leaf, respected, changeInfo, s := directory.VirtualOpenChild(
				ctx,
				path.MustNewComponent("com.apple.provenance"),
				virtual.ShareMaskRead|virtual.ShareMaskWrite,
				test.createAttributes,
				test.existingOptions,
				virtual.AttributesMaskFileHandle|virtual.AttributesMaskSizeBytes,
				&attributes,
			)
			require.Equal(t, virtual.StatusOK, s)
			require.Equal(t, test.expectedRespected, respected)
			require.Equal(t, changeInfo.Before, changeInfo.After)

			// Clients expect files to have a stable handle.
			if provenanceHandle == nil {
				provenanceHandle = attributes.GetFileHandle()
			}
			require.Equal(t, provenanceHandle, attributes.GetFileHandle())

			n, s := leaf.VirtualWrite(ctx, []byte("Hello world"), 0)
			require.Equal(t, virtual.StatusOK, s)
			require.Equal(t, 11, n)
			n, eof, s := leaf.VirtualRead(ctx, make([]byte, 100), 0)
			require.Equal(t, virtual.StatusOK, s)
			require.Equal(t, 0, n)
			require.True(t, eof)
			leaf.VirtualGetAttributes(ctx, virtual.AttributesMaskSizeBytes, &attributes)
			sizeBytes, ok := attributes.GetSizeBytes()
			require.True(t, ok)
			require.Equal(t, uint64(0), sizeBytes)
			leaf.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)

			require.Equal(t, virtual.StatusErrNoEnt, lookup(directory, "com.apple.provenance"))
			require.False(t, hasNamedAttributes())
		}
	})

	t.Run("OtherAttributes", func(t *testing.T) {
		// Any other attributes should be stored.
		file := mock.NewMockFileReadWriter(ctrl)
		filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(file, nil)
		leaf, _, _, s := directory.VirtualOpenChild(ctx, path.MustNewComponent("user.a"), virtual.ShareMaskWrite, &virtual.Attributes{}, nil, 0, &virtual.Attributes{})
		require.Equal(t, virtual.StatusOK, s)
		file.EXPECT().WriteAt([]byte("Hello world"), int64(0)).Return(11, nil)
		_, s = leaf.VirtualWrite(ctx, []byte("Hello world"), 0)
		require.Equal(t, virtual.StatusOK, s)
		leaf.VirtualClose(virtual.ShareMaskWrite)
		require.True(t, hasNamedAttributes())

		_, _, s = directory.VirtualRename(ctx, path.MustNewComponent("user.a"), directory, path.MustNewComponent("user.b"))
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, virtual.StatusErrNoEnt, lookup(directory, "user.a"))
		require.Equal(t, virtual.StatusOK, lookup(directory, "user.b"))

		file.EXPECT().Close()
	})

	// Handles should be released together with the file.
	namedAttributes.Release()
	for _, handle := range [][]byte{directoryAttributes.GetFileHandle(), provenanceHandle} {
		_, s := handleAllocator.ResolveHandle(bytes.NewBuffer(handle))
		require.Equal(t, virtual.StatusErrStale, s)
	}
}
