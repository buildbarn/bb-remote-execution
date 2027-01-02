package virtual

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/stretchr/testify/require"
)

// linkOnlyLinkableLeaf is a LinkableLeaf whose methods may not be
// called. It can be used to test decorators that intercept calls to
// Link() without forwarding them.
type linkOnlyLinkableLeaf struct {
	LinkableLeaf
}

func TestNFSStatefulLinkableLeafLinkCountLimit(t *testing.T) {
	handleAllocator := NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	leaf := handleAllocator.New().AsLinkableLeaf(linkOnlyLinkableLeaf{}).(*nfsStatefulLinkableLeaf)

	// Calling Link() 2^32-1 times would take too long. Instead, set
	// the link count to its maximum directly.
	const changeID = 42 * nfsStatefulLinkableLeafChangeIDIncrement
	leaf.linkCountAndChangeID.Store(changeID | nfsStatefulLinkableLeafLinkCountMask)

	// Incrementing the link count any further should fail, as it
	// would otherwise overflow into the change ID.
	require.Equal(t, StatusErrInval, leaf.Link())
	require.Equal(t, uint64(changeID|nfsStatefulLinkableLeafLinkCountMask), leaf.linkCountAndChangeID.Load())

	// After removing a link, it should be possible to add one again.
	leaf.Unlink()
	require.Equal(t, StatusOK, leaf.Link())
	require.Equal(t, uint64(changeID+2*nfsStatefulLinkableLeafChangeIDIncrement|nfsStatefulLinkableLeafLinkCountMask), leaf.linkCountAndChangeID.Load())
}
