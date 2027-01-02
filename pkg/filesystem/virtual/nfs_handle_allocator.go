package virtual

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"sync"
	"sync/atomic"

	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
)

// fileHandleToInodeNumber converts a file handle to an inode number.
func fileHandleToInodeNumber(fileHandle []byte) uint64 {
	hasher := fnv1aHasher{
		hash: binary.LittleEndian.Uint64(fileHandle),
	}
	if _, err := bytes.NewBuffer(fileHandle[8:]).WriteTo(&hasher); err != nil {
		panic(err)
	}
	return hasher.hash
}

// inodeNumberToBaseFileHandle converts the inode number of a
// non-resolvable file to a file handle. File handles for such files are
// simply identical to the inode number.
func inodeNumberToBaseFileHandle(inodeNumber uint64) [8]byte {
	var fileHandle [8]byte
	binary.LittleEndian.PutUint64(fileHandle[:], inodeNumber)
	return fileHandle
}

// setAttributesForFileHandle sets the file handle and inode number
// attributes for a given file.
func setAttributesForFileHandle(fileHandle []byte, requested AttributesMask, attributes *Attributes) {
	attributes.SetFileHandle(fileHandle)
	if requested&AttributesMaskInodeNumber != 0 {
		attributes.SetInodeNumber(fileHandleToInodeNumber(fileHandle))
	}
}

type nfsHandlePool struct {
	lock                  sync.RWMutex
	randomNumberGenerator random.SingleThreadedGenerator
	directories           map[uint64]Directory
	statefulLeaves        map[uint64]*nfsStatefulLinkableLeaf
	statelessLeaves       map[uint64]*nfsStatelessLinkableLeaf
	resolvers             map[uint64]HandleResolver
}

func (hp *nfsHandlePool) createStatelessDirectoryLocked(inodeNumber uint64, underlyingDirectory Directory) Directory {
	// Reuse an existing directory if one exists.
	if directory, ok := hp.directories[inodeNumber]; ok {
		return directory
	}

	fileHandle := inodeNumberToBaseFileHandle(inodeNumber)
	directory := &nfsStatelessDirectory{
		Directory:  underlyingDirectory,
		fileHandle: fileHandle[:],
	}
	hp.directories[inodeNumber] = directory
	return directory
}

func (hp *nfsHandlePool) createResolvableAllocatorLocked(inodeNumber uint64, resolver HandleResolver) ResolvableHandleAllocator {
	if _, ok := hp.resolvers[inodeNumber]; !ok {
		hp.resolvers[inodeNumber] = resolver
	}

	fileHandlePrefix := inodeNumberToBaseFileHandle(inodeNumber)
	return &nfsResolvableHandleAllocator{
		fileHandlePrefix: fileHandlePrefix[:],
	}
}

// NFSStatefulHandleAllocator creates a handle allocator for the purpose
// of exposing the virtual file system through NFS. It is responsible
// for decorating all files in the file system, so that they have file
// handles, inode numbers and link counts. File handles and inode
// numbers are unique for stateful (mutable) files, while they are
// identical for stateless files that share the same identifiers,
// meaning they can be deduplicated by the kernel.
//
// The NFS protocol is stateless, in the sense that the client and
// server share no state on which nodes in the file system have been
// resolved. The client does not inform the server that it has released
// files from its cache. This means that the server needs to be able to
// resolve all file handles that are either still present in the file
// system or are still opened by the client. This handle allocator is
// capable of only doing the former. The latter can be supported at a
// higher level.
//
// To work well with infinitely big directory structures (e.g.,
// bb_clientd's "cas" directory), this implementation makes use of the
// handle resolver function provided to AsResolvableAllocator(). Instead
// of tracking these nodes explicitly, it generates longer file handles
// that have the value provided to ResolvableHandleAllocator.New() as
// a suffix, making it possible to regenerate these nodes on the fly.
type NFSStatefulHandleAllocator struct {
	pool *nfsHandlePool
}

var _ StatefulHandleAllocator = (*NFSStatefulHandleAllocator)(nil)

// NewNFSHandleAllocator creates a new NFSStatefulHandleAllocator that
// does not have any resolvable objects.
func NewNFSHandleAllocator(randomNumberGenerator random.SingleThreadedGenerator) *NFSStatefulHandleAllocator {
	return &NFSStatefulHandleAllocator{
		pool: &nfsHandlePool{
			randomNumberGenerator: randomNumberGenerator,
			directories:           map[uint64]Directory{},
			statefulLeaves:        map[uint64]*nfsStatefulLinkableLeaf{},
			statelessLeaves:       map[uint64]*nfsStatelessLinkableLeaf{},
			resolvers:             map[uint64]HandleResolver{},
		},
	}
}

// ResolveHandle resolves a directory or leaf object that corresponds
// with a file handle previously returned by Attributes.GetFileHandle().
//
// Only files that are linked into the file system are guaranteed to be
// resolvable. Files that have been unlinked, but are still opened have
// to be tracked at a higher level.
func (hr *NFSStatefulHandleAllocator) ResolveHandle(r io.ByteReader) (DirectoryChild, Status) {
	// The first eight bytes of the handle always correspond to a
	// base inode number.
	var inodeNumberBytes [8]byte
	for i := 0; i < len(inodeNumberBytes); i++ {
		c, err := r.ReadByte()
		if err != nil {
			return DirectoryChild{}, StatusErrBadHandle
		}
		inodeNumberBytes[i] = c
	}
	inodeNumber := binary.LittleEndian.Uint64(inodeNumberBytes[:])

	p := hr.pool
	p.lock.RLock()
	if directory, ok := p.directories[inodeNumber]; ok {
		p.lock.RUnlock()
		return DirectoryChild{}.FromDirectory(directory), StatusOK
	}
	if leaf, ok := p.statefulLeaves[inodeNumber]; ok {
		p.lock.RUnlock()
		return DirectoryChild{}.FromLeaf(leaf), StatusOK
	}
	if leaf, ok := p.statelessLeaves[inodeNumber]; ok {
		p.lock.RUnlock()
		return DirectoryChild{}.FromLeaf(leaf), StatusOK
	}
	if resolver, ok := p.resolvers[inodeNumber]; ok {
		p.lock.RUnlock()
		return resolver(r)
	}
	p.lock.RUnlock()
	return DirectoryChild{}, StatusErrStale
}

// New creates a new stateful handle allocation.
func (hr *NFSStatefulHandleAllocator) New() StatefulHandleAllocation {
	return &nfsStatefulHandleAllocation{
		pool: hr.pool,
	}
}

type nfsStatefulHandleAllocation struct {
	pool *nfsHandlePool
}

func (hn *nfsStatefulHandleAllocation) AsStatelessAllocator() StatelessHandleAllocator {
	hp := hn.pool
	hp.lock.Lock()
	inodeNumberSeed := hp.randomNumberGenerator.Uint64()
	hp.lock.Unlock()
	*hn = nfsStatefulHandleAllocation{}
	return &nfsStatelessHandleAllocator{
		pool:            hp,
		inodeNumberSeed: inodeNumberSeed,
	}
}

func (hn *nfsStatefulHandleAllocation) AsResolvableAllocator(resolver HandleResolver) ResolvableHandleAllocator {
	hp := hn.pool
	hp.lock.Lock()
	hr := hp.createResolvableAllocatorLocked(hp.randomNumberGenerator.Uint64(), resolver)
	hp.lock.Unlock()
	*hn = nfsStatefulHandleAllocation{}
	return hr
}

func (hn *nfsStatefulHandleAllocation) AsStatefulDirectory(directory Directory) StatefulDirectoryHandle {
	hp := hn.pool
	hp.lock.Lock()
	inodeNumber := hp.randomNumberGenerator.Uint64()
	hp.directories[inodeNumber] = directory
	hp.lock.Unlock()

	*hn = nfsStatefulHandleAllocation{}
	return &nfsStatefulDirectoryHandle{
		pool:        hp,
		inodeNumber: inodeNumber,
	}
}

func (hn *nfsStatefulHandleAllocation) AsStatelessDirectory(underlyingDirectory Directory) Directory {
	hp := hn.pool
	hp.lock.Lock()
	directory := hp.createStatelessDirectoryLocked(hp.randomNumberGenerator.Uint64(), underlyingDirectory)
	hp.lock.Unlock()
	*hn = nfsStatefulHandleAllocation{}
	return directory
}

func (hn *nfsStatefulHandleAllocation) AsLinkableLeaf(underlyingLeaf LinkableLeaf) LinkableLeaf {
	hp := hn.pool
	hp.lock.Lock()
	inodeNumber := hp.randomNumberGenerator.Uint64()
	fileHandle := inodeNumberToBaseFileHandle(inodeNumber)
	leaf := &nfsStatefulLinkableLeaf{
		LinkableLeaf: underlyingLeaf,
		pool:         hp,
		fileHandle:   fileHandle[:],
	}
	leaf.linkCountAndChangeID.Store(1)
	hp.statefulLeaves[inodeNumber] = leaf
	hp.lock.Unlock()

	*hn = nfsStatefulHandleAllocation{}
	return leaf
}

func (nfsStatefulHandleAllocation) AsLeaf(underlyingLeaf Leaf) Leaf {
	panic("Regular leaf objects cannot be used in stateful contexts, as they cannot be linked/unlinked")
}

type nfsStatelessHandleAllocator struct {
	pool            *nfsHandlePool
	inodeNumberSeed uint64
}

func (hr *nfsStatelessHandleAllocator) New(w io.WriterTo) StatelessHandleAllocation {
	hasher := fnv1aHasher{
		hash: hr.inodeNumberSeed,
	}
	if _, err := w.WriteTo(&hasher); err != nil {
		panic(err)
	}
	return &nfsStatelessHandleAllocation{
		pool:               hr.pool,
		currentInodeNumber: hasher.hash,
	}
}

type nfsStatelessHandleAllocation struct {
	pool               *nfsHandlePool
	currentInodeNumber uint64
}

func (hn *nfsStatelessHandleAllocation) AsStatelessAllocator() StatelessHandleAllocator {
	hr := &nfsStatelessHandleAllocator{
		pool:            hn.pool,
		inodeNumberSeed: hn.currentInodeNumber,
	}
	*hn = nfsStatelessHandleAllocation{}
	return hr
}

func (hn *nfsStatelessHandleAllocation) AsResolvableAllocator(resolver HandleResolver) ResolvableHandleAllocator {
	hp := hn.pool
	hp.lock.Lock()
	hr := hp.createResolvableAllocatorLocked(hn.currentInodeNumber, resolver)
	hp.lock.Unlock()
	*hn = nfsStatelessHandleAllocation{}
	return hr
}

func (hn *nfsStatelessHandleAllocation) AsStatelessDirectory(underlyingDirectory Directory) Directory {
	hp := hn.pool
	hp.lock.Lock()
	directory := hp.createStatelessDirectoryLocked(hn.currentInodeNumber, underlyingDirectory)
	hp.lock.Unlock()
	*hn = nfsStatelessHandleAllocation{}
	return directory
}

func (hn *nfsStatelessHandleAllocation) AsLinkableLeaf(underlyingLeaf LinkableLeaf) LinkableLeaf {
	hp := hn.pool
	hp.lock.Lock()

	// Reuse an existing leaf if one exists.
	if leaf, ok := hp.statelessLeaves[hn.currentInodeNumber]; ok {
		leaf.linkCount++
		hp.lock.Unlock()
		underlyingLeaf.Unlink()
		return leaf
	}

	// None exists. Create a new one.
	fileHandle := inodeNumberToBaseFileHandle(hn.currentInodeNumber)
	leaf := &nfsStatelessLinkableLeaf{
		LinkableLeaf: underlyingLeaf,
		pool:         hp,
		fileHandle:   fileHandle[:],
		linkCount:    1,
	}
	hp.statelessLeaves[hn.currentInodeNumber] = leaf
	hp.lock.Unlock()

	*hn = nfsStatelessHandleAllocation{}
	return leaf
}

func (nfsStatelessHandleAllocation) AsLeaf(underlyingLeaf Leaf) Leaf {
	panic("Regular leaf objects cannot be used in stateless contexts, as they cannot be linked/unlinked")
}

type nfsResolvableHandleAllocator struct {
	fileHandlePrefix []byte
}

func (hr *nfsResolvableHandleAllocator) New(w io.WriterTo) ResolvableHandleAllocation {
	fileHandle := bytes.NewBuffer(hr.fileHandlePrefix[:len(hr.fileHandlePrefix):len(hr.fileHandlePrefix)])
	if _, err := w.WriteTo(fileHandle); err != nil {
		panic(err)
	}
	return &nfsResolvableHandleAllocation{
		currentFileHandle: fileHandle.Bytes(),
	}
}

type nfsResolvableHandleAllocation struct {
	currentFileHandle []byte
}

func (hn *nfsResolvableHandleAllocation) AsResolvableAllocator(resolver HandleResolver) ResolvableHandleAllocator {
	hr := &nfsResolvableHandleAllocator{
		fileHandlePrefix: hn.currentFileHandle,
	}
	*hn = nfsResolvableHandleAllocation{}
	return hr
}

func (hn *nfsResolvableHandleAllocation) AsStatelessDirectory(underlyingDirectory Directory) Directory {
	directory := &nfsStatelessDirectory{
		Directory:  underlyingDirectory,
		fileHandle: hn.currentFileHandle,
	}
	*hn = nfsResolvableHandleAllocation{}
	return directory
}

func (hn *nfsResolvableHandleAllocation) AsLinkableLeaf(underlyingLeaf LinkableLeaf) LinkableLeaf {
	leaf := &nfsResolvableLinkableLeaf{
		LinkableLeaf: underlyingLeaf,
		fileHandle:   hn.currentFileHandle,
	}
	*hn = nfsResolvableHandleAllocation{}
	return leaf
}

func (hn *nfsResolvableHandleAllocation) AsLeaf(underlyingLeaf Leaf) Leaf {
	leaf := &nfsResolvableLeaf{
		Leaf:       underlyingLeaf,
		fileHandle: hn.currentFileHandle,
	}
	*hn = nfsResolvableHandleAllocation{}
	return leaf
}

// nfsStatefulDirectoryHandle is a handle for stateful directories that
// augments the results of VirtualGetAttributes() to contain a file
// handle and inode number.
type nfsStatefulDirectoryHandle struct {
	pool        *nfsHandlePool
	inodeNumber uint64
}

func (dh *nfsStatefulDirectoryHandle) GetAttributes(requested AttributesMask, attributes *Attributes) {
	fileHandle := inodeNumberToBaseFileHandle(dh.inodeNumber)
	attributes.SetFileHandle(fileHandle[:])
	attributes.SetInodeNumber(dh.inodeNumber)
}

func (nfsStatefulDirectoryHandle) NotifyEntries(names []path.Component) {
	// Entry notification could be supported using NFSv4.1's
	// CB_NOTIFY operation. Unfortunately, none of the major client
	// implementations seem to support it.
	// https://github.com/torvalds/linux/blob/b05bf5c63b326ce1da84ef42498d8e0e292e694c/fs/nfs/callback_xdr.c#L779-L783
}

func (dh *nfsStatefulDirectoryHandle) Release() {
	hp := dh.pool
	hp.lock.Lock()
	delete(hp.directories, dh.inodeNumber)
	hp.lock.Unlock()
}

// nfsStatelessDirectory is a decorator for stateless Directory objects
// that augments the results of VirtualGetAttributes() to contain a file
// handle and inode number.
type nfsStatelessDirectory struct {
	Directory
	fileHandle []byte
}

func (d *nfsStatelessDirectory) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	if remaining := requested &^ (AttributesMaskFileHandle | AttributesMaskInodeNumber); remaining != 0 {
		d.Directory.VirtualGetAttributes(ctx, remaining, attributes)
	}
	setAttributesForFileHandle(d.fileHandle, requested, attributes)
}

func (d *nfsStatelessDirectory) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, attributes *Attributes) Status {
	if s := d.Directory.VirtualSetAttributes(ctx, in, requested, attributes); s != StatusOK {
		return s
	}
	setAttributesForFileHandle(d.fileHandle, requested, attributes)
	return StatusOK
}

const (
	// nfsStatefulLinkableLeafLinkCountMask is the mask of the bits
	// of nfsStatefulLinkableLeaf.linkCountAndChangeID that store
	// the link count.
	nfsStatefulLinkableLeafLinkCountMask = 1<<32 - 1
	// nfsStatefulLinkableLeafLinkCountIncrement is the value to add
	// to nfsStatefulLinkableLeaf.linkCountAndChangeID to increment
	// the link count.
	nfsStatefulLinkableLeafLinkCountIncrement = 1
	// nfsStatefulLinkableLeafChangeIDIncrement is the value to add
	// to nfsStatefulLinkableLeaf.linkCountAndChangeID to increment
	// the change ID.
	nfsStatefulLinkableLeafChangeIDIncrement = 1 << 32
)

// nfsStatefulLinkableLeaf is a decorator for LinkableLeaf that augments
// the results of VirtualGetAttributes() to contain a file handle, inode
// number and link count. Link() and Unlink() calls are intercepted, and
// are only forwarded if the link count drops to zero.
type nfsStatefulLinkableLeaf struct {
	LinkableLeaf
	pool       *nfsHandlePool
	fileHandle []byte

	// The link count in the lower 32 bits, and the change ID in the
	// upper 32 bits. Storing both in a single integer permits
	// VirtualGetAttributes() to obtain them atomically without
	// picking up pool.lock, which is shared by all files. The
	// change ID wraps around after 2^32 calls to Link() and
	// Unlink(), which clients won't observe between two GETATTR
	// operations.
	//
	// Once the link count drops to zero, it is never incremented
	// again. The transition to zero is performed while holding
	// pool.lock, so that the file can no longer be resolved
	// through its file handle afterwards.
	linkCountAndChangeID atomic.Uint64
}

func (l *nfsStatefulLinkableLeaf) Link() Status {
	for {
		current := l.linkCountAndChangeID.Load()
		switch current & nfsStatefulLinkableLeafLinkCountMask {
		case 0:
			return StatusErrStale
		case nfsStatefulLinkableLeafLinkCountMask:
			// Incrementing the link count any further would
			// cause it to overflow into the change ID. There
			// is no status corresponding to EMLINK.
			return StatusErrInval
		}
		if l.linkCountAndChangeID.CompareAndSwap(current, current+nfsStatefulLinkableLeafChangeIDIncrement+nfsStatefulLinkableLeafLinkCountIncrement) {
			return StatusOK
		}
	}
}

func (l *nfsStatefulLinkableLeaf) Unlink() {
	for {
		current := l.linkCountAndChangeID.Load()
		linkCount := current & nfsStatefulLinkableLeafLinkCountMask
		if linkCount == 0 {
			panic("Attempted to unlink file with link count zero")
		}
		updated := current + nfsStatefulLinkableLeafChangeIDIncrement - nfsStatefulLinkableLeafLinkCountIncrement
		if linkCount > 1 {
			if l.linkCountAndChangeID.CompareAndSwap(current, updated) {
				return
			}
			continue
		}

		// Removing the last link. Remove the file from the pool
		// as well, so that it can no longer be resolved.
		inodeNumber := fileHandleToInodeNumber(l.fileHandle)
		hp := l.pool
		hp.lock.Lock()
		if l.linkCountAndChangeID.CompareAndSwap(current, updated) {
			delete(hp.statefulLeaves, inodeNumber)
			hp.lock.Unlock()
			l.LinkableLeaf.Unlink()
			return
		}
		hp.lock.Unlock()
	}
}

func (l *nfsStatefulLinkableLeaf) injectAttributes(requested AttributesMask, attributes *Attributes) {
	setAttributesForFileHandle(l.fileHandle, requested, attributes)
	if requested&(AttributesMaskChangeID|AttributesMaskLinkCount) != 0 {
		linkCountAndChangeID := l.linkCountAndChangeID.Load()
		if requested&AttributesMaskChangeID != 0 {
			attributes.SetChangeID(attributes.GetChangeID() + linkCountAndChangeID>>32)
		}
		attributes.SetLinkCount(uint32(linkCountAndChangeID & nfsStatefulLinkableLeafLinkCountMask))
	}
}

func (l *nfsStatefulLinkableLeaf) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	if remaining := requested &^ (AttributesMaskFileHandle | AttributesMaskInodeNumber | AttributesMaskLinkCount); remaining != 0 {
		l.LinkableLeaf.VirtualGetAttributes(ctx, remaining, attributes)
	}
	l.injectAttributes(requested, attributes)
}

func (l *nfsStatefulLinkableLeaf) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, attributes *Attributes) Status {
	if s := l.LinkableLeaf.VirtualSetAttributes(ctx, in, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

func (l *nfsStatefulLinkableLeaf) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	if s := l.LinkableLeaf.VirtualOpenSelf(ctx, shareAccess, options, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

// nfsStatelessLinkableLeaf is a decorator for LinkableLeaf that augments
// the results of VirtualGetAttributes() to contain a file handle, inode
// number and link count.
//
// Even though these files are stateless, we need to track an actual
// link count to determine when it's safe to release the file handle
// from nfsHandlePool. We do report a constant link count back to the
// user, both to prevent invalidation of the attributes and for
// consistency with FUSE.
type nfsStatelessLinkableLeaf struct {
	LinkableLeaf
	pool       *nfsHandlePool
	fileHandle []byte

	// Protected by pool.lock.
	linkCount uint32
}

func (l *nfsStatelessLinkableLeaf) Link() Status {
	hp := l.pool
	hp.lock.Lock()
	defer hp.lock.Unlock()

	if l.linkCount == 0 {
		return StatusErrStale
	}
	l.linkCount++
	return StatusOK
}

func (l *nfsStatelessLinkableLeaf) Unlink() {
	inodeNumber := fileHandleToInodeNumber(l.fileHandle)

	hp := l.pool
	hp.lock.Lock()
	if l.linkCount == 0 {
		panic("Attempted to unlink file with link count zero")
	}
	l.linkCount--
	if l.linkCount == 0 {
		delete(hp.statelessLeaves, inodeNumber)
		hp.lock.Unlock()
		l.LinkableLeaf.Unlink()
	} else {
		hp.lock.Unlock()
	}
}

func (l *nfsStatelessLinkableLeaf) injectAttributes(requested AttributesMask, attributes *Attributes) {
	setAttributesForFileHandle(l.fileHandle, requested, attributes)
	attributes.SetLinkCount(StatelessLeafLinkCount)
}

func (l *nfsStatelessLinkableLeaf) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	if remaining := requested &^ (AttributesMaskFileHandle | AttributesMaskInodeNumber | AttributesMaskLinkCount); remaining != 0 {
		l.LinkableLeaf.VirtualGetAttributes(ctx, remaining, attributes)
	}
	l.injectAttributes(requested, attributes)
}

func (l *nfsStatelessLinkableLeaf) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, attributes *Attributes) Status {
	if s := l.LinkableLeaf.VirtualSetAttributes(ctx, in, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

func (l *nfsStatelessLinkableLeaf) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	if s := l.LinkableLeaf.VirtualOpenSelf(ctx, shareAccess, options, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

// nfsResolvableLinkableLeaf is a decorator for LinkableLeaf that augments
// the results of VirtualGetAttributes() to contain a file handle, inode
// number and link count. For these kinds of files, the link count is
// just a constant.
type nfsResolvableLinkableLeaf struct {
	LinkableLeaf
	fileHandle []byte
}

func (nfsResolvableLinkableLeaf) Link() Status {
	return StatusOK
}

func (nfsResolvableLinkableLeaf) Unlink() {}

func (l *nfsResolvableLinkableLeaf) injectAttributes(requested AttributesMask, attributes *Attributes) {
	setAttributesForFileHandle(l.fileHandle, requested, attributes)
	attributes.SetLinkCount(StatelessLeafLinkCount)
}

func (l *nfsResolvableLinkableLeaf) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	if remaining := requested &^ (AttributesMaskFileHandle | AttributesMaskInodeNumber | AttributesMaskLinkCount); remaining != 0 {
		l.LinkableLeaf.VirtualGetAttributes(ctx, remaining, attributes)
	}
	l.injectAttributes(requested, attributes)
}

func (l *nfsResolvableLinkableLeaf) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, attributes *Attributes) Status {
	if s := l.LinkableLeaf.VirtualSetAttributes(ctx, in, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

func (l *nfsResolvableLinkableLeaf) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	if s := l.LinkableLeaf.VirtualOpenSelf(ctx, shareAccess, options, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

// nfsResolvableLeaf is a decorator for Leaf that augments the results
// of VirtualGetAttributes() to contain a file handle, inode number and
// link count. For these kinds of files, the link count is just a
// constant.
type nfsResolvableLeaf struct {
	Leaf
	fileHandle []byte
}

func (l *nfsResolvableLeaf) injectAttributes(requested AttributesMask, attributes *Attributes) {
	setAttributesForFileHandle(l.fileHandle, requested, attributes)
	attributes.SetLinkCount(StatelessLeafLinkCount)
}

func (l *nfsResolvableLeaf) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	if remaining := requested &^ (AttributesMaskFileHandle | AttributesMaskInodeNumber | AttributesMaskLinkCount); remaining != 0 {
		l.Leaf.VirtualGetAttributes(ctx, remaining, attributes)
	}
	l.injectAttributes(requested, attributes)
}

func (l *nfsResolvableLeaf) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, attributes *Attributes) Status {
	if s := l.Leaf.VirtualSetAttributes(ctx, in, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}

func (l *nfsResolvableLeaf) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	if s := l.Leaf.VirtualOpenSelf(ctx, shareAccess, options, requested, attributes); s != StatusOK {
		return s
	}
	l.injectAttributes(requested, attributes)
	return StatusOK
}
