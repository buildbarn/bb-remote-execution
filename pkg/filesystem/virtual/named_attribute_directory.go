package virtual

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
)

// provenanceAttributeName is the name of the extended attribute that
// macOS attaches to files and directories created by third-party
// software. As this affects practically all outputs of a build, storing
// it is costly.
const provenanceAttributeName = "com.apple.provenance"

// namedAttributeDirectory is a directory containing the named attributes
// of a single file or directory. It stores all attributes, except for
// com.apple.provenance, whose contents are discarded.
//
// Refusing to open the attribute causes utilities such as cp(1) to fail.
// As macOS caches names, it may also open the attribute again without
// requesting that it's created. It must therefore always be possible to
// open it, even though it is absent from the directory.
type namedAttributeDirectory struct {
	*inMemoryPrepopulatedDirectory
	provenanceAttribute LinkableLeaf
}

func newNamedAttributeDirectory(subtree *inMemorySubtree) *namedAttributeDirectory {
	handleAllocator := subtree.filesystem.statefulHandleAllocator
	d := &namedAttributeDirectory{
		inMemoryPrepopulatedDirectory: subtree.createNewDirectoryWithoutHandle(EmptyInitialContentsFetcher),
		provenanceAttribute:           handleAllocator.New().AsLinkableLeaf(discardingFile{}),
	}
	// Let the handle refer to the decorated directory, so that
	// VirtualOpenChild() is also intercepted when accessed by handle.
	d.handle = handleAllocator.New().AsStatefulDirectory(d)
	return d
}

func (d *namedAttributeDirectory) VirtualOpenChild(ctx context.Context, name path.Component, shareAccess ShareMask, createAttributes *Attributes, existingOptions *OpenExistingOptions, requested AttributesMask, openedFileAttributes *Attributes) (Leaf, AttributesMask, ChangeInfo, Status) {
	if name.String() != provenanceAttributeName {
		return d.inMemoryPrepopulatedDirectory.VirtualOpenChild(ctx, name, shareAccess, createAttributes, existingOptions, requested, openedFileAttributes)
	}

	d.provenanceAttribute.VirtualGetAttributes(ctx, requested, openedFileAttributes)
	var respected AttributesMask
	if createAttributes != nil {
		respected = createAttributes.fieldsPresent & (AttributesMaskPermissions | AttributesMaskSizeBytes)
	}
	var directoryAttributes Attributes
	d.VirtualGetAttributes(ctx, AttributesMaskChangeID, &directoryAttributes)
	changeID := directoryAttributes.GetChangeID()
	return d.provenanceAttribute, respected, ChangeInfo{Before: changeID, After: changeID}, StatusOK
}

// VirtualRename passes on the underlying target directory, as the rename
// would otherwise fail with StatusErrXDev.
func (d *namedAttributeDirectory) VirtualRename(ctx context.Context, oldName path.Component, newDirectory Directory, newName path.Component) (ChangeInfo, ChangeInfo, Status) {
	if nd, ok := newDirectory.(*namedAttributeDirectory); ok {
		newDirectory = nd.inMemoryPrepopulatedDirectory
	}
	return d.inMemoryPrepopulatedDirectory.VirtualRename(ctx, oldName, newDirectory, newName)
}

func (d *namedAttributeDirectory) release() {
	d.removeAllChildren(true)
	d.provenanceAttribute.Unlink()
}

// discardingFile is a file that can be opened and written, but always
// remains empty.
type discardingFile struct {
	placeholderFile
}

func (discardingFile) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	attributes.SetChangeID(0)
	attributes.SetFileType(filesystem.FileTypeRegularFile)
	attributes.SetHasNamedAttributes(false)
	attributes.SetIsInNamedAttributeDirectory(true)
	attributes.SetPermissions(PermissionsRead | PermissionsWrite)
	attributes.SetSizeBytes(0)
}

func (f discardingFile) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, out *Attributes) Status {
	f.VirtualGetAttributes(ctx, requested, out)
	return StatusOK
}

func (f discardingFile) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	f.VirtualGetAttributes(ctx, requested, attributes)
	return StatusOK
}

func (discardingFile) VirtualRead(ctx context.Context, buf []byte, offset uint64) (int, bool, Status) {
	return 0, true, StatusOK
}

func (discardingFile) VirtualWrite(ctx context.Context, buf []byte, offset uint64) (int, Status) {
	return len(buf), StatusOK
}
