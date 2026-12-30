package virtual

import (
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"
)

// ChildRemover is a callback that is provided to ChildFilter to remove
// the provided file or contents of the provided directory.
type ChildRemover func() error

// ChildFilter is a callback that is invoked by
// PrepopulatedDirectory.FilterChildren() for each of the children
// underneath the current directory hierarchy.
//
// For each of the children, an InitialChild object is provided that
// describes the contents of that file or directory. In addition to
// that, a callback is provided that can remove the file or the contents
// of the directory. This callback may be invoked synchronously or
// asynchronously, potentially after FilterChildren() has completed.
//
// The boolean return value of this function signals whether traversal
// should continue. When false, traversal will stop immediately.
type ChildFilter func(node InitialChild, remove ChildRemover) bool

// DirectoryPrepopulatedDirEntry contains information about a directory
// node that is stored in a PrepopulatedDirectory.
type DirectoryPrepopulatedDirEntry struct {
	Child PrepopulatedDirectory
	Name  path.Component
}

// LeafPrepopulatedDirEntry contains information about a leaf node that
// is stored in a PrepopulatedDirectory.
type LeafPrepopulatedDirEntry struct {
	Child LinkableLeaf
	Name  path.Component
}

// PrepopulatedDirectoryChild is either a PrepopulatedDirectory or a
// LinkableLeaf, as returned by PrepopulatedDirectory.LookupChild().
type PrepopulatedDirectoryChild = Child[PrepopulatedDirectory, LinkableLeaf, Node]

// DefaultAttributesSetter is called into by implementations of
// PrepopulatedDirectory to apply default values of file attributes,
// such as the owner user/group ID.
type DefaultAttributesSetter func(requested AttributesMask, attributes *Attributes)

// EntryAddedReason describes why an entry appeared in a directory, as
// reported to ChangeObserver.EntryAdded().
type EntryAddedReason int

const (
	// EntryCreated means that the child was created in the
	// directory.
	EntryCreated EntryAddedReason = iota
	// EntryLinked means that a hard link to an existing leaf was
	// created. The leaf may belong to any directory hierarchy,
	// including one that has another ChangeObserver or none.
	EntryLinked
	// EntryMoved means that the child was moved here from
	// elsewhere in the same directory hierarchy.
	EntryMoved
	// EntryMovedFromOtherHierarchy means that the child was moved
	// here from another directory hierarchy, which may have
	// another ChangeObserver, the same one, or none.
	EntryMovedFromOtherHierarchy
)

// ChangeObserver is notified of changes to the directories in a
// hierarchy of PrepopulatedDirectory objects, for example to track
// whether files that are expected to be present are still there.
// Loading the initial contents of a directory is not reported.
//
// Calls are made while the locks of up to three directories are held
// (a rename holds those of the source, the target and a directory it
// replaces), and may be made for different directories at the same
// time. Implementations must therefore not call into the hierarchy,
// except to obtain the attributes of a leaf that is passed in, and must
// not block on anything that a thread inside the hierarchy may hold,
// such as a lock of their own that is also held while calling into it.
type ChangeObserver interface {
	// EntryAdded is called after a child has been created in,
	// linked into or moved into a directory.
	EntryAdded(directory PrepopulatedDirectory, name path.Component, child PrepopulatedDirectoryChild, reason EntryAddedReason)

	// EntryRemoved is called after a child has been removed from a
	// directory, or replaced. moved is set if the child was moved
	// elsewhere in the same hierarchy, in which case EntryAdded is
	// called for its new location with EntryMoved, and a directory
	// keeps its contents. A child that is moved into another
	// hierarchy is reported as removed.
	// When a directory and its contents are removed, the contents
	// may be reported before or after the directory itself. A leaf
	// may or may not have been unlinked already, so its link count
	// is not meaningful.
	EntryRemoved(directory PrepopulatedDirectory, name path.Component, child PrepopulatedDirectoryChild, moved bool)

	// InitialContentsDiscarded is called when the initial contents
	// of a directory are discarded without ever having been loaded.
	// It is not called for a directory that was created empty.
	// This may happen after the directory itself was reported as
	// removed.
	InitialContentsDiscarded(directory PrepopulatedDirectory)
}

// ChangeObservingDirectory is implemented by PrepopulatedDirectory
// implementations that can report changes to a ChangeObserver.
type ChangeObservingDirectory interface {
	SetChangeObserver(observer ChangeObserver)
}

// PrepopulatedDirectory is a Directory that is writable and can contain
// files of type LinkableLeaf.
//
// By making use of InitialContentsFetcher, it is possible to create
// subdirectories that are prepopulated with files and directories.
// These will be instantiated only when accessed. This feature is used
// by bb_worker to lazily load the input root while a build action is
// being executed. Similarly, it is used by bb_clientd to lazily
// instantiate the contents of a Tree object.
type PrepopulatedDirectory interface {
	Directory

	// LookupChild() looks up a file or directory contained in a
	// PrepopulatedDirectory. This method is similar to
	// VirtualLookup(), except that it returns the native types
	// managed by PrepopulatedDirectory.
	LookupChild(name path.Component) (PrepopulatedDirectoryChild, error)
	// LookupAllChildren() looks up all files and directories
	// contained in a PrepopulatedDirectory. This method is similar
	// to VirtualReadDir(), except that it returns the native types
	// managed by PrepopulatedDirectory. Entries are returned in
	// alphabetical order.
	LookupAllChildren() ([]DirectoryPrepopulatedDirEntry, []LeafPrepopulatedDirEntry, error)
	// CreateChildren() creates one or more files or directories in
	// the current directory.
	//
	// If the overwrite flag is set, existing files and directories
	// will be replaced. If the overwrite flag is not set, the call
	// will fail if one or more entries already exist. No changes
	// will be made to the directory in that case.
	CreateChildren(children map[path.Component]InitialChild, overwrite bool) error
	// CreateAndEnterPrepopulatedDirectory() is similar to
	// LookupChild(), except that it creates the specified directory
	// if it does not yet exist. If a file already exists, it will
	// be removed.
	CreateAndEnterPrepopulatedDirectory(name path.Component) (PrepopulatedDirectory, error)
	// RemoveAllChildren() removes all files and directories
	// contained in the current directory.
	//
	// This method is identical to the one filesystem.Directory,
	// except that the forbidNewChildren flag may be set to
	// permanently mark the directory in such a way that no further
	// files may be added. When called on the root directory, all
	// resources associated with the directory hierarchy will be
	// released.
	RemoveAllChildren(forbidNewChildren bool) error
	// InstallHooks sets up hooks for creating files and logging
	// errors that occur under the directory subtree.
	//
	// This function is identical to BuildDirectory.InstallHooks(),
	// except that it uses the FUSE specific FileAllocator instead
	// of FilePool.
	InstallHooks(fileAllocator FileAllocator, symlinkFactory SymlinkFactory, errorLogger util.ErrorLogger, defaultAttributesSetter DefaultAttributesSetter, namedAttributesFactory NamedAttributesFactory)
	// FilterChildren() can be used to traverse over all of the
	// InitialContentsFetcher and LinkableLeaf objects stored in this
	// directory hierarchy. For each of the objects, a callback is
	// provided that can be used to remove the file or the contents
	// of the directory associated with this object.
	//
	// This function can be used by bb_clientd to purge files or
	// directories that are no longer present in the Content
	// Addressable Storage at the start of the build.
	FilterChildren(childFilter ChildFilter) error

	// Functions inherited from filesystem.Directory.
	ReadDir() ([]filesystem.FileInfo, error)
	RemoveAll(name path.Component) error
	Remove(name path.Component) error
}
