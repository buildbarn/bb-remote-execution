package virtual

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	re_sync "github.com/buildbarn/bb-remote-execution/pkg/sync"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StringMatcher is a function type that has the same signature as
// regexp.Regexp's MatchString() method. It is used by
// InMemoryPrepopulatedDirectory to determine which files should be
// hidden from directory listings.
type StringMatcher func(s string) bool

// inMemoryFilesystem contains state that is shared across all
// inMemoryPrepopulatedDirectory objects that form a single hierarchy.
type inMemoryFilesystem struct {
	statefulHandleAllocator StatefulHandleAllocator
	initialContentsSorter   Sorter
	hiddenFilesMatcher      StringMatcher
	clock                   clock.Clock
	normalizer              ComponentNormalizer

	// Set through SetChangeObserver().
	changeObserver atomic.Pointer[ChangeObserver]
}

func (fs *inMemoryFilesystem) getChangeObserver() ChangeObserver {
	if o := fs.changeObserver.Load(); o != nil {
		return *o
	}
	return nil
}

// inMemorySubtree contains state that is shared across all
// inMemoryPrepopulatedDirectory objects in a subtree of an
// inMemoryFilesystem.
//
// Every subtree in the filesystem may have its own file allocator. This
// permits us to apply per-action disk quotas. It may also have its own
// error logger, which allows us to notify LocalBuildExecutor of disk
// I/O errors.
type inMemorySubtree struct {
	filesystem              *inMemoryFilesystem
	fileAllocator           FileAllocator
	symlinkFactory          SymlinkFactory
	errorLogger             util.ErrorLogger
	defaultAttributesSetter DefaultAttributesSetter
	namedAttributesFactory  NamedAttributesFactory
}

func newInMemorySubtree(fileAllocator FileAllocator, symlinkFactory SymlinkFactory, errorLogger util.ErrorLogger, handleAllocator StatefulHandleAllocator, initialContentsSorter Sorter, hiddenFilesMatcher StringMatcher, clock clock.Clock, normalizer ComponentNormalizer, defaultAttributesSetter DefaultAttributesSetter, namedAttributesFactory NamedAttributesFactory) *inMemorySubtree {
	return &inMemorySubtree{
		filesystem: &inMemoryFilesystem{
			statefulHandleAllocator: handleAllocator,
			initialContentsSorter:   initialContentsSorter,
			hiddenFilesMatcher:      hiddenFilesMatcher,
			normalizer:              normalizer,
			clock:                   clock,
		},
		fileAllocator:           fileAllocator,
		symlinkFactory:          symlinkFactory,
		errorLogger:             errorLogger,
		defaultAttributesSetter: defaultAttributesSetter,
		namedAttributesFactory:  namedAttributesFactory,
	}
}

// checkNamesUnique returns an error if two or more children have the
// same name after normalization.
func (s *inMemorySubtree) checkNamesUnique(children map[path.Component]InitialChild) error {
	if s.filesystem.normalizer == CaseSensitiveComponentNormalizer {
		// Names are already unique.
		return nil
	}
	names := make(map[NormalizedComponent]string, len(children))
	for name := range children {
		normalizedName := s.filesystem.normalizer.Normalize(name)
		name1 := name.String()
		if name2, ok := names[normalizedName]; ok {
			if name1 > name2 {
				name1, name2 = name2, name1
			}
			return status.Errorf(codes.InvalidArgument, "Children %#v and %#v have the same name on this file system", name1, name2)
		}
		names[normalizedName] = name1
	}
	return nil
}

func (s *inMemorySubtree) createNewDirectory(initialContentsFetcher InitialContentsFetcher) *inMemoryPrepopulatedDirectory {
	d := &inMemoryPrepopulatedDirectory{
		NamedAttributes:        s.namedAttributesFactory.NewNamedAttributes(),
		subtree:                s,
		initialContentsFetcher: initialContentsFetcher,
		contents: inMemoryDirectoryContents{
			lastDataModificationTime: s.filesystem.clock.Now(),
		},
	}
	d.handle = s.filesystem.statefulHandleAllocator.New().AsStatefulDirectory(d)
	return d
}

// inMemoryDirectoryChild contains exactly one reference to an object
// that's embedded in a parent directory.
type inMemoryDirectoryChild = Child[*inMemoryPrepopulatedDirectory, LinkableLeaf, Node]

func toPrepopulatedDirectoryChild(child inMemoryDirectoryChild) PrepopulatedDirectoryChild {
	directory, leaf := child.GetPair()
	if directory != nil {
		return PrepopulatedDirectoryChild{}.FromDirectory(directory)
	}
	return PrepopulatedDirectoryChild{}.FromLeaf(leaf)
}

// inMemoryDirectoryEntry is a directory entry for an object stored in
// inMemoryDirectoryContents.
type inMemoryDirectoryEntry struct {
	child inMemoryDirectoryChild

	// For VirtualReadDir().
	cookie         uint64
	name           path.Component
	normalizedName NormalizedComponent
	previous       *inMemoryDirectoryEntry
	next           *inMemoryDirectoryEntry
}

// inMemoryDirectoryContents contains the listing of all children stored
// in an inMemoryPrepopulatedDirectory. Entries are stored both in a map
// and a list. The latter is needed for readdir() to behave
// deterministically. The isDeleted flag may be set when empty and no
// new children may be added.
type inMemoryDirectoryContents struct {
	entriesMap               map[NormalizedComponent]*inMemoryDirectoryEntry
	entriesList              inMemoryDirectoryEntry
	isDeleted                bool
	changeID                 uint64
	lastDataModificationTime time.Time
}

// initialize a directory by making it empty.
func (c *inMemoryDirectoryContents) initialize() {
	c.entriesMap = map[NormalizedComponent]*inMemoryDirectoryEntry{}
	c.entriesList.previous = &c.entriesList
	c.entriesList.next = &c.entriesList
}

// attach an existing directory or leaf to the directory contents,
// reporting to the ChangeObserver why the entry appeared.
func (c *inMemoryDirectoryContents) attach(directory *inMemoryPrepopulatedDirectory, name path.Component, normalizedName NormalizedComponent, child inMemoryDirectoryChild, reason EntryAddedReason) {
	c.insert(directory, name, normalizedName, child)
	if o := directory.subtree.filesystem.getChangeObserver(); o != nil {
		o.EntryAdded(directory, name, toPrepopulatedDirectoryChild(child), reason)
	}
}

// insert adds an entry to the directory contents without reporting it
// to the ChangeObserver. It is used directly only to load the initial
// contents of a directory.
func (c *inMemoryDirectoryContents) insert(directory *inMemoryPrepopulatedDirectory, name path.Component, normalizedName NormalizedComponent, child inMemoryDirectoryChild) {
	if err := c.mayAttach(normalizedName); err != 0 {
		panic(fmt.Sprintf("Directory %#v may not be attached: %s", name, err))
	}
	entry := &inMemoryDirectoryEntry{
		child: child,

		name:           name,
		normalizedName: normalizedName,
		cookie:         c.changeID,
		previous:       c.entriesList.previous,
		next:           &c.entriesList,
	}
	c.entriesMap[normalizedName] = entry
	entry.previous.next = entry
	entry.next.previous = entry
	c.touch(directory.subtree)
}

// attachDirectory adds a new directory to the directory contents. The
// initial contents of this new directory may be specified in the form
// of an InitialContentsFetcher, which gets evaluated lazily.
func (c *inMemoryDirectoryContents) attachNewDirectory(directory *inMemoryPrepopulatedDirectory, name path.Component, normalizedName NormalizedComponent, initialContentsFetcher InitialContentsFetcher) *inMemoryPrepopulatedDirectory {
	newDirectory := directory.subtree.createNewDirectory(initialContentsFetcher)
	c.attach(directory, name, normalizedName, inMemoryDirectoryChild{}.FromDirectory(newDirectory), EntryCreated)
	return newDirectory
}

// Detach the entry from the directory and report it to the
// ChangeObserver. moved is set when the child is moved elsewhere in the
// same directory hierarchy, as opposed to being removed, replaced or
// moved into another hierarchy. Clear the entry to prevent
// foot-shooting. This allows VirtualReadDir() to detect that iteration
// was interrupted.
func (c *inMemoryDirectoryContents) detach(directory *inMemoryPrepopulatedDirectory, entry *inMemoryDirectoryEntry, moved bool) {
	name, child := entry.name, entry.child
	delete(c.entriesMap, entry.normalizedName)
	entry.previous.next = entry.next
	entry.next.previous = entry.previous
	entry.previous = nil
	entry.next = nil
	c.touch(directory.subtree)
	if o := directory.subtree.filesystem.getChangeObserver(); o != nil {
		o.EntryRemoved(directory, name, toPrepopulatedDirectoryChild(child), moved)
	}
}

func (c *inMemoryDirectoryContents) mayAttach(name NormalizedComponent) syscall.Errno {
	if c.isDeleted {
		return syscall.ENOENT
	}
	if _, ok := c.entriesMap[name]; ok {
		return syscall.EEXIST
	}
	return 0
}

func (c *inMemoryDirectoryContents) virtualMayAttach(name NormalizedComponent) Status {
	if c.isDeleted {
		return StatusErrNoEnt
	}
	if _, ok := c.entriesMap[name]; ok {
		return StatusErrExist
	}
	return StatusOK
}

func (c *inMemoryDirectoryContents) touch(subtree *inMemorySubtree) {
	c.changeID++
	c.lastDataModificationTime = subtree.filesystem.clock.Now()
}

func (c *inMemoryDirectoryContents) isDeletable(hiddenFilesMatcher StringMatcher) bool {
	for entry := c.entriesList.next; entry != &c.entriesList; entry = entry.next {
		if directory, _ := entry.child.GetPair(); directory != nil || !hiddenFilesMatcher(entry.name.String()) {
			return false
		}
	}
	return true
}

// createChildren adds initial children to the directory contents. They
// are reported to the ChangeObserver only if report is set, which is not
// the case when a directory's initial contents are loaded.
func (c *inMemoryDirectoryContents) createChildren(directory *inMemoryPrepopulatedDirectory, children map[path.Component]InitialChild, report bool) {
	subtree := directory.subtree
	// Either sort or shuffle the children before inserting them
	// into the directory. This either makes VirtualReadDir() behave
	// deterministically, or not, based on preference.
	namesList := make(path.ComponentsList, 0, len(children))
	for name := range children {
		namesList = append(namesList, name)
	}
	subtree.filesystem.initialContentsSorter(namesList)

	for _, name := range namesList {
		normalizedName := subtree.filesystem.normalizer.Normalize(name)
		var child inMemoryDirectoryChild
		if initialContentsFetcher, leaf := children[name].GetPair(); initialContentsFetcher != nil {
			child = inMemoryDirectoryChild{}.FromDirectory(subtree.createNewDirectory(initialContentsFetcher))
		} else {
			child = inMemoryDirectoryChild{}.FromLeaf(leaf)
		}
		if report {
			c.attach(directory, name, normalizedName, child, EntryCreated)
		} else {
			c.insert(directory, name, normalizedName, child)
		}
	}
}

func (c *inMemoryDirectoryContents) getEntryAtCookie(firstCookie uint64) *inMemoryDirectoryEntry {
	entry := c.entriesList.next
	for {
		if entry == &c.entriesList || entry.cookie >= firstCookie {
			return entry
		}
		entry = entry.next
	}
}

// getAndLockIfDirectory obtains a child from the current directory, and
// immediately locks it if it is a directory. To prevent possible
// deadlocks, we must respect the lock order. This may require this
// function to drop the lock on current directories prior to picking up
// the lock of the child directory.
func (c *inMemoryDirectoryContents) getAndLockIfDirectory(name NormalizedComponent, lockPile *re_sync.LockPile) (*inMemoryDirectoryEntry, bool) {
	for {
		entry, ok := c.entriesMap[name]
		if !ok {
			// No child node present.
			return nil, false
		}
		directory, _ := entry.child.GetPair()
		if directory == nil {
			// Not a directory.
			return entry, true
		}
		childDirectoryLock := &directory.lock
		if lockPile.Lock(childDirectoryLock) {
			// Lock acquisition of child succeeded without
			// dropping any of the existing locks.
			return entry, true
		}
		if c.entriesMap[name] == entry {
			// Even though we dropped locks, no race occurred.
			return entry, true
		}
		lockPile.Unlock(childDirectoryLock)
	}
}

func (c *inMemoryDirectoryContents) getDirectoriesAndLeavesCount(hiddenFilesMatcher StringMatcher) (directoriesCount, leavesCount int) {
	for entry := c.entriesList.next; entry != &c.entriesList; entry = entry.next {
		if directory, _ := entry.child.GetPair(); directory != nil {
			directoriesCount++
		} else if !hiddenFilesMatcher(entry.name.String()) {
			leavesCount++
		}
	}
	return directoriesCount, leavesCount
}

// inMemoryPrepopulatedDirectory is an implementation of PrepopulatedDirectory that
// keeps all directory metadata stored in memory. Actual file data and
// metadata is not managed by this implementation. Files are allocated
// by calling into a provided FileAllocator.
//
// inMemoryPrepopulatedDirectory uses fine-grained locking. Every directory has
// its own mutex that protects its maps of child directories and leaf
// nodes.  As various operations require the acquisition of multiple
// locks (e.g., Rename() locking up to three directories), util.LockPile
// is used for deadlock avoidance. To ensure consistency, locks on one
// or more directories may be held when calling into the FileAllocator
// or LinkableLeaf nodes.
type inMemoryPrepopulatedDirectory struct {
	NamedAttributes

	subtree *inMemorySubtree
	handle  StatefulDirectoryHandle

	lock                   sync.Mutex
	initialContentsFetcher InitialContentsFetcher
	contents               inMemoryDirectoryContents
}

// NewInMemoryPrepopulatedDirectory creates a new PrepopulatedDirectory
// that keeps all directory metadata stored in memory. As the filesystem
// API does not allow traversing the hierarchy upwards, this directory
// can be considered the root directory of the hierarchy.
func NewInMemoryPrepopulatedDirectory(fileAllocator FileAllocator, symlinkFactory SymlinkFactory, errorLogger util.ErrorLogger, handleAllocator StatefulHandleAllocator, initialContentsSorter Sorter, hiddenFilesMatcher StringMatcher, clock clock.Clock, normalizer ComponentNormalizer, defaultAttributesSetter DefaultAttributesSetter, namedAttributesFactory NamedAttributesFactory) PrepopulatedDirectory {
	subtree := newInMemorySubtree(fileAllocator, symlinkFactory, errorLogger, handleAllocator, initialContentsSorter, hiddenFilesMatcher, clock, normalizer, defaultAttributesSetter, namedAttributesFactory)
	return subtree.createNewDirectory(EmptyInitialContentsFetcher)
}

// Initialize the directory with the intended contents if not done so
// already. This function is used by inMemoryPrepopulatedDirectory's operations
// to gain access to the directory's contents.
func (i *inMemoryPrepopulatedDirectory) getContents() (*inMemoryDirectoryContents, error) {
	if i.initialContentsFetcher != nil {
		children, err := i.initialContentsFetcher.FetchContents(func(name path.Component) FileReadMonitor { return nil })
		if err != nil {
			return nil, err
		}
		if err := i.subtree.checkNamesUnique(children); err != nil {
			for _, child := range children {
				if _, leaf := child.GetPair(); leaf != nil {
					leaf.Unlink()
				}
			}
			return nil, err
		}
		i.initialContentsFetcher = nil
		i.contents.initialize()
		i.contents.createChildren(i, children, false)
	}
	return &i.contents, nil
}

func (i *inMemoryPrepopulatedDirectory) markDeleted() {
	if !i.contents.isDeleted {
		if i.initialContentsFetcher != nil || !i.contents.isDeletable(i.subtree.filesystem.hiddenFilesMatcher) {
			panic("Attempted to delete a directory that was not empty")
		}

		// The directory may still contain hidden files. Remove
		// these prior to marking the directory as deleted.
		//
		// TODO: This should call i.handle.NotifyRemoval(), but
		// that cannot be done while locks are held. Is this
		// even necessary, considering that the directory is
		// removed entirely?
		for i.contents.entriesList.next != &i.contents.entriesList {
			entry := i.contents.entriesList.next
			i.contents.detach(i, entry, false)
			_, leaf := entry.child.GetPair()
			leaf.Unlink()
		}

		i.contents.isDeleted = true
		i.handle.Release()
		i.Release()
	}
}

func (i *inMemoryPrepopulatedDirectory) LookupChild(name path.Component) (PrepopulatedDirectoryChild, error) {
	i.lock.Lock()
	defer i.lock.Unlock()

	contents, err := i.getContents()
	if err != nil {
		return PrepopulatedDirectoryChild{}, err
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if entry, ok := contents.entriesMap[normalizedName]; ok {
		return toPrepopulatedDirectoryChild(entry.child), nil
	}
	return PrepopulatedDirectoryChild{}, syscall.ENOENT
}

func (i *inMemoryPrepopulatedDirectory) LookupAllChildren() ([]DirectoryPrepopulatedDirEntry, []LeafPrepopulatedDirEntry, error) {
	i.lock.Lock()
	defer i.lock.Unlock()

	contents, err := i.getContents()
	if err != nil {
		return nil, nil, err
	}

	directoriesCount, leavesCount := contents.getDirectoriesAndLeavesCount(i.subtree.filesystem.hiddenFilesMatcher)
	directories := make(directoryPrepopulatedDirEntryList, 0, directoriesCount)
	leaves := make(leafPrepopulatedDirEntryList, 0, leavesCount)
	for entry := contents.entriesList.next; entry != &contents.entriesList; entry = entry.next {
		if directory, leaf := entry.child.GetPair(); directory != nil {
			directories = append(directories, DirectoryPrepopulatedDirEntry{
				Child: directory,
				Name:  entry.name,
			})
		} else if !i.subtree.filesystem.hiddenFilesMatcher(entry.name.String()) {
			leaves = append(leaves, LeafPrepopulatedDirEntry{
				Child: leaf,
				Name:  entry.name,
			})
		}
	}

	sort.Sort(directories)
	sort.Sort(leaves)
	return directories, leaves, nil
}

func (i *inMemoryPrepopulatedDirectory) ReadDir() ([]filesystem.FileInfo, error) {
	i.lock.Lock()
	defer i.lock.Unlock()

	contents, err := i.getContents()
	if err != nil {
		return nil, err
	}

	entries := make(filesystem.FileInfoList, 0, len(contents.entriesMap))
	for entry := contents.entriesList.next; entry != &contents.entriesList; entry = entry.next {
		if directory, leaf := entry.child.GetPair(); directory != nil {
			entries = append(entries,
				filesystem.NewFileInfo(entry.name, filesystem.FileTypeDirectory, false))
		} else if !i.subtree.filesystem.hiddenFilesMatcher(entry.name.String()) {
			entries = append(entries, GetFileInfo(entry.name, leaf))
		}
	}
	sort.Sort(entries)
	return entries, nil
}

func (i *inMemoryPrepopulatedDirectory) Remove(name path.Component) error {
	lockPile := re_sync.LockPile{}
	defer lockPile.UnlockAll()
	lockPile.Lock(&i.lock)

	contents, err := i.getContents()
	if err != nil {
		return err
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if entry, ok := contents.getAndLockIfDirectory(normalizedName, &lockPile); ok {
		if directory, leaf := entry.child.GetPair(); directory != nil {
			// The directory has a child directory under
			// that name. Perform an rmdir().
			childContents, err := directory.getContents()
			if err != nil {
				return err
			}
			if !childContents.isDeletable(i.subtree.filesystem.hiddenFilesMatcher) {
				return syscall.ENOTEMPTY
			}
			directory.markDeleted()
		} else {
			// The directory has a child file/symlink under
			// that name. Perform an unlink().
			leaf.Unlink()
		}
		contents.detach(i, entry, false)
		lockPile.UnlockAll()
		i.handle.NotifyRemoval(name)
		return nil
	}

	return syscall.ENOENT
}

func (i *inMemoryPrepopulatedDirectory) RemoveAll(name path.Component) error {
	i.lock.Lock()

	contents, err := i.getContents()
	if err != nil {
		i.lock.Unlock()
		return err
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if entry, ok := contents.entriesMap[normalizedName]; ok {
		contents.detach(i, entry, false)
		i.lock.Unlock()
		i.handle.NotifyRemoval(name)
		if directory, leaf := entry.child.GetPair(); directory != nil {
			// The directory has a child directory under
			// that name. Perform a recursive removal.
			directory.removeAllChildren(true)
		} else {
			// The directory has a child file/symlink under
			// that name. Perform an unlink().
			leaf.Unlink()
		}
		return nil
	}

	i.lock.Unlock()
	return syscall.ENOENT
}

func (i *inMemoryPrepopulatedDirectory) RemoveAllChildren(deleteSelf bool) error {
	i.removeAllChildren(deleteSelf)
	return nil
}

func (i *inMemoryPrepopulatedDirectory) removeAllChildren(deleteSelf bool) {
	i.lock.Lock()
	if i.initialContentsFetcher != nil {
		// The directory has not been initialized. Instead of
		// initializing it as intended and removing all
		// contents, forcefully initialize it as an empty
		// directory. Directories that were created empty have
		// no initial contents to discard.
		hadInitialContents := i.initialContentsFetcher != EmptyInitialContentsFetcher
		i.initialContentsFetcher = nil
		i.contents.initialize()
		if o := i.subtree.filesystem.getChangeObserver(); o != nil && hadInitialContents {
			o.InitialContentsDiscarded(i)
		}
		if deleteSelf {
			i.markDeleted()
		}
		i.lock.Unlock()
	} else {
		// Detach all contents from the directory.
		var entries *inMemoryDirectoryEntry
		for i.contents.entriesList.next != &i.contents.entriesList {
			entry := i.contents.entriesList.next
			i.contents.detach(i, entry, false)
			entry.previous = entries
			entries = entry
		}
		if deleteSelf {
			i.markDeleted()
		}
		i.lock.Unlock()

		i.postRemoveChildren(entries)
	}
}

// postRemoveChildren is called after bulk unlinking files and
// directories and dropping the parent directory lock. It invalidates
// all entries in the FUSE directory entry cache and recursively removes
// all files.
func (i *inMemoryPrepopulatedDirectory) postRemoveChildren(entries *inMemoryDirectoryEntry) {
	for entry := entries; entry != nil; entry = entry.previous {
		i.handle.NotifyRemoval(entry.name)
		if directory, leaf := entry.child.GetPair(); directory != nil {
			directory.removeAllChildren(true)
		} else {
			leaf.Unlink()
		}
	}
}

// SetChangeObserver installs a ChangeObserver that is notified of
// changes to the directories in the hierarchy this directory belongs
// to. It should be called before the hierarchy is changed.
func (i *inMemoryPrepopulatedDirectory) SetChangeObserver(observer ChangeObserver) {
	i.lock.Lock()
	filesystem := i.subtree.filesystem
	i.lock.Unlock()
	filesystem.changeObserver.Store(&observer)
}

func (i *inMemoryPrepopulatedDirectory) InstallHooks(fileAllocator FileAllocator, symlinkFactory SymlinkFactory, errorLogger util.ErrorLogger, defaultAttributesSetter DefaultAttributesSetter, namedAttributesFactory NamedAttributesFactory) {
	i.lock.Lock()
	defer i.lock.Unlock()

	i.subtree = &inMemorySubtree{
		filesystem:              i.subtree.filesystem,
		fileAllocator:           fileAllocator,
		symlinkFactory:          symlinkFactory,
		errorLogger:             errorLogger,
		defaultAttributesSetter: defaultAttributesSetter,
		namedAttributesFactory:  namedAttributesFactory,
	}
}

func (i *inMemoryPrepopulatedDirectory) CreateChildren(children map[path.Component]InitialChild, overwrite bool) error {
	i.lock.Lock()
	contents, err := i.getContents()
	if err != nil {
		i.lock.Unlock()
		return err
	}

	if contents.isDeleted {
		i.lock.Unlock()
		return syscall.ENOENT
	}

	if err := i.subtree.checkNamesUnique(children); err != nil {
		i.lock.Unlock()
		return err
	}

	// Remove entries that are about to be overwritten.
	var overwrittenEntries *inMemoryDirectoryEntry
	if overwrite {
		for name := range children {
			normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
			if entry, ok := contents.entriesMap[normalizedName]; ok {
				contents.detach(i, entry, false)
				entry.previous = overwrittenEntries
				overwrittenEntries = entry
			}
		}
	} else {
		for name := range children {
			normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
			if _, ok := contents.entriesMap[normalizedName]; ok {
				i.lock.Unlock()
				return syscall.EEXIST
			}
		}
	}

	contents.createChildren(i, children, true)
	i.lock.Unlock()

	i.postRemoveChildren(overwrittenEntries)
	return nil
}

func (i *inMemoryPrepopulatedDirectory) CreateAndEnterPrepopulatedDirectory(name path.Component) (PrepopulatedDirectory, error) {
	i.lock.Lock()

	contents, err := i.getContents()
	if err != nil {
		i.lock.Unlock()
		return nil, err
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if entry, ok := contents.entriesMap[normalizedName]; ok {
		directory, leaf := entry.child.GetPair()
		if directory != nil {
			// Already a directory.
			i.lock.Unlock()
			return directory, nil
		}
		// Not a directory. Replace it.
		contents.detach(i, entry, false)
		leaf.Unlink()
		newChild := contents.attachNewDirectory(i, name, normalizedName, EmptyInitialContentsFetcher)
		i.lock.Unlock()
		i.handle.NotifyRemoval(name)
		return newChild, nil
	}

	if contents.isDeleted {
		return nil, syscall.ENOENT
	}
	child := contents.attachNewDirectory(i, name, normalizedName, EmptyInitialContentsFetcher)
	i.lock.Unlock()
	return child, nil
}

func (i *inMemoryPrepopulatedDirectory) filterChildrenRecursive(childFilter ChildFilter) bool {
	i.lock.Lock()
	if initialContentsFetcher := i.initialContentsFetcher; initialContentsFetcher != nil {
		// Directory is not initialized. There is no need to
		// instantiate it. Simply provide the
		// InitialContentsFetcher to the callback.
		i.lock.Unlock()
		return childFilter(InitialChild{}.FromDirectory(initialContentsFetcher), func() error {
			return i.RemoveAllChildren(false)
		})
	}

	// Directory is already initialized. Gather the contents.
	type leafInfo struct {
		name path.Component
		leaf LinkableLeaf
	}
	directoriesCount, leavesCount := i.contents.getDirectoriesAndLeavesCount(i.subtree.filesystem.hiddenFilesMatcher)
	directories := make([]*inMemoryPrepopulatedDirectory, 0, directoriesCount)
	leaves := make([]leafInfo, 0, leavesCount)
	for entry := i.contents.entriesList.next; entry != &i.contents.entriesList; entry = entry.next {
		if directory, leaf := entry.child.GetPair(); directory != nil {
			directories = append(directories, directory)
		} else {
			leaves = append(leaves, leafInfo{
				name: entry.name,
				leaf: leaf,
			})
		}
	}
	i.lock.Unlock()

	// Invoke the callback for all children.
	for _, child := range leaves {
		name := child.name
		if !childFilter(InitialChild{}.FromLeaf(child.leaf), func() error {
			return i.Remove(name)
		}) {
			return false
		}
	}
	for _, child := range directories {
		if !child.filterChildrenRecursive(childFilter) {
			return false
		}
	}
	return true
}

func (i *inMemoryPrepopulatedDirectory) FilterChildren(childFilter ChildFilter) error {
	i.filterChildrenRecursive(childFilter)
	return nil
}

func (i *inMemoryPrepopulatedDirectory) virtualGetContents() (*inMemoryDirectoryContents, Status) {
	contents, err := i.getContents()
	if err != nil {
		i.subtree.errorLogger.Log(util.StatusWrap(err, "Failed to initialize directory"))
		return nil, StatusErrIO
	}
	return contents, StatusOK
}

func (i *inMemoryPrepopulatedDirectory) VirtualOpenChild(ctx context.Context, name path.Component, shareAccess ShareMask, createAttributes *Attributes, existingOptions *OpenExistingOptions, requested AttributesMask, openedFileAttributes *Attributes) (Leaf, AttributesMask, ChangeInfo, Status) {
	i.lock.Lock()
	defer i.lock.Unlock()

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return nil, 0, ChangeInfo{}, s
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if entry, ok := contents.entriesMap[normalizedName]; ok {
		// File already exists.
		if existingOptions == nil {
			return nil, 0, ChangeInfo{}, StatusErrExist
		}
		_, leaf := entry.child.GetPair()
		if leaf == nil {
			return nil, 0, ChangeInfo{}, StatusErrIsDir
		}
		s := leaf.VirtualOpenSelf(ctx, shareAccess, existingOptions, requested, openedFileAttributes)
		return leaf, existingOptions.ToAttributesMask(), ChangeInfo{
			Before: contents.changeID,
			After:  contents.changeID,
		}, s
	}

	// File doesn't exist.
	if contents.isDeleted || createAttributes == nil {
		return nil, 0, ChangeInfo{}, StatusErrNoEnt
	}

	// Create new file with attributes provided.
	var respected AttributesMask
	isExecutable := false
	if permissions, ok := createAttributes.GetPermissions(); ok {
		respected |= AttributesMaskPermissions
		isExecutable = permissions&PermissionsExecute != 0
	}
	size := uint64(0)
	if sizeBytes, ok := createAttributes.GetSizeBytes(); ok {
		respected |= AttributesMaskSizeBytes
		size = sizeBytes
	}
	leaf, err := i.subtree.fileAllocator.NewFile(pool.ZeroHoleSource, isExecutable, size, shareAccess)
	if err != nil {
		i.subtree.errorLogger.Log(util.StatusWrapf(err, "Failed to create new file"))
		return nil, 0, ChangeInfo{}, StatusErrIO
	}

	// Attach file to the directory.
	changeIDBefore := contents.changeID
	contents.attach(i, name, normalizedName, inMemoryDirectoryChild{}.FromLeaf(leaf), EntryCreated)
	leaf.VirtualGetAttributes(ctx, requested, openedFileAttributes)
	return leaf, respected, ChangeInfo{
		Before: changeIDBefore,
		After:  contents.changeID,
	}, StatusOK
}

const inMemoryPrepopulatedDirectoryLockedAttributesMask = AttributesMaskChangeID | AttributesMaskLastDataModificationTime

func (i *inMemoryPrepopulatedDirectory) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	i.virtualGetAttributesUnlocked(requested, attributes)
	if requested&inMemoryPrepopulatedDirectoryLockedAttributesMask != 0 {
		i.lock.Lock()
		i.virtualGetAttributesLocked(requested, attributes)
		i.lock.Unlock()
	}
}

func (i *inMemoryPrepopulatedDirectory) virtualGetAttributesUnlocked(requested AttributesMask, attributes *Attributes) {
	i.subtree.defaultAttributesSetter(requested, attributes)
	i.NamedAttributes.VirtualGetAttributes(requested, attributes)
	attributes.SetFileType(filesystem.FileTypeDirectory)
	// To be consistent with traditional UNIX file systems, this
	// would need to be 2 + len(i.directories), but that would
	// require us to initialize the directory, which is undesirable.
	attributes.SetLinkCount(ImplicitDirectoryLinkCount)
	attributes.SetPermissions(PermissionsRead | PermissionsWrite | PermissionsExecute)
	attributes.SetSizeBytes(0)
	i.handle.GetAttributes(requested, attributes)
}

func (i *inMemoryPrepopulatedDirectory) virtualGetAttributesLocked(requested AttributesMask, attributes *Attributes) {
	attributes.SetChangeID(i.contents.changeID)
	attributes.SetLastDataModificationTime(i.contents.lastDataModificationTime)
}

func (i *inMemoryPrepopulatedDirectory) VirtualApply(data any) bool {
	i.lock.Lock()
	initialContentsFetcher := i.initialContentsFetcher
	i.lock.Unlock()

	if initialContentsFetcher != nil {
		return initialContentsFetcher.VirtualApply(data)
	}
	return false
}

func (i *inMemoryPrepopulatedDirectory) VirtualLink(ctx context.Context, name path.Component, leaf Leaf, requested AttributesMask, out *Attributes) (ChangeInfo, Status) {
	child, ok := leaf.(LinkableLeaf)
	if !ok {
		// The file is not the kind that can be embedded into
		// inMemoryPrepopulatedDirectory.
		return ChangeInfo{}, StatusErrXDev
	}

	i.lock.Lock()
	defer i.lock.Unlock()

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return ChangeInfo{}, s
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if s := contents.virtualMayAttach(normalizedName); s != StatusOK {
		return ChangeInfo{}, s
	}
	if s := child.Link(); s != StatusOK {
		return ChangeInfo{}, s
	}
	changeIDBefore := contents.changeID
	contents.attach(i, name, normalizedName, inMemoryDirectoryChild{}.FromLeaf(child), EntryLinked)

	child.VirtualGetAttributes(ctx, requested, out)
	return ChangeInfo{
		Before: changeIDBefore,
		After:  contents.changeID,
	}, StatusOK
}

func (i *inMemoryPrepopulatedDirectory) VirtualLookup(ctx context.Context, name path.Component, requested AttributesMask, out *Attributes) (DirectoryChild, Status) {
	lockPile := re_sync.LockPile{}
	defer lockPile.UnlockAll()
	lockPile.Lock(&i.lock)

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return DirectoryChild{}, s
	}

	// Depending on which attributes need to be returned, we either
	// need to lock the child directory or not. We can't just call
	// into VirtualGetAttributes() on the child directory, as that
	// might cause a deadlock.
	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if requested&inMemoryPrepopulatedDirectoryLockedAttributesMask != 0 {
		if entry, ok := contents.getAndLockIfDirectory(normalizedName, &lockPile); ok {
			directory, leaf := entry.child.GetPair()
			if directory != nil {
				directory.virtualGetAttributesUnlocked(requested, out)
				directory.virtualGetAttributesLocked(requested, out)
				return DirectoryChild{}.FromDirectory(directory), StatusOK
			}
			leaf.VirtualGetAttributes(ctx, requested, out)
			return DirectoryChild{}.FromLeaf(leaf), StatusOK
		}
	} else {
		if entry, ok := contents.entriesMap[normalizedName]; ok {
			directory, leaf := entry.child.GetPair()
			if directory != nil {
				directory.virtualGetAttributesUnlocked(requested, out)
				return DirectoryChild{}.FromDirectory(directory), StatusOK
			}
			leaf.VirtualGetAttributes(ctx, requested, out)
			return DirectoryChild{}.FromLeaf(leaf), StatusOK
		}
	}
	return DirectoryChild{}, StatusErrNoEnt
}

func (i *inMemoryPrepopulatedDirectory) VirtualMkdir(ctx context.Context, name path.Component, createAttributes *Attributes, requested AttributesMask, out *Attributes) (Directory, ChangeInfo, Status) {
	i.lock.Lock()
	defer i.lock.Unlock()

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return nil, ChangeInfo{}, s
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if s := contents.virtualMayAttach(normalizedName); s != StatusOK {
		return nil, ChangeInfo{}, s
	}
	changeIDBefore := contents.changeID
	child := contents.attachNewDirectory(i, name, normalizedName, EmptyInitialContentsFetcher)

	// Even though the child directory is not locked explicitly, the
	// following is safe, as the directory has not been returned yet.
	child.virtualGetAttributesUnlocked(requested, out)
	child.virtualGetAttributesLocked(requested, out)
	return child, ChangeInfo{
		Before: changeIDBefore,
		After:  contents.changeID,
	}, StatusOK
}

func (i *inMemoryPrepopulatedDirectory) VirtualMknod(ctx context.Context, name path.Component, createAttributes *Attributes, requested AttributesMask, out *Attributes) (Leaf, ChangeInfo, Status) {
	i.lock.Lock()
	defer i.lock.Unlock()

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return nil, ChangeInfo{}, s
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if s := contents.virtualMayAttach(normalizedName); s != StatusOK {
		return nil, ChangeInfo{}, s
	}

	var child LinkableLeaf
	switch fileType := createAttributes.GetFileType(); fileType {
	case filesystem.FileTypeFIFO, filesystem.FileTypeSocket:
		// Every FIFO or UNIX domain socket needs to have its
		// own inode number, as the kernel uses that to tell
		// instances apart. We therefore consider it to be
		// stateful, like a writable file.
		child = i.subtree.filesystem.statefulHandleAllocator.
			New().
			AsLinkableLeaf(NewSpecialFile(fileType, nil))
	case filesystem.FileTypeSymlink:
		symlinkTarget, ok := createAttributes.GetSymlinkTarget()
		if !ok {
			panic("Symbolic links should have a target")
		}
		var err error
		child, err = i.subtree.symlinkFactory.LookupSymlink(symlinkTarget)
		if err != nil {
			i.subtree.errorLogger.Log(util.StatusWrapf(err, "Failed to create new symlink"))
			return nil, ChangeInfo{}, StatusErrIO
		}
	default:
		// Don't permit the creation of other types of files,
		// such as block devices and character devices. It
		// wouldn't be safe if build actions could create those
		// arbitrarily.
		return nil, ChangeInfo{}, StatusErrPerm
	}

	changeIDBefore := contents.changeID
	contents.attach(i, name, normalizedName, inMemoryDirectoryChild{}.FromLeaf(child), EntryCreated)

	child.VirtualGetAttributes(ctx, requested, out)
	return child, ChangeInfo{
		Before: changeIDBefore,
		After:  contents.changeID,
	}, StatusOK
}

func (i *inMemoryPrepopulatedDirectory) VirtualReadDir(ctx context.Context, firstCookie uint64, requested AttributesMask, reporter DirectoryEntryReporter) Status {
	lockPile := re_sync.LockPile{}
	defer lockPile.UnlockAll()
	lockPile.Lock(&i.lock)

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return s
	}

	for entry := contents.getEntryAtCookie(firstCookie); entry != &contents.entriesList; {
		if directory, leaf := entry.child.GetPair(); directory != nil {
			var attributes Attributes
			directory.virtualGetAttributesUnlocked(requested, &attributes)

			// The caller requested attributes that can only
			// be obtained by locking the child directory.
			// This may require us to briefly drop the lock
			// on the parent directory, which may invalidate
			// the current directory entry.
			//
			// Because we clear directory entries while
			// detaching, we can detect this and retry by
			// seeking through the directory once again.
			if requested&inMemoryPrepopulatedDirectoryLockedAttributesMask != 0 {
				if !lockPile.Lock(&directory.lock) && entry.next == nil {
					lockPile.Unlock(&directory.lock)
					entry = contents.getEntryAtCookie(entry.cookie)
					continue
				}
				directory.virtualGetAttributesLocked(requested, &attributes)
				lockPile.Unlock(&directory.lock)
			}

			if !reporter.ReportEntry(entry.cookie+1, entry.name, DirectoryChild{}.FromDirectory(directory), &attributes) {
				break
			}
		} else if !i.subtree.filesystem.hiddenFilesMatcher(entry.name.String()) {
			var attributes Attributes
			leaf.VirtualGetAttributes(ctx, requested, &attributes)
			if !reporter.ReportEntry(entry.cookie+1, entry.name, DirectoryChild{}.FromLeaf(leaf), &attributes) {
				break
			}
		}
		entry = entry.next
	}
	return StatusOK
}

func (i *inMemoryPrepopulatedDirectory) VirtualRename(ctx context.Context, oldName path.Component, newDirectory Directory, newName path.Component) (ChangeInfo, ChangeInfo, Status) {
	iOld := i
	iNew, ok := newDirectory.(*inMemoryPrepopulatedDirectory)
	if !ok {
		return ChangeInfo{}, ChangeInfo{}, StatusErrXDev
	}

	lockPile := re_sync.LockPile{}
	defer lockPile.UnlockAll()
	lockPile.Lock(&iOld.lock, &iNew.lock)
	fromOtherHierarchy := iOld.subtree.filesystem != iNew.subtree.filesystem
	addedReason := EntryMoved
	if fromOtherHierarchy {
		addedReason = EntryMovedFromOtherHierarchy
	}

	oldContents, s := iOld.virtualGetContents()
	if s != StatusOK {
		return ChangeInfo{}, ChangeInfo{}, s
	}
	newContents, s := iNew.virtualGetContents()
	if s != StatusOK {
		return ChangeInfo{}, ChangeInfo{}, s
	}

	oldChangeIDBefore := oldContents.changeID
	newChangeIDBefore := newContents.changeID
	normalizedOldName := iOld.subtree.filesystem.normalizer.Normalize(oldName)
	normalizedNewName := i.subtree.filesystem.normalizer.Normalize(newName)
	if newEntry, ok := newContents.getAndLockIfDirectory(normalizedNewName, &lockPile); ok {
		oldEntry, ok := oldContents.entriesMap[normalizedOldName]
		if !ok {
			return ChangeInfo{}, ChangeInfo{}, StatusErrNoEnt
		}
		oldChild := oldEntry.child
		oldDirectory, oldLeaf := oldChild.GetPair()
		newChild := newEntry.child
		if newDirectory, newLeaf := newChild.GetPair(); newDirectory != nil {
			// Renaming to a location at which a directory
			// already exists.
			if oldDirectory == nil {
				return ChangeInfo{}, ChangeInfo{}, StatusErrIsDir
			}
			// Renaming a directory to itself is always
			// permitted, even when not empty.
			if newDirectory != oldDirectory {
				if iOld.subtree.filesystem != iNew.subtree.filesystem {
					return ChangeInfo{}, ChangeInfo{}, StatusErrXDev
				}
				newChildContents, s := newDirectory.virtualGetContents()
				if s != StatusOK {
					return ChangeInfo{}, ChangeInfo{}, s
				}
				if !newChildContents.isDeletable(i.subtree.filesystem.hiddenFilesMatcher) {
					return ChangeInfo{}, ChangeInfo{}, StatusErrNotEmpty
				}
				oldContents.detach(iOld, oldEntry, true)
				// TODO: Pick up an interlock and check for
				// potential creation of cyclic directory
				// structures.
				newContents.detach(iNew, newEntry, false)
				newDirectory.markDeleted()
				newContents.attach(iNew, newName, normalizedNewName, oldChild, EntryMoved)
			}
		} else {
			// Renaming to a location at which a leaf
			// already exists.
			if oldDirectory != nil {
				return ChangeInfo{}, ChangeInfo{}, StatusErrNotDir
			}
			// POSIX requires that renaming a file to itself
			// has no effect. After running the following
			// sequence of commands, both "a" and "b" should
			// still exist: "touch a; ln a b; mv a b".
			if newLeaf != oldLeaf {
				oldContents.detach(iOld, oldEntry, !fromOtherHierarchy)
				newContents.detach(iNew, newEntry, false)
				newLeaf.Unlink()
				newContents.attach(iNew, newName, normalizedNewName, oldChild, addedReason)
			}
		}
	} else {
		// Renaming to a location where no file exists.
		if newContents.isDeleted {
			return ChangeInfo{}, ChangeInfo{}, StatusErrNoEnt
		}
		oldEntry, ok := oldContents.entriesMap[normalizedOldName]
		if !ok {
			return ChangeInfo{}, ChangeInfo{}, StatusErrNoEnt
		}
		oldChild := oldEntry.child
		if oldDirectory, _ := oldChild.GetPair(); oldDirectory != nil {
			if iOld.subtree.filesystem != iNew.subtree.filesystem {
				return ChangeInfo{}, ChangeInfo{}, StatusErrXDev
			}
		}
		oldContents.detach(iOld, oldEntry, !fromOtherHierarchy)
		newContents.attach(iNew, newName, normalizedNewName, oldChild, addedReason)
	}
	return ChangeInfo{
		Before: oldChangeIDBefore,
		After:  oldContents.changeID,
	}, ChangeInfo{
		Before: newChangeIDBefore,
		After:  newContents.changeID,
	}, StatusOK
}

func (i *inMemoryPrepopulatedDirectory) VirtualRemove(ctx context.Context, name path.Component, removeDirectory, removeLeaf bool) (ChangeInfo, Status) {
	lockPile := re_sync.LockPile{}
	defer lockPile.UnlockAll()
	lockPile.Lock(&i.lock)

	contents, s := i.virtualGetContents()
	if s != StatusOK {
		return ChangeInfo{}, s
	}

	normalizedName := i.subtree.filesystem.normalizer.Normalize(name)
	if entry, ok := contents.getAndLockIfDirectory(normalizedName, &lockPile); ok {
		if directory, leaf := entry.child.GetPair(); directory != nil {
			if !removeDirectory {
				return ChangeInfo{}, StatusErrPerm
			}
			childContents, s := directory.virtualGetContents()
			if s != StatusOK {
				return ChangeInfo{}, s
			}
			if !childContents.isDeletable(i.subtree.filesystem.hiddenFilesMatcher) {
				return ChangeInfo{}, StatusErrNotEmpty
			}
			directory.markDeleted()
		} else {
			if !removeLeaf {
				return ChangeInfo{}, StatusErrNotDir
			}
			leaf.Unlink()
		}
		changeIDBefore := contents.changeID
		contents.detach(i, entry, false)
		return ChangeInfo{
			Before: changeIDBefore,
			After:  contents.changeID,
		}, StatusOK
	}

	return ChangeInfo{}, StatusErrNoEnt
}

func (i *inMemoryPrepopulatedDirectory) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, out *Attributes) Status {
	if _, ok := in.GetSizeBytes(); ok {
		return StatusErrInval
	}
	// In-memory directories don't track ownership; reject chown
	// rather than silently accepting it.
	if _, ok := in.GetOwnerUserID(); ok {
		return StatusErrPerm
	}
	if _, ok := in.GetOwnerGroupID(); ok {
		return StatusErrPerm
	}
	i.VirtualGetAttributes(ctx, requested, out)
	return StatusOK
}

// directoryPrepopulatedDirEntryList is a list of DirectoryDirEntry
// objects returned by LookupAllChildren(). This type may be used to
// sort elements in the list by name.
type directoryPrepopulatedDirEntryList []DirectoryPrepopulatedDirEntry

func (l directoryPrepopulatedDirEntryList) Len() int {
	return len(l)
}

func (l directoryPrepopulatedDirEntryList) Less(i, j int) bool {
	return l[i].Name.String() < l[j].Name.String()
}

func (l directoryPrepopulatedDirEntryList) Swap(i, j int) {
	l[i], l[j] = l[j], l[i]
}

// leafPrepopulatedDirEntryList is a list of LeafPrepopulatedDirEntry
// objects returned by LookupAllChildren(). This type may be used to
// sort elements in the list by name.
type leafPrepopulatedDirEntryList []LeafPrepopulatedDirEntry

func (l leafPrepopulatedDirEntryList) Len() int {
	return len(l)
}

func (l leafPrepopulatedDirEntryList) Less(i, j int) bool {
	return l[i].Name.String() < l[j].Name.String()
}

func (l leafPrepopulatedDirEntryList) Swap(i, j int) {
	l[i], l[j] = l[j], l[i]
}
