package virtual

import (
	"path/filepath"
	"sync/atomic"

	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
)

// DirectoryRefresher is a callback that forces the client to discard
// what it has cached for a directory. It is provided the path of the
// directory, relative to the root of the file system.
type DirectoryRefresher func(directoryPath string)

type directoryRefreshingHandleAllocator struct {
	base      StatefulHandleAllocator
	refresher DirectoryRefresher
}

// NewDirectoryRefreshingHandleAllocator creates a decorator for
// StatefulHandleAllocator that calls into a DirectoryRefresher whenever
// NotifyEntries() is called against a directory that may be cached by
// the client.
//
// This is useful for clients that cache directories, but provide no
// means for the server to report changes.
func NewDirectoryRefreshingHandleAllocator(base StatefulHandleAllocator, refresher DirectoryRefresher) StatefulHandleAllocator {
	return &directoryRefreshingHandleAllocator{
		base:      base,
		refresher: refresher,
	}
}

func (hr *directoryRefreshingHandleAllocator) New() StatefulHandleAllocation {
	return &directoryRefreshingHandleAllocation{
		StatefulHandleAllocation: hr.base.New(),
		refresher:                hr.refresher,
	}
}

type directoryRefreshingHandleAllocation struct {
	StatefulHandleAllocation
	refresher DirectoryRefresher
}

func (hn *directoryRefreshingHandleAllocation) AsStatefulDirectory(directory Directory) StatefulDirectoryHandle {
	return &directoryRefreshingDirectoryHandle{
		StatefulDirectoryHandle: hn.StatefulHandleAllocation.AsStatefulDirectory(directory),
		refresher:               hn.refresher,
		directory:               directory,
	}
}

type directoryRefreshingDirectoryHandle struct {
	StatefulDirectoryHandle
	refresher DirectoryRefresher
	directory Directory

	// Set when the file handle has been requested. If not set, the
	// client can't have cached the directory's contents.
	fileHandleRequested atomic.Bool
}

func (dh *directoryRefreshingDirectoryHandle) GetAttributes(requested AttributesMask, attributes *Attributes) {
	if requested&AttributesMaskFileHandle != 0 {
		dh.fileHandleRequested.Store(true)
	}
	dh.StatefulDirectoryHandle.GetAttributes(requested, attributes)
}

// getPath returns the path of the directory, relative to the root of the
// file system. It fails if the location of the directory is not known.
func (dh *directoryRefreshingDirectoryHandle) getPath() (string, bool) {
	directoryPath := ""
	directory := dh.directory
	for {
		parent, name, s := directory.VirtualLookupParent()
		if s != StatusOK {
			return "", false
		}
		if parent == nil {
			return directoryPath, true
		}
		directoryPath = filepath.Join(name.String(), directoryPath)
		directory = parent
	}
}

func (dh *directoryRefreshingDirectoryHandle) NotifyEntries(names []path.Component) {
	dh.StatefulDirectoryHandle.NotifyEntries(names)
	if !dh.fileHandleRequested.Load() {
		return
	}

	// Repeat this if the directory got renamed in the meantime, as
	// the wrong directory may have been refreshed.
	directoryPath, ok := dh.getPath()
	for ok {
		dh.refresher(directoryPath)
		currentPath, currentOK := dh.getPath()
		if currentPath == directoryPath {
			return
		}
		directoryPath, ok = currentPath, currentOK
	}
}
