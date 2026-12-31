package virtual

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/filesystem"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// placeholderFile provides a common implementation for the part of the
// Leaf interface that is identical for all types of files that are
// merely placeholders on the file system, such as symbolic links,
// character devices and FIFOs.
type placeholderFile struct{}

func (placeholderFile) Link() Status {
	return StatusOK
}

func (placeholderFile) Unlink() {
}

func (placeholderFile) VirtualAllocate(ctx context.Context, off, size uint64) Status {
	return StatusErrWrongType
}

func (placeholderFile) VirtualClose(shareAccess ShareMask) {}

func (placeholderFile) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	// Even though this file may not necessarily be a symbolic link,
	// the NFSv4 specification requires that NFS4ERR_SYMLINK is
	// returned for all irregular files.
	return StatusErrSymlink
}

func (placeholderFile) VirtualRead(ctx context.Context, buf []byte, offset uint64) (int, bool, Status) {
	panic("Request to read from special file should have been intercepted")
}

func (placeholderFile) VirtualSeek(ctx context.Context, offset uint64, regionType filesystem.RegionType) (*uint64, Status) {
	panic("Request to seek on special file should have been intercepted")
}

func (placeholderFile) VirtualWrite(ctx context.Context, buf []byte, off uint64, updateLastDataModificationTime bool) (int, Status) {
	panic("Request to write to symbolic link should have been intercepted")
}

func (placeholderFile) VirtualApply(data any) bool {
	switch p := data.(type) {
	case *ApplyUploadFile:
		p.Err = status.Error(codes.InvalidArgument, "This file cannot be uploaded, as it is a placeholder")
	default:
		return false
	}
	return true
}

func (placeholderFile) VirtualOpenNamedAttributes(ctx context.Context, createDirectory bool, requested AttributesMask, attributes *Attributes) (Directory, Status) {
	if createDirectory {
		return nil, StatusErrAccess
	}
	return nil, StatusErrNoEnt
}
