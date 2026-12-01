package builder

import (
	"context"
	"io"
	"os"
	"syscall"

	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type virtualBuildDirectoryOptions struct {
	directoryFetcher        re_cas.DirectoryFetcher
	readInfo                cas.ReadInfo
	blobUploader            re_cas.BlobUploader
	symlinkFactory          virtual.SymlinkFactory
	characterDeviceFactory  virtual.CharacterDeviceFactory
	handleAllocator         virtual.StatefulHandleAllocator
	defaultAttributesSetter virtual.DefaultAttributesSetter
	clock                   clock.Clock
}

type virtualBuildDirectory struct {
	virtual.PrepopulatedDirectory
	options *virtualBuildDirectoryOptions
}

// NewVirtualBuildDirectory creates a BuildDirectory that is backed by a
// virtual.PrepopulatedDirectory. Instead of creating all files in the
// input root explicitly, it calls PrepopulatedDirectory.CreateChildren
// to add special file and directory nodes whose contents are read on
// demand.
func NewVirtualBuildDirectory(directory virtual.PrepopulatedDirectory, directoryFetcher re_cas.DirectoryFetcher, readInfo cas.ReadInfo, blobUploader re_cas.BlobUploader, symlinkFactory virtual.SymlinkFactory, characterDeviceFactory virtual.CharacterDeviceFactory, handleAllocator virtual.StatefulHandleAllocator, defaultAttributesSetter virtual.DefaultAttributesSetter, clock clock.Clock) BuildDirectory {
	return &virtualBuildDirectory{
		PrepopulatedDirectory: directory,
		options: &virtualBuildDirectoryOptions{
			directoryFetcher:        directoryFetcher,
			readInfo:                readInfo,
			blobUploader:            blobUploader,
			symlinkFactory:          symlinkFactory,
			characterDeviceFactory:  characterDeviceFactory,
			handleAllocator:         handleAllocator,
			defaultAttributesSetter: defaultAttributesSetter,
			clock:                   clock,
		},
	}
}

func (d *virtualBuildDirectory) EnterBuildDirectory(name path.Component) (BuildDirectory, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return nil, err
	}
	directory, _ := child.GetPair()
	if directory == nil {
		return nil, syscall.ENOTDIR
	}
	return &virtualBuildDirectory{
		PrepopulatedDirectory: directory,
		options:               d.options,
	}, nil
}

func (virtualBuildDirectory) Close() error {
	// Virtual directories do not need to be released explicitly.
	return nil
}

func (d *virtualBuildDirectory) EnterParentPopulatableDirectory(name path.Component) (ParentPopulatableDirectory, error) {
	return d.EnterBuildDirectory(name)
}

func (d *virtualBuildDirectory) EnterUploadableDirectory(name path.Component) (UploadableDirectory, error) {
	return d.EnterBuildDirectory(name)
}

func (d *virtualBuildDirectory) InstallHooks(filePool pool.FilePool, errorLogger util.ErrorLogger) {
	do := d.options
	namedAttributesFactory := virtual.NewInMemoryNamedAttributesFactory(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				errorLogger,
				do.defaultAttributesSetter,
				virtual.InNamedAttributeDirectoryNamedAttributesFactory,
			),
			do.handleAllocator,
		),
		do.symlinkFactory,
		errorLogger,
		do.handleAllocator,
		do.clock,
	)
	d.PrepopulatedDirectory.InstallHooks(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				errorLogger,
				do.defaultAttributesSetter,
				namedAttributesFactory,
			),
			do.handleAllocator,
		),
		do.symlinkFactory,
		errorLogger,
		do.defaultAttributesSetter,
		namedAttributesFactory,
	)
}

func (d *virtualBuildDirectory) MergeDirectoryContents(ctx context.Context, errorLogger util.ErrorLogger, digest digest.Digest, monitor access.UnreadDirectoryMonitor) error {
	initialContentsFetcher := virtual.NewCASInitialContentsFetcher(
		ctx,
		re_cas.NewDecomposedDirectoryWalker(d.options.directoryFetcher, digest),
		virtual.NewStatelessHandleAllocatingCASFileFactory(
			virtual.NewBlobAccessCASFileFactory(
				ctx,
				d.options.readInfo,
				errorLogger,
			),
			d.options.handleAllocator.New(),
		),
		d.options.symlinkFactory,
		digest.GetDigestFunction(),
	)
	if monitor != nil {
		initialContentsFetcher = virtual.NewAccessMonitoringInitialContentsFetcher(initialContentsFetcher, monitor)
	}
	children, err := initialContentsFetcher.FetchContents(func(name path.Component) virtual.FileReadMonitor { return nil })
	if err != nil {
		return err
	}
	return d.CreateChildren(children, false)
}

func (d *virtualBuildDirectory) UploadFile(ctx context.Context, name path.Component, digestFunction digest.Function, writableFileUploadDelay <-chan struct{}) (digest.Digest, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return digest.BadDigest, err
	}
	if _, leaf := child.GetPair(); leaf != nil {
		p := virtual.ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            d.options.blobUploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		if !child.GetNode().VirtualApply(&p) {
			panic("build directory contains leaves that don't handle ApplyUploadFile")
		}
		return p.Digest, p.Err
	}
	return digest.BadDigest, syscall.EISDIR
}

func (d *virtualBuildDirectory) Lstat(name path.Component) (filesystem.FileInfo, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return filesystem.FileInfo{}, err
	}
	if _, leaf := child.GetPair(); leaf != nil {
		return virtual.GetFileInfo(name, leaf), nil
	}
	return filesystem.NewFileInfo(name, filesystem.FileTypeDirectory, false), nil
}

func (d *virtualBuildDirectory) Mkdir(name path.Component, mode os.FileMode) error {
	return d.CreateChildren(map[path.Component]virtual.InitialChild{
		name: virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false)
}

func (d *virtualBuildDirectory) Mknod(name path.Component, perm os.FileMode, deviceNumber filesystem.DeviceNumber) error {
	if perm&os.ModeType != os.ModeDevice|os.ModeCharDevice {
		return status.Error(codes.InvalidArgument, "The provided file mode is not for a character device")
	}
	characterDevice := d.options.characterDeviceFactory.LookupCharacterDevice(deviceNumber)
	if err := d.CreateChildren(map[path.Component]virtual.InitialChild{
		name: virtual.InitialChild{}.FromLeaf(characterDevice),
	}, false); err != nil {
		characterDevice.Unlink()
		return err
	}
	return nil
}

func (d *virtualBuildDirectory) OpenRead(name path.Component) (filesystem.FileReader, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return nil, err
	}
	_, leaf := child.GetPair()
	if leaf == nil {
		return nil, syscall.EISDIR
	}

	// Open the leaf for reading, so that it remains valid even if
	// the file gets unlinked. Unlike ApplyOpenReadFrozen, this does
	// not wait for writers to close the file, meaning that the
	// contents may still change while reading. This is intended, as
	// this method is used to tail the output of running commands.
	var attributes virtual.Attributes
	if s := leaf.VirtualOpenSelf(context.TODO(), virtual.ShareMaskRead, &virtual.OpenExistingOptions{}, 0, &attributes); s != virtual.StatusOK {
		return nil, virtualStatusToError(s)
	}
	return &virtualLeafReader{leaf: leaf}, nil
}

func (d *virtualBuildDirectory) Readlink(name path.Component) (path.Parser, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return nil, err
	}

	_, leaf := child.GetPair()
	if leaf == nil {
		return nil, syscall.EISDIR
	}

	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(context.TODO(), virtual.AttributesMaskSymlinkTarget, &attributes)
	symlinkTarget, ok := attributes.GetSymlinkTarget()
	if !ok {
		return nil, syscall.EINVAL
	}
	return symlinkTarget, nil
}

// virtualStatusToError converts the status of a virtual file system
// operation to an error, in the same way the file system would report
// it to a process.
func virtualStatusToError(s virtual.Status) error {
	switch s {
	case virtual.StatusErrAccess:
		return syscall.EACCES
	case virtual.StatusErrIsDir:
		return syscall.EISDIR
	case virtual.StatusErrNoEnt:
		return syscall.ENOENT
	case virtual.StatusErrPerm:
		return syscall.EPERM
	case virtual.StatusErrStale:
		return syscall.ESTALE
	default:
		return syscall.EIO
	}
}

// virtualLeafReader is a filesystem.FileReader that is backed by a
// virtual.Leaf that has been opened for reading.
type virtualLeafReader struct {
	leaf virtual.Leaf
}

func (r *virtualLeafReader) Close() error {
	r.leaf.VirtualClose(virtual.ShareMaskRead)
	r.leaf = nil
	return nil
}

func (r *virtualLeafReader) ReadAt(p []byte, off int64) (int, error) {
	n, eof, s := r.leaf.VirtualRead(context.TODO(), p, uint64(off))
	if s != virtual.StatusOK {
		return 0, virtualStatusToError(s)
	}
	if eof && n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (r *virtualLeafReader) GetNextRegionOffset(off int64, regionType filesystem.RegionType) (int64, error) {
	next, s := r.leaf.VirtualSeek(context.TODO(), uint64(off), regionType)
	if s == virtual.StatusErrNXIO {
		return 0, io.EOF
	} else if s != virtual.StatusOK {
		return 0, virtualStatusToError(s)
	}
	if next == nil {
		return 0, io.EOF
	}
	return int64(*next), nil
}

func (r *virtualLeafReader) Len() (int64, error) {
	var attributes virtual.Attributes
	r.leaf.VirtualGetAttributes(context.TODO(), virtual.AttributesMaskSizeBytes, &attributes)
	sizeBytes, ok := attributes.GetSizeBytes()
	if !ok {
		return 0, syscall.EIO
	}
	return int64(sizeBytes), nil
}
