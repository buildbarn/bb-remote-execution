package virtual

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice"
	bazeloutputservicerev2 "github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice/rev2"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

type blobAccessCASFileFactory struct {
	context                   context.Context
	readInfo                  cas.ReadInfo
	errorLogger               util.ErrorLogger
	lastDataModificationTimes lastDataModificationTimeStore
}

// NewBlobAccessCASFileFactory creates a CASFileFactory that can be used
// to create FUSE files that are directly backed by BlobAccess. The
// contents of files created by this factory are immutable; it is only
// possible to read them.
//
// Requests to set the modification time of files are accepted, but the
// time is discarded. This makes this factory suitable for being shared
// by many file system views for an indefinite amount of time.
func NewBlobAccessCASFileFactory(ctx context.Context, readInfo cas.ReadInfo, errorLogger util.ErrorLogger) CASFileFactory {
	return &blobAccessCASFileFactory{
		context:                   ctx,
		readInfo:                  readInfo,
		errorLogger:               errorLogger,
		lastDataModificationTimes: discardingLastDataModificationTimeStore{},
	}
}

// NewModificationTimeRetainingBlobAccessCASFileFactory is identical to
// NewBlobAccessCASFileFactory, except that modification times that are
// set on files are retained.
//
// Files created by this factory that have the same digest and
// executable bit share their modification time, as they share an inode
// number when this factory is wrapped by a single stateless or
// resolvable handle allocation. Each factory should therefore be
// wrapped by exactly one handle allocation, and vice versa, and a
// separate factory should be used for every set of files that should
// not share modification times (e.g., every build directory). Memory is
// only used for files whose modification time has been set, and is
// released when the factory is.
func NewModificationTimeRetainingBlobAccessCASFileFactory(ctx context.Context, readInfo cas.ReadInfo, clock clock.Clock, errorLogger util.ErrorLogger) CASFileFactory {
	return &blobAccessCASFileFactory{
		context:     ctx,
		readInfo:    readInfo,
		errorLogger: errorLogger,
		lastDataModificationTimes: &retainingLastDataModificationTimeStore{
			clock: clock,
		},
	}
}

// blobAccessCASFileKey identifies all files created by a
// blobAccessCASFileFactory that share the same modification time.
type blobAccessCASFileKey struct {
	digest       digest.Digest
	isExecutable bool
}

// blobAccessCASFileLastDataModificationTime is a modification time
// that has been set on files created by a blobAccessCASFileFactory,
// and the change ID that is reported along with it. Instances are
// immutable, so that they can be read without picking up locks.
type blobAccessCASFileLastDataModificationTime struct {
	time     time.Time
	changeID uint64
}

// lastDataModificationTimeStore is used by blobAccessCASFileFactory to
// store modification times that are set on files.
type lastDataModificationTimeStore interface {
	get(key blobAccessCASFileKey) *blobAccessCASFileLastDataModificationTime
	set(key blobAccessCASFileKey, t time.Time)
}

// discardingLastDataModificationTimeStore is an implementation of
// lastDataModificationTimeStore that discards all modification times.
type discardingLastDataModificationTimeStore struct{}

func (discardingLastDataModificationTimeStore) get(key blobAccessCASFileKey) *blobAccessCASFileLastDataModificationTime {
	return nil
}

func (discardingLastDataModificationTimeStore) set(key blobAccessCASFileKey, t time.Time) {}

// retainingLastDataModificationTimeStore is an implementation of
// lastDataModificationTimeStore that retains all modification times.
type retainingLastDataModificationTimeStore struct {
	clock clock.Clock

	// Whether times is non-empty. This permits get() to skip
	// looking up the file in the common case where no modification
	// times have been set.
	hasTimes atomic.Bool

	// Serializes calls to set(), so that change IDs are incremented
	// properly. Calls to get() don't need to pick up this lock.
	lock sync.Mutex
	// Modification times that have been set, having keys of type
	// blobAccessCASFileKey and values of type
	// *blobAccessCASFileLastDataModificationTime.
	times sync.Map
}

func (s *retainingLastDataModificationTimeStore) get(key blobAccessCASFileKey) *blobAccessCASFileLastDataModificationTime {
	if !s.hasTimes.Load() {
		return nil
	}
	value, ok := s.times.Load(key)
	if !ok {
		return nil
	}
	return value.(*blobAccessCASFileLastDataModificationTime)
}

func (s *retainingLastDataModificationTimeStore) set(key blobAccessCASFileKey, t time.Time) {
	// A zero time indicates that the current time should be used
	// (e.g., utimensat() with UTIME_NOW).
	if t.IsZero() {
		t = s.clock.Now()
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	changeID := uint64(1)
	if previous := s.get(key); previous != nil {
		changeID += previous.changeID
	}
	s.times.Store(key, &blobAccessCASFileLastDataModificationTime{
		time:     t,
		changeID: changeID,
	})
	s.hasTimes.Store(true)
}

func (cff *blobAccessCASFileFactory) LookupFile(blobDigest digest.Digest, isExecutable bool, readMonitor FileReadMonitor) LinkableLeaf {
	if readMonitor != nil {
		panic("The read monitor should have been set up by StatelessHandleAllocatingCASFileFactory")
	}
	baseFile := blobAccessCASFile{
		factory: cff,
		digest:  blobDigest,
	}
	if isExecutable {
		return &executableBlobAccessCASFile{blobAccessCASFile: baseFile}
	}
	return &regularBlobAccessCASFile{blobAccessCASFile: baseFile}
}

// blobAccessCASFile is the base type for all BlobAccess backed CAS
// files. This type is intentionally kept as small as possible, as many
// instances may be created. All shared options are shared in the
// factory object.
type blobAccessCASFile struct {
	factory *blobAccessCASFileFactory
	digest  digest.Digest
}

func (blobAccessCASFile) Link() Status {
	// As this file is stateless, we don't need to do any explicit
	// bookkeeping for hardlinks.
	return StatusOK
}

func (blobAccessCASFile) Unlink() {
}

func (blobAccessCASFile) VirtualAllocate(ctx context.Context, off, size uint64) Status {
	return StatusErrWrongType
}

func (f *blobAccessCASFile) virtualApplyCommon(data any) bool {
	switch p := data.(type) {
	case *ApplyUploadFile:
		// This file is already backed by the Content Addressable
		// Storage. There is thus no need to upload it once again.
		//
		// The client that created this build action already called
		// FindMissingBlobs() on this file, so there's also a high
		// degree of certainty that this file won't disappear from the
		// Content Addressable Storage any time soon.
		p.Digest = f.digest
	case *ApplyGetContainingDigests:
		p.ContainingDigests = f.digest.ToSingletonSet()
	case *ApplyGetBazelOutputServiceStat:
		// Assume that the file uses the same hash algorithm as
		// the provided digest function. Incompatible files are
		// removed from storage at the start of the build.
		if locator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
			Digest: f.digest.GetProto(),
		}); err == nil {
			p.Stat = &bazeloutputservice.BatchStatResponse_Stat{
				Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
					File: &bazeloutputservice.BatchStatResponse_Stat_File{
						Locator: locator,
					},
				},
			}
		} else {
			p.Err = status.Error(codes.Internal, "Failed to marshal locator")
		}
	default:
		return false
	}
	return true
}

func (f *blobAccessCASFile) virtualGetAttributesCommon(requested AttributesMask, isExecutable bool, attributes *Attributes) {
	changeID := uint64(0)
	if requested&(AttributesMaskChangeID|AttributesMaskLastDataModificationTime) != 0 {
		if lastDataModificationTime := f.factory.lastDataModificationTimes.get(blobAccessCASFileKey{
			digest:       f.digest,
			isExecutable: isExecutable,
		}); lastDataModificationTime != nil {
			attributes.SetLastDataModificationTime(lastDataModificationTime.time)
			changeID = lastDataModificationTime.changeID
		}
	}
	attributes.SetChangeID(changeID)
	attributes.SetFileType(filesystem.FileTypeRegularFile)
	attributes.SetHasNamedAttributes(false)
	attributes.SetIsInNamedAttributeDirectory(false)
	attributes.SetSizeBytes(uint64(f.digest.GetSizeBytes()))
}

func (f *blobAccessCASFile) VirtualSeek(ctx context.Context, offset uint64, regionType filesystem.RegionType) (*uint64, Status) {
	sizeBytes := uint64(f.digest.GetSizeBytes())
	switch regionType {
	case filesystem.Data:
		if offset >= sizeBytes {
			return nil, StatusErrNXIO
		}
		return &offset, StatusOK
	case filesystem.Hole:
		if offset >= sizeBytes {
			return nil, StatusErrNXIO
		}
		return &sizeBytes, StatusOK
	default:
		panic("Requests for other seek modes should have been intercepted")
	}
}

func (f *blobAccessCASFile) VirtualRead(ctx context.Context, buf []byte, off uint64) (int, bool, Status) {
	size := uint64(f.digest.GetSizeBytes())
	buf, eof := BoundReadToFileSize(buf, off, size)
	if len(buf) > 0 {
		params, err := f.factory.readInfo.CDCParametersFetcher.FetchCDCParameters(f.factory.context, f.digest.GetInstanceName())
		if err == nil {
			var n int
			n, err = cas.ReadBlobAt(f.factory.context, f.factory.readInfo.ChunkBytesReader, f.factory.readInfo.ChunkMappingFetcher, params, f.digest, buf, int64(off))
			if n == len(buf) {
				return len(buf), eof, StatusOK
			}
			err = util.StatusWrapf(err, "Read %d bytes instead of %d from %s at offset %d", n, len(buf), f.digest, off)
		}
		f.factory.errorLogger.Log(util.StatusWrapf(re_cas.FailedPreconditionOnMissingBlob(f.digest, err), "Failed to read from %s at offset %d", f.digest, off))
		return 0, false, StatusErrIO
	}
	return len(buf), eof, StatusOK
}

func (blobAccessCASFile) VirtualClose(shareAccess ShareMask) {}

func (f *blobAccessCASFile) virtualSetAttributesCommon(in *Attributes, isExecutable bool) Status {
	// TODO: chmod() calls against CAS backed files should not be
	// permitted. Unfortunately, we allowed it in the past. When
	// using bb_clientd's Bazel Output Service, we see Bazel
	// performing such calls, so we can't forbid it right now.
	/*
		if _, ok := in.GetPermissions(); ok {
			return StatusErrPerm
		}
	*/
	// CAS-backed files don't track ownership; reject chown rather
	// than silently accepting it.
	if _, ok := in.GetOwnerUserID(); ok {
		return StatusErrPerm
	}
	if _, ok := in.GetOwnerGroupID(); ok {
		return StatusErrPerm
	}
	if _, ok := in.GetSizeBytes(); ok {
		return StatusErrAccess
	}
	// Even though the contents of the file are immutable, the
	// owner of a read-only file may set its modification time.
	// Store it if requested, so that it is retained when the kernel
	// evicts the inode.
	if t, ok := in.GetLastDataModificationTime(); ok {
		f.factory.lastDataModificationTimes.set(blobAccessCASFileKey{
			digest:       f.digest,
			isExecutable: isExecutable,
		}, t)
	}
	return StatusOK
}

func (blobAccessCASFile) VirtualWrite(ctx context.Context, buf []byte, off uint64, updateLastDataModificationTime bool) (int, Status) {
	panic("Request to write to read-only file should have been intercepted")
}

func (blobAccessCASFile) VirtualOpenNamedAttributes(ctx context.Context, createDirectory bool, requested AttributesMask, attributes *Attributes) (Directory, Status) {
	if createDirectory {
		return nil, StatusErrAccess
	}
	return nil, StatusErrNoEnt
}

// regularBlobAccessCASFile is the type BlobAccess backed files that are
// not executable (-x).
type regularBlobAccessCASFile struct {
	blobAccessCASFile
}

func (f *regularBlobAccessCASFile) VirtualApply(data any) bool {
	switch p := data.(type) {
	case *ApplyAppendOutputPathPersistencyDirectoryNode:
		p.Directory.Files = append(p.Directory.Files, &remoteexecution.FileNode{
			Name:         p.Name.String(),
			Digest:       f.digest.GetProto(),
			IsExecutable: false,
		})
	default:
		return f.virtualApplyCommon(data)
	}
	return true
}

func (f *regularBlobAccessCASFile) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	f.virtualGetAttributesCommon(requested, false, attributes)
	attributes.SetPermissions(PermissionsRead)
}

func (f *regularBlobAccessCASFile) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	if shareAccess&^ShareMaskRead != 0 || options.Truncate {
		return StatusErrAccess
	}
	f.VirtualGetAttributes(ctx, requested, attributes)
	return StatusOK
}

func (f *regularBlobAccessCASFile) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, out *Attributes) Status {
	if s := f.virtualSetAttributesCommon(in, false); s != StatusOK {
		return s
	}
	f.VirtualGetAttributes(ctx, requested, out)
	return StatusOK
}

// regularBlobAccessCASFile is the type BlobAccess backed files that are
// executable (+x).
type executableBlobAccessCASFile struct {
	blobAccessCASFile
}

func (f *executableBlobAccessCASFile) VirtualApply(data any) bool {
	switch p := data.(type) {
	case *ApplyAppendOutputPathPersistencyDirectoryNode:
		p.Directory.Files = append(p.Directory.Files, &remoteexecution.FileNode{
			Name:         p.Name.String(),
			Digest:       f.digest.GetProto(),
			IsExecutable: true,
		})
	default:
		return f.virtualApplyCommon(data)
	}
	return true
}

func (f *executableBlobAccessCASFile) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	f.virtualGetAttributesCommon(requested, true, attributes)
	attributes.SetPermissions(PermissionsRead | PermissionsExecute)
}

func (f *executableBlobAccessCASFile) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	if shareAccess&^ShareMaskRead != 0 || options.Truncate {
		return StatusErrAccess
	}
	f.VirtualGetAttributes(ctx, requested, attributes)
	return StatusOK
}

func (f *executableBlobAccessCASFile) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, out *Attributes) Status {
	if s := f.virtualSetAttributesCommon(in, true); s != StatusOK {
		return s
	}
	f.VirtualGetAttributes(ctx, requested, out)
	return StatusOK
}
