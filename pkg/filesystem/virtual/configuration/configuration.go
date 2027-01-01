package configuration

import (
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/nfsv4"
	pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/eviction"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/util"
	nfsv4_xdr "github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Mount of a virtual file system that has been created using
// NewMountFromConfiguration(), but that hasn't been exposed to the
// kernel or network yet. Before calling Expose(), the caller has the
// possibility to construct a root directory.
type Mount interface {
	Expose(terminationGroup program.Group, rootDirectory virtual.Directory) error
}

type fuseMount struct {
	mountPath       string
	configuration   *pb.FUSEMountConfiguration
	handleAllocator *virtual.FUSEStatefulHandleAllocator
	fsName          string
}

type nfsv4Mount struct {
	mountPath                        string
	configuration                    *pb.NFSv4MountConfiguration
	handleAllocator                  *virtual.NFSStatefulHandleAllocator
	fsName                           string
	rootDirectoryAttributeCaching    AttributeCachingDuration
	childDirectoriesAttributeCaching AttributeCachingDuration
	leavesAttributeCaching           AttributeCachingDuration
}

type winfspMount struct {
	mountPath     string
	fsName        string
	caseSensitive bool
}

// newDarwinDirectoryRefresher creates a callback that forces the macOS
// NFSv4 client to discard what it has cached for a directory.
//
// NFSv4 gives servers no means of invalidating directories cached by the
// client, and macOS doesn't implement CB_NOTIFY. However, when macOS
// looks up a name that it hasn't cached, it also requests the attributes
// of the parent directory. If its change ID differs, it discards
// everything it has cached for that directory.
// https://github.com/apple-oss-distributions/NFS/blob/NFS-343.100.5/kext/nfs4_vnops.c#L1256-L1277
//
// Names must be unique, as macOS may cache that they don't exist.
func newDarwinDirectoryRefresher(mountPath string) virtual.DirectoryRefresher {
	var counter atomic.Uint64
	return func(directoryPath string) {
		if _, err := os.Lstat(filepath.Join(
			mountPath,
			directoryPath,
			".bb_refresh_"+strconv.FormatUint(counter.Add(1), 10),
		)); !errors.Is(err, fs.ErrNotExist) {
			log.Printf("Failed to refresh directory %#v: %v", directoryPath, err)
		}
	}
}

func (m *nfsv4Mount) Expose(terminationGroup program.Group, rootDirectory virtual.Directory) error {
	// Random values that the client can use to identify the server, or
	// detect that the server has been restarted and lost all state.
	var soMajorID [8]byte
	random.FastThreadSafeGenerator.Read(soMajorID[:])
	serverOwner := nfsv4_xdr.ServerOwner4{
		SoMinorId: random.FastThreadSafeGenerator.Uint64(),
		SoMajorId: soMajorID[:],
	}
	var serverScope [8]byte
	random.FastThreadSafeGenerator.Read(serverScope[:])
	var rebootVerifier nfsv4_xdr.Verifier4
	random.FastThreadSafeGenerator.Read(rebootVerifier[:])
	var stateIDOtherPrefix [4]byte
	random.FastThreadSafeGenerator.Read(stateIDOtherPrefix[:])

	enforcedLeaseTime := m.configuration.EnforcedLeaseTime
	if err := enforcedLeaseTime.CheckValid(); err != nil {
		return util.StatusWrap(err, "Invalid enforced lease time")
	}
	announcedLeaseTime := m.configuration.AnnouncedLeaseTime
	if err := announcedLeaseTime.CheckValid(); err != nil {
		return util.StatusWrap(err, "Invalid announced lease time")
	}

	authenticator := rpcserver.AllowAuthenticator
	if systemAuthentication := m.configuration.SystemAuthentication; systemAuthentication != nil {
		compiledExpression, err := jmespath.NewExpressionFromConfiguration(systemAuthentication.MetadataJmespathExpression, terminationGroup, clock.SystemClock)
		if err != nil {
			return util.StatusWrap(err, "Failed to compile system authentication metadata JMESPath expression")
		}
		evictionSet, err := eviction.NewSetFromConfiguration[nfsv4.SystemAuthenticatorCacheKey](systemAuthentication.CacheReplacementPolicy)
		if err != nil {
			return util.StatusWrap(err, "Failed to create system authentication eviction set")
		}
		authenticator = nfsv4.NewSystemAuthenticator(
			compiledExpression,
			int(systemAuthentication.MaximumCacheSize),
			eviction.NewMetricsSet(evictionSet, "SystemAuthenticator"),
		)
	}

	// Create a single server that is capable of accepting both
	// NFSv4.0 and NFSv4.1 requests.
	openedFilesPool := nfsv4.NewOpenedFilesPool(m.handleAllocator.ResolveHandle)
	program := nfsv4.NewMinorVersionFallbackProgram([]nfsv4_xdr.Nfs4Program{
		nfsv4.NewNFS41Program(
			rootDirectory,
			openedFilesPool,
			serverOwner,
			serverScope[:],
			// TODO: Should any of these parameters be configurable?
			&nfsv4_xdr.ChannelAttrs4{
				CaMaxrequestsize:        2 * 1024 * 1024,
				CaMaxresponsesize:       2 * 1024 * 1024,
				CaMaxresponsesizeCached: 64 * 1024,
				CaMaxoperations:         1000,
				CaMaxrequests:           100,
			},
			random.NewFastSingleThreadedGenerator(),
			rebootVerifier,
			clock.SystemClock,
			enforcedLeaseTime.AsDuration(),
			announcedLeaseTime.AsDuration(),
			path.LocalFormat,
			[]nfsv4_xdr.Secinfo4{&nfsv4_xdr.Secinfo4_default{Flavor: rpcv2.AUTH_NONE}},
		),
		nfsv4.NewNFS40Program(
			rootDirectory,
			openedFilesPool,
			random.NewFastSingleThreadedGenerator(),
			rebootVerifier,
			stateIDOtherPrefix,
			clock.SystemClock,
			enforcedLeaseTime.AsDuration(),
			announcedLeaseTime.AsDuration(),
			path.LocalFormat,
			[]nfsv4_xdr.Secinfo4{&nfsv4_xdr.Secinfo4_default{Flavor: rpcv2.AUTH_NONE}},
		),
	})

	// Create an RPC server that offers the NFSv4 program.
	rpcServer := rpcserver.NewServer(map[uint32]rpcserver.Service{
		nfsv4_xdr.NFS4_PROGRAM_PROGRAM_NUMBER: nfsv4_xdr.NewNfs4ProgramService(
			nfsv4.NewMetricsProgram(program),
		),
	}, authenticator)

	return m.mount(terminationGroup, rpcServer)
}

// NewMountFromConfiguration creates a new FUSE mount based on options
// specified in a configuration message and starts processing of
// incoming requests.
func NewMountFromConfiguration(configuration *pb.MountConfiguration, fsName string, rootDirectoryAttributeCaching, childDirectoriesAttributeCaching, leavesAttributeCaching AttributeCachingDuration, caseSensitive bool) (Mount, virtual.StatefulHandleAllocator, error) {
	if configuration == nil {
		return nil, nil, status.Error(codes.InvalidArgument, "No mount configuration provided")
	}

	switch backend := configuration.Backend.(type) {
	case *pb.MountConfiguration_Fuse:
		handleAllocator := virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
		return &fuseMount{
			mountPath:       configuration.MountPath,
			configuration:   backend.Fuse,
			handleAllocator: handleAllocator,
			fsName:          fsName,
		}, handleAllocator, nil
	case *pb.MountConfiguration_Nfsv4:
		handleAllocator := virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
		mount := &nfsv4Mount{
			mountPath:                        configuration.MountPath,
			configuration:                    backend.Nfsv4,
			handleAllocator:                  handleAllocator,
			fsName:                           fsName,
			rootDirectoryAttributeCaching:    rootDirectoryAttributeCaching,
			childDirectoriesAttributeCaching: childDirectoriesAttributeCaching,
			leavesAttributeCaching:           leavesAttributeCaching,
		}
		if backend.Nfsv4.GetDarwin() != nil && childDirectoriesAttributeCaching != NoAttributeCaching {
			return mount, virtual.NewDirectoryRefreshingHandleAllocator(
				handleAllocator,
				newDarwinDirectoryRefresher(configuration.MountPath),
			), nil
		}
		return mount, handleAllocator, nil
	case *pb.MountConfiguration_Winfsp:
		handleAllocator := virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
		return &winfspMount{
			mountPath:     configuration.MountPath,
			fsName:        fsName,
			caseSensitive: caseSensitive,
		}, handleAllocator, nil
	default:
		return nil, nil, status.Error(codes.InvalidArgument, "No virtual file system backend configuration provided")
	}
}
