//go:build darwin
// +build darwin

package configuration

import (
	"context"
	"log"
	"net"
	"os"
	"os/exec"
	"sync"
	"time"
	"unsafe"

	pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/util"
	nfs_sys_prot "github.com/buildbarn/go-xdr/pkg/protocols/darwin_nfs_sys_prot"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
	"github.com/buildbarn/go-xdr/pkg/wire"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var initializeNFSOnce sync.Once

func writeNfstime32(d time.Duration, e *wire.Encoder) {
	nanos := d.Nanoseconds()
	nfs_sys_prot.EncodeNfstime32(e, nfs_sys_prot.Nfstime32{
		Seconds:  int32(nanos / 1e9),
		Nseconds: uint32(nanos % 1e9),
	})
}

// writeAttributeCachingDuration writes the minimum and maximum amount
// of time the client may cache attributes.
func writeAttributeCachingDuration(enabled bool, e *wire.Encoder) {
	var minimum, maximum time.Duration
	if enabled {
		minimum, maximum = time.Minute, 5*time.Minute
	}
	writeNfstime32(minimum, e)
	writeNfstime32(maximum, e)
}

func (m *nfsv4Mount) mount(terminationGroup program.Group, rpcServer *rpcserver.Server) error {
	// macOS may require us to perform certain initialisation steps
	// before attempting to create the NFS mount, such as loading
	// the kernel extension containing the NFS client.
	//
	// Instead of trying to mimic those steps, call mount_nfs(8) in
	// such a way that the arguments are valid, but is guaranteed to
	// fail quickly.
	initializeNFSOnce.Do(func() {
		exec.Command("/sbin/mount_nfs", "0.0.0.0:/", "/").Run()
	})

	darwinConfiguration, ok := m.configuration.OperatingSystem.(*pb.NFSv4MountConfiguration_Darwin)
	if !ok {
		return status.Error(codes.InvalidArgument, "Darwin specific NFSv4 server configuration options not provided")
	}

	// Expose the NFSv4 server on a UNIX socket.
	osConfiguration := darwinConfiguration.Darwin
	if err := os.Remove(osConfiguration.SocketPath); err != nil && !os.IsNotExist(err) {
		return util.StatusWrapf(err, "Could not remove stale socket for NFSv4 server %#v", osConfiguration.SocketPath)
	}
	sock, err := net.Listen("unix", osConfiguration.SocketPath)
	if err != nil {
		return util.StatusWrap(err, "Failed to create listening socket for NFSv4 server")
	}
	// TODO: Run this as part of the program.Group, so that it gets
	// cleaned up upon shutdown.
	go func() {
		for {
			c, err := sock.Accept()
			if err != nil {
				log.Print("Got accept error: ", err)
			}
			go func() {
				err := rpcServer.HandleConnection(c, c)
				c.Close()
				if err != nil {
					log.Print("Failure handling NFSv4 connection: ", err)
				}
			}()
		}
	}()

	// Construct attributes that are provided to mount(2). For NFS,
	// these attributes are stored in an XDR message. Similar to how
	// NFSv4's fattr4 works, the attributes need to be emitted in
	// increasing order by bitmask field.
	attrMask := make([]uint32, nfs_sys_prot.NFS_MATTR_BITMAP_LEN)
	var attrVals wire.Encoder

	// Don't bother setting up a callback service, as we don't issue
	// CB_NOTIFY operations. Using this option is also a requirement
	// for making NFSv4 over UNIX sockets work.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_FLAGS
	const flags = (1 << nfs_sys_prot.NFS_MFLAG_NOCALLBACK) |
		(1 << nfs_sys_prot.NFS_MFLAG_NAMEDATTR) |
		(1 << nfs_sys_prot.NFS_MFLAG_SKIP_RENEW)
	mattrFlags := nfs_sys_prot.NewNfsMattrFlagsWriter(&attrVals)
	mattrFlags.Mask().Add(flags)
	mattrFlags.AfterMask().Value().Add(flags)

	// Request the use of the desired NFSv4 protocol minor version.
	// If no minor version is specified, use the latest version that
	// is supported by the operating system.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_NFS_VERSION
	nfs_sys_prot.EncodeNfsMattrNfsVersion(&attrVals, 4)
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_NFS_MINOR_VERSION
	if msg := osConfiguration.MinorVersion; msg != nil {
		nfs_sys_prot.EncodeNfsMattrNfsMinorVersion(&attrVals, msg.Value)
	} else {
		nfs_sys_prot.EncodeNfsMattrNfsMinorVersion(&attrVals, 0)
	}

	// Set attribute caching durations. This needs to be set at
	// mount time, as NFSv4 provides no facilities for conveying
	// this on a per GETATTR response basis.
	//
	// Directories can always be cached, as NotifyEntries() forces
	// the client to refresh them.
	attrMask[0] |= (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_REG_MIN) | (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_REG_MAX)
	writeAttributeCachingDuration(m.leavesAttributeCaching, &attrVals)
	attrMask[0] |= (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_DIR_MIN) | (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_DIR_MAX)
	writeAttributeCachingDuration(true, &attrVals)

	// "ticotsord" is the X/Open Transport Interface (XTI)
	// equivalent of AF_LOCAL with SOCK_STREAM.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_SOCKET_TYPE
	nfs_sys_prot.EncodeNfsMattrSocketType(&attrVals, []byte("ticotsord"))

	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_FS_LOCATIONS
	fsLocations := nfs_sys_prot.NewNfsMattrFsLocationsWriter(&attrVals)
	location := fsLocations.NfslLocation().Add()
	server := location.NfslServer().Add()
	server.NfssName([]byte(m.fsName))
	afterName := server.AfterNfssName()
	afterName.NfssAddress().Add([]byte(osConfiguration.SocketPath))
	afterName.AfterNfssAddress().NfssServerInfo(nil)
	location.AfterNfslServer().NfslRootpath()
	fsLocations.AfterNfslLocation().NfslLocationsInfo(nil)

	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_LOCAL_NFS_PORT
	nfs_sys_prot.EncodeNfsMattrLocalNfsPort(&attrVals, []byte(osConfiguration.SocketPath))

	if !m.leavesAttributeCaching {
		attrMask[1] |= 1 << (nfs_sys_prot.NFS_MATTR_READLINK_NOCACHE - 32)
		nfs_sys_prot.EncodeNfsMattrReadlinkNocache(&attrVals, nfs_sys_prot.NFS_READLINK_CACHE_MODE_FULLY_UNCACHED)
	}

	if osConfiguration.AccessCacheSize > 0 {
		attrMask[1] |= 1 << (nfs_sys_prot.NFS_MATTR_ACCESS_CACHE - 32)
		nfs_sys_prot.EncodeNfsMattrAccessCache(&attrVals, osConfiguration.AccessCacheSize)
	}

	// Construct the nfs_mount_args message and serialize it.
	for attrMask[len(attrMask)-1] == 0 {
		attrMask = attrMask[:len(attrMask)-1]
	}
	var mountArgs wire.Encoder
	mountArgsWriter := nfs_sys_prot.NewNfsMountArgsWriter(&mountArgs)
	mountArgsWriter.SetArgsVersion(nfs_sys_prot.NFS_ARGSVERSION_XDR)
	mountArgsWriter.SetXdrArgsVersion(nfs_sys_prot.NFS_XDRARGS_VERSION_0)
	mountAttrs := mountArgsWriter.NfsMountAttrs()
	mountAttrs.Attrmask().Add(attrMask...)
	mountAttrs.AfterAttrmask().AttrVals(attrVals.Bytes())
	mountArgsWriter.SetArgsLength(uint32(mountArgs.Len()))

	// Call mount(2) with the serialized nfs_mount_args message.
	mountPath := m.mountPath
	removeStaleMounts(mountPath)
	if err := unix.Mount("nfs", mountPath, 0, unsafe.Pointer(&mountArgs.Bytes()[0])); err != nil {
		return util.StatusWrap(err, "Mounting NFS volume failed")
	}

	// Automatically unmount upon shutdown.
	terminationGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		<-ctx.Done()
		if err := unix.Unmount(mountPath, 0); err != nil {
			return util.StatusWrapf(err, "Failed to unmount %#v", mountPath)
		}
		return nil
	})
	return nil
}
