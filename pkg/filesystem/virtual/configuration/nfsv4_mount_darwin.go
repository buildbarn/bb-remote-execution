//go:build darwin
// +build darwin

package configuration

import (
	"bytes"
	"context"
	"io"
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

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var initializeNFSOnce sync.Once

func writeNfstime32(d time.Duration, w io.Writer) {
	nanos := d.Nanoseconds()
	t := nfs_sys_prot.Nfstime32{
		Seconds:  int32(nanos / 1e9),
		Nseconds: uint32(nanos % 1e9),
	}
	t.WriteTo(w)
}

func writeAttributeCachingDuration(d *AttributeCachingDuration, w io.Writer) {
	writeNfstime32(d.minimum, w)
	writeNfstime32(d.maximum, w)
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
			if uc, ok := c.(*net.UnixConn); ok {
				if err := uc.SetReadBuffer(1 << 20); err != nil {
					log.Print("Failed to set NFSv4 UnixConn read buffer: ", err)
				}
				if err := uc.SetWriteBuffer(1 << 20); err != nil {
					log.Print("Failed to set NFSv4 UnixConn write buffer: ", err)
				}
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
	attrMask := make(nfs_sys_prot.Bitmap, nfs_sys_prot.NFS_MATTR_BITMAP_LEN)
	var attrVals bytes.Buffer

	// Don't bother setting up a callback service, as we don't issue
	// CB_NOTIFY operations. Using this option is also a requirement
	// for making NFSv4 over UNIX sockets work.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_FLAGS
	flags := nfs_sys_prot.NfsMattrFlags{
		Mask: []uint32{
			(1 << nfs_sys_prot.NFS_MFLAG_INTR) |
				(1 << nfs_sys_prot.NFS_MFLAG_NOCALLBACK) |
				(1 << nfs_sys_prot.NFS_MFLAG_NAMEDATTR) |
				(1 << nfs_sys_prot.NFS_MFLAG_NOACL) |
				(1 << nfs_sys_prot.NFS_MFLAG_NOQUOTA) |
				(1 << nfs_sys_prot.NFS_MFLAG_SKIP_RENEW),
		},
		Value: []uint32{
			(1 << nfs_sys_prot.NFS_MFLAG_INTR) |
				(1 << nfs_sys_prot.NFS_MFLAG_NOCALLBACK) |
				(1 << nfs_sys_prot.NFS_MFLAG_NAMEDATTR) |
				(1 << nfs_sys_prot.NFS_MFLAG_NOACL) |
				(1 << nfs_sys_prot.NFS_MFLAG_NOQUOTA) |
				(1 << nfs_sys_prot.NFS_MFLAG_SKIP_RENEW),
		},
	}
	flags.WriteTo(&attrVals)

	// Request the use of the desired NFSv4 protocol minor version.
	// If no minor version is specified, use the latest version that
	// is supported by the operating system.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_NFS_VERSION
	nfs_sys_prot.WriteNfsMattrNfsVersion(&attrVals, 4)
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_NFS_MINOR_VERSION
	if msg := osConfiguration.MinorVersion; msg != nil {
		nfs_sys_prot.WriteNfsMattrNfsMinorVersion(&attrVals, msg.Value)
	} else {
		nfs_sys_prot.WriteNfsMattrNfsMinorVersion(&attrVals, 0)
	}

	// Raise READ/WRITE/READDIR transfer sizes from macOS's 32 KiB
	// defaults to reduce RPC and context-switch overhead over AF_UNIX.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_READ_SIZE
	nfs_sys_prot.WriteNfsMattrRsize(&attrVals, 256*1024)
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_WRITE_SIZE
	nfs_sys_prot.WriteNfsMattrWsize(&attrVals, 256*1024)
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_READDIR_SIZE
	nfs_sys_prot.WriteNfsMattrReaddirsize(&attrVals, 128*1024)

	// Set attribute caching durations. This needs to be set at
	// mount time, as NFSv4 provides no facilities for conveying
	// this on a per GETATTR response basis.
	attrMask[0] |= (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_REG_MIN) | (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_REG_MAX)
	writeAttributeCachingDuration(&m.leavesAttributeCaching, &attrVals)
	attrMask[0] |= (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_DIR_MIN) | (1 << nfs_sys_prot.NFS_MATTR_ATTRCACHE_DIR_MAX)
	writeAttributeCachingDuration(&m.childDirectoriesAttributeCaching, &attrVals)

	// "ticotsord" is the X/Open Transport Interface (XTI)
	// equivalent of AF_LOCAL with SOCK_STREAM.
	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_SOCKET_TYPE
	nfs_sys_prot.WriteNfsMattrSocketType(&attrVals, "ticotsord")

	if osConfiguration.DeadTimeout != nil {
		if err := osConfiguration.DeadTimeout.CheckValid(); err != nil {
			return util.StatusWrap(err, "Invalid dead timeout")
		}
		deadTimeout := osConfiguration.DeadTimeout.AsDuration()
		if deadTimeout <= 0 {
			return status.Error(codes.InvalidArgument, "Dead timeout must be positive")
		}
		attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_DEAD_TIMEOUT
		writeNfstime32(deadTimeout, &attrVals)
	}

	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_FS_LOCATIONS
	fsLocations := nfs_sys_prot.NfsFsLocations{
		NfslLocation: []nfs_sys_prot.NfsFsLocation{{
			NfslServer: []nfs_sys_prot.NfsFsServer{{
				NfssName:    m.fsName,
				NfssAddress: []string{osConfiguration.SocketPath},
			}},
		}},
	}
	fsLocations.WriteTo(&attrVals)

	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_MNTFLAGS
	nfs_sys_prot.WriteNfsMattrMntflags(&attrVals, unix.MNT_NOATIME)

	attrMask[0] |= 1 << nfs_sys_prot.NFS_MATTR_LOCAL_NFS_PORT
	nfs_sys_prot.WriteNfsMattrLocalNfsPort(&attrVals, osConfiguration.SocketPath)

	if m.leavesAttributeCaching == NoAttributeCaching {
		attrMask[1] |= 1 << (nfs_sys_prot.NFS_MATTR_READLINK_NOCACHE - 32)
		nfs_sys_prot.NFS_READLINK_CACHE_MODE_FULLY_UNCACHED.WriteTo(&attrVals)
	}

	attrMask[1] |= (1 << (nfs_sys_prot.NFS_MATTR_ATTRCACHE_ROOTDIR_MIN - 32)) | (1 << (nfs_sys_prot.NFS_MATTR_ATTRCACHE_ROOTDIR_MAX - 32))
	writeAttributeCachingDuration(&m.rootDirectoryAttributeCaching, &attrVals)

	if osConfiguration.AccessCacheSize > 0 {
		attrMask[1] |= 1 << (nfs_sys_prot.NFS_MATTR_ACCESS_CACHE - 32)
		nfs_sys_prot.WriteNfsMattrAccessCache(&attrVals, osConfiguration.AccessCacheSize)
	}

	// Construct the nfs_mount_args message and serialize it.
	for attrMask[len(attrMask)-1] == 0 {
		attrMask = attrMask[:len(attrMask)-1]
	}
	mountArgs := nfs_sys_prot.NfsMountArgs{
		ArgsVersion:    nfs_sys_prot.NFS_ARGSVERSION_XDR,
		XdrArgsVersion: nfs_sys_prot.NFS_XDRARGS_VERSION_0,
		NfsMountAttrs: nfs_sys_prot.NfsMattr{
			Attrmask: attrMask,
			AttrVals: attrVals.Bytes(),
		},
	}
	mountArgs.ArgsLength = uint32(mountArgs.GetEncodedSizeBytes())

	mountArgsBuf := bytes.NewBuffer(make([]byte, 0, mountArgs.ArgsLength))
	if _, err := mountArgs.WriteTo(mountArgsBuf); err != nil {
		return util.StatusWrap(err, "Failed to marshal NFS mount arguments")
	}

	// Call mount(2) with the serialized nfs_mount_args message.
	mountPath := m.mountPath
	removeStaleMounts(mountPath)
	if err := unix.Mount("nfs", mountPath, unix.MNT_NOATIME, unsafe.Pointer(&mountArgsBuf.Bytes()[0])); err != nil {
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
