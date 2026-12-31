package nfsv4

import (
	"bytes"
	"context"
	"math"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/wire"
	"github.com/prometheus/client_golang/prometheus"
)

// stateIDOtherPrefixLength is the number of bytes of a state ID's
// 'other' field that are set to a constant value. This permits the
// server to detect whether state IDs belong to a previous incarnation
// of the server.
const stateIDOtherPrefixLength = 4

var (
	nfs40ProgramPrometheusMetrics sync.Once

	nfs40ProgramOpenOwnersCreated = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "nfsv4",
			Name:      "nfs40_program_open_owners_created_total",
			Help:      "Number of open-owners created through NFSv4 OPEN operations.",
		},
	)
	nfs40ProgramOpenOwnersRemoved = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "nfsv4",
			Name:      "nfs40_program_open_owners_removed_total",
			Help:      "Number of open-owners removed due to inactivity.",
		},
	)

	nfs40ProgramOpenOwnerFilesCreated = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "nfsv4",
			Name:      "nfs40_program_open_owner_files_created_total",
			Help:      "Number of open-owner files created through NFSv4 OPEN operations.",
		},
	)
	nfs40ProgramOpenOwnerFilesRemoved = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "nfsv4",
			Name:      "nfs40_program_open_owner_files_removed_total",
			Help:      "Number of open-owner files removed, either through NFSv4 CLOSE operations or due to inactivity on the open-owner.",
		},
	)
)

type nfs40Program struct {
	attributesEncoder

	rootFileHandle     nfs40FileHandle
	openedFilesPool    *OpenedFilesPool
	rebootVerifier     nfsv4.Verifier4
	stateIDOtherPrefix [stateIDOtherPrefixLength]byte
	clock              clock.Clock
	enforcedLeaseTime  time.Duration
	securityFlavors    []rpcv2.AuthFlavor

	lock                         sync.Mutex
	now                          time.Time
	randomNumberGenerator        random.SingleThreadedGenerator
	clientsByLongID              map[string]*nfs40ClientState
	clientConfirmationsByKey     map[clientConfirmationKey]*clientConfirmationState
	clientConfirmationsByShortID map[nfsv4.Clientid4]*clientConfirmationState
	openOwnerFilesByOther        map[regularStateIDOther]*nfs40OpenOwnerFileState
	lockOwnerFilesByOther        map[regularStateIDOther]*nfs40LockOwnerFileState
	idleClientConfirmations      clientConfirmationState
	unusedOpenOwners             nfs40OpenOwnerState
}

// NewNFS40Program creates an nfsv4.Nfs4Program that forwards all
// operations to a virtual file system. It implements most of the
// features of NFSv4.0.
//
// Arguments refer to a buffer that is reused after the request
// completes. Any state that outlives the request, such as the names of
// lock-owners, must therefore be cloned.
func NewNFS40Program(
	rootDirectory virtual.Directory,
	openedFilesPool *OpenedFilesPool,
	randomNumberGenerator random.SingleThreadedGenerator,
	rebootVerifier nfsv4.Verifier4,
	stateIDOtherPrefix [stateIDOtherPrefixLength]byte,
	clock clock.Clock,
	enforcedLeaseTime, announcedLeaseTime time.Duration,
	pathFormat path.Format,
	securityFlavors []rpcv2.AuthFlavor,
) nfsv4.Nfs4Program {
	nfs40ProgramPrometheusMetrics.Do(func() {
		prometheus.MustRegister(nfs40ProgramOpenOwnersCreated)
		prometheus.MustRegister(nfs40ProgramOpenOwnersRemoved)

		prometheus.MustRegister(nfs40ProgramOpenOwnerFilesCreated)
		prometheus.MustRegister(nfs40ProgramOpenOwnerFilesRemoved)
	})

	var attributes virtual.Attributes
	rootDirectory.VirtualGetAttributes(context.Background(), virtual.AttributesMaskFileHandle, &attributes)
	p := &nfs40Program{
		attributesEncoder: attributesEncoder{
			supportedAttributes: nfs40SupportedAttributes[:],
			announcedLeaseTime:  nfsv4.NfsLease4(announcedLeaseTime.Seconds()),
			pathFormat:          pathFormat,
		},
		rootFileHandle: nfs40FileHandle{
			handle: attributes.GetFileHandle(),
			node:   virtual.DirectoryChild{}.FromDirectory(rootDirectory),
		},
		openedFilesPool:    openedFilesPool,
		rebootVerifier:     rebootVerifier,
		stateIDOtherPrefix: stateIDOtherPrefix,
		clock:              clock,
		enforcedLeaseTime:  enforcedLeaseTime,
		securityFlavors:    securityFlavors,

		randomNumberGenerator:        randomNumberGenerator,
		clientsByLongID:              map[string]*nfs40ClientState{},
		clientConfirmationsByKey:     map[clientConfirmationKey]*clientConfirmationState{},
		clientConfirmationsByShortID: map[nfsv4.Clientid4]*clientConfirmationState{},
		openOwnerFilesByOther:        map[regularStateIDOther]*nfs40OpenOwnerFileState{},
		lockOwnerFilesByOther:        map[regularStateIDOther]*nfs40LockOwnerFileState{},
	}
	p.idleClientConfirmations.previousIdle = &p.idleClientConfirmations
	p.idleClientConfirmations.nextIdle = &p.idleClientConfirmations
	p.unusedOpenOwners.previousUnused = &p.unusedOpenOwners
	p.unusedOpenOwners.nextUnused = &p.unusedOpenOwners
	return p
}

func (*nfs40Program) NfsV4Nfsproc4Null(ctx context.Context) error {
	return nil
}

func (p *nfs40Program) NfsV4Nfsproc4Compound(ctx context.Context, arguments nfsv4.Compound4args, compoundRes nfsv4.Compound4resWriter) error {
	compoundRes.Tag(arguments.Tag)
	resarray := compoundRes.AfterTag().Resarray()
	if arguments.Minorversion != 0 {
		compoundRes.SetStatus(nfsv4.NFS4ERR_MINOR_VERS_MISMATCH)
		return nil
	}

	// Create compound state and process all operations sequentially
	// against it.
	//
	// Operations returning a union write the arm of the response
	// for the successful case themselves. If they fail, it is
	// replaced by an arm that merely contains the status.
	state := compoundState{program: p}
	status := nfsv4.NFS4_OK
	argarray := arguments.Argarray
	for operation, ok := argarray.Next(); ok && status == nfsv4.NFS4_OK; operation, ok = argarray.Next() {
		resop := resarray.Add()
		switch operation.GetArgop() {
		case nfsv4.OP_ACCESS:
			args, _ := operation.AsOP_ACCESS()
			res := resop.OP_ACCESS()
			if status = state.opAccess(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_CLOSE:
			args, _ := operation.AsOP_CLOSE()
			res := resop.OP_CLOSE()
			if status = state.opClose(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_COMMIT:
			res := resop.OP_COMMIT()
			if status = state.opCommit(res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_CREATE:
			args, _ := operation.AsOP_CREATE()
			res := resop.OP_CREATE()
			if status = state.opCreate(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_DELEGPURGE:
			status = state.opDelegpurge()
			resop.OP_DELEGPURGE(nfsv4.Delegpurge4res{Status: status})
		case nfsv4.OP_DELEGRETURN:
			status = state.opDelegreturn()
			resop.OP_DELEGRETURN(nfsv4.Delegreturn4res{Status: status})
		case nfsv4.OP_GETATTR:
			args, _ := operation.AsOP_GETATTR()
			res := resop.OP_GETATTR()
			if status = state.opGetattr(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_GETFH:
			res := resop.OP_GETFH()
			if status = state.opGetfh(res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_LINK:
			args, _ := operation.AsOP_LINK()
			res := resop.OP_LINK()
			if status = state.opLink(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_LOCK:
			args, _ := operation.AsOP_LOCK()
			res := resop.OP_LOCK()
			if status = state.opLock(&args, res); status != nfsv4.NFS4_OK && status != nfsv4.NFS4ERR_DENIED {
				res.Default(status)
			}
		case nfsv4.OP_LOCKT:
			args, _ := operation.AsOP_LOCKT()
			res := resop.OP_LOCKT()
			if status = state.opLockt(&args, res); status != nfsv4.NFS4_OK && status != nfsv4.NFS4ERR_DENIED {
				res.Default(status)
			}
		case nfsv4.OP_LOCKU:
			args, _ := operation.AsOP_LOCKU()
			res := resop.OP_LOCKU()
			if status = state.opLocku(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_LOOKUP:
			args, _ := operation.AsOP_LOOKUP()
			status = state.opLookup(ctx, &args)
			resop.OP_LOOKUP(nfsv4.Lookup4res{Status: status})
		case nfsv4.OP_LOOKUPP:
			status = state.opLookupp(ctx)
			resop.OP_LOOKUPP(nfsv4.Lookupp4res{Status: status})
		case nfsv4.OP_NVERIFY:
			args, _ := operation.AsOP_NVERIFY()
			status = state.opNverify(ctx, &args)
			resop.OP_NVERIFY(nfsv4.Nverify4res{Status: status})
		case nfsv4.OP_OPEN:
			args, _ := operation.AsOP_OPEN()
			res := resop.OP_OPEN()
			if status = state.opOpen(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_OPENATTR:
			args, _ := operation.AsOP_OPENATTR()
			status = state.opOpenattr(ctx, &args)
			resop.OP_OPENATTR(nfsv4.Openattr4res{Status: status})
		case nfsv4.OP_OPEN_CONFIRM:
			args, _ := operation.AsOP_OPEN_CONFIRM()
			res := resop.OP_OPEN_CONFIRM()
			if status = state.opOpenConfirm(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_OPEN_DOWNGRADE:
			args, _ := operation.AsOP_OPEN_DOWNGRADE()
			res := resop.OP_OPEN_DOWNGRADE()
			if status = state.opOpenDowngrade(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_PUTFH:
			args, _ := operation.AsOP_PUTFH()
			status = state.opPutfh(&args)
			resop.OP_PUTFH(nfsv4.Putfh4res{Status: status})
		case nfsv4.OP_PUTPUBFH:
			status = state.opPutpubfh()
			resop.OP_PUTPUBFH(nfsv4.Putpubfh4res{Status: status})
		case nfsv4.OP_PUTROOTFH:
			status = state.opPutrootfh()
			resop.OP_PUTROOTFH(nfsv4.Putrootfh4res{Status: status})
		case nfsv4.OP_READ:
			args, _ := operation.AsOP_READ()
			res := resop.OP_READ()
			if status = state.opRead(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_READDIR:
			args, _ := operation.AsOP_READDIR()
			res := resop.OP_READDIR()
			if status = state.opReaddir(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_READLINK:
			res := resop.OP_READLINK()
			if status = state.opReadlink(ctx, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_RELEASE_LOCKOWNER:
			args, _ := operation.AsOP_RELEASE_LOCKOWNER()
			status = state.opReleaseLockowner(&args)
			resop.OP_RELEASE_LOCKOWNER(nfsv4.ReleaseLockowner4res{Status: status})
		case nfsv4.OP_REMOVE:
			args, _ := operation.AsOP_REMOVE()
			res := resop.OP_REMOVE()
			if status = state.opRemove(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_RENAME:
			args, _ := operation.AsOP_RENAME()
			res := resop.OP_RENAME()
			if status = state.opRename(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_RENEW:
			args, _ := operation.AsOP_RENEW()
			status = state.opRenew(&args)
			resop.OP_RENEW(nfsv4.Renew4res{Status: status})
		case nfsv4.OP_RESTOREFH:
			status = state.opRestorefh()
			resop.OP_RESTOREFH(nfsv4.Restorefh4res{Status: status})
		case nfsv4.OP_SAVEFH:
			status = state.opSavefh()
			resop.OP_SAVEFH(nfsv4.Savefh4res{Status: status})
		case nfsv4.OP_SECINFO:
			args, _ := operation.AsOP_SECINFO()
			res := resop.OP_SECINFO()
			if status = state.opSecinfo(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_SETATTR:
			args, _ := operation.AsOP_SETATTR()
			status = state.opSetattr(ctx, &args)
			res := resop.OP_SETATTR()
			res.SetStatus(status)
			attrsset := res.Attrsset()
			if status == nfsv4.NFS4_OK {
				attrsset.AddAll(args.ObjAttributes.Attrmask)
			}
		case nfsv4.OP_SETCLIENTID:
			args, _ := operation.AsOP_SETCLIENTID()
			res := resop.OP_SETCLIENTID()
			if status = state.opSetclientid(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_SETCLIENTID_CONFIRM:
			args, _ := operation.AsOP_SETCLIENTID_CONFIRM()
			status = state.opSetclientidConfirm(&args)
			resop.OP_SETCLIENTID_CONFIRM(nfsv4.SetclientidConfirm4res{Status: status})
		case nfsv4.OP_VERIFY:
			args, _ := operation.AsOP_VERIFY()
			status = state.opVerify(ctx, &args)
			resop.OP_VERIFY(nfsv4.Verify4res{Status: status})
		case nfsv4.OP_WRITE:
			args, _ := operation.AsOP_WRITE()
			res := resop.OP_WRITE()
			if status = state.opWrite(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		default:
			status = nfsv4.NFS4ERR_OP_ILLEGAL
			resop.OP_ILLEGAL(nfsv4.Illegal4res{Status: status})
		}
	}
	compoundRes.SetStatus(status)
	return nil
}

// enter acquires the lock on the NFSv4 server. After acquiring the
// lock, it cleans up state belonging to clients and open-owners that
// have stopped contacting the server.
func (p *nfs40Program) enter() {
	for {
		now := p.clock.Now()
		p.lock.Lock()
		if p.now.Before(now) {
			p.now = now
		}

		// Remove clients that have not renewed their state in
		// some time. Close all of the files and release all
		// locks owned by these clients.
		var ll leavesToClose
		minimumLastSeen := p.now.Add(-p.enforcedLeaseTime)
		for p.idleClientConfirmations.nextIdle != &p.idleClientConfirmations && p.idleClientConfirmations.nextIdle.lastSeen.Before(minimumLastSeen) {
			p.idleClientConfirmations.nextIdle.remove(p, &ll)
		}

		// Remove open-owners that no longer have any open files
		// associated with them, or are unconfirmed, and have
		// not been used for some time. If the client decides to
		// use the same open-owner once again, the next OPEN
		// operation will need to be confirmed using
		// OPEN_CONFIRM.
		for p.unusedOpenOwners.nextUnused != &p.unusedOpenOwners && p.unusedOpenOwners.nextUnused.lastUsed.Before(minimumLastSeen) {
			p.unusedOpenOwners.nextUnused.remove(p, &ll)
		}

		// If the code above ended up yielding files that need
		// to be closed, we close the files and retry.
		if ll.empty() {
			return
		}
		p.lock.Unlock()
		ll.closeAll()
	}
}

func (p *nfs40Program) leave() {
	p.lock.Unlock()
}

// getConfirmedClientByShortID looks up a confirmed client by short
// client ID.
func (p *nfs40Program) getConfirmedClientByShortID(shortID nfsv4.Clientid4) (*confirmedClientState, nfsv4.Nfsstat4) {
	clientConfirmation, ok := p.clientConfirmationsByShortID[shortID]
	if !ok {
		return nil, nfsv4.NFS4ERR_STALE_CLIENTID
	}
	confirmedClient := clientConfirmation.client.confirmed
	if confirmedClient == nil || confirmedClient.confirmation != clientConfirmation {
		return nil, nfsv4.NFS4ERR_STALE_CLIENTID
	}
	return confirmedClient, nfsv4.NFS4_OK
}

// getOpenOwnerByOtherForTransaction looks up an open-owner by
// open-owner state ID. It waits for any existing transactions to
// complete. This makes it possible to start a new transaction.
func (p *nfs40Program) getOpenOwnerByOtherForTransaction(other regularStateIDOther) (*nfs40OpenOwnerState, nfsv4.Nfsstat4) {
	for {
		oofs, ok := p.openOwnerFilesByOther[other]
		if !ok {
			return nil, nfsv4.NFS4ERR_BAD_STATEID
		}
		if oos := oofs.openOwner; oos.waitForCurrentTransactionCompletion(p) {
			return oos, nfsv4.NFS4_OK
		}
	}
}

// getLockOwnerByOtherForTransaction looks up a lock-owner by lock-owner
// state ID, for the purpose of starting a new transaction.
//
// Unlike getOpenOwnerByOtherForTransaction() it does not need to wait
// for other transactions to complete, as we don't need to support any
// blocking operations against locks.
func (p *nfs40Program) getLockOwnerByOtherForTransaction(other regularStateIDOther) (*nfs40LockOwnerState, nfsv4.Nfsstat4) {
	lofs, ok := p.lockOwnerFilesByOther[other]
	if !ok {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	return lofs.lockOwner, nfsv4.NFS4_OK
}

// newRegularStateID allocates a new open-owner or lock-owner state ID.
func (p *nfs40Program) newRegularStateID(seqID nfsv4.Seqid4) (stateID nfs40RegularStateID) {
	stateID.seqID = seqID
	p.randomNumberGenerator.Read(stateID.other[:])
	return stateID
}

// internalizeStateID converts a state ID that's provided as part of a
// request to the format that's used internally.
//
// This method returns false when the provided state ID is special (i.e.,
// an anonymous state ID or READ bypass state ID).
func (p *nfs40Program) internalizeStateID(stateID *nfsv4.Stateid4) (nfs40RegularStateID, bool, nfsv4.Nfsstat4) {
	switch stateID.Other {
	case [nfsv4.NFS4_OTHER_SIZE]byte{}:
		// Anonymous state ID.
		if stateID.Seqid != 0 {
			return nfs40RegularStateID{}, false, nfsv4.NFS4ERR_BAD_STATEID
		}
		return nfs40RegularStateID{}, false, nfsv4.NFS4_OK
	case [...]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}:
		// READ bypass state ID.
		if stateID.Seqid != 0xffffffff {
			return nfs40RegularStateID{}, false, nfsv4.NFS4ERR_BAD_STATEID
		}
		return nfs40RegularStateID{}, false, nfsv4.NFS4_OK
	default:
		// Regular state ID. Only permit state IDs with a given
		// prefix, so that we can accurately distinguish between
		// NFS4ERR_STALE_STATEID and NFS4ERR_BAD_STATEID.
		var prefix [stateIDOtherPrefixLength]byte
		copy(prefix[:], stateID.Other[:])
		if prefix != p.stateIDOtherPrefix {
			// State ID is from before a reboot/restart.
			return nfs40RegularStateID{}, false, nfsv4.NFS4ERR_STALE_STATEID
		}
		internalStateID := nfs40RegularStateID{seqID: stateID.Seqid}
		copy(internalStateID.other[:], stateID.Other[stateIDOtherPrefixLength:])
		return internalStateID, true, nfsv4.NFS4_OK
	}
}

// internalizeRegularStateID is identical to internalizeStateID, except
// that it denies the use of special state IDs.
func (p *nfs40Program) internalizeRegularStateID(stateID *nfsv4.Stateid4) (nfs40RegularStateID, nfsv4.Nfsstat4) {
	internalStateID, isRegular, st := p.internalizeStateID(stateID)
	if st != nfsv4.NFS4_OK {
		return nfs40RegularStateID{}, st
	}
	if !isRegular {
		return nfs40RegularStateID{}, nfsv4.NFS4ERR_BAD_STATEID
	}
	return internalStateID, nfsv4.NFS4_OK
}

// externalizeStateID converts a regular state ID that's encoded in the
// internal format to the format used by the NFSv4 protocol.
func (p *nfs40Program) externalizeStateID(stateID nfs40RegularStateID) nfsv4.Stateid4 {
	externalStateID := nfsv4.Stateid4{Seqid: stateID.seqID}
	copy(externalStateID.Other[:], p.stateIDOtherPrefix[:])
	copy(externalStateID.Other[stateIDOtherPrefixLength:], stateID.other[:])
	return externalStateID
}

// nfs40SupportedAttributes is the value of FATTR4_SUPPORTED_ATTRS that
// is announced to clients.
var nfs40SupportedAttributes = [...]uint32{
	(1 << nfsv4.FATTR4_SUPPORTED_ATTRS) |
		(1 << nfsv4.FATTR4_TYPE) |
		(1 << nfsv4.FATTR4_FH_EXPIRE_TYPE) |
		(1 << nfsv4.FATTR4_CHANGE) |
		(1 << nfsv4.FATTR4_SIZE) |
		(1 << nfsv4.FATTR4_LINK_SUPPORT) |
		(1 << nfsv4.FATTR4_SYMLINK_SUPPORT) |
		(1 << nfsv4.FATTR4_NAMED_ATTR) |
		(1 << nfsv4.FATTR4_FSID) |
		(1 << nfsv4.FATTR4_UNIQUE_HANDLES) |
		(1 << nfsv4.FATTR4_LEASE_TIME) |
		(1 << nfsv4.FATTR4_RDATTR_ERROR) |
		(1 << nfsv4.FATTR4_FILEHANDLE) |
		(1 << nfsv4.FATTR4_FILEID),
	(1 << (nfsv4.FATTR4_MODE - 32)) |
		(1 << (nfsv4.FATTR4_NUMLINKS - 32)) |
		(1 << (nfsv4.FATTR4_OWNER - 32)) |
		(1 << (nfsv4.FATTR4_OWNER_GROUP - 32)) |
		(1 << (nfsv4.FATTR4_RAWDEV - 32)) |
		(1 << (nfsv4.FATTR4_TIME_ACCESS - 32)) |
		(1 << (nfsv4.FATTR4_TIME_ACCESS_SET - 32)) |
		(1 << (nfsv4.FATTR4_TIME_METADATA - 32)) |
		(1 << (nfsv4.FATTR4_TIME_MODIFY - 32)) |
		(1 << (nfsv4.FATTR4_TIME_MODIFY_SET - 32)),
}

// attributesEncoder converts attributes of files to the NFSv4 wire
// format. It is shared by the NFSv4.0 and NFSv4.1 servers, which only
// differ in terms of the attributes they support.
type attributesEncoder struct {
	supportedAttributes []uint32
	announcedLeaseTime  nfsv4.NfsLease4
	pathFormat          path.Format
}

// attributeBitmap is a decoded copy of the parts of a bitmap4 that refer
// to attributes that are known by this implementation.
type attributeBitmap struct {
	// Attributes 0 to 31, 32 to 63, and 64 to 95.
	words [3]uint32
	// Whether any attributes 96 or higher are present.
	hasHigherAttributes bool
}

func newAttributeBitmap(in nfsv4.Bitmap4) (out attributeBitmap) {
	for i := 0; ; i++ {
		word, ok := in.Next()
		if !ok {
			return out
		}
		if i < len(out.words) {
			out.words[i] = word
		} else if word != 0 {
			out.hasHigherAttributes = true
		}
	}
}

// getReportedAttributes returns the subset of requested attributes that
// writeAttributes() is capable of emitting.
func (ae *attributesEncoder) getReportedAttributes(attributes *virtual.Attributes, attrRequest *attributeBitmap) (attrMask [3]uint32) {
	for i, supportedAttributes := range ae.supportedAttributes {
		attrMask[i] = attrRequest.words[i] & supportedAttributes
	}

	// Attributes that are write-only, or are only returned by
	// READDIR if attributes can't be obtained.
	attrMask[0] &^= 1 << nfsv4.FATTR4_RDATTR_ERROR
	attrMask[1] &^= (1 << (nfsv4.FATTR4_TIME_ACCESS_SET - 32)) | (1 << (nfsv4.FATTR4_TIME_MODIFY_SET - 32))

	if _, ok := attributes.GetPermissions(); !ok {
		attrMask[1] &^= 1 << (nfsv4.FATTR4_MODE - 32)
	}
	return attrMask
}

// writeAttributes converts file attributes returned by the virtual file
// system into the NFSv4 wire format. The provided bitmask must have been
// obtained by calling getReportedAttributes().
func (ae *attributesEncoder) writeAttributes(attributes *virtual.Attributes, attrMask [3]uint32, e *wire.Encoder) {
	var idBuffer [10]byte
	if f := attrMask[0]; f != 0 {
		// Attributes 0 to 31.
		if f&(1<<nfsv4.FATTR4_SUPPORTED_ATTRS) != 0 {
			nfsv4.NewFattr4SupportedAttrsWriter(e).Add(ae.supportedAttributes...)
		}
		if f&(1<<nfsv4.FATTR4_TYPE) != 0 {
			nfsv4.EncodeNfsFtype4(e, attributesToNfsFtype4(attributes))
		}
		if f&(1<<nfsv4.FATTR4_FH_EXPIRE_TYPE) != 0 {
			// Using HandleResolver, we can resolve any
			// object in the file system until it is removed
			// from the file system.
			nfsv4.EncodeUint32T(e, nfsv4.FH4_PERSISTENT)
		}
		if f&(1<<nfsv4.FATTR4_CHANGE) != 0 {
			nfsv4.EncodeChangeid4(e, attributes.GetChangeID())
		}
		if f&(1<<nfsv4.FATTR4_SIZE) != 0 {
			if sizeBytes, ok := attributes.GetSizeBytes(); ok {
				nfsv4.EncodeUint64T(e, sizeBytes)
			} else if symlinkTarget, ok := attributes.GetSymlinkTarget(); ok {
				if link, ok := pathParserToLinktext4(symlinkTarget, ae.pathFormat); ok {
					nfsv4.EncodeUint64T(e, uint64(len(link)))
				} else {
					nfsv4.EncodeUint64T(e, 1)
				}
			} else {
				panic("FATTR4_SIZE is a required attribute")
			}
		}
		if f&(1<<nfsv4.FATTR4_LINK_SUPPORT) != 0 {
			e.Bool(true)
		}
		if f&(1<<nfsv4.FATTR4_SYMLINK_SUPPORT) != 0 {
			e.Bool(true)
		}
		if f&(1<<nfsv4.FATTR4_NAMED_ATTR) != 0 {
			e.Bool(attributes.GetHasNamedAttributes())
		}
		if f&(1<<nfsv4.FATTR4_FSID) != 0 {
			nfsv4.EncodeFsid4(e, nfsv4.Fsid4{
				Major: 1,
				Minor: 1,
			})
		}
		if f&(1<<nfsv4.FATTR4_UNIQUE_HANDLES) != 0 {
			e.Bool(true)
		}
		if f&(1<<nfsv4.FATTR4_LEASE_TIME) != 0 {
			nfsv4.EncodeNfsLease4(e, ae.announcedLeaseTime)
		}
		if f&(1<<nfsv4.FATTR4_FILEHANDLE) != 0 {
			nfsv4.EncodeNfsFh4(e, attributes.GetFileHandle())
		}
		if f&(1<<nfsv4.FATTR4_FILEID) != 0 {
			nfsv4.EncodeUint64T(e, attributes.GetInodeNumber())
		}
	}
	if f := attrMask[1]; f != 0 {
		// Attributes 32 to 63.
		if f&(1<<(nfsv4.FATTR4_MODE-32)) != 0 {
			if permissions, ok := attributes.GetPermissions(); ok {
				nfsv4.EncodeMode4(e, permissions.ToMode())
			}
		}
		if f&(1<<(nfsv4.FATTR4_NUMLINKS-32)) != 0 {
			nfsv4.EncodeUint32T(e, attributes.GetLinkCount())
		}
		if f&(1<<(nfsv4.FATTR4_OWNER-32)) != 0 {
			// The macOS NFSv4 driver requires that if
			// FATTR4_OWNER is a supported attribute, all
			// files in the file system report it.
			var v []byte
			if ownerUserID, ok := attributes.GetOwnerUserID(); ok {
				v = strconv.AppendUint(idBuffer[:0], uint64(ownerUserID), 10)
			}
			nfsv4.EncodeUtf8strMixed(e, v)
		}
		if f&(1<<(nfsv4.FATTR4_OWNER_GROUP-32)) != 0 {
			var v []byte
			if ownerGroupID, ok := attributes.GetOwnerGroupID(); ok {
				v = strconv.AppendUint(idBuffer[:0], uint64(ownerGroupID), 10)
			}
			nfsv4.EncodeUtf8strMixed(e, v)
		}
		if f&(1<<(nfsv4.FATTR4_RAWDEV-32)) != 0 {
			var sd nfsv4.Specdata4
			if devNum, ok := attributes.GetDeviceNumber(); ok {
				maj, min := devNum.ToMajorMinor()
				sd = nfsv4.Specdata4{Specdata1: maj, Specdata2: min}
			}
			nfsv4.EncodeSpecdata4(e, sd)
		}
		if f&(1<<(nfsv4.FATTR4_TIME_ACCESS-32)) != 0 {
			t := deterministicNfstime4
			if lastAccessTime, ok := attributes.GetLastAccessTime(); ok {
				t = timeToNfstime4(lastAccessTime)
			}
			nfsv4.EncodeNfstime4(e, t)
		}
		if f&(1<<(nfsv4.FATTR4_TIME_METADATA-32)) != 0 {
			t := deterministicNfstime4
			if lastStatusChangeTime, ok := attributes.GetLastStatusChangeTime(); ok {
				t = timeToNfstime4(lastStatusChangeTime)
			}
			nfsv4.EncodeNfstime4(e, t)
		}
		if f&(1<<(nfsv4.FATTR4_TIME_MODIFY-32)) != 0 {
			t := deterministicNfstime4
			if lastDataModificationTime, ok := attributes.GetLastDataModificationTime(); ok {
				t = timeToNfstime4(lastDataModificationTime)
			}
			nfsv4.EncodeNfstime4(e, t)
		}
	}
	if f := attrMask[2]; f != 0 {
		// Attributes 64 to 95.
		if f&(1<<(nfsv4.FATTR4_SUPPATTR_EXCLCREAT-64)) != 0 {
			// Considering that the NFSv4.1 server always
			// announces sessions to be persistent, clients
			// should never use EXCLUSIVE4_1. We therefore
			// don't need to announce any supported
			// attributes.
			nfsv4.NewFattr4SuppattrExclcreatWriter(e)
		}
	}
}

// writeFattr4 converts attributes returned by the virtual file system
// layer to an NFSv4 fattr4 structure. As required by the protocol,
// attributes are stored in the order of the FATTR4_* constants.
func (ae *attributesEncoder) writeFattr4(attributes *virtual.Attributes, attrRequest nfsv4.Bitmap4, fattr nfsv4.Fattr4Writer) {
	attrRequestBitmap := newAttributeBitmap(attrRequest)
	attrMask := ae.getReportedAttributes(attributes, &attrRequestBitmap)
	attrMaskWriter := fattr.Attrmask()
	for i := 0; i < attrRequest.Len(); i++ {
		if i < len(attrMask) {
			attrMaskWriter.Add(attrMask[i])
		} else {
			attrMaskWriter.Add(0)
		}
	}
	attrValsWriter := fattr.AfterAttrmask()
	ae.writeAttributes(attributes, attrMask, attrValsWriter.BeginAttrVals())
	attrValsWriter.EndAttrVals()
}

// compareAttributes compares the attributes of a file against values
// provided by the client. It returns NFS4ERR_SAME, NFS4ERR_NOT_SAME, or
// any other error if the provided values are malformed.
func (ae *attributesEncoder) compareAttributes(ctx context.Context, node virtual.Node, fattr *nfsv4.Fattr4) nfsv4.Nfsstat4 {
	attrRequest := newAttributeBitmap(fattr.Attrmask)
	var attributes virtual.Attributes
	node.VirtualGetAttributes(ctx, attrRequestToAttributesMask(&attrRequest), &attributes)
	attrMask := ae.getReportedAttributes(&attributes, &attrRequest)
	if attrMask != attrRequest.words || attrRequest.hasHigherAttributes {
		// One or more of the provided attributes were not
		// generated. This either means that the client provided
		// unsupported attributes or ones that are write-only.
		if attrRequest.words[0]&(1<<nfsv4.FATTR4_RDATTR_ERROR) != 0 {
			return nfsv4.NFS4ERR_INVAL
		}
		return nfsv4.NFS4ERR_ATTRNOTSUPP
	}

	var e wire.Encoder
	ae.writeAttributes(&attributes, attrMask, &e)
	if expected := e.Bytes(); bytes.Equal(expected, fattr.AttrVals) {
		return nfsv4.NFS4ERR_SAME
	} else if bytes.HasPrefix(expected, fattr.AttrVals) || bytes.HasPrefix(fattr.AttrVals, expected) {
		// Provided attributes are truncated, or contain
		// trailing data.
		return nfsv4.NFS4ERR_BADXDR
	}
	return nfsv4.NFS4ERR_NOT_SAME
}

// nfs40RegularStateID is an internal representation of non-special
// open-owner or lock-owner state IDs.
type nfs40RegularStateID struct {
	seqID nfsv4.Seqid4
	other regularStateIDOther
}

// regularStateIDOther is an internal representation of the 'other'
// field of non-special open-owner or lock-owner state IDs.
type regularStateIDOther [nfsv4.NFS4_OTHER_SIZE - stateIDOtherPrefixLength]byte

// compoundState contains the state that needs to be tracked during the
// lifetime of a single NFSv4 COMPOUND procedure. It provides
// implementations of each of the operations contained in the COMPOUND
// procedure.
type compoundState struct {
	program *nfs40Program

	currentFileHandle nfs40FileHandle
	savedFileHandle   nfs40FileHandle
}

// openedLeaf is a leaf that has been obtained through getOpenedLeaf().
// It must be closed after performing the I/O operation.
type openedLeaf struct {
	virtual.Leaf

	shareAccess virtual.ShareMask

	// Only set if the client provided a regular state ID.
	openOwnerFile      *nfs40OpenOwnerFileState
	clientConfirmation *clientConfirmationState
}

func (ol *openedLeaf) close(p *nfs40Program) {
	oofs := ol.openOwnerFile
	if oofs == nil {
		ol.VirtualClose(ol.shareAccess)
		return
	}

	var ll leavesToClose
	p.enter()
	oofs.downgradeShareAccess(&ol.shareAccess, 0, &ll)
	ol.clientConfirmation.release(p)
	p.leave()
	ll.closeAll()
}

// getOpenOwnerFileByStateID obtains an open-owner file by open state
// ID. It also checks whether the open state ID corresponds to the
// current file handle, and that the client provided sequence ID matches
// the server's value.
func (s *compoundState) getOpenOwnerFileByStateID(stateID nfs40RegularStateID, allowUnconfirmed bool) (*nfs40OpenOwnerFileState, nfsv4.Nfsstat4) {
	p := s.program
	oofs, ok := p.openOwnerFilesByOther[stateID.other]
	if !ok {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if !s.currentFileHandle.node.IsSet() {
		return nil, nfsv4.NFS4ERR_NOFILEHANDLE
	}
	if oofs.shareAccess == 0 {
		// File has already been closed.
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if !bytes.Equal(s.currentFileHandle.handle, oofs.openedFile.GetHandle()) {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if !oofs.openOwner.confirmed && !allowUnconfirmed {
		// The state ID was returned by a previous OPEN call
		// that still requires a call to OPEN_CONFIRM. We should
		// treat the state ID as non-existent until OPEN_CONFIRM
		// has been called.
		//
		// More details: RFC 7530, section 16.18.5, paragraph 6.
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if st := nfs40CompareStateSeqID(stateID.seqID, oofs.stateID.seqID); st != nfsv4.NFS4_OK {
		return nil, st
	}
	return oofs, nfsv4.NFS4_OK
}

// getLockOwnerFileByStateID obtains a lock-owner file by state ID. It
// also checks whether the lock state ID corresponds to the current file
// handle, and that the client provided sequence ID matches the server's
// value.
func (s *compoundState) getLockOwnerFileByStateID(stateID nfs40RegularStateID) (*nfs40LockOwnerFileState, nfsv4.Nfsstat4) {
	p := s.program
	lofs, ok := p.lockOwnerFilesByOther[stateID.other]
	if !ok {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if !s.currentFileHandle.node.IsSet() {
		return nil, nfsv4.NFS4ERR_NOFILEHANDLE
	}
	if !bytes.Equal(s.currentFileHandle.handle, lofs.openOwnerFile.openedFile.GetHandle()) {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if st := nfs40CompareStateSeqID(stateID.seqID, lofs.stateID.seqID); st != nfsv4.NFS4_OK {
		return nil, st
	}
	return lofs, nfsv4.NFS4_OK
}

// getOpenedLeaf is used by READ and WRITE operations to obtain an
// opened leaf corresponding to a file handle and state ID.
//
// When a special state ID is provided, it ensures the file is
// temporarily opened for the duration of the operation. When a
// non-special state ID is provided, it ensures that the file was
// originally opened with the correct share access mask.
func (s *compoundState) getOpenedLeaf(ctx context.Context, stateID *nfsv4.Stateid4, shareAccess virtual.ShareMask) (openedLeaf, nfsv4.Nfsstat4) {
	p := s.program
	internalStateID, isRegular, st := p.internalizeStateID(stateID)
	if st != nfsv4.NFS4_OK {
		return openedLeaf{}, st
	}
	if isRegular {
		return s.getOpenedLeafWithRegularStateID(internalStateID, shareAccess)
	}

	// Client provided the anonymous state ID or READ bypass state
	// ID. Temporarily open the file to perform the operation.
	currentLeaf, st := s.currentFileHandle.getLeaf()
	if st != nfsv4.NFS4_OK {
		return openedLeaf{}, st
	}
	if vs := currentLeaf.VirtualOpenSelf(
		ctx,
		shareAccess,
		&virtual.OpenExistingOptions{},
		0,
		&virtual.Attributes{},
	); vs != virtual.StatusOK {
		return openedLeaf{}, toNFSv4Status(vs)
	}
	return openedLeaf{
		Leaf:        currentLeaf,
		shareAccess: shareAccess,
	}, nfsv4.NFS4_OK
}

// getOpenedLeafWithRegularStateID is used by READ, SETATTR and WRITE
// operations to obtain an opened leaf corresponding to a file handle
// and regular state ID.
func (s *compoundState) getOpenedLeafWithRegularStateID(stateID nfs40RegularStateID, shareAccess virtual.ShareMask) (openedLeaf, nfsv4.Nfsstat4) {
	p := s.program
	p.enter()
	defer p.leave()

	oofs, st := s.getOpenOwnerFileByStateID(stateID, false)
	switch st {
	case nfsv4.NFS4_OK:
		if shareAccess&^oofs.shareAccess != 0 {
			// Attempting to write to a file opened for
			// reading, or vice versa.
			return openedLeaf{}, nfsv4.NFS4ERR_OPENMODE
		}
	case nfsv4.NFS4ERR_BAD_STATEID:
		// Client may have provided a lock state ID.
		lofs, st := s.getLockOwnerFileByStateID(stateID)
		if st != nfsv4.NFS4_OK {
			return openedLeaf{}, st
		}
		oofs = lofs.openOwnerFile
		if shareAccess&^lofs.shareAccess != 0 {
			// Attempted to write to a file that was opened
			// for reading at the time the lock-owner state
			// was established, or vice versa.
			//
			// More details: RFC 7530, section 9.1.6,
			// paragraph 7.
			return openedLeaf{}, nfsv4.NFS4ERR_OPENMODE
		}
	default:
		return openedLeaf{}, st
	}

	// Ensure that both the client and file are not released while
	// the I/O operation is taking place.
	clientConfirmation := oofs.openOwner.confirmedClient.confirmation
	clientConfirmation.hold(p)
	return openedLeaf{
		Leaf:               oofs.openedFile.GetLeaf(),
		shareAccess:        oofs.shareCount.clone(shareAccess),
		openOwnerFile:      oofs,
		clientConfirmation: clientConfirmation,
	}, nfsv4.NFS4_OK
}

// verifyAttributes is the common implementation of the VERIFY and
// NVERIFY operations.
func (s *compoundState) verifyAttributes(ctx context.Context, fattr *nfsv4.Fattr4) nfsv4.Nfsstat4 {
	currentNode, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}

	return s.program.compareAttributes(ctx, currentNode, fattr)
}

func (s *compoundState) opAccess(ctx context.Context, args *nfsv4.Access4args, res nfsv4.Access4resWriter) nfsv4.Nfsstat4 {
	currentNode, isDirectory, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}

	// Depending on whether the node is a directory or a leaf, we
	// need to report different NFSv4 acccess permissions.
	readMask := uint32(nfsv4.ACCESS4_READ)
	writeMask := uint32(nfsv4.ACCESS4_EXTEND | nfsv4.ACCESS4_MODIFY)
	executeMask := uint32(0)
	if isDirectory {
		writeMask |= nfsv4.ACCESS4_DELETE
		executeMask |= nfsv4.ACCESS4_LOOKUP
	} else {
		executeMask |= nfsv4.ACCESS4_EXECUTE
	}

	// Request node permissions and convert them to NFSv4 values.
	var attributes virtual.Attributes
	currentNode.VirtualGetAttributes(ctx, virtual.AttributesMaskPermissions, &attributes)
	permissions, ok := attributes.GetPermissions()
	if !ok {
		panic("Permissions attribute requested, but not returned")
	}
	var access nfsv4.Uint32T
	if permissions&virtual.PermissionsRead != 0 {
		access |= readMask
	}
	if permissions&virtual.PermissionsWrite != 0 {
		access |= writeMask
	}
	if permissions&virtual.PermissionsExecute != 0 {
		access |= executeMask
	}

	res.NFS4_OK(nfsv4.Access4resok{
		Supported: (readMask | writeMask | executeMask) & args.Access,
		Access:    access & args.Access,
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opClose(args *nfsv4.Close4args, res nfsv4.Close4resWriter) nfsv4.Nfsstat4 {
	p := s.program
	openStateID, st := p.internalizeRegularStateID(&args.OpenStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	var ll leavesToClose
	defer ll.closeAll()

	p.enter()
	defer p.leave()

	oos, st := p.getOpenOwnerByOtherForTransaction(openStateID.other)
	if st != nfsv4.NFS4_OK {
		return st
	}
	transaction, lastResponse, st := oos.startTransaction(p, args.Seqid, &ll, unconfirmedOpenOwnerPolicyDeny)
	if st != nfsv4.NFS4_OK {
		if lastResponse.isReplay(nfsv4.OP_CLOSE, &args.OpenStateid) {
			return lastResponse.writeClose(res)
		}
		return st
	}
	response, closedFile := s.txClose(openStateID, &ll)
	transaction.complete(nfsv4.OP_CLOSE, &response, closedFile)
	return response.writeClose(res)
}

func (s *compoundState) txClose(openStateID nfs40RegularStateID, ll *leavesToClose) (openOwnerResponse, *nfs40OpenOwnerFileState) {
	oofs, st := s.getOpenOwnerFileByStateID(openStateID, false)
	if st != nfsv4.NFS4_OK {
		return newOpenOwnerErrorResponse(st), nil
	}

	// Only half-close the file, so that the state ID remains valid
	// for doing replays of the CLOSE request.
	//
	// More details: RFC 7530, section 9.10.1.
	p := s.program
	oofs.removeStart(p, ll)
	oofs.stateID.seqID = nextSeqID(oofs.stateID.seqID)

	return openOwnerResponse{
		lockOwnerResponse: lockOwnerResponse{
			status:  nfsv4.NFS4_OK,
			stateID: p.externalizeStateID(oofs.stateID),
		},
	}, oofs
}

func (s *compoundState) opCommit(res nfsv4.Commit4resWriter) nfsv4.Nfsstat4 {
	// As this implementation is purely built for the purpose of
	// doing builds, there is no need to actually commit to storage.
	if _, st := s.currentFileHandle.getLeaf(); st != nfsv4.NFS4_OK {
		return st
	}
	res.NFS4_OK(nfsv4.Commit4resok{
		Writeverf: s.program.rebootVerifier,
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opCreate(ctx context.Context, args *nfsv4.Create4args, res nfsv4.Create4resWriter) nfsv4.Nfsstat4 {
	currentDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}
	name, st := nfsv4NewComponent(args.Objname)
	if st != nfsv4.NFS4_OK {
		return st
	}

	var createAttributes virtual.Attributes
	if st := fattr4ToAttributes(&args.Createattrs, &createAttributes); st != nfsv4.NFS4_OK {
		return st
	}
	var actualAttributes virtual.Attributes
	var changeInfo virtual.ChangeInfo
	var fileHandle nfs40FileHandle
	var vs virtual.Status
	switch args.Objtype.GetType() {
	case nfsv4.NF4BLK:
		devdata, _ := args.Objtype.AsNF4BLK()
		createAttributes.SetFileType(filesystem.FileTypeBlockDevice)
		createAttributes.SetDeviceNumber(filesystem.NewDeviceNumberFromMajorMinor(devdata.Specdata1, devdata.Specdata2))
		var leaf virtual.Leaf
		leaf, changeInfo, vs = currentDirectory.VirtualMknod(ctx, name, &createAttributes, virtual.AttributesMaskFileHandle, &actualAttributes)
		fileHandle.node = virtual.DirectoryChild{}.FromLeaf(leaf)
	case nfsv4.NF4CHR:
		devdata, _ := args.Objtype.AsNF4CHR()
		createAttributes.SetFileType(filesystem.FileTypeCharacterDevice)
		createAttributes.SetDeviceNumber(filesystem.NewDeviceNumberFromMajorMinor(devdata.Specdata1, devdata.Specdata2))
		var leaf virtual.Leaf
		leaf, changeInfo, vs = currentDirectory.VirtualMknod(ctx, name, &createAttributes, virtual.AttributesMaskFileHandle, &actualAttributes)
		fileHandle.node = virtual.DirectoryChild{}.FromLeaf(leaf)
	case nfsv4.NF4DIR:
		var directory virtual.Directory
		directory, changeInfo, vs = currentDirectory.VirtualMkdir(ctx, name, &createAttributes, virtual.AttributesMaskFileHandle, &actualAttributes)
		fileHandle.node = virtual.DirectoryChild{}.FromDirectory(directory)
	case nfsv4.NF4FIFO:
		createAttributes.SetFileType(filesystem.FileTypeFIFO)
		var leaf virtual.Leaf
		leaf, changeInfo, vs = currentDirectory.VirtualMknod(ctx, name, &createAttributes, virtual.AttributesMaskFileHandle, &actualAttributes)
		fileHandle.node = virtual.DirectoryChild{}.FromLeaf(leaf)
	case nfsv4.NF4LNK:
		linkdata, _ := args.Objtype.AsNF4LNK()
		createAttributes.SetFileType(filesystem.FileTypeSymlink)
		if !utf8.Valid(linkdata) {
			return nfsv4.NFS4ERR_BADCHAR
		}
		createAttributes.SetSymlinkTarget(path.UNIXFormat.NewParser(string(linkdata)))
		var leaf virtual.Leaf
		leaf, changeInfo, vs = currentDirectory.VirtualMknod(ctx, name, &createAttributes, virtual.AttributesMaskFileHandle, &actualAttributes)
		fileHandle.node = virtual.DirectoryChild{}.FromLeaf(leaf)
	case nfsv4.NF4SOCK:
		createAttributes.SetFileType(filesystem.FileTypeSocket)
		var leaf virtual.Leaf
		leaf, changeInfo, vs = currentDirectory.VirtualMknod(ctx, name, &createAttributes, virtual.AttributesMaskFileHandle, &actualAttributes)
		fileHandle.node = virtual.DirectoryChild{}.FromLeaf(leaf)
	default:
		return nfsv4.NFS4ERR_BADTYPE
	}
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	fileHandle.handle = actualAttributes.GetFileHandle()

	s.currentFileHandle = fileHandle
	resok := res.NFS4_OK()
	resok.SetCinfo(toNFSv4ChangeInfo(&changeInfo))
	resok.Attrset()
	return nfsv4.NFS4_OK
}

func (compoundState) opDelegpurge() nfsv4.Nfsstat4 {
	// This implementation does not support CLAIM_DELEGATE_PREV, so
	// there is no need to implement DELEGPURGE.
	return nfsv4.NFS4ERR_NOTSUPP
}

func (compoundState) opDelegreturn() nfsv4.Nfsstat4 {
	// This implementation never hands out any delegations to the
	// client, meaning that any state ID provided to this operation
	// is invalid.
	return nfsv4.NFS4ERR_BAD_STATEID
}

func (s *compoundState) opGetattr(ctx context.Context, args *nfsv4.Getattr4args, res nfsv4.Getattr4resWriter) nfsv4.Nfsstat4 {
	currentNode, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}
	attrRequest := newAttributeBitmap(args.AttrRequest)
	var attributes virtual.Attributes
	currentNode.VirtualGetAttributes(ctx, attrRequestToAttributesMask(&attrRequest), &attributes)
	s.program.writeFattr4(&attributes, args.AttrRequest, res.NFS4_OK().ObjAttributes())
	return nfsv4.NFS4_OK
}

func (s *compoundState) opGetfh(res nfsv4.Getfh4resWriter) nfsv4.Nfsstat4 {
	_, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}
	res.NFS4_OK().Object(s.currentFileHandle.handle)
	return nfsv4.NFS4_OK
}

func (s *compoundState) opLink(ctx context.Context, args *nfsv4.Link4args, res nfsv4.Link4resWriter) nfsv4.Nfsstat4 {
	sourceLeaf, st := s.savedFileHandle.getLeaf()
	if st != nfsv4.NFS4_OK {
		return st
	}
	targetDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}
	name, st := nfsv4NewComponent(args.Newname)
	if st != nfsv4.NFS4_OK {
		return st
	}
	changeInfo, vs := targetDirectory.VirtualLink(ctx, name, sourceLeaf, 0, &virtual.Attributes{})
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	res.NFS4_OK(nfsv4.Link4resok{
		Cinfo: toNFSv4ChangeInfo(&changeInfo),
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opLock(args *nfsv4.Lock4args, res nfsv4.Lock4resWriter) nfsv4.Nfsstat4 {
	var ll leavesToClose
	defer ll.closeAll()

	p := s.program
	p.enter()
	defer p.leave()

	if owner, ok := args.Locker.AsTRUE(); ok {
		// Create a new lock-owner file.
		openStateID, st := p.internalizeRegularStateID(&owner.OpenStateid)
		if st != nfsv4.NFS4_OK {
			return st
		}

		oos, st := p.getOpenOwnerByOtherForTransaction(openStateID.other)
		if st != nfsv4.NFS4_OK {
			return st
		}

		transaction, lastResponse, st := oos.startTransaction(p, owner.OpenSeqid, &ll, unconfirmedOpenOwnerPolicyDeny)
		if st != nfsv4.NFS4_OK {
			if lastResponse.isReplay(nfsv4.OP_LOCK, nil) {
				return lastResponse.writeLock(res)
			}
			return st
		}
		response := openOwnerResponse{
			lockOwnerResponse: s.txLockInitial(args, openStateID, &owner),
		}
		transaction.complete(nfsv4.OP_LOCK, &response, nil)
		return response.writeLock(res)
	}

	// Add additional lock to existing lock-owner file.
	owner, _ := args.Locker.AsFALSE()
	lockStateID, st := p.internalizeRegularStateID(&owner.LockStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	los, st := p.getLockOwnerByOtherForTransaction(lockStateID.other)
	if st != nfsv4.NFS4_OK {
		return st
	}

	transaction, lastResponse, st := los.startTransaction(p, owner.LockSeqid, false)
	if st != nfsv4.NFS4_OK {
		if lastResponse.isReplay(nfsv4.OP_LOCK, &owner.LockStateid) {
			return lastResponse.writeLock(res)
		}
		return st
	}
	response := s.txLockSuccessive(args, lockStateID)
	transaction.complete(nfsv4.OP_LOCK, &response)
	return response.writeLock(res)
}

func (s *compoundState) txLockInitial(args *nfsv4.Lock4args, openStateID nfs40RegularStateID, owner *nfsv4.OpenToLockOwner4) lockOwnerResponse {
	oofs, st := s.getOpenOwnerFileByStateID(openStateID, false)
	if st != nfsv4.NFS4_OK {
		return lockOwnerResponse{status: st}
	}

	oos := oofs.openOwner
	if owner.LockOwner.Clientid != oos.confirmedClient.confirmation.key.shortClientID {
		// Provided lock-owner's client ID does not match with
		// that of the open-owner.
		return lockOwnerResponse{status: nfsv4.NFS4ERR_INVAL}
	}

	confirmedClient := oos.confirmedClient
	lockOwnerKey := string(owner.LockOwner.Owner)
	los, ok := confirmedClient.lockOwners[lockOwnerKey]
	initialTransaction := false
	if !ok {
		// Lock-owner does not yet exist. Create a new one.
		los = &nfs40LockOwnerState{
			confirmedClient: confirmedClient,
			owner: nfsv4.LockOwner4{
				Clientid: owner.LockOwner.Clientid,
				Owner:    bytes.Clone(owner.LockOwner.Owner),
			},
		}
		confirmedClient.lockOwners[lockOwnerKey] = los
		initialTransaction = true
	} else {
		if _, ok := oofs.lockOwnerFiles[los]; ok {
			// Lock-owner has already been associated with
			// this file. We should have gone through
			// txLockSuccessive() instead.
			//
			// More details: RFC 7530, section 16.10.5,
			// bullet point 2.
			return lockOwnerResponse{status: nfsv4.NFS4ERR_BAD_SEQID}
		}
	}

	// Start a nested transaction on the lock-owner.
	p := s.program
	transaction, lastResponse, st := los.startTransaction(p, owner.LockSeqid, initialTransaction)
	if st != nfsv4.NFS4_OK {
		if initialTransaction {
			panic("Failed to start transaction on a new lock-owner, which is impossible. This would cause the lock-owner to leak.")
		}
		if lastResponse.isReplay(nfsv4.OP_LOCK, nil) {
			return *lastResponse
		}
		return lockOwnerResponse{status: st}
	}

	// Create a new lock-owner file. Set the sequence ID to zero, as
	// txLockCommon() will already bump it to one.
	lofs := &nfs40LockOwnerFileState{
		lockOwner:      los,
		openOwnerFile:  oofs,
		shareAccess:    oofs.shareCount.clone(oofs.shareAccess),
		lockOwnerIndex: len(los.files),
		stateID:        p.newRegularStateID(0),
	}
	p.lockOwnerFilesByOther[lofs.stateID.other] = lofs
	oofs.lockOwnerFiles[los] = lofs
	los.files = append(los.files, lofs)

	response := s.txLockCommon(args, lofs)
	transaction.complete(nfsv4.OP_LOCK, &response)

	// Upon failure, undo the creation of the newly created
	// lock-owner file. This may also remove the lock-owner if it
	// references no other files.
	if response.status != nfsv4.NFS4_OK {
		if lofs.lockCount > 0 {
			panic("Failed to acquire lock on a newly created lock-owner file, yet its lock count is non-zero")
		}
		lofs.remove(p, nil)
	}
	return response
}

func (s *compoundState) txLockSuccessive(args *nfsv4.Lock4args, lockStateID nfs40RegularStateID) lockOwnerResponse {
	lofs, st := s.getLockOwnerFileByStateID(lockStateID)
	if st != nfsv4.NFS4_OK {
		return lockOwnerResponse{status: st}
	}
	return s.txLockCommon(args, lofs)
}

func (s *compoundState) txLockCommon(args *nfsv4.Lock4args, lofs *nfs40LockOwnerFileState) lockOwnerResponse {
	lockCount, lockDenied, st := lofs.openOwnerFile.openedFile.Lock(&lofs.lockOwner.owner, args.Offset, args.Length, args.Locktype)
	if st != nfsv4.NFS4_OK {
		return lockOwnerResponse{
			status:     st,
			lockDenied: lockDenied,
		}
	}
	lofs.lockCount += lockCount
	if lofs.lockCount < 0 {
		panic("Negative lock count")
	}
	lofs.stateID.seqID = nextSeqID(lofs.stateID.seqID)
	p := s.program
	return lockOwnerResponse{
		status:  nfsv4.NFS4_OK,
		stateID: p.externalizeStateID(lofs.stateID),
	}
}

func (s *compoundState) opLockt(args *nfsv4.Lockt4args, res nfsv4.Lockt4resWriter) nfsv4.Nfsstat4 {
	_, st := s.currentFileHandle.getLeaf()
	if st != nfsv4.NFS4_OK {
		return st
	}

	p := s.program
	p.enter()
	defer p.leave()

	confirmedClient, st := p.getConfirmedClientByShortID(args.Owner.Clientid)
	if st != nfsv4.NFS4_OK {
		return st
	}
	confirmedClient.confirmation.hold(p)
	defer confirmedClient.confirmation.release(p)

	// Attempt to obtain the lock owner that is provided in the
	// arguments. It may be the case that none exists, in which case
	// we just use a nil value, which happens to be at an address
	// differs from any existing one.
	var owner *nfsv4.LockOwner4
	if los, ok := confirmedClient.lockOwners[string(args.Owner.Owner)]; ok {
		owner = &los.owner
	}
	lockDenied, st := s.program.openedFilesPool.TestLock(
		s.currentFileHandle.handle,
		owner,
		args.Offset,
		args.Length,
		args.Locktype,
	)
	switch st {
	case nfsv4.NFS4_OK:
		res.NFS4_OK()
	case nfsv4.NFS4ERR_DENIED:
		res.NFS4ERR_DENIED().WriteValue(lockDenied)
	}
	return st
}

func (s *compoundState) opLocku(args *nfsv4.Locku4args, res nfsv4.Locku4resWriter) nfsv4.Nfsstat4 {
	p := s.program
	p.enter()
	defer p.leave()

	lockStateID, st := p.internalizeRegularStateID(&args.LockStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	los, st := p.getLockOwnerByOtherForTransaction(lockStateID.other)
	if st != nfsv4.NFS4_OK {
		return st
	}

	transaction, lastResponse, st := los.startTransaction(p, args.Seqid, false)
	if st != nfsv4.NFS4_OK {
		if lastResponse.isReplay(nfsv4.OP_LOCKU, &args.LockStateid) {
			return lastResponse.writeLocku(res)
		}
		return st
	}
	response := s.txLocku(args, lockStateID)
	transaction.complete(nfsv4.OP_LOCKU, &response)
	return response.writeLocku(res)
}

func (s *compoundState) txLocku(args *nfsv4.Locku4args, lockStateID nfs40RegularStateID) lockOwnerResponse {
	lofs, st := s.getLockOwnerFileByStateID(lockStateID)
	if st != nfsv4.NFS4_OK {
		return lockOwnerResponse{status: st}
	}
	lockCountDelta, st := lofs.openOwnerFile.openedFile.Unlock(&lofs.lockOwner.owner, args.Offset, args.Length)
	if st != nfsv4.NFS4_OK {
		return lockOwnerResponse{status: st}
	}
	lofs.lockCount += lockCountDelta
	if lofs.lockCount < 0 {
		panic("Negative lock count")
	}
	lofs.stateID.seqID = nextSeqID(lofs.stateID.seqID)
	p := s.program
	return lockOwnerResponse{
		status:  nfsv4.NFS4_OK,
		stateID: p.externalizeStateID(lofs.stateID),
	}
}

func (s *compoundState) opLookup(ctx context.Context, args *nfsv4.Lookup4args) nfsv4.Nfsstat4 {
	currentDirectory, st := s.currentFileHandle.getDirectoryOrSymlink(ctx)
	if st != nfsv4.NFS4_OK {
		return st
	}
	name, st := nfsv4NewComponent(args.Objname)
	if st != nfsv4.NFS4_OK {
		return st
	}
	var attributes virtual.Attributes
	child, vs := currentDirectory.VirtualLookup(ctx, name, virtual.AttributesMaskFileHandle, &attributes)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	s.currentFileHandle = nfs40FileHandle{
		handle: attributes.GetFileHandle(),
		node:   child,
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opLookupp(ctx context.Context) nfsv4.Nfsstat4 {
	currentDirectory, st := s.currentFileHandle.getDirectoryOrSymlink(ctx)
	if st != nfsv4.NFS4_OK {
		return st
	}
	parentDirectory, _, vs := currentDirectory.VirtualLookupParent()
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	if parentDirectory == nil {
		// Already at the root directory.
		return nfsv4.NFS4ERR_NOENT
	}
	var attributes virtual.Attributes
	parentDirectory.VirtualGetAttributes(ctx, virtual.AttributesMaskFileHandle, &attributes)
	s.currentFileHandle = nfs40FileHandle{
		handle: attributes.GetFileHandle(),
		node:   virtual.DirectoryChild{}.FromDirectory(parentDirectory),
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opNverify(ctx context.Context, args *nfsv4.Nverify4args) nfsv4.Nfsstat4 {
	if st := s.verifyAttributes(ctx, &args.ObjAttributes); st != nfsv4.NFS4ERR_NOT_SAME {
		return st
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opOpen(ctx context.Context, args *nfsv4.Open4args, res nfsv4.Open4resWriter) nfsv4.Nfsstat4 {
	var ll leavesToClose
	defer ll.closeAll()

	p := s.program
	p.enter()
	defer p.leave()

	openOwnerKey := string(args.Owner.Owner)
	var oos *nfs40OpenOwnerState
	for {
		// Obtain confirmed client state.
		confirmedClient, st := p.getConfirmedClientByShortID(args.Owner.Clientid)
		if st != nfsv4.NFS4_OK {
			return st
		}

		var ok bool
		oos, ok = confirmedClient.openOwners[openOwnerKey]
		if !ok {
			// Open-owner has never been seen before. Create
			// a new one that is in the unconfirmed state.
			oos = &nfs40OpenOwnerState{
				confirmedClient: confirmedClient,
				key:             openOwnerKey,
				filesByHandle:   map[string]*nfs40OpenOwnerFileState{},
			}
			confirmedClient.openOwners[openOwnerKey] = oos
			nfs40ProgramOpenOwnersCreated.Inc()
		}

		if oos.waitForCurrentTransactionCompletion(p) {
			break
		}
	}

	transaction, lastResponse, st := oos.startTransaction(p, args.Seqid, &ll, unconfirmedOpenOwnerPolicyReinitialize)
	if st != nfsv4.NFS4_OK {
		if lastResponse.isReplay(nfsv4.OP_OPEN, nil) {
			// Last call was also an OPEN. Return cached response.
			return lastResponse.writeOpen(res)
		}
		return st
	}
	response := s.txOpen(ctx, args, oos, &ll)
	transaction.complete(nfsv4.OP_OPEN, &response, nil)
	return response.writeOpen(res)
}

func (s *compoundState) txOpen(ctx context.Context, args *nfsv4.Open4args, oos *nfs40OpenOwnerState, ll *leavesToClose) openOwnerResponse {
	// This method may need to drop the lock, as VirtualOpenChild may
	// block. This is safe to do within open-owner transactions.
	// Provide logic for re-establishing the lock in failure cases.
	p := s.program
	isLocked := true
	defer func() {
		if !isLocked {
			p.enter()
		}
	}()

	// Convert share_* fields.
	shareAccess, st := nfs40ShareAccessToShareMask(args.ShareAccess)
	if st != nfsv4.NFS4_OK {
		return newOpenOwnerErrorResponse(st)
	}

	// As with most UNIX-like systems, we don't support share_deny.
	// Only permit this field to be set to OPEN4_SHARE_DENY_NONE,
	// behaving as if there's an implicit OPEN4_SHARE_ACCESS_BOTH on
	// all files.
	//
	// More details: RFC 7530, section 16.16.5, paragraph 6.
	switch args.ShareDeny {
	case nfsv4.OPEN4_SHARE_DENY_NONE:
	case nfsv4.OPEN4_SHARE_DENY_READ, nfsv4.OPEN4_SHARE_DENY_WRITE, nfsv4.OPEN4_SHARE_DENY_BOTH:
		return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_SHARE_DENIED)
	default:
		return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_INVAL)
	}

	// Convert openhow.
	var createAttributes *virtual.Attributes
	var existingOptions *virtual.OpenExistingOptions
	if how, ok := args.Openhow.AsOPEN4_CREATE(); ok {
		createAttributes = &virtual.Attributes{}
		switch how.GetMode() {
		case nfsv4.UNCHECKED4:
			// Create a file, allowing the file to already exist.
			createattrs, _ := how.AsUNCHECKED4()
			if st := fattr4ToAttributes(&createattrs, createAttributes); st != nfsv4.NFS4_OK {
				return newOpenOwnerErrorResponse(st)
			}
			existingOptions = &virtual.OpenExistingOptions{}
			if sizeBytes, ok := createAttributes.GetSizeBytes(); ok && sizeBytes == 0 {
				existingOptions.Truncate = true
			}
		case nfsv4.GUARDED4:
			// Create a file, disallowing the file to already exist.
			createattrs, _ := how.AsGUARDED4()
			if st := fattr4ToAttributes(&createattrs, createAttributes); st != nfsv4.NFS4_OK {
				return newOpenOwnerErrorResponse(st)
			}
		case nfsv4.EXCLUSIVE4:
			// Create a file, allowing the file to exist if
			// it was created by a previous call that
			// provided the same verifier.
			// TODO: Implement this!
		default:
			return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_INVAL)
		}
	} else {
		// Don't create a new file. Only open an existing file.
		existingOptions = &virtual.OpenExistingOptions{}
	}

	// Convert claim. As we don't support delegations, we can only
	// meaningfully support CLAIM_NULL and CLAIM_PREVIOUS.
	switch args.Claim.GetClaim() {
	case nfsv4.CLAIM_NULL:
		p.leave()
		isLocked = false

		currentDirectory, st := s.currentFileHandle.getDirectory()
		if st != nfsv4.NFS4_OK {
			return newOpenOwnerErrorResponse(st)
		}

		file, _ := args.Claim.AsCLAIM_NULL()
		name, st := nfsv4NewComponent(file)
		if st != nfsv4.NFS4_OK {
			return newOpenOwnerErrorResponse(st)
		}

		// Open the file.
		var attributes virtual.Attributes
		leaf, respected, changeInfo, vs := currentDirectory.VirtualOpenChild(
			ctx,
			name,
			shareAccess,
			createAttributes,
			existingOptions,
			virtual.AttributesMaskFileHandle,
			&attributes,
		)
		if vs != virtual.StatusOK {
			return newOpenOwnerErrorResponse(toNFSv4Status(vs))
		}

		handle := attributes.GetFileHandle()
		handleKey := string(handle)

		s.currentFileHandle = nfs40FileHandle{
			handle: handle,
			node:   virtual.DirectoryChild{}.FromLeaf(leaf),
		}

		response := openOwnerResponse{
			lockOwnerResponse: lockOwnerResponse{
				status: nfsv4.NFS4_OK,
			},
			openChangeInfo: toNFSv4ChangeInfo(&changeInfo),
			openFlags:      nfsv4.OPEN4_RESULT_LOCKTYPE_POSIX,
			openAttrset:    attributesMaskToBitmap4(respected),
		}

		p.enter()
		isLocked = true

		oofs, ok := oos.filesByHandle[handleKey]
		if ok {
			// This file has already been opened by this open-owner,
			// meaning we should upgrade the existing opened file.
			// The newly opened file can be closed again.
			//
			// More details: RFC 7530, section 9.11.
			oofs.upgrade(shareAccess, leaf, ll)
		} else {
			// This file has not been opened by this open-owner.
			// Create a new state ID.
			oofs = &nfs40OpenOwnerFileState{
				openOwner:      oos,
				openedFile:     p.openedFilesPool.Open(handle, leaf),
				stateID:        p.newRegularStateID(1),
				lockOwnerFiles: map[*nfs40LockOwnerState]*nfs40LockOwnerFileState{},
			}
			if oofs.shareCount.upgrade(&oofs.shareAccess, shareAccess) != 0 {
				panic("Share access reservations can't overlap for newly created files")
			}
			oos.filesByHandle[handleKey] = oofs
			p.openOwnerFilesByOther[oofs.stateID.other] = oofs
			nfs40ProgramOpenOwnerFilesCreated.Inc()
		}

		response.stateID = p.externalizeStateID(oofs.stateID)
		if !oos.confirmed {
			// The first time that this open-owner is used. Request
			// that the caller issues an OPEN_CONFIRM operation.
			response.openFlags |= nfsv4.OPEN4_RESULT_CONFIRM
		}
		return response
	case nfsv4.CLAIM_PREVIOUS:
		// Check whether the current open-owner has opened the
		// file before, using the same delegation type.
		currentLeaf, st := s.currentFileHandle.getLeaf()
		if st != nfsv4.NFS4_OK {
			return newOpenOwnerErrorResponse(st)
		}
		oofs, ok := oos.filesByHandle[string(s.currentFileHandle.handle)]
		if delegateType, _ := args.Claim.AsCLAIM_PREVIOUS(); !ok || delegateType != nfsv4.OPEN_DELEGATE_NONE {
			return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_RECLAIM_BAD)
		}

		if !oos.confirmed {
			// The server MUST NOT require confirmation on a
			// reclaim-type open. In this implementation
			// this should be impossible to reach, as
			// sending OPEN against an unconfirmed
			// open-owner causes it to be reinitialized.
			//
			// More details: RFC 7530, section 9.1.11,
			// bullet point 2.
			panic("If the open-owner is unconfirmed, starting the transaction should have reinitialized it")
		}

		if existingOptions == nil {
			return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_EXIST)
		}

		p.leave()
		isLocked = false

		// Reopen the file, as the share reservations may be
		// upgraded, or truncation may be requested.
		var attributes virtual.Attributes
		if vs := currentLeaf.VirtualOpenSelf(
			ctx,
			shareAccess,
			existingOptions,
			0,
			&attributes,
		); vs != virtual.StatusOK {
			return newOpenOwnerErrorResponse(toNFSv4Status(vs))
		}

		p.enter()
		isLocked = true

		oofs.upgrade(shareAccess, currentLeaf, ll)
		return openOwnerResponse{
			lockOwnerResponse: lockOwnerResponse{
				status:  nfsv4.NFS4_OK,
				stateID: p.externalizeStateID(oofs.stateID),
			},
			openFlags:   nfsv4.OPEN4_RESULT_LOCKTYPE_POSIX,
			openAttrset: attributesMaskToBitmap4(existingOptions.ToAttributesMask()),
		}
	case nfsv4.CLAIM_DELEGATE_CUR:
		return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_RECLAIM_BAD)
	case nfsv4.CLAIM_DELEGATE_PREV:
		return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_NOTSUPP)
	default:
		return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_INVAL)
	}
}

func (s *compoundState) opOpenattr(ctx context.Context, args *nfsv4.Openattr4args) nfsv4.Nfsstat4 {
	currentNode, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}
	var attributes virtual.Attributes
	child, vs := currentNode.VirtualOpenNamedAttributes(ctx, args.Createdir, virtual.AttributesMaskFileHandle, &attributes)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	s.currentFileHandle = nfs40FileHandle{
		handle: attributes.GetFileHandle(),
		node:   virtual.DirectoryChild{}.FromDirectory(child),
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opOpenConfirm(args *nfsv4.OpenConfirm4args, res nfsv4.OpenConfirm4resWriter) nfsv4.Nfsstat4 {
	p := s.program
	openStateID, st := p.internalizeRegularStateID(&args.OpenStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	var ll leavesToClose
	defer ll.closeAll()

	p.enter()
	defer p.leave()

	oos, st := p.getOpenOwnerByOtherForTransaction(openStateID.other)
	if st != nfsv4.NFS4_OK {
		return st
	}
	transaction, lastResponse, st := oos.startTransaction(p, args.Seqid, &ll, unconfirmedOpenOwnerPolicyAllow)
	if st != nfsv4.NFS4_OK {
		if lastResponse.isReplay(nfsv4.OP_OPEN_CONFIRM, &args.OpenStateid) {
			return lastResponse.writeOpenConfirm(res)
		}
		return st
	}
	response := s.txOpenConfirm(openStateID)
	transaction.complete(nfsv4.OP_OPEN_CONFIRM, &response, nil)
	return response.writeOpenConfirm(res)
}

func (s *compoundState) txOpenConfirm(openStateID nfs40RegularStateID) openOwnerResponse {
	oofs, st := s.getOpenOwnerFileByStateID(openStateID, true)
	if st != nfsv4.NFS4_OK {
		return newOpenOwnerErrorResponse(st)
	}
	oofs.openOwner.confirmed = true
	oofs.stateID.seqID = nextSeqID(oofs.stateID.seqID)

	p := s.program
	return openOwnerResponse{
		lockOwnerResponse: lockOwnerResponse{
			status:  nfsv4.NFS4_OK,
			stateID: p.externalizeStateID(oofs.stateID),
		},
	}
}

func (s *compoundState) opOpenDowngrade(args *nfsv4.OpenDowngrade4args, res nfsv4.OpenDowngrade4resWriter) nfsv4.Nfsstat4 {
	p := s.program
	openStateID, st := p.internalizeRegularStateID(&args.OpenStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	var ll leavesToClose
	defer ll.closeAll()

	p.enter()
	defer p.leave()

	oos, st := p.getOpenOwnerByOtherForTransaction(openStateID.other)
	if st != nfsv4.NFS4_OK {
		return st
	}
	transaction, lastResponse, st := oos.startTransaction(p, args.Seqid, &ll, unconfirmedOpenOwnerPolicyDeny)
	if st != nfsv4.NFS4_OK {
		if lastResponse.isReplay(nfsv4.OP_OPEN_DOWNGRADE, &args.OpenStateid) {
			return lastResponse.writeOpenDowngrade(res)
		}
		return st
	}
	response := s.txOpenDowngrade(args, openStateID, &ll)
	transaction.complete(nfsv4.OP_OPEN_DOWNGRADE, &response, nil)
	return response.writeOpenDowngrade(res)
}

func (s *compoundState) txOpenDowngrade(args *nfsv4.OpenDowngrade4args, openStateID nfs40RegularStateID, ll *leavesToClose) openOwnerResponse {
	oofs, st := s.getOpenOwnerFileByStateID(openStateID, false)
	if st != nfsv4.NFS4_OK {
		return newOpenOwnerErrorResponse(st)
	}

	shareAccess, st := nfs40ShareAccessToShareMask(args.ShareAccess)
	if st != nfsv4.NFS4_OK {
		return newOpenOwnerErrorResponse(st)
	}
	if shareAccess&^oofs.shareAccess != 0 || args.ShareDeny != nfsv4.OPEN4_SHARE_DENY_NONE {
		// Attempted to upgrade. The client should have called OPEN.
		//
		// More details: RFC 7530, section 16.19.4, paragraph 2.
		return newOpenOwnerErrorResponse(nfsv4.NFS4ERR_INVAL)
	}

	oofs.downgradeShareAccess(&oofs.shareAccess, shareAccess, ll)
	oofs.stateID.seqID = nextSeqID(oofs.stateID.seqID)

	p := s.program
	return openOwnerResponse{
		lockOwnerResponse: lockOwnerResponse{
			status:  nfsv4.NFS4_OK,
			stateID: p.externalizeStateID(oofs.stateID),
		},
	}
}

func (s *compoundState) opPutfh(args *nfsv4.Putfh4args) nfsv4.Nfsstat4 {
	child, st := s.program.openedFilesPool.Resolve(args.Object)
	if st != nfsv4.NFS4_OK {
		return st
	}
	s.currentFileHandle = nfs40FileHandle{
		handle: args.Object,
		node:   child,
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opPutpubfh() nfsv4.Nfsstat4 {
	p := s.program
	s.currentFileHandle = p.rootFileHandle
	return nfsv4.NFS4_OK
}

func (s *compoundState) opPutrootfh() nfsv4.Nfsstat4 {
	p := s.program
	s.currentFileHandle = p.rootFileHandle
	return nfsv4.NFS4_OK
}

func (s *compoundState) opRead(ctx context.Context, args *nfsv4.Read4args, res nfsv4.Read4resWriter) nfsv4.Nfsstat4 {
	currentLeaf, st := s.getOpenedLeaf(ctx, &args.Stateid, virtual.ShareMaskRead)
	if st != nfsv4.NFS4_OK {
		return st
	}
	defer currentLeaf.close(s.program)

	// Let the file system store data in the response directly.
	resok := res.NFS4_OK()
	n, eof, vs := currentLeaf.VirtualRead(ctx, resok.DataBuffer(int(args.Count)), args.Offset)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	resok.SetEof(eof)
	resok.CommitData(n)
	return nfsv4.NFS4_OK
}

func (s *compoundState) opReaddir(ctx context.Context, args *nfsv4.Readdir4args, res nfsv4.Readdir4resWriter) nfsv4.Nfsstat4 {
	currentDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}

	// Validate the cookie verifier.
	p := s.program
	if args.Cookie != 0 && args.Cookieverf != p.rebootVerifier {
		return nfsv4.NFS4ERR_NOT_SAME
	}

	// Restore read offset.
	firstCookie := uint64(0)
	if args.Cookie > lastReservedCookie {
		firstCookie = args.Cookie - lastReservedCookie
	}

	// Write entries.
	resok := res.NFS4_OK()
	resok.SetCookieverf(p.rebootVerifier)
	reply := resok.Reply()
	reporter := readdirReporter{
		attributesEncoder: &p.attributesEncoder,
		attrRequest:       args.AttrRequest,
		maxCount:          args.Maxcount,
		dirCount:          args.Dircount,

		currentMaxCount: emptyReaddir4resokSizeBytes,
		entries:         reply.Entries(),
		endOfFile:       true,
	}
	attrRequest := newAttributeBitmap(args.AttrRequest)
	if vs := currentDirectory.VirtualReadDir(
		ctx,
		firstCookie,
		attrRequestToAttributesMask(&attrRequest),
		&reporter,
	); vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	if !reporter.hasEntries && !reporter.endOfFile {
		// Not enough space to store a single entry.
		return nfsv4.NFS4ERR_TOOSMALL
	}
	reporter.entries.End()
	reply.AfterEntries().SetEof(reporter.endOfFile)
	return nfsv4.NFS4_OK
}

func (s *compoundState) opReadlink(ctx context.Context, res nfsv4.Readlink4resWriter) nfsv4.Nfsstat4 {
	currentLeaf, st := s.currentFileHandle.getLeaf()
	if st != nfsv4.NFS4_OK {
		if st == nfsv4.NFS4ERR_ISDIR {
			return nfsv4.NFS4ERR_INVAL
		}
		return st
	}
	var attributes virtual.Attributes
	currentLeaf.VirtualGetAttributes(ctx, virtual.AttributesMaskSymlinkTarget, &attributes)
	targetParser, ok := attributes.GetSymlinkTarget()
	if !ok {
		return nfsv4.NFS4ERR_INVAL
	}
	link, ok := pathParserToLinktext4(targetParser, s.program.pathFormat)
	if !ok {
		return nfsv4.NFS4ERR_IO
	}
	res.NFS4_OK().Link(link)
	return nfsv4.NFS4_OK
}

func (s *compoundState) opReleaseLockowner(args *nfsv4.ReleaseLockowner4args) nfsv4.Nfsstat4 {
	var ll leavesToClose
	defer ll.closeAll()

	p := s.program
	p.enter()
	defer p.leave()

	confirmedClient, st := p.getConfirmedClientByShortID(args.LockOwner.Clientid)
	if st != nfsv4.NFS4_OK {
		return st
	}
	confirmedClient.confirmation.hold(p)
	defer confirmedClient.confirmation.release(p)

	if los, ok := confirmedClient.lockOwners[string(args.LockOwner.Owner)]; ok {
		// Check whether any of the files associated with this
		// lock-owner still have locks held. In that case the
		// client should call LOCKU first.
		//
		// More details: RFC 7530, section 16.37.4, last sentence.
		for _, lofs := range los.files {
			if lofs.lockCount > 0 {
				return nfsv4.NFS4ERR_LOCKS_HELD
			}
		}

		// None of the files have locks held. Remove the state
		// associated with all files. The final call to remove()
		// will also remove the lock-owner state.
		for len(los.files) > 0 {
			lofs := los.files[len(los.files)-1]
			lofs.remove(p, &ll)
		}
		if _, ok := confirmedClient.lockOwners[string(args.LockOwner.Owner)]; ok {
			panic("Removing all lock-owner files did not remove lock-owner")
		}
	}

	return nfsv4.NFS4_OK
}

func (s *compoundState) opRename(ctx context.Context, args *nfsv4.Rename4args, res nfsv4.Rename4resWriter) nfsv4.Nfsstat4 {
	oldDirectory, st := s.savedFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}
	oldName, st := nfsv4NewComponent(args.Oldname)
	if st != nfsv4.NFS4_OK {
		return st
	}
	newDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}
	newName, st := nfsv4NewComponent(args.Newname)
	if st != nfsv4.NFS4_OK {
		return nfsv4.NFS4ERR_BADNAME
	}

	oldChangeInfo, newChangeInfo, vs := oldDirectory.VirtualRename(ctx, oldName, newDirectory, newName)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	res.NFS4_OK(nfsv4.Rename4resok{
		SourceCinfo: toNFSv4ChangeInfo(&oldChangeInfo),
		TargetCinfo: toNFSv4ChangeInfo(&newChangeInfo),
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opRemove(ctx context.Context, args *nfsv4.Remove4args, res nfsv4.Remove4resWriter) nfsv4.Nfsstat4 {
	currentDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}
	name, st := nfsv4NewComponent(args.Target)
	if st != nfsv4.NFS4_OK {
		return st
	}

	changeInfo, vs := currentDirectory.VirtualRemove(ctx, name, true, true)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	res.NFS4_OK(nfsv4.Remove4resok{
		Cinfo: toNFSv4ChangeInfo(&changeInfo),
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opRenew(args *nfsv4.Renew4args) nfsv4.Nfsstat4 {
	p := s.program
	p.enter()
	defer p.leave()

	confirmedClient, st := p.getConfirmedClientByShortID(args.Clientid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	// Hold and release the client, so that the time at which the
	// client gets garbage collected is extended.
	confirmedClient.confirmation.hold(p)
	defer confirmedClient.confirmation.release(p)

	return nfsv4.NFS4_OK
}

func (s *compoundState) opRestorefh() nfsv4.Nfsstat4 {
	if !s.savedFileHandle.node.IsSet() {
		return nfsv4.NFS4ERR_RESTOREFH
	}
	s.currentFileHandle = s.savedFileHandle
	return nfsv4.NFS4_OK
}

func (s *compoundState) opSavefh() nfsv4.Nfsstat4 {
	_, _, st := s.currentFileHandle.getNode()
	if st == nfsv4.NFS4_OK {
		s.savedFileHandle = s.currentFileHandle
	}
	return st
}

func (s *compoundState) opSecinfo(ctx context.Context, args *nfsv4.Secinfo4args, res nfsv4.Secinfo4resWriter) nfsv4.Nfsstat4 {
	// The standard states that the SECINFO operation is expected to
	// be used by the NFS client when the error value of
	// NFS4ERR_WRONGSEC is returned from another NFS operation. In
	// practice, we even see it being called if no such error was
	// returned.
	currentDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}
	name, st := nfsv4NewComponent(args.Name)
	if st != nfsv4.NFS4_OK {
		return st
	}
	if _, vs := currentDirectory.VirtualLookup(ctx, name, 0, &virtual.Attributes{}); vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	resok := res.NFS4_OK()
	for _, flavor := range s.program.securityFlavors {
		resok.Add().Default(flavor)
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opSetattr(ctx context.Context, args *nfsv4.Setattr4args) nfsv4.Nfsstat4 {
	p := s.program
	internalStateID, isRegular, st := p.internalizeStateID(&args.Stateid)
	if st != nfsv4.NFS4_OK {
		return st
	}
	var currentNode virtual.Node
	if !isRegular {
		currentNode, _, st = s.currentFileHandle.getNode()
		if st != nfsv4.NFS4_OK {
			return st
		}
	} else {
		currentLeaf, st := s.getOpenedLeafWithRegularStateID(internalStateID, virtual.ShareMaskWrite)
		if st != nfsv4.NFS4_OK {
			return st
		}
		defer currentLeaf.close(p)
		currentNode = currentLeaf.Leaf
	}

	var attributes virtual.Attributes
	if st := fattr4ToAttributes(&args.ObjAttributes, &attributes); st != nfsv4.NFS4_OK {
		return st
	}
	if vs := currentNode.VirtualSetAttributes(ctx, &attributes, 0, &virtual.Attributes{}); vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	return nfsv4.NFS4_OK
}

func (s *compoundState) opSetclientid(args *nfsv4.Setclientid4args, res nfsv4.Setclientid4resWriter) nfsv4.Nfsstat4 {
	p := s.program
	p.enter()
	defer p.leave()

	// As we don't care about using the client callback, our
	// implementation of SETCLIENTID can be a lot simpler than
	// what's described by the spec. SETCLIENTID can normally be
	// used to update the client callback as well, which is
	// something we don't need to care about.

	longID := string(args.Client.Id)
	clientVerifier := args.Client.Verifier
	client, ok := p.clientsByLongID[longID]
	if !ok {
		// Client has not been observed before. Create it.
		client = &nfs40ClientState{
			longID:                        longID,
			confirmationsByClientVerifier: map[nfsv4.Verifier4]*clientConfirmationState{},
		}
		p.clientsByLongID[longID] = client
	}

	confirmation, ok := client.confirmationsByClientVerifier[clientVerifier]
	if !ok {
		// Create a new confirmation record for SETCLIENTID_CONFIRM.
		confirmation = &clientConfirmationState{
			client:         client,
			clientVerifier: clientVerifier,
			key: clientConfirmationKey{
				shortClientID: p.randomNumberGenerator.Uint64(),
			},
		}
		p.randomNumberGenerator.Read(confirmation.key.serverVerifier[:])
		client.confirmationsByClientVerifier[clientVerifier] = confirmation
		p.clientConfirmationsByKey[confirmation.key] = confirmation
		p.clientConfirmationsByShortID[confirmation.key.shortClientID] = confirmation
		confirmation.insertIntoIdleList(p)
	}

	res.NFS4_OK(nfsv4.Setclientid4resok{
		Clientid:           confirmation.key.shortClientID,
		SetclientidConfirm: confirmation.key.serverVerifier,
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opSetclientidConfirm(args *nfsv4.SetclientidConfirm4args) nfsv4.Nfsstat4 {
	var ll leavesToClose
	defer ll.closeAll()

	p := s.program
	p.enter()
	defer p.leave()

	key := clientConfirmationKey{
		shortClientID:  args.Clientid,
		serverVerifier: args.SetclientidConfirm,
	}
	confirmation, ok := p.clientConfirmationsByKey[key]
	if !ok {
		return nfsv4.NFS4ERR_STALE_CLIENTID
	}

	client := confirmation.client
	if confirmedClient := client.confirmed; confirmedClient == nil || confirmedClient.confirmation != confirmation {
		// Client record has not been confirmed yet.
		confirmation.hold(p)
		defer confirmation.release(p)

		if confirmedClient != nil {
			// The client has another confirmed entry.
			// Remove all state, such as open files and locks.
			oldConfirmation := confirmedClient.confirmation
			if oldConfirmation.holdCount > 0 {
				// The client is currently running one
				// or more blocking operations. This
				// prevents us from closing files and
				// releasing locks.
				return nfsv4.NFS4ERR_DELAY
			}
			oldConfirmation.remove(p, &ll)
		}

		if client.confirmed != nil {
			panic("Attempted to replace confirmed client record")
		}
		client.confirmed = &confirmedClientState{
			confirmation: confirmation,
			openOwners:   map[string]*nfs40OpenOwnerState{},
			lockOwners:   map[string]*nfs40LockOwnerState{},
		}
	}

	return nfsv4.NFS4_OK
}

func (s *compoundState) opWrite(ctx context.Context, args *nfsv4.Write4args, res nfsv4.Write4resWriter) nfsv4.Nfsstat4 {
	currentLeaf, st := s.getOpenedLeaf(ctx, &args.Stateid, virtual.ShareMaskWrite)
	if st != nfsv4.NFS4_OK {
		return st
	}
	defer currentLeaf.close(s.program)

	n, vs := currentLeaf.VirtualWrite(ctx, args.Data, args.Offset)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	res.NFS4_OK(nfsv4.Write4resok{
		Count:     nfsv4.Count4(n),
		Committed: nfsv4.FILE_SYNC4,
		Writeverf: s.program.rebootVerifier,
	})
	return nfsv4.NFS4_OK
}

func (s *compoundState) opVerify(ctx context.Context, args *nfsv4.Verify4args) nfsv4.Nfsstat4 {
	if st := s.verifyAttributes(ctx, &args.ObjAttributes); st != nfsv4.NFS4ERR_SAME {
		return st
	}
	return nfsv4.NFS4_OK
}

type referenceCount int

func (rc *referenceCount) increase() {
	if *rc <= 0 {
		panic("Attempted to increase zero reference count")
	}
	(*rc)++
}

func (rc *referenceCount) decrease() bool {
	if *rc <= 0 {
		panic("Attempted to decrease zero reference count")
	}
	(*rc)--
	return *rc == 0
}

// shareCount keeps track of the total number of share reservations
// belonging to a given open-owner file and all of its associated
// lock-owner files. This is necessary to ensure that a file remains
// readable/writable while locks are held or I/O operations take place,
// even if OPEN_DOWNGRADE is called.
type shareCount struct {
	readers referenceCount
	writers referenceCount
}

// Upgrade the set of share reservations, for example as a result of an
// opened file being upgraded from read/write-only to both readable and
// writable.
func (sc *shareCount) upgrade(shareAccess *virtual.ShareMask, newShareAccess virtual.ShareMask) virtual.ShareMask {
	var overlap virtual.ShareMask
	if newShareAccess&virtual.ShareMaskRead != 0 {
		if sc.readers > 0 {
			overlap |= virtual.ShareMaskRead
		}
		if *shareAccess&virtual.ShareMaskRead == 0 {
			sc.readers++
		}
	}
	if newShareAccess&virtual.ShareMaskWrite != 0 {
		if sc.writers > 0 {
			overlap |= virtual.ShareMaskWrite
		}
		if *shareAccess&virtual.ShareMaskWrite == 0 {
			sc.writers++
		}
	}
	*shareAccess |= newShareAccess
	return overlap
}

// Downgrade the set of share reservations, for example as a result of
// closing a file, downgrading an opened file, or releasing a lock
// owner.
func (sc *shareCount) downgrade(shareAccess *virtual.ShareMask, newShareAccess virtual.ShareMask) virtual.ShareMask {
	cleared := *shareAccess &^ newShareAccess
	var becameZero virtual.ShareMask
	if cleared&virtual.ShareMaskRead != 0 && sc.readers.decrease() {
		becameZero |= virtual.ShareMaskRead
	}
	if cleared&virtual.ShareMaskWrite != 0 && sc.writers.decrease() {
		becameZero |= virtual.ShareMaskWrite
	}
	*shareAccess = newShareAccess
	return becameZero
}

// Clone share reservations from an open-owner file into a lock-owner file.
func (sc *shareCount) clone(shareAccess virtual.ShareMask) virtual.ShareMask {
	if shareAccess&virtual.ShareMaskRead != 0 {
		sc.readers.increase()
	}
	if shareAccess&virtual.ShareMaskWrite != 0 {
		sc.writers.increase()
	}
	return shareAccess
}

// nfs40FileHandle contains information on the current or saved file
// handle that is tracked in a COMPOUND procedure.
type nfs40FileHandle struct {
	handle nfsv4.NfsFh4
	node   virtual.DirectoryChild
}

func (fh *nfs40FileHandle) getNode() (virtual.Node, bool, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return directory, true, nfsv4.NFS4_OK
	} else if leaf != nil {
		return leaf, false, nfsv4.NFS4_OK
	}
	return nil, false, nfsv4.NFS4ERR_NOFILEHANDLE
}

func (fh *nfs40FileHandle) getDirectory() (virtual.Directory, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return directory, nfsv4.NFS4_OK
	} else if leaf != nil {
		return nil, nfsv4.NFS4ERR_NOTDIR
	}
	return nil, nfsv4.NFS4ERR_NOFILEHANDLE
}

func (fh *nfs40FileHandle) getDirectoryOrSymlink(ctx context.Context) (virtual.Directory, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return directory, nfsv4.NFS4_OK
	} else if leaf != nil {
		// This call requires that we return NFS4ERR_SYMLINK if
		// we stumble upon a symlink. That way the client knows
		// that symlink expansion needs to be performed.
		var attributes virtual.Attributes
		leaf.VirtualGetAttributes(ctx, virtual.AttributesMaskFileType, &attributes)
		if attributes.GetFileType() == filesystem.FileTypeSymlink {
			return nil, nfsv4.NFS4ERR_SYMLINK
		}
		return nil, nfsv4.NFS4ERR_NOTDIR
	}
	return nil, nfsv4.NFS4ERR_NOFILEHANDLE
}

func (fh *nfs40FileHandle) getLeaf() (virtual.Leaf, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return nil, nfsv4.NFS4ERR_ISDIR
	} else if leaf != nil {
		return leaf, nfsv4.NFS4_OK
	}
	return nil, nfsv4.NFS4ERR_NOFILEHANDLE
}

// toNFSv4Status converts a status code returned by the virtual file
// system to its NFSv4 equivalent.
func toNFSv4Status(s virtual.Status) nfsv4.Nfsstat4 {
	switch s {
	case virtual.StatusErrAccess:
		return nfsv4.NFS4ERR_ACCESS
	case virtual.StatusErrBadHandle:
		return nfsv4.NFS4ERR_BADHANDLE
	case virtual.StatusErrExist:
		return nfsv4.NFS4ERR_EXIST
	case virtual.StatusErrInval:
		return nfsv4.NFS4ERR_INVAL
	case virtual.StatusErrIO:
		return nfsv4.NFS4ERR_IO
	case virtual.StatusErrIsDir:
		return nfsv4.NFS4ERR_ISDIR
	case virtual.StatusErrNoEnt:
		return nfsv4.NFS4ERR_NOENT
	case virtual.StatusErrNotDir:
		return nfsv4.NFS4ERR_NOTDIR
	case virtual.StatusErrNotEmpty:
		return nfsv4.NFS4ERR_NOTEMPTY
	case virtual.StatusErrNXIO:
		return nfsv4.NFS4ERR_NXIO
	case virtual.StatusErrPerm:
		return nfsv4.NFS4ERR_PERM
	case virtual.StatusErrROFS:
		return nfsv4.NFS4ERR_ROFS
	case virtual.StatusErrStale:
		return nfsv4.NFS4ERR_STALE
	case virtual.StatusErrSymlink:
		return nfsv4.NFS4ERR_SYMLINK
	case virtual.StatusErrWrongType:
		return nfsv4.NFS4ERR_WRONG_TYPE
	case virtual.StatusErrXDev:
		return nfsv4.NFS4ERR_XDEV
	case virtual.StatusErrNameTooLong:
		return nfsv4.NFS4ERR_NAMETOOLONG
	default:
		panic("Unknown status")
	}
}

// attributesToNfsFtype4 extracts the file type from a node's attributes
// and converts it to its NFSv4 equivalent.
func attributesToNfsFtype4(attributes *virtual.Attributes) nfsv4.NfsFtype4 {
	switch attributes.GetFileType() {
	case filesystem.FileTypeRegularFile:
		if attributes.GetIsInNamedAttributeDirectory() {
			return nfsv4.NF4NAMEDATTR
		}
		return nfsv4.NF4REG
	case filesystem.FileTypeDirectory:
		if attributes.GetIsInNamedAttributeDirectory() {
			return nfsv4.NF4ATTRDIR
		}
		return nfsv4.NF4DIR
	case filesystem.FileTypeSymlink:
		return nfsv4.NF4LNK
	case filesystem.FileTypeBlockDevice:
		return nfsv4.NF4BLK
	case filesystem.FileTypeCharacterDevice:
		return nfsv4.NF4CHR
	case filesystem.FileTypeFIFO:
		return nfsv4.NF4FIFO
	case filesystem.FileTypeSocket:
		return nfsv4.NF4SOCK
	default:
		panic("Unknown file type")
	}
}

// toNFSv4ChangeInfo converts directory change information returned by
// the virtual file system to its NFSv4 equivalent.
func toNFSv4ChangeInfo(changeInfo *virtual.ChangeInfo) nfsv4.ChangeInfo4 {
	// Implementations of virtual.Directory should make sure that
	// mutations are implemented atomically, so it's safe to report
	// the operation as being atomic.
	return nfsv4.ChangeInfo4{
		Atomic: true,
		Before: changeInfo.Before,
		After:  changeInfo.After,
	}
}

// nfs40ClientState keeps track of all state corresponding to a single
// client. For every client we track one or more confirmations that can
// be completed using SETCLIENTID_CONFIRM. If SETCLIENTID_CONFIRM is
// called at least once, we track a confirmed client state.
type nfs40ClientState struct {
	longID string

	confirmationsByClientVerifier map[nfsv4.Verifier4]*clientConfirmationState
	confirmed                     *confirmedClientState
}

// clientConfirmationState keeps track of all state corresponding to a
// single client confirmation record created through SETCLIENTID.
type clientConfirmationState struct {
	client         *nfs40ClientState
	clientVerifier nfsv4.Verifier4
	key            clientConfirmationKey

	nextIdle     *clientConfirmationState
	previousIdle *clientConfirmationState
	lastSeen     time.Time
	holdCount    int
}

// removeFromIdleList removes the client confirmation from the list of
// clients that are currently not performing any operations against the
// server.
func (ccs *clientConfirmationState) removeFromIdleList() {
	ccs.previousIdle.nextIdle = ccs.nextIdle
	ccs.nextIdle.previousIdle = ccs.previousIdle
	ccs.previousIdle = nil
	ccs.nextIdle = nil
}

// insertIntoIdleList inserts the client confirmation into the list of
// clients that are currently not performing any operations against the
// server.
func (ccs *clientConfirmationState) insertIntoIdleList(p *nfs40Program) {
	ccs.previousIdle = p.idleClientConfirmations.previousIdle
	ccs.nextIdle = &p.idleClientConfirmations
	ccs.previousIdle.nextIdle = ccs
	ccs.nextIdle.previousIdle = ccs
	ccs.lastSeen = p.now
}

// hold the client confirmation in such a way that it's not garbage
// collected. This needs to be called prior to performing a blocking
// operation.
func (ccs *clientConfirmationState) hold(p *nfs40Program) {
	if ccs.holdCount == 0 {
		ccs.removeFromIdleList()
	}
	ccs.holdCount++
}

// release the client confirmation in such a way that it may be garbage
// collected.
func (ccs *clientConfirmationState) release(p *nfs40Program) {
	if ccs.holdCount == 0 {
		panic("Attempted to decrease zero hold count")
	}
	ccs.holdCount--
	if ccs.holdCount == 0 {
		ccs.insertIntoIdleList(p)
	}
}

// remove the client confirmation. If the client was confirmed through
// SETCLIENTID_CONFIRM, all open files and acquired locks will be
// released.
func (ccs *clientConfirmationState) remove(p *nfs40Program, ll *leavesToClose) {
	if ccs.holdCount != 0 {
		panic("Attempted to remove a client confirmation that was running one or more blocking operations")
	}

	client := ccs.client
	confirmedClient := client.confirmed
	if confirmedClient != nil && confirmedClient.confirmation == ccs {
		// This client confirmation record was confirmed,
		// meaning that removing it should also close all opened
		// files and release all locks.
		for _, oos := range confirmedClient.openOwners {
			oos.remove(p, ll)
		}
		if len(confirmedClient.lockOwners) != 0 {
			panic("Removing open-owners should have removed lock-owners as well")
		}
		client.confirmed = nil
	}

	// Remove the client confirmation.
	delete(client.confirmationsByClientVerifier, ccs.clientVerifier)
	delete(p.clientConfirmationsByKey, ccs.key)
	delete(p.clientConfirmationsByShortID, ccs.key.shortClientID)
	ccs.removeFromIdleList()

	// Remove the client if it no longer contains any confirmations.
	if len(client.confirmationsByClientVerifier) == 0 {
		delete(p.clientsByLongID, client.longID)
	}
}

// confirmedClientState stores all state for a client that has been
// confirmed through SETCLIENTID_CONFIRM.
type confirmedClientState struct {
	confirmation *clientConfirmationState
	openOwners   map[string]*nfs40OpenOwnerState
	lockOwners   map[string]*nfs40LockOwnerState
}

// clientConfirmationKey contains the information that a client must
// provide through SETCLIENTID_CONFIRM to confirm the client's
// registration.
type clientConfirmationKey struct {
	shortClientID  uint64
	serverVerifier nfsv4.Verifier4
}

// nfs40OpenOwnerState stores information on a single open-owner, which
// is a single process running on the client that opens files through
// the mount.
type nfs40OpenOwnerState struct {
	confirmedClient *confirmedClientState
	key             string

	// When not nil, an OPEN or OPEN_CONFIRM operation is in progress.
	currentTransactionWait <-chan struct{}

	confirmed     bool
	filesByHandle map[string]*nfs40OpenOwnerFileState

	// The outcome of the last transaction. This is needed to respond
	// to retries, but also to definitively remove state IDs closed
	// by the last transaction.
	lastSeqID    nfsv4.Seqid4
	lastResponse openOwnerResponse
	closedFile   *nfs40OpenOwnerFileState

	// Double linked list for open-owners that are unused. These
	// need to be garbage collected after some time, as the client
	// does not do that explicitly.
	nextUnused     *nfs40OpenOwnerState
	previousUnused *nfs40OpenOwnerState
	lastUsed       time.Time
}

// waitForCurrentTransactionCompletion blocks until any transaction that
// is running right now completes. Because it needs to drop the lock
// while waiting, this method returns a boolean value indicating whether
// it's safe to progress. If not, the caller should retry the lookup of
// the open-owner state.
func (oos *nfs40OpenOwnerState) waitForCurrentTransactionCompletion(p *nfs40Program) bool {
	if wait := oos.currentTransactionWait; wait != nil {
		p.leave()
		<-wait
		p.enter()
		return false
	}
	return true
}

// forgetLastResponse can be called when the cached response of the last
// transaction needs to be removed. This is at the start of any
// subsequent transaction, or when reinitializing/removing the
// open-owner state.
//
// This method MUST be called before making any mutations to the
// open-owner state, as it also removes resources that were released
// during the previous transaction.
func (oos *nfs40OpenOwnerState) forgetLastResponse(p *nfs40Program) {
	oos.lastResponse = openOwnerResponse{}
	if oofs := oos.closedFile; oofs != nil {
		oos.closedFile = nil
		oofs.removeFinalize(p)
	}
}

// reinitialize the open-owner state in such a way that no files are
// opened. This method can be called when an unconfirmed open-owner is
// repurposed, or prior to forcefully removing an open-owner.
func (oos *nfs40OpenOwnerState) reinitialize(p *nfs40Program, ll *leavesToClose) {
	if oos.currentTransactionWait != nil {
		panic("Attempted to reinitialize an open-owner while a transaction is in progress")
	}

	oos.forgetLastResponse(p)
	for _, oofs := range oos.filesByHandle {
		oofs.removeStart(p, ll)
		oofs.removeFinalize(p)
	}
}

// isUnused returns whether the open-owner state is unused, meaning that
// it should be garbage collected if a sufficient amount of time passes.
func (oos *nfs40OpenOwnerState) isUnused() bool {
	return len(oos.filesByHandle) == 0 ||
		(len(oos.filesByHandle) == 1 && oos.closedFile != nil) ||
		!oos.confirmed
}

// removeFromUnusedList removes the open-owner state from the list of
// open-owner states that have no open files or are not confirmed. These
// are garbage collected if a sufficient amount of time passes.
func (oos *nfs40OpenOwnerState) removeFromUnusedList() {
	oos.previousUnused.nextUnused = oos.nextUnused
	oos.nextUnused.previousUnused = oos.previousUnused
	oos.previousUnused = nil
	oos.nextUnused = nil
}

// remove the open-owner state. All opened files will be closed.
func (oos *nfs40OpenOwnerState) remove(p *nfs40Program, ll *leavesToClose) {
	oos.reinitialize(p, ll)
	if oos.nextUnused != nil {
		oos.removeFromUnusedList()
	}
	delete(oos.confirmedClient.openOwners, oos.key)
	nfs40ProgramOpenOwnersRemoved.Inc()
}

// unconfirmedOpenOwnerPolicy is an enumeration that describes how
// startTransaction() should behave when called against an open-owner
// that has not been confirmed.
type unconfirmedOpenOwnerPolicy int

const (
	// Allow the transaction to take place against unconfirmed
	// open-owners. This should be used by OPEN_CONFIRM.
	unconfirmedOpenOwnerPolicyAllow = iota
	// Don't allow the transaction to take place against unconfirmed
	// open-owners. This should be used by CLOSE, OPEN_DOWNGRADE,
	// etc..
	unconfirmedOpenOwnerPolicyDeny
	// Allow the transaction to take place against unconfirmed
	// open-owners, but do reinitialize them before progressing.
	// This should be used by OPEN, as it should assume that the
	// previously sent operation was a replay.
	//
	// More details: RFC 7530, section 16.18.5, paragraph 5.
	unconfirmedOpenOwnerPolicyReinitialize
)

func (oos *nfs40OpenOwnerState) startTransaction(p *nfs40Program, seqID nfsv4.Seqid4, ll *leavesToClose, policy unconfirmedOpenOwnerPolicy) (openOwnerTransaction, *openOwnerResponse, nfsv4.Nfsstat4) {
	if oos.currentTransactionWait != nil {
		panic("Attempted to start a new transaction while another one is in progress")
	}

	if lastResponse := &oos.lastResponse; lastResponse.isSet() && seqID == oos.lastSeqID {
		// Replay of the last request, meaning we should return
		// a cached response. This can only be done when the
		// type of operation is the same, which is determined by
		// the caller.
		//
		// More details: RFC 7530, section 9.1.9, bullet point 3.
		return openOwnerTransaction{}, lastResponse, nfsv4.NFS4ERR_BAD_SEQID
	}

	if oos.confirmed {
		// For confirmed open-owners, only permit operations
		// that start the next transaction.
		if seqID != nextSeqID(oos.lastSeqID) {
			return openOwnerTransaction{}, nil, nfsv4.NFS4ERR_BAD_SEQID
		}
	} else {
		switch policy {
		case unconfirmedOpenOwnerPolicyAllow:
			if seqID != nextSeqID(oos.lastSeqID) {
				return openOwnerTransaction{}, nil, nfsv4.NFS4ERR_BAD_SEQID
			}
		case unconfirmedOpenOwnerPolicyDeny:
			return openOwnerTransaction{}, nil, nfsv4.NFS4ERR_BAD_SEQID
		case unconfirmedOpenOwnerPolicyReinitialize:
			oos.reinitialize(p, ll)
		}
	}

	// Start a new transaction. Because the client has sent a
	// request with a new sequence ID, we know it will no longer
	// attempt to retry the previous operation. Release the last
	// response and any state IDs that were closed during the
	// previous operation.
	oos.forgetLastResponse(p)
	wait := make(chan struct{}, 1)
	oos.currentTransactionWait = wait

	if oos.nextUnused != nil {
		// Prevent garbage collection of the open-owner while
		// operation takes place. It will be reinserted upon
		// completion of the transaction, if needed.
		oos.removeFromUnusedList()
	}

	// Prevent garbage collection of the client.
	oos.confirmedClient.confirmation.hold(p)

	return openOwnerTransaction{
		program: p,
		state:   oos,
		seqID:   seqID,
		wait:    wait,
	}, nil, nfsv4.NFS4_OK
}

// openOwnerTransaction is a helper object for completing a transaction
// that was created using startTransaction().
type openOwnerTransaction struct {
	program *nfs40Program
	state   *nfs40OpenOwnerState
	seqID   nfsv4.Seqid4
	wait    chan<- struct{}
}

func (oot *openOwnerTransaction) complete(operation nfsv4.NfsOpnum4, response *openOwnerResponse, closedFile *nfs40OpenOwnerFileState) {
	close(oot.wait)
	oos := oot.state
	oos.currentTransactionWait = nil

	if transactionShouldComplete(response.status) {
		oos.lastSeqID = oot.seqID
		oos.lastResponse = *response
		oos.lastResponse.operation = operation
		oos.closedFile = closedFile
	}

	p := oot.program
	if oos.isUnused() {
		// Open-owner should be garbage collected. Insert it
		// into the list of open-owners to be removed.
		oos.previousUnused = p.unusedOpenOwners.previousUnused
		oos.nextUnused = &p.unusedOpenOwners
		oos.previousUnused.nextUnused = oos
		oos.nextUnused.previousUnused = oos
		oos.lastUsed = p.now
	}

	// Re-enable garbage collection of the client.
	oos.confirmedClient.confirmation.release(p)
}

// lockOwnerResponse contains the response of a lock-owner transaction.
// It is preserved after the transaction completes, so that it can be
// sent once more if the client retries the operation. It may therefore
// not refer to any memory owned by the request.
type lockOwnerResponse struct {
	// The operation that was performed, or zero if no response is
	// present.
	operation nfsv4.NfsOpnum4
	status    nfsv4.Nfsstat4

	// The resulting state ID, if successful.
	stateID nfsv4.Stateid4

	// Only set if LOCK failed with NFS4ERR_DENIED.
	lockDenied nfsv4.Lock4denied
}

func (r *lockOwnerResponse) isSet() bool {
	return r.operation != 0
}

// isReplay returns whether the response of the last transaction can be
// returned to a client that sent an operation having the same sequence
// ID. For operations that take a state ID of the open-owner or
// lock-owner itself, the state ID that was returned must be the
// successor of the one in the request.
func (r *lockOwnerResponse) isReplay(operation nfsv4.NfsOpnum4, requestStateID *nfsv4.Stateid4) bool {
	return r != nil &&
		r.operation == operation &&
		(requestStateID == nil || r.status != nfsv4.NFS4_OK || isNextStateID(&r.stateID, requestStateID))
}

func (r *lockOwnerResponse) writeLock(res nfsv4.Lock4resWriter) nfsv4.Nfsstat4 {
	switch r.status {
	case nfsv4.NFS4_OK:
		res.NFS4_OK(nfsv4.Lock4resok{LockStateid: r.stateID})
	case nfsv4.NFS4ERR_DENIED:
		res.NFS4ERR_DENIED().WriteValue(r.lockDenied)
	}
	return r.status
}

func (r *lockOwnerResponse) writeLocku(res nfsv4.Locku4resWriter) nfsv4.Nfsstat4 {
	if r.status == nfsv4.NFS4_OK {
		res.NFS4_OK(r.stateID)
	}
	return r.status
}

// openOwnerResponse contains the response of an open-owner transaction.
//
// LOCK operations that create a new lock-owner file are transactions on
// both the open-owner and the lock-owner. Open-owners must therefore be
// able to store any response that lock-owners can.
type openOwnerResponse struct {
	lockOwnerResponse

	// Only set if OPEN was successful.
	openChangeInfo nfsv4.ChangeInfo4
	openFlags      uint32
	openAttrset    []uint32
}

func newOpenOwnerErrorResponse(status nfsv4.Nfsstat4) openOwnerResponse {
	return openOwnerResponse{
		lockOwnerResponse: lockOwnerResponse{status: status},
	}
}

// isReplay is identical to lockOwnerResponse.isReplay(). It needs to be
// provided explicitly, as calling a promoted method through a nil
// pointer panics.
func (r *openOwnerResponse) isReplay(operation nfsv4.NfsOpnum4, requestStateID *nfsv4.Stateid4) bool {
	return r != nil && r.lockOwnerResponse.isReplay(operation, requestStateID)
}

func (r *openOwnerResponse) writeClose(res nfsv4.Close4resWriter) nfsv4.Nfsstat4 {
	if r.status == nfsv4.NFS4_OK {
		res.NFS4_OK(r.stateID)
	}
	return r.status
}

func (r *openOwnerResponse) writeOpen(res nfsv4.Open4resWriter) nfsv4.Nfsstat4 {
	if r.status == nfsv4.NFS4_OK {
		resok := res.NFS4_OK()
		resok.SetStateid(r.stateID)
		resok.SetCinfo(r.openChangeInfo)
		resok.SetRflags(r.openFlags)
		resok.Attrset().Add(r.openAttrset...)
		resok.AfterAttrset().Delegation().OPEN_DELEGATE_NONE()
	}
	return r.status
}

func (r *openOwnerResponse) writeOpenConfirm(res nfsv4.OpenConfirm4resWriter) nfsv4.Nfsstat4 {
	if r.status == nfsv4.NFS4_OK {
		res.NFS4_OK(nfsv4.OpenConfirm4resok{OpenStateid: r.stateID})
	}
	return r.status
}

func (r *openOwnerResponse) writeOpenDowngrade(res nfsv4.OpenDowngrade4resWriter) nfsv4.Nfsstat4 {
	if r.status == nfsv4.NFS4_OK {
		res.NFS4_OK(nfsv4.OpenDowngrade4resok{OpenStateid: r.stateID})
	}
	return r.status
}

// nfs40OpenOwnerFileState stores information on a file that is currently
// opened within the context of a single open-owner.
type nfs40OpenOwnerFileState struct {
	// Constant fields.
	openedFile *OpenedFile

	// Variable fields.
	openOwner      *nfs40OpenOwnerState
	shareAccess    virtual.ShareMask
	stateID        nfs40RegularStateID
	shareCount     shareCount
	lockOwnerFiles map[*nfs40LockOwnerState]*nfs40LockOwnerFileState
}

// downgradeShareAccess downgrades the share reservations of an
// open-owner file or lock-owner-file. If this causes a given share
// reservation to become unused by the open-owner file and all of its
// lock-owner files, it schedules (partial) closure of the underlying
// virtual.Leaf object.
//
// This method is called at the end of CLOSE and RELEASE_LOCKOWNER, but
// also at the end of READ or WRITE. A call to CLOSE/RELEASE_LOCKOWNER
// may not immediately close a file if one or more READ/WRITE operations
// are still in progress.
func (oofs *nfs40OpenOwnerFileState) downgradeShareAccess(shareAccess *virtual.ShareMask, newShareAccess virtual.ShareMask, ll *leavesToClose) {
	if shareAccessToClose := oofs.shareCount.downgrade(shareAccess, newShareAccess); shareAccessToClose != 0 {
		ll.leaves = append(ll.leaves, leafToClose{
			leaf:        oofs.openedFile.GetLeaf(),
			shareAccess: shareAccessToClose,
		})
	}
}

func (oofs *nfs40OpenOwnerFileState) removeStart(p *nfs40Program, ll *leavesToClose) {
	// Release lock state IDs associated with the file. This should
	// be done as part of CLOSE; not LOCKU. If these have one or
	// more byte ranges locked, we unlock them. It would also be
	// permitted to return NFS4ERR_LOCKS_HELD, requiring that the
	// client issues LOCKU operations before retrying, but that is
	// less efficient.
	//
	// More details:
	// - RFC 7530, section 9.1.4.4, paragraph 1.
	// - RFC 7530, section 9.10, paragraph 3.
	// - RFC 7530, section 16.2.4, paragraph 2.
	for _, lofs := range oofs.lockOwnerFiles {
		lofs.remove(p, ll)
	}

	oofs.downgradeShareAccess(&oofs.shareAccess, 0, ll)
}

// removeFinalize removes an opened file from the open-owner state. This
// method is not called during CLOSE, but during the next transaction on
// an open-owner. This ensures that its state ID remains resolvable,
// allowing the CLOSE operation to be retried.
func (oofs *nfs40OpenOwnerFileState) removeFinalize(p *nfs40Program) {
	// Disconnect the nfs40OpenOwnerFileState.
	handleKey := string(oofs.openedFile.GetHandle())
	delete(oofs.openOwner.filesByHandle, handleKey)
	delete(p.openOwnerFilesByOther, oofs.stateID.other)
	oofs.openOwner = nil
	nfs40ProgramOpenOwnerFilesRemoved.Inc()

	// We no longer need to guarantee that the filehandle remains
	// resolvable via PUTFH, and also don't need to track byte-range
	// locks.
	oofs.openedFile.Close()
}

// Upgrade the share access mask of an opened file (e.g., from reading
// to reading and writing). This needs to be performed if an open-owner
// attempts to open the same file multiple times.
func (oofs *nfs40OpenOwnerFileState) upgrade(shareAccess virtual.ShareMask, leaf virtual.Leaf, ll *leavesToClose) {
	if overlap := oofs.shareCount.upgrade(&oofs.shareAccess, shareAccess); overlap != 0 {
		// As there is overlap between the share access masks,
		// the file is opened redundantly. Close it.
		ll.leaves = append(ll.leaves, leafToClose{
			leaf:        leaf,
			shareAccess: overlap,
		})
	}
	oofs.stateID.seqID = nextSeqID(oofs.stateID.seqID)
}

// nfs40OpenOwnerState stores information on a single lock-owner, which
// is a single process running on the client that acquires locks against
// files through the mount.
//
// More details: RFC 7530, section 16.10.5, paragraph 6.
type nfs40LockOwnerState struct {
	confirmedClient *confirmedClientState
	owner           nfsv4.LockOwner4

	lastSeqID    nfsv4.Seqid4
	lastResponse lockOwnerResponse
	files        []*nfs40LockOwnerFileState
}

func (los *nfs40LockOwnerState) forgetLastResponse(p *nfs40Program) {
	los.lastResponse = lockOwnerResponse{}
}

func (los *nfs40LockOwnerState) startTransaction(p *nfs40Program, seqID nfsv4.Seqid4, initialTransaction bool) (lockOwnerTransaction, *lockOwnerResponse, nfsv4.Nfsstat4) {
	if lastResponse := &los.lastResponse; lastResponse.isSet() && seqID == los.lastSeqID {
		// Replay of the last request, meaning we should return
		// a cached response. This can only be done when the
		// type of operation is the same, which is determined by
		// the caller.
		//
		// More details: RFC 7530, section 9.1.9, bullet point 3.
		return lockOwnerTransaction{}, lastResponse, nfsv4.NFS4ERR_BAD_SEQID
	}

	if !initialTransaction && seqID != nextSeqID(los.lastSeqID) {
		return lockOwnerTransaction{}, nil, nfsv4.NFS4ERR_BAD_SEQID
	}

	// Start a new transaction. Because the client has sent a
	// request with a new sequence ID, we know it will no longer
	// attempt to retry the previous operation. Release the last
	// response and any state IDs that were closed during the
	// previous operation.
	los.forgetLastResponse(p)

	// Prevent garbage collection of the client.
	los.confirmedClient.confirmation.hold(p)

	return lockOwnerTransaction{
		program: p,
		state:   los,
		seqID:   seqID,
	}, nil, nfsv4.NFS4_OK
}

type lockOwnerTransaction struct {
	program *nfs40Program
	state   *nfs40LockOwnerState
	seqID   nfsv4.Seqid4
}

func (lot *lockOwnerTransaction) complete(operation nfsv4.NfsOpnum4, response *lockOwnerResponse) {
	los := lot.state
	if transactionShouldComplete(response.status) {
		los.lastSeqID = lot.seqID
		los.lastResponse = *response
		los.lastResponse.operation = operation
	}

	// Re-enable garbage collection of the client.
	p := lot.program
	los.confirmedClient.confirmation.release(p)
}

type nfs40LockOwnerFileState struct {
	// Constant fields.
	lockOwner     *nfs40LockOwnerState
	openOwnerFile *nfs40OpenOwnerFileState
	shareAccess   virtual.ShareMask

	// Variable fields.
	lockOwnerIndex int
	stateID        nfs40RegularStateID
	lockCount      int
}

func (lofs *nfs40LockOwnerFileState) remove(p *nfs40Program, ll *leavesToClose) {
	if lofs.lockCount > 0 {
		// Lock-owner still has one or more locks held on this
		// file. Issue an unlock operation that spans the full
		// range of the file to release all locks at once.
		lofs.lockCount += lofs.openOwnerFile.openedFile.UnlockAll(&lofs.lockOwner.owner)
		if lofs.lockCount != 0 {
			panic("Failed to release locks")
		}
	}

	// Remove the lock-owner file from maps.
	delete(p.lockOwnerFilesByOther, lofs.stateID.other)
	los := lofs.lockOwner
	oofs := lofs.openOwnerFile
	delete(oofs.lockOwnerFiles, los)
	oofs.downgradeShareAccess(&lofs.shareAccess, 0, ll)

	// Remove the lock-owner file from the list in the lock-owner.
	// We do need to make sure the list remains contiguous.
	lastIndex := len(los.files) - 1
	lastLOFS := los.files[lastIndex]
	lastLOFS.lockOwnerIndex = lofs.lockOwnerIndex
	los.files[lastLOFS.lockOwnerIndex] = lastLOFS
	los.files[lastIndex] = nil
	los.files = los.files[:lastIndex]
	lofs.lockOwnerIndex = -1

	// Remove the lock-owner if there are no longer any files
	// associated with it.
	if len(los.files) == 0 {
		delete(los.confirmedClient.lockOwners, string(los.owner.Owner))
	}
}

// leafToClose contains information on a virtual file system leaf node
// that needs to be closed at the end of the current operation, after
// locks have been released.
type leafToClose struct {
	leaf        virtual.Leaf
	shareAccess virtual.ShareMask
}

// leavesToClose is a list of virtual file system leaf nodes that need
// to be closed at the end of the current operation, after locks have
// been released.
type leavesToClose struct {
	leaves []leafToClose
}

func (ll *leavesToClose) empty() bool {
	return len(ll.leaves) == 0
}

func (ll *leavesToClose) closeAll() {
	for _, l := range ll.leaves {
		l.leaf.VirtualClose(l.shareAccess)
	}
}

// attrRequestToAttributesMask converts a bitmap of NFSv4 attributes to
// their virtual file system counterparts. This method is used by
// GETATTR and READDIR to determine which attributes need to be
// requested.
func attrRequestToAttributesMask(attrRequest *attributeBitmap) virtual.AttributesMask {
	var attributesMask virtual.AttributesMask
	if f := attrRequest.words[0]; f != 0 {
		// Attributes 0 to 31.
		if f&uint32(1<<nfsv4.FATTR4_TYPE) != 0 {
			attributesMask |= virtual.AttributesMaskFileType | virtual.AttributesMaskIsInNamedAttributeDirectory
		}
		if f&uint32(1<<nfsv4.FATTR4_CHANGE) != 0 {
			attributesMask |= virtual.AttributesMaskChangeID
		}
		if f&uint32(1<<nfsv4.FATTR4_SIZE) != 0 {
			attributesMask |= virtual.AttributesMaskSizeBytes | virtual.AttributesMaskSymlinkTarget
		}
		if f&uint32(1<<nfsv4.FATTR4_NAMED_ATTR) != 0 {
			attributesMask |= virtual.AttributesMaskHasNamedAttributes
		}
		if f&uint32(1<<nfsv4.FATTR4_FILEHANDLE) != 0 {
			attributesMask |= virtual.AttributesMaskFileHandle
		}
		if f&uint32(1<<nfsv4.FATTR4_FILEID) != 0 {
			attributesMask |= virtual.AttributesMaskInodeNumber
		}
	}
	if f := attrRequest.words[1]; f != 0 {
		// Attributes 32 to 63.
		if f&uint32(1<<(nfsv4.FATTR4_MODE-32)) != 0 {
			attributesMask |= virtual.AttributesMaskPermissions
		}
		if f&uint32(1<<(nfsv4.FATTR4_NUMLINKS-32)) != 0 {
			attributesMask |= virtual.AttributesMaskLinkCount
		}
		if f&uint32(1<<(nfsv4.FATTR4_OWNER-32)) != 0 {
			attributesMask |= virtual.AttributesMaskOwnerUserID
		}
		if f&uint32(1<<(nfsv4.FATTR4_OWNER_GROUP-32)) != 0 {
			attributesMask |= virtual.AttributesMaskOwnerGroupID
		}
		if f&uint32(1<<(nfsv4.FATTR4_RAWDEV-32)) != 0 {
			attributesMask |= virtual.AttributesMaskDeviceNumber
		}
		if f&uint32(1<<(nfsv4.FATTR4_TIME_ACCESS-32)) != 0 {
			attributesMask |= virtual.AttributesMaskLastAccessTime
		}
		if f&uint32(1<<(nfsv4.FATTR4_TIME_METADATA-32)) != 0 {
			attributesMask |= virtual.AttributesMaskLastStatusChangeTime
		}
		if f&uint32(1<<(nfsv4.FATTR4_TIME_MODIFY-32)) != 0 {
			attributesMask |= virtual.AttributesMaskLastDataModificationTime
		}
	}
	return attributesMask
}

// deterministicNfstime4 is a timestamp that is reported as the access,
// metadata and modify time of all files. If these timestamps were not
// returned, clients would use 1970-01-01T00:00:00Z. As this tends to
// confuse many tools, a deterministic timestamp is used instead.
var deterministicNfstime4 = timeToNfstime4(filesystem.DeterministicFileModificationTimestamp)

func attributesMaskToBitmap4(in virtual.AttributesMask) []uint32 {
	out := make([]uint32, 2)
	if in&virtual.AttributesMaskPermissions != 0 {
		out[1] |= (1 << (nfsv4.FATTR4_MODE - 32))
	}
	if in&virtual.AttributesMaskOwnerUserID != 0 {
		out[1] |= (1 << (nfsv4.FATTR4_OWNER - 32))
	}
	if in&virtual.AttributesMaskOwnerGroupID != 0 {
		out[1] |= (1 << (nfsv4.FATTR4_OWNER_GROUP - 32))
	}
	if in&virtual.AttributesMaskSizeBytes != 0 {
		out[0] |= (1 << nfsv4.FATTR4_SIZE)
	}
	for len(out) > 0 && out[len(out)-1] == 0 {
		out = out[:len(out)-1]
	}
	return out
}

// nextSeqID increments a sequence ID according to the rules described
// in RFC 7530, section 9.1.3.
func nextSeqID(seqID nfsv4.Seqid4) nfsv4.Seqid4 {
	if seqID == math.MaxUint32 {
		return 1
	}
	return seqID + 1
}

// isNextStateID returns true if state ID a is the successor of state ID b.
//
// At a minimum, the standard states that when returning a cached
// response to operations such as CLOSE, LOCK, LOCKU, OPEN_CONFIRM, and
// OPEN_DOWNGRADE, it is sufficient to compare the original operation
// type and the operation's sequence ID. This function can be used to
// increase strictness by ensuring that the state IDs in the request
// also match the originally provided values.
//
// More details: RFC 7530, section 9.1.9, bullet point 3.
func isNextStateID(a, b *nfsv4.Stateid4) bool {
	return a.Other == b.Other && a.Seqid == nextSeqID(b.Seqid)
}

// nfs40ShareAccessToShareMask converts NFSv4 share_access values that
// are part of OPEN and OPEN_DOWNGRADE requests to our equivalent
// ShareMask values.
func nfs40ShareAccessToShareMask(in uint32) (virtual.ShareMask, nfsv4.Nfsstat4) {
	switch in {
	case nfsv4.OPEN4_SHARE_ACCESS_READ:
		return virtual.ShareMaskRead, nfsv4.NFS4_OK
	case nfsv4.OPEN4_SHARE_ACCESS_WRITE:
		return virtual.ShareMaskWrite, nfsv4.NFS4_OK
	case nfsv4.OPEN4_SHARE_ACCESS_BOTH:
		return virtual.ShareMaskRead | virtual.ShareMaskWrite, nfsv4.NFS4_OK
	default:
		return 0, nfsv4.NFS4ERR_INVAL
	}
}

// Even though no "." and ".." entries should be returned, the NFSv4
// spec requires that cookie values 0, 1 and 2 are never returned.
// Offset all responses by this value.
const lastReservedCookie = 2

// emptyReaddir4resokSizeBytes is the size of a READDIR4resok structure
// that does not contain any entries: a cookie verifier, a boolean value
// indicating that no entries follow, and the end-of-file flag.
const emptyReaddir4resokSizeBytes = nfsv4.NFS4_VERIFIER_SIZE + 4 + 4

// readdirReporter is an implementation of DirectoryEntryReporter that
// reports the contents of a directory in the NFSv4 directory entry
// format.
type readdirReporter struct {
	*attributesEncoder
	attrRequest nfsv4.Bitmap4
	maxCount    nfsv4.Count4
	dirCount    nfsv4.Count4

	currentMaxCount nfsv4.Count4
	currentDirCount nfsv4.Count4
	entries         nfsv4.Entry4ListWriter
	hasEntries      bool
	endOfFile       bool
	filename        []byte
}

func (r *readdirReporter) ReportEntry(nextCookie uint64, name path.Component, child virtual.DirectoryChild, attributes *virtual.Attributes) bool {
	// The dircount field is a hint of the maximum number of bytes
	// of directory information that should be returned. Only the
	// size of the XDR encoded filename and cookie should contribute
	// to its value.
	r.filename = append(r.filename[:0], name.String()...)
	if r.dirCount != 0 {
		filenameSizeBytes := 4 + (len(r.filename)+3)&^3
		const cookieSizeBytes = 8
		r.currentDirCount += nfsv4.Count4(filenameSizeBytes + cookieSizeBytes)
		if r.currentDirCount > r.dirCount {
			r.endOfFile = false
			return false
		}
	}

	// Entries are prefixed with a boolean value indicating their
	// presence. This has the same size as the one that's part of
	// the entry4 structure, which indicates whether another entry
	// follows.
	start := r.entries.Mark()
	entry := r.entries.Add()
	entry.SetCookie(lastReservedCookie + nextCookie)
	entry.Name(r.filename)
	r.writeFattr4(attributes, r.attrRequest, entry.AfterName().Attrs())

	// The maxcount field is the maximum number of bytes for the
	// READDIR4resok structure.
	r.currentMaxCount += nfsv4.Count4(r.entries.Mark() - start)
	if r.currentMaxCount > r.maxCount {
		// Discard the entry, as it does not fit.
		r.entries.Rewind(start)
		r.endOfFile = false
		return false
	}
	r.hasEntries = true
	return true
}

// fattr4ToAttributes converts a client-provided NFSv4 fattr4 to a set
// of virtual file system attributes. Only attributes that are both
// writable and supported by this implementation are accepted.
//
// FATTR4_TIME_ACCESS_SET / FATTR4_TIME_MODIFY_SET requests that use
// the SET_TO_SERVER_TIME4 arm are encoded by writing a zero
// time.Time into the regular LastAccessTime / LastDataModificationTime
// field; consumers detect this via time.IsZero() and substitute their
// own current time (e.g., UTIME_NOW on utimensat). The sentinel
// preserves the discriminant POSIX needs to apply utimensat
// permission rules differently between explicit-time (owner only)
// and UTIME_NOW (owner OR write permission).
func fattr4ToAttributes(in *nfsv4.Fattr4, out *virtual.Attributes) nfsv4.Nfsstat4 {
	attrMask := newAttributeBitmap(in.Attrmask)
	return attrValsToAttributes(&attrMask, in.AttrVals, out)
}

func attrValsToAttributes(attrMask *attributeBitmap, attrVals []byte, out *virtual.Attributes) nfsv4.Nfsstat4 {
	d := wire.NewDecoder(attrVals)
	if f := attrMask.words[0]; f != 0 {
		// Attributes 0 to 31.
		if f&^(1<<nfsv4.FATTR4_SIZE) != 0 {
			return nfsv4.NFS4ERR_ATTRNOTSUPP
		}
		if f&(1<<nfsv4.FATTR4_SIZE) != 0 {
			sizeBytes := nfsv4.DecodeUint64T(&d)
			if d.Err() != nil {
				return nfsv4.NFS4ERR_BADXDR
			}
			out.SetSizeBytes(sizeBytes)
		}
	}
	if f := attrMask.words[1]; f != 0 {
		// Attributes 32 to 63.
		if f&^((1<<(nfsv4.FATTR4_MODE-32))|
			(1<<(nfsv4.FATTR4_OWNER-32))|
			(1<<(nfsv4.FATTR4_OWNER_GROUP-32))|
			(1<<(nfsv4.FATTR4_TIME_ACCESS_SET-32))|
			(1<<(nfsv4.FATTR4_TIME_MODIFY_SET-32))) != 0 {
			return nfsv4.NFS4ERR_ATTRNOTSUPP
		}
		if f&(1<<(nfsv4.FATTR4_MODE-32)) != 0 {
			mode := nfsv4.DecodeMode4(&d)
			if d.Err() != nil {
				return nfsv4.NFS4ERR_BADXDR
			}
			out.SetPermissions(virtual.NewPermissionsFromMode(mode))
		}
		if f&(1<<(nfsv4.FATTR4_OWNER-32)) != 0 {
			// RFC 7530 §5.8.2.21 / RFC 8881 §5.9: FATTR4_OWNER is
			// "user@domain" form. The corresponding emission code
			// in writeAttributes already only writes numeric uid as
			// a decimal string, so we accept the same form on parse
			// for round-trip symmetry. Textual name@domain
			// resolution would require an injectable resolver and
			// is not currently supported.
			owner := nfsv4.DecodeUtf8strMixed(&d)
			if d.Err() != nil {
				return nfsv4.NFS4ERR_BADXDR
			}
			uid, err := strconv.ParseUint(string(owner), 10, 32)
			if err != nil {
				return nfsv4.NFS4ERR_BADOWNER
			}
			out.SetOwnerUserID(uint32(uid))
		}
		if f&(1<<(nfsv4.FATTR4_OWNER_GROUP-32)) != 0 {
			// See FATTR4_OWNER above for the numeric-only rationale.
			group := nfsv4.DecodeUtf8strMixed(&d)
			if d.Err() != nil {
				return nfsv4.NFS4ERR_BADXDR
			}
			gid, err := strconv.ParseUint(string(group), 10, 32)
			if err != nil {
				return nfsv4.NFS4ERR_BADOWNER
			}
			out.SetOwnerGroupID(uint32(gid))
		}
		if f&(1<<(nfsv4.FATTR4_TIME_ACCESS_SET-32)) != 0 {
			st := nfsv4.DecodeFattr4TimeAccessSet(&d)
			if d.Err() != nil {
				return nfsv4.NFS4ERR_BADXDR
			}
			if t, ok := st.AsSET_TO_CLIENT_TIME4(); ok {
				out.SetLastAccessTime(time.Unix(t.Seconds, int64(t.Nseconds)))
			} else {
				// SET_TO_SERVER_TIME4: write a zero time.Time as
				// the "use server time" sentinel; consumers
				// detect via IsZero() and substitute their own
				// current time (e.g., UTIME_NOW).
				out.SetLastAccessTime(time.Time{})
			}
		}
		if f&(1<<(nfsv4.FATTR4_TIME_MODIFY_SET-32)) != 0 {
			st := nfsv4.DecodeFattr4TimeModifySet(&d)
			if d.Err() != nil {
				return nfsv4.NFS4ERR_BADXDR
			}
			if t, ok := st.AsSET_TO_CLIENT_TIME4(); ok {
				out.SetLastDataModificationTime(time.Unix(t.Seconds, int64(t.Nseconds)))
			} else {
				out.SetLastDataModificationTime(time.Time{})
			}
		}
	}
	if attrMask.words[2] != 0 || attrMask.hasHigherAttributes {
		return nfsv4.NFS4ERR_ATTRNOTSUPP
	}
	if d.Finish() != nil {
		// Provided attributes contain trailing data.
		return nfsv4.NFS4ERR_BADXDR
	}
	return nfsv4.NFS4_OK
}

// transactionShouldComplete returns whether a transaction should be
// completed, based on the resulting status code of the transaction.
// Even in the case where an errors occurs, should the sequence number
// of the client be advanced. The only exception is if the operation
// fails with any of the errors listed below.
//
// More details: RFC 7530, section 9.1.7, last paragraph.
func transactionShouldComplete(st nfsv4.Nfsstat4) bool {
	return st != nfsv4.NFS4ERR_STALE_CLIENTID &&
		st != nfsv4.NFS4ERR_STALE_STATEID &&
		st != nfsv4.NFS4ERR_BAD_STATEID &&
		st != nfsv4.NFS4ERR_BAD_SEQID &&
		st != nfsv4.NFS4ERR_BADXDR &&
		st != nfsv4.NFS4ERR_RESOURCE &&
		st != nfsv4.NFS4ERR_NOFILEHANDLE &&
		st != nfsv4.NFS4ERR_MOVED
}

// nfs40CompareStateSeqID compares a client-provided sequence ID value
// with one present on the server. The error that needs to be returned
// in case of non-matching sequence IDs depends on whether the value
// lies in the past or future.
//
// More details: RFC 7530, section 9.1.3, last paragraph.
func nfs40CompareStateSeqID(clientValue, serverValue nfsv4.Seqid4) nfsv4.Nfsstat4 {
	if clientValue == serverValue {
		return nfsv4.NFS4_OK
	}
	if int32(clientValue-serverValue) > 0 {
		return nfsv4.NFS4ERR_BAD_STATEID
	}
	return nfsv4.NFS4ERR_OLD_STATEID
}

// nfsv4NewComponent converts a filename string that's provided as part
// of an incoming request to a pathname component that can be provided
// to the virtual file system layer.
func nfsv4NewComponent(name []byte) (path.Component, nfsv4.Nfsstat4) {
	if len(name) == 0 {
		// Inherently invalid name.
		return path.Component{}, nfsv4.NFS4ERR_INVAL
	}
	component, ok := path.NewComponent(string(name))
	if !ok {
		// Name that is invalid for this implementation.
		return path.Component{}, nfsv4.NFS4ERR_BADNAME
	}
	// NAME_MAX (and other implementation-specific length bounds) is
	// enforced by the Directory implementation; it surfaces back as
	// StatusErrNameTooLong → NFS4ERR_NAMETOOLONG via toNFSv4Status.
	return component, nfsv4.NFS4_OK
}

// timeToNfstime4 converts a timestamp to its NFSv4 equivalent.
func timeToNfstime4(t time.Time) nfsv4.Nfstime4 {
	nanos := t.UnixNano()
	return nfsv4.Nfstime4{
		Seconds:  nanos / 1e9,
		Nseconds: uint32(nanos % 1e9),
	}
}

// pathParsertoLinktext4 converts the target of a symbolic link to its
// NFSv4 equivalent.
func pathParserToLinktext4(pathParser path.Parser, pathFormat path.Format) (nfsv4.Linktext4, bool) {
	pathBuilder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
	if err := path.Resolve(pathParser, scopeWalker); err != nil {
		return nil, false
	}
	pathString, err := pathFormat.GetString(pathBuilder)
	if err != nil {
		return nil, false
	}
	return nfsv4.Linktext4(pathString), true
}
