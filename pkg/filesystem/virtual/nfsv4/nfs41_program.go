package nfsv4

import (
	"bytes"
	"context"
	"encoding/binary"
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
)

// Special state IDs, as documented in RFC 8881, section 8.2.3.
var (
	anonymousStateID  = nfsv4.Stateid4{}
	readBypassStateID = nfsv4.Stateid4{
		Seqid: nfsv4.NFS4_UINT32_MAX,
		Other: [...]byte{
			0xff, 0xff, 0xff, 0xff,
			0xff, 0xff, 0xff, 0xff,
			0xff, 0xff, 0xff, 0xff,
		},
	}
	currentStateID = nfsv4.Stateid4{
		Seqid: 1,
	}
	invalidStateID = nfsv4.Stateid4{
		Seqid: nfsv4.NFS4_UINT32_MAX,
	}
)

type nfs41Program struct {
	attributesEncoder

	rootFileHandle    nfs41FileHandle
	openedFilesPool   *OpenedFilesPool
	serverOwner       nfsv4.ServerOwner4
	serverScope       []byte
	maxForeChanAttrs  *nfsv4.ChannelAttrs4
	rebootVerifier    nfsv4.Verifier4
	clock             clock.Clock
	enforcedLeaseTime time.Duration
	securityFlavors   []rpcv2.AuthFlavor

	clientsLock                  sync.Mutex
	now                          time.Time
	randomNumberGenerator        random.SingleThreadedGenerator
	clientsByOwnerID             map[string]*nfs41ClientState
	clientIncarnationsByClientID map[nfsv4.Clientid4]*clientIncarnationState
	sessionsBySessionID          map[nfsv4.Sessionid4]*sessionState
	idleClientIncarnations       clientIncarnationState
}

// NewNFS41Program creates an nfsv4.Nfs4Program that forwards all
// operations to a virtual file system. It implements most of the
// features of NFSv4.1.
//
// Arguments refer to a buffer that is reused after the request
// completes. Any state that outlives the request, such as the names of
// lock-owners, must therefore be cloned.
func NewNFS41Program(
	rootDirectory virtual.Directory,
	openedFilesPool *OpenedFilesPool,
	serverOwner nfsv4.ServerOwner4,
	serverScope []byte,
	maxForeChanAttrs *nfsv4.ChannelAttrs4,
	randomNumberGenerator random.SingleThreadedGenerator,
	rebootVerifier nfsv4.Verifier4,
	clock clock.Clock,
	enforcedLeaseTime, announcedLeaseTime time.Duration,
	pathFormat path.Format,
	securityFlavors []rpcv2.AuthFlavor,
) nfsv4.Nfs4Program {
	var attributes virtual.Attributes
	rootDirectory.VirtualGetAttributes(context.Background(), virtual.AttributesMaskFileHandle, &attributes)
	p := &nfs41Program{
		attributesEncoder: attributesEncoder{
			supportedAttributes: nfs41SupportedAttributes[:],
			announcedLeaseTime:  nfsv4.NfsLease4(announcedLeaseTime.Seconds()),
			pathFormat:          pathFormat,
		},
		rootFileHandle: nfs41FileHandle{
			handle: attributes.GetFileHandle(),
			node:   virtual.DirectoryChild{}.FromDirectory(rootDirectory),
		},
		openedFilesPool:   openedFilesPool,
		serverOwner:       serverOwner,
		serverScope:       serverScope,
		maxForeChanAttrs:  maxForeChanAttrs,
		rebootVerifier:    rebootVerifier,
		clock:             clock,
		enforcedLeaseTime: enforcedLeaseTime,
		securityFlavors:   securityFlavors,

		randomNumberGenerator:        randomNumberGenerator,
		clientsByOwnerID:             map[string]*nfs41ClientState{},
		clientIncarnationsByClientID: map[nfsv4.Clientid4]*clientIncarnationState{},
		sessionsBySessionID:          map[nfsv4.Sessionid4]*sessionState{},
	}
	p.idleClientIncarnations.previousIdle = &p.idleClientIncarnations
	p.idleClientIncarnations.nextIdle = &p.idleClientIncarnations
	return p
}

func (p *nfs41Program) enter() {
	for {
		now := p.clock.Now()
		p.clientsLock.Lock()
		if p.now.Before(now) {
			p.now = now
		}

		// Remove clients that have not renewed their state in
		// some time. Close all of the files and release all
		// locks owned by these clients.
		var ll leavesToClose
		minimumLastSeen := p.now.Add(-p.enforcedLeaseTime)
		for p.idleClientIncarnations.nextIdle != &p.idleClientIncarnations && p.idleClientIncarnations.nextIdle.lastSeen.Before(minimumLastSeen) {
			p.idleClientIncarnations.nextIdle.emptyAndRemove(p, &ll)
		}

		// If the code above ended up yielding files that need
		// to be closed, we close the files and retry.
		if ll.empty() {
			return
		}
		p.clientsLock.Unlock()
		ll.closeAll()
	}
}

func (p *nfs41Program) leave() {
	p.clientsLock.Unlock()
}

func (*nfs41Program) NfsV4Nfsproc4Null(ctx context.Context) error {
	return nil
}

func (p *nfs41Program) NfsV4Nfsproc4Compound(ctx context.Context, arguments nfsv4.Compound4args, compoundRes nfsv4.Compound4resWriter) error {
	compoundRes.Tag(arguments.Tag)
	resarray := compoundRes.AfterTag().Resarray()
	if arguments.Minorversion != 1 {
		compoundRes.SetStatus(nfsv4.NFS4ERR_MINOR_VERS_MISMATCH)
		return nil
	}

	argarray := arguments.Argarray
	firstOperation, ok := argarray.Next()
	if !ok {
		compoundRes.SetStatus(nfsv4.NFS4_OK)
		return nil
	}
	isOnlyOperation := argarray.Len() == 0

	// There are only six operations that are permitted to be used
	// as the first operation in a compound request.
	var status nfsv4.Nfsstat4
	switch firstOperation.GetArgop() {
	case nfsv4.OP_BIND_CONN_TO_SESSION:
		args, _ := firstOperation.AsOP_BIND_CONN_TO_SESSION()
		res := resarray.Add().OP_BIND_CONN_TO_SESSION()
		status = nfsv4.NFS4ERR_NOT_ONLY_OP
		if isOnlyOperation {
			status = p.opBindConnToSession(&args, res)
		}
		if status != nfsv4.NFS4_OK {
			res.Default(status)
		}
	case nfsv4.OP_CREATE_SESSION:
		args, _ := firstOperation.AsOP_CREATE_SESSION()
		res := resarray.Add().OP_CREATE_SESSION()
		status = nfsv4.NFS4ERR_NOT_ONLY_OP
		if isOnlyOperation {
			status = p.opCreateSession(&args, res)
		}
		if status != nfsv4.NFS4_OK {
			res.Default(status)
		}
	case nfsv4.OP_DESTROY_CLIENTID:
		args, _ := firstOperation.AsOP_DESTROY_CLIENTID()
		status = nfsv4.NFS4ERR_NOT_ONLY_OP
		if isOnlyOperation {
			status = p.opDestroyClientID(&args)
		}
		resarray.Add().OP_DESTROY_CLIENTID(nfsv4.DestroyClientid4res{DcrStatus: status})
	case nfsv4.OP_DESTROY_SESSION:
		args, _ := firstOperation.AsOP_DESTROY_SESSION()
		status = nfsv4.NFS4ERR_NOT_ONLY_OP
		if isOnlyOperation {
			status = p.opDestroySession(&args)
		}
		resarray.Add().OP_DESTROY_SESSION(nfsv4.DestroySession4res{DsrStatus: status})
	case nfsv4.OP_EXCHANGE_ID:
		args, _ := firstOperation.AsOP_EXCHANGE_ID()
		res := resarray.Add().OP_EXCHANGE_ID()
		status = nfsv4.NFS4ERR_NOT_ONLY_OP
		if isOnlyOperation {
			status = p.opExchangeID(&args, res)
		}
		if status != nfsv4.NFS4_OK {
			res.Default(status)
		}
	case nfsv4.OP_SEQUENCE:
		args, _ := firstOperation.AsOP_SEQUENCE()
		status = p.opSequence(ctx, &args, argarray, resarray)
	default:
		status = nfsv4.NFS4ERR_OP_NOT_IN_SESSION
		resarray.Add().OP_ILLEGAL(nfsv4.Illegal4res{Status: status})
	}
	compoundRes.SetStatus(status)
	return nil
}

func (p *nfs41Program) opBindConnToSession(args *nfsv4.BindConnToSession4args, res nfsv4.BindConnToSession4resWriter) nfsv4.Nfsstat4 {
	// As this server does not implement state protection and does
	// not send any requests over the backchannel, we only provide a
	// stub implementation that validates that the session ID is
	// valid.
	var dirFromServer nfsv4.ChannelDirFromServer4
	switch args.BctsaDir {
	case nfsv4.CDFC4_FORE:
		dirFromServer = nfsv4.CDFS4_FORE
	case nfsv4.CDFC4_BACK:
		dirFromServer = nfsv4.CDFS4_BACK
	case nfsv4.CDFC4_FORE_OR_BOTH:
		dirFromServer = nfsv4.CDFS4_BOTH
	case nfsv4.CDFC4_BACK_OR_BOTH:
		dirFromServer = nfsv4.CDFS4_BOTH
	default:
		return nfsv4.NFS4ERR_INVAL
	}

	sessID := args.BctsaSessid
	p.enter()
	_, ok := p.sessionsBySessionID[sessID]
	p.leave()
	if !ok {
		return nfsv4.NFS4ERR_BADSESSION
	}

	res.NFS4_OK(nfsv4.BindConnToSession4resok{
		BctsrSessid: sessID,
		BctsrDir:    dirFromServer,
	})
	return nfsv4.NFS4_OK
}

func (p *nfs41Program) opCreateSession(args *nfsv4.CreateSession4args, res nfsv4.CreateSession4resWriter) nfsv4.Nfsstat4 {
	var ll leavesToClose
	defer ll.closeAll()
	p.enter()
	defer p.leave()

	cis, ok := p.clientIncarnationsByClientID[args.CsaClientid]
	if !ok {
		return nfsv4.NFS4ERR_STALE_CLIENTID
	}

	switch args.CsaSequence {
	case cis.lastSequenceID:
		// Replay of the previous CREATE_SESSION request.
		return cis.lastCreateSessionResult.write(res)
	case cis.lastSequenceID + 1:
		// Hold and release the incarnation, so that the time at
		// which the incarnation gets garbage collected is
		// extended.
		cis.hold()
		defer cis.release(p)

		client := cis.client
		if confirmedIncarnation := client.confirmedIncarnation; confirmedIncarnation != cis {
			if confirmedIncarnation != nil {
				// The client has another confirmed incarnation.
				// Remove all state, such as open files and
				// locks.
				if confirmedIncarnation.holdCount > 0 {
					// The incarnation is currently running
					// one or more blocking operations. This
					// prevents us from closing files and
					// releasing locks.
					return nfsv4.NFS4ERR_DELAY
				}
				confirmedIncarnation.emptyAndRemove(p, &ll)
			}
			client.confirmedIncarnation = cis
		}

		// Allocate a new session.
		var sessionID nfsv4.Sessionid4
		p.randomNumberGenerator.Read(sessionID[:])
		session := &sessionState{
			sessionID:         sessionID,
			clientIncarnation: cis,

			previous: &cis.sessions,
			next:     cis.sessions.next,
			slots:    make([]slotState, p.maxForeChanAttrs.CaMaxrequests),
		}
		session.previous.next = session
		session.next.previous = session
		p.sessionsBySessionID[sessionID] = session

		cis.lastSequenceID = args.CsaSequence
		cis.lastCreateSessionResult = createSessionResult{
			status: nfsv4.NFS4_OK,
			resok: nfsv4.CreateSession4resok{
				CsrSessionid: sessionID,
				CsrSequence:  args.CsaSequence,
				// As for this use case we don't care
				// about server restarts, announce that
				// sessions are persistent. This forces
				// the client to use GUARDED4 instead of
				// EXCLUSIVE4_1 when creating files.
				CsrFlags: args.CsaFlags & (nfsv4.CREATE_SESSION4_FLAG_CONN_BACK_CHAN | nfsv4.CREATE_SESSION4_FLAG_PERSIST),
				CsrForeChanAttrs: nfsv4.ChannelAttrs4{
					CaHeaderpadsize:         min(args.CsaForeChanAttrs.CaHeaderpadsize, p.maxForeChanAttrs.CaHeaderpadsize),
					CaMaxrequestsize:        min(args.CsaForeChanAttrs.CaMaxrequestsize, p.maxForeChanAttrs.CaMaxrequestsize),
					CaMaxresponsesize:       min(args.CsaForeChanAttrs.CaMaxresponsesize, p.maxForeChanAttrs.CaMaxresponsesize),
					CaMaxresponsesizeCached: min(args.CsaForeChanAttrs.CaMaxresponsesizeCached, p.maxForeChanAttrs.CaMaxresponsesizeCached),
					CaMaxoperations:         p.maxForeChanAttrs.CaMaxoperations,
					CaMaxrequests:           p.maxForeChanAttrs.CaMaxrequests,
				},
				// We don't use the back channel right
				// now, so simply respect the values
				// provided by the client.
				CsrBackChanAttrs: args.CsaBackChanAttrs,
			},
		}
		// The only part that still refers to the request.
		rdmaIRD := &cis.lastCreateSessionResult.resok.CsrBackChanAttrs.CaRdmaIrd
		for v, ok := rdmaIRD.Next(); ok; v, ok = rdmaIRD.Next() {
			cis.lastCreateSessionResult.backChanRDMAIRD = append(cis.lastCreateSessionResult.backChanRDMAIRD, v)
		}
		*rdmaIRD = nfsv4.Uint32TArray{}
		return cis.lastCreateSessionResult.write(res)
	default:
		return nfsv4.NFS4ERR_SEQ_MISORDERED
	}
}

func (p *nfs41Program) opDestroyClientID(args *nfsv4.DestroyClientid4args) nfsv4.Nfsstat4 {
	p.enter()
	defer p.leave()

	cis, ok := p.clientIncarnationsByClientID[args.DcaClientid]
	if !ok {
		return nfsv4.NFS4ERR_STALE_CLIENTID
	}
	if cis.holdCount != 0 || len(cis.openOwnersByOwner) != 0 || cis.sessions.next != &cis.sessions {
		return nfsv4.NFS4ERR_CLIENTID_BUSY
	}
	cis.remove(p)
	return nfsv4.NFS4_OK
}

func (p *nfs41Program) opDestroySession(args *nfsv4.DestroySession4args) nfsv4.Nfsstat4 {
	p.enter()
	defer p.leave()

	session, ok := p.sessionsBySessionID[args.DsaSessionid]
	if !ok {
		return nfsv4.NFS4ERR_BADSESSION
	}
	session.remove(p)
	return nfsv4.NFS4_OK
}

// nfs41SupportedAttributes is the value of FATTR4_SUPPORTED_ATTRS that
// is announced to clients.
var nfs41SupportedAttributes = [...]uint32{
	nfs40SupportedAttributes[0],
	nfs40SupportedAttributes[1],
	1 << (nfsv4.FATTR4_SUPPATTR_EXCLCREAT - 64),
}

var serverImplementationDomain = []byte("buildbarn.github.io")

// createSessionResult is the outcome of a call to CREATE_SESSION. For
// every client incarnation, we need to cache the one of the last call.
type createSessionResult struct {
	status nfsv4.Nfsstat4

	// Only set if successful. The ca_rdma_ird field of the back
	// channel is stored separately, so that this structure does not
	// refer to memory owned by the request.
	resok           nfsv4.CreateSession4resok
	backChanRDMAIRD []uint32
}

// initialLastCreateSessionResult is the cached result that is returned
// if the client hasn't called CREATE_SESSION yet. This prevents the need
// for having a special case in CREATE_SESSION.
//
// More details: RFC 8881, section 18.36.4, paragraph 4.
var initialLastCreateSessionResult = createSessionResult{status: nfsv4.NFS4ERR_SEQ_MISORDERED}

func (r *createSessionResult) write(res nfsv4.CreateSession4resWriter) nfsv4.Nfsstat4 {
	if r.status == nfsv4.NFS4_OK {
		resok := res.NFS4_OK()
		resok.SetCsrSessionid(r.resok.CsrSessionid)
		resok.SetCsrSequence(r.resok.CsrSequence)
		resok.SetCsrFlags(r.resok.CsrFlags)
		writeChannelAttrs4(resok.CsrForeChanAttrs(), &r.resok.CsrForeChanAttrs, nil)
		writeChannelAttrs4(resok.AfterCsrForeChanAttrs().CsrBackChanAttrs(), &r.resok.CsrBackChanAttrs, r.backChanRDMAIRD)
	}
	return r.status
}

func writeChannelAttrs4(w nfsv4.ChannelAttrs4Writer, attrs *nfsv4.ChannelAttrs4, rdmaIRD []uint32) {
	w.SetCaHeaderpadsize(attrs.CaHeaderpadsize)
	w.SetCaMaxrequestsize(attrs.CaMaxrequestsize)
	w.SetCaMaxresponsesize(attrs.CaMaxresponsesize)
	w.SetCaMaxresponsesizeCached(attrs.CaMaxresponsesizeCached)
	w.SetCaMaxoperations(attrs.CaMaxoperations)
	w.SetCaMaxrequests(attrs.CaMaxrequests)
	w.CaRdmaIrd().Add(rdmaIRD...)
}

func (p *nfs41Program) opExchangeID(args *nfsv4.ExchangeId4args, res nfsv4.ExchangeId4resWriter) nfsv4.Nfsstat4 {
	p.enter()
	defer p.leave()

	clientOwnerID := string(args.EiaClientowner.CoOwnerid)
	client, ok := p.clientsByOwnerID[clientOwnerID]
	if !ok {
		client = &nfs41ClientState{
			ownerID:                      clientOwnerID,
			incarnationsByClientVerifier: map[nfsv4.Verifier4]*clientIncarnationState{},
		}
		p.clientsByOwnerID[clientOwnerID] = client
	}

	clientVerifier := args.EiaClientowner.CoVerifier
	cis, ok := client.incarnationsByClientVerifier[clientVerifier]
	if !ok {
		cis = &clientIncarnationState{
			client:         client,
			clientID:       p.randomNumberGenerator.Uint64(),
			clientVerifier: clientVerifier,

			lastSequenceID:          p.randomNumberGenerator.Uint32(),
			lastCreateSessionResult: initialLastCreateSessionResult,

			openOwnersByOwner:     map[string]*nfs41OpenOwnerState{},
			openOwnerFilesByOther: map[uint64]*nfs41OpenOwnerFileState{},
			lockOwnersByOwner:     map[string]*nfs41LockOwnerState{},
			lockOwnerFilesByOther: map[uint64]*nfs41LockOwnerFileState{},
		}
		cis.sessions.previous = &cis.sessions
		cis.sessions.next = &cis.sessions
		client.incarnationsByClientVerifier[clientVerifier] = cis
		p.clientIncarnationsByClientID[cis.clientID] = cis
		cis.insertIntoIdleList(p)
	}

	resok := res.NFS4_OK()
	resok.SetEirClientid(cis.clientID)
	if client.confirmedIncarnation == cis {
		resok.SetEirFlags(nfsv4.EXCHGID4_FLAG_USE_NON_PNFS | nfsv4.EXCHGID4_FLAG_CONFIRMED_R)
	} else {
		resok.SetEirFlags(nfsv4.EXCHGID4_FLAG_USE_NON_PNFS)
		resok.SetEirSequenceid(cis.lastSequenceID + 1)
	}
	resok.EirStateProtect().SP4_NONE()
	resokServerOwner := resok.AfterEirStateProtect()
	resokServerOwner.EirServerOwner().WriteValue(p.serverOwner)
	resokServerScope := resokServerOwner.AfterEirServerOwner()
	resokServerScope.EirServerScope(p.serverScope)
	resokServerScope.AfterEirServerScope().EirServerImplId().Add().WriteValue(nfsv4.NfsImplId4{
		NiiDomain: serverImplementationDomain,
	})
	return nfsv4.NFS4_OK
}

// maximumRetainedReplySizeBytes is the maximum size of the buffer used to
// cache the last reply of a slot that is reused to cache the next one.
// This prevents slots from permanently holding on to large amounts of
// memory if they were used to process an unusually large request.
const maximumRetainedReplySizeBytes = 4096

// encodeUncachedReply encodes a COMPOUND4res that is returned if the
// client retries a request for which it didn't ask the reply to be
// cached.
func encodeUncachedReply(b []byte, sequenceResok nfsv4.Sequence4resok, operation nfsv4.NfsOpnum4) []byte {
	e := wire.NewEncoder(b[:0])
	compoundRes := nfsv4.NewCompound4resWriter(e)
	compoundRes.SetStatus(nfsv4.NFS4ERR_RETRY_UNCACHED_REP)
	compoundRes.Tag(nil)
	resarray := compoundRes.AfterTag().Resarray()
	resarray.Add().OP_SEQUENCE().NFS4_OK(sequenceResok)

	// Each operation type has its own error message. Because all of
	// the operations that may succeed directly after SEQUENCE merely
	// return a status upon failure, there is no need to distinguish
	// between them.
	resarray.Add()
	nfsv4.EncodeNfsOpnum4(e, operation)
	nfsv4.EncodeNfsstat4(e, nfsv4.NFS4ERR_RETRY_UNCACHED_REP)
	return e.Bytes()
}

// encodeReply encodes a COMPOUND4res containing results that were
// written previously. The tag is left empty, as that needs to be copied
// from the request.
func encodeReply(b []byte, status nfsv4.Nfsstat4, results nfsv4.NfsResop4Array) []byte {
	e := wire.NewEncoder(b[:0])
	compoundRes := nfsv4.NewCompound4resWriter(e)
	compoundRes.SetStatus(status)
	compoundRes.Tag(nil)
	compoundRes.AfterTag().Resarray().AddAll(results)
	return e.Bytes()
}

// decodeReply decodes a COMPOUND4res that was created by encodeReply()
// or encodeUncachedReply().
func decodeReply(b []byte) nfsv4.Compound4res {
	d := wire.NewDecoder(b)
	reply := nfsv4.DecodeCompound4res(&d)
	if err := d.Finish(); err != nil {
		panic(err)
	}
	return reply
}

// failSequence writes the results of a COMPOUND procedure for which the
// initial SEQUENCE operation fails.
func failSequence(resarray nfsv4.NfsResop4ArrayWriter, status nfsv4.Nfsstat4) nfsv4.Nfsstat4 {
	resarray.Add().OP_SEQUENCE().Default(status)
	return status
}

func (p *nfs41Program) opSequence(ctx context.Context, args *nfsv4.Sequence4args, argarray nfsv4.NfsArgop4Array, resarray nfsv4.NfsResop4ArrayWriter) nfsv4.Nfsstat4 {
	// Look up the session and slot referenced by the request.
	p.enter()
	session, ok := p.sessionsBySessionID[args.SaSessionid]
	if !ok {
		p.leave()
		return failSequence(resarray, nfsv4.NFS4ERR_BADSESSION)
	}

	slotCount := nfsv4.Slotid4(len(session.slots))
	if args.SaSlotid >= slotCount {
		p.leave()
		return failSequence(resarray, nfsv4.NFS4ERR_BADSLOT)
	}
	slot := &session.slots[args.SaSlotid]

	switch args.SaSequenceid {
	case slot.lastSequenceID:
		// Replay of the previous SEQUENCE. Return the results
		// of the previous call, only after making sure that the
		// cached response has the same shape as the request.
		defer p.leave()
		if slot.lastReply == nil {
			return failSequence(resarray, nfsv4.NFS4ERR_SEQ_MISORDERED)
		}
		lastReply := decodeReply(slot.lastReply)
		cachedResults := lastReply.Resarray
		cachedResults.Next()
		if cachedResults.Len() > argarray.Len() || (lastReply.Status == nfsv4.NFS4_OK && cachedResults.Len() != argarray.Len()) {
			return failSequence(resarray, nfsv4.NFS4ERR_SEQ_FALSE_RETRY)
		}
		for res, ok := cachedResults.Next(); ok; res, ok = cachedResults.Next() {
			operation, _ := argarray.Next()
			if opNum := res.GetResop(); opNum != operation.GetArgop() && opNum != nfsv4.OP_ILLEGAL {
				return failSequence(resarray, nfsv4.NFS4ERR_SEQ_FALSE_RETRY)
			}
		}
		resarray.AddAll(lastReply.Resarray)
		return lastReply.Status
	case slot.lastSequenceID + 1:
		// Start of a new sequence. This could be a duplicate
		// call, so deduplicate it if needed.
		if slot.currentSequenceWaiters != nil {
			ch := make(chan nfsv4.Compound4res, 1)
			slot.currentSequenceWaiters = append(slot.currentSequenceWaiters, ch)
			p.leave()
			reply := <-ch
			resarray.AddAll(reply.Resarray)
			return reply.Status
		}

		// Throw away the previously cached results, as we know
		// the client no longer has a need requesting them. Its
		// storage may be reused to cache the new results. While
		// the slot is busy, nothing else refers to it.
		replyBuffer := slot.lastReply
		slot.lastReply = nil
		if cap(replyBuffer) > maximumRetainedReplySizeBytes {
			replyBuffer = nil
		}

		if 1+argarray.Len() > int(p.maxForeChanAttrs.CaMaxoperations) {
			p.leave()
			return failSequence(resarray, nfsv4.NFS4ERR_TOO_MANY_OPS)
		}

		// Mark the slot as busy, so that we can process
		// operations in the compound request without holding
		// locks.
		slot.currentSequenceWaiters = make([]chan<- nfsv4.Compound4res, 0)

		session.clientIncarnation.hold()
		p.leave()

		sequenceResok := nfsv4.Sequence4resok{
			SrSessionid:           args.SaSessionid,
			SrSequenceid:          args.SaSequenceid,
			SrSlotid:              args.SaSlotid,
			SrHighestSlotid:       slotCount - 1,
			SrTargetHighestSlotid: slotCount - 1,
			SrStatusFlags:         0,
		}
		resarray.Add().OP_SEQUENCE().NFS4_OK(sequenceResok)

		status := p.processSequence(ctx, session, argarray, resarray)

		// Optional reply caching. If either the client asked us
		// to cache the reply, or the reply is sufficiently
		// small, we should always cache it. If not, we should
		// only preserve the first SEQUENCE response, and let
		// the second response be NFS4ERR_RETRY_UNCACHED_REP.
		//
		// More details: RFC 8881, section 2.10.6.1.3, paragraph 2.
		results := resarray.Elements()
		if args.SaCachethis || results.Len() < 2 || (results.Len() == 2 && status != nfsv4.NFS4_OK) {
			replyBuffer = encodeReply(replyBuffer, status, results)
		} else {
			remainingResults := results
			remainingResults.Next()
			secondResult, _ := remainingResults.Next()
			replyBuffer = encodeUncachedReply(replyBuffer, sequenceResok, secondResult.GetResop())
		}

		p.enter()
		session.clientIncarnation.release(p)

		sequenceWaiters := slot.currentSequenceWaiters
		slot.lastSequenceID = args.SaSequenceid
		slot.lastReply = replyBuffer
		slot.currentSequenceWaiters = nil
		p.leave()

		// Broadcast result to parallel calls with the same
		// sequence ID. These may outlive the current call, so
		// they need to be provided with a copy.
		if len(sequenceWaiters) > 0 {
			reply := decodeReply(encodeReply(nil, status, results))
			for _, waiter := range sequenceWaiters {
				waiter <- reply
			}
		}
		return status
	default:
		p.leave()
		return failSequence(resarray, nfsv4.NFS4ERR_SEQ_MISORDERED)
	}
}

// processSequence processes all operations in a COMPOUND procedure that
// follow the initial SEQUENCE.
//
// Operations returning a union write the arm of the response for the
// successful case themselves. If they fail, it is replaced by an arm that
// merely contains the status.
func (p *nfs41Program) processSequence(ctx context.Context, session *sessionState, argarray nfsv4.NfsArgop4Array, resarray nfsv4.NfsResop4ArrayWriter) nfsv4.Nfsstat4 {
	state := sequenceState{
		program: p,
		session: session,
	}

	status := nfsv4.NFS4_OK
	for operation, ok := argarray.Next(); ok && status == nfsv4.NFS4_OK; operation, ok = argarray.Next() {
		resop := resarray.Add()
		switch operation.GetArgop() {
		case nfsv4.OP_ACCESS:
			args, _ := operation.AsOP_ACCESS()
			res := resop.OP_ACCESS()
			if status = state.opAccess(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_BACKCHANNEL_CTL:
			status = state.opBackchannelCtl()
			resop.OP_BACKCHANNEL_CTL(nfsv4.BackchannelCtl4res{BcrStatus: status})
		case nfsv4.OP_BIND_CONN_TO_SESSION:
			status = state.opBindConnToSession()
			resop.OP_BIND_CONN_TO_SESSION().Default(status)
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
		case nfsv4.OP_CREATE_SESSION:
			args, _ := operation.AsOP_CREATE_SESSION()
			res := resop.OP_CREATE_SESSION()
			if status = p.opCreateSession(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_DELEGPURGE:
			status = state.opDelegPurge()
			resop.OP_DELEGPURGE(nfsv4.Delegpurge4res{Status: status})
		case nfsv4.OP_DELEGRETURN:
			status = state.opDelegReturn()
			resop.OP_DELEGRETURN(nfsv4.Delegreturn4res{Status: status})
		case nfsv4.OP_DESTROY_CLIENTID:
			args, _ := operation.AsOP_DESTROY_CLIENTID()
			status = p.opDestroyClientID(&args)
			resop.OP_DESTROY_CLIENTID(nfsv4.DestroyClientid4res{DcrStatus: status})
		case nfsv4.OP_DESTROY_SESSION:
			args, _ := operation.AsOP_DESTROY_SESSION()
			status = p.opDestroySession(&args)
			resop.OP_DESTROY_SESSION(nfsv4.DestroySession4res{DsrStatus: status})
		case nfsv4.OP_EXCHANGE_ID:
			args, _ := operation.AsOP_EXCHANGE_ID()
			res := resop.OP_EXCHANGE_ID()
			if status = p.opExchangeID(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_FREE_STATEID:
			args, _ := operation.AsOP_FREE_STATEID()
			status = state.opFreeStateID(&args)
			resop.OP_FREE_STATEID(nfsv4.FreeStateid4res{FsrStatus: status})
		case nfsv4.OP_GETATTR:
			args, _ := operation.AsOP_GETATTR()
			res := resop.OP_GETATTR()
			if status = state.opGetAttr(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_GETDEVICEINFO:
			status = state.opGetDeviceInfo()
			resop.OP_GETDEVICEINFO().Default(status)
		case nfsv4.OP_GETDEVICELIST:
			status = state.opGetDeviceList()
			resop.OP_GETDEVICELIST().Default(status)
		case nfsv4.OP_GETFH:
			res := resop.OP_GETFH()
			if status = state.opGetFH(res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_GET_DIR_DELEGATION:
			status = state.opGetDirDelegation()
			resop.OP_GET_DIR_DELEGATION().Default(status)
		case nfsv4.OP_LAYOUTCOMMIT:
			status = state.opLayoutCommit()
			resop.OP_LAYOUTCOMMIT().Default(status)
		case nfsv4.OP_LAYOUTGET:
			status = state.opLayoutGet()
			resop.OP_LAYOUTGET().Default(status)
		case nfsv4.OP_LAYOUTRETURN:
			status = state.opLayoutReturn()
			resop.OP_LAYOUTRETURN().Default(status)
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
			if status = state.opLockT(&args, res); status != nfsv4.NFS4_OK && status != nfsv4.NFS4ERR_DENIED {
				res.Default(status)
			}
		case nfsv4.OP_LOCKU:
			args, _ := operation.AsOP_LOCKU()
			res := resop.OP_LOCKU()
			if status = state.opLockU(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_LOOKUP:
			args, _ := operation.AsOP_LOOKUP()
			status = state.opLookup(ctx, &args)
			resop.OP_LOOKUP(nfsv4.Lookup4res{Status: status})
		case nfsv4.OP_LOOKUPP:
			status = state.opLookupP(ctx)
			resop.OP_LOOKUPP(nfsv4.Lookupp4res{Status: status})
		case nfsv4.OP_NVERIFY:
			args, _ := operation.AsOP_NVERIFY()
			status = state.opNVerify(ctx, &args)
			resop.OP_NVERIFY(nfsv4.Nverify4res{Status: status})
		case nfsv4.OP_OPEN:
			args, _ := operation.AsOP_OPEN()
			res := resop.OP_OPEN()
			if status = state.opOpen(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_OPENATTR:
			args, _ := operation.AsOP_OPENATTR()
			status = state.opOpenAttr(ctx, &args)
			resop.OP_OPENATTR(nfsv4.Openattr4res{Status: status})
		case nfsv4.OP_OPEN_DOWNGRADE:
			args, _ := operation.AsOP_OPEN_DOWNGRADE()
			res := resop.OP_OPEN_DOWNGRADE()
			if status = state.opOpenDowngrade(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_PUTFH:
			args, _ := operation.AsOP_PUTFH()
			status = state.opPutFH(&args)
			resop.OP_PUTFH(nfsv4.Putfh4res{Status: status})
		case nfsv4.OP_PUTPUBFH:
			status = state.opPutPubFH()
			resop.OP_PUTPUBFH(nfsv4.Putpubfh4res{Status: status})
		case nfsv4.OP_PUTROOTFH:
			status = state.opPutRootFH()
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
			if status = state.opReadDir(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_READLINK:
			res := resop.OP_READLINK()
			if status = state.opReadLink(ctx, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_RECLAIM_COMPLETE:
			status = state.opReclaimComplete()
			resop.OP_RECLAIM_COMPLETE(nfsv4.ReclaimComplete4res{RcrStatus: status})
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
		case nfsv4.OP_RESTOREFH:
			status = state.opRestoreFH()
			resop.OP_RESTOREFH(nfsv4.Restorefh4res{Status: status})
		case nfsv4.OP_SAVEFH:
			status = state.opSaveFH()
			resop.OP_SAVEFH(nfsv4.Savefh4res{Status: status})
		case nfsv4.OP_SECINFO:
			args, _ := operation.AsOP_SECINFO()
			res := resop.OP_SECINFO()
			if status = state.opSecInfo(ctx, &args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_SECINFO_NO_NAME:
			res := resop.OP_SECINFO_NO_NAME()
			if status = state.opSecInfoNoName(res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_SEQUENCE:
			status = state.opSequence()
			resop.OP_SEQUENCE().Default(status)
		case nfsv4.OP_SETATTR:
			args, _ := operation.AsOP_SETATTR()
			status = state.opSetAttr(ctx, &args)
			res := resop.OP_SETATTR()
			res.SetStatus(status)
			attrsset := res.Attrsset()
			if status == nfsv4.NFS4_OK {
				attrsset.AddAll(args.ObjAttributes.Attrmask)
			}
		case nfsv4.OP_SET_SSV:
			status = state.opSetSSV()
			resop.OP_SET_SSV().Default(status)
		case nfsv4.OP_TEST_STATEID:
			args, _ := operation.AsOP_TEST_STATEID()
			res := resop.OP_TEST_STATEID()
			if status = state.opTestStateID(&args, res); status != nfsv4.NFS4_OK {
				res.Default(status)
			}
		case nfsv4.OP_VERIFY:
			args, _ := operation.AsOP_VERIFY()
			status = state.opVerify(ctx, &args)
			resop.OP_VERIFY(nfsv4.Verify4res{Status: status})
		case nfsv4.OP_WANT_DELEGATION:
			status = state.opWantDelegation()
			resop.OP_WANT_DELEGATION().Default(status)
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
	return status
}

// nfs41FileHandle contains information on the current or saved file
// handle that is tracked in a SEQUENCE request.
type nfs41FileHandle struct {
	handle  nfsv4.NfsFh4
	node    virtual.DirectoryChild
	stateID nfs41RegularStateID
}

func (fh *nfs41FileHandle) getNode() (virtual.Node, bool, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return directory, true, nfsv4.NFS4_OK
	} else if leaf != nil {
		return leaf, false, nfsv4.NFS4_OK
	}
	return nil, false, nfsv4.NFS4ERR_NOFILEHANDLE
}

func (fh *nfs41FileHandle) getDirectory() (virtual.Directory, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return directory, nfsv4.NFS4_OK
	} else if leaf != nil {
		return nil, nfsv4.NFS4ERR_NOTDIR
	}
	return nil, nfsv4.NFS4ERR_NOFILEHANDLE
}

func (fh *nfs41FileHandle) getDirectoryOrSymlink(ctx context.Context) (virtual.Directory, nfsv4.Nfsstat4) {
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

func (fh *nfs41FileHandle) getLeaf() (virtual.Leaf, nfsv4.Nfsstat4) {
	if directory, leaf := fh.node.GetPair(); directory != nil {
		return nil, nfsv4.NFS4ERR_ISDIR
	} else if leaf != nil {
		return leaf, nfsv4.NFS4_OK
	}
	return nil, nfsv4.NFS4ERR_NOFILEHANDLE
}

// nfs41RegularStateID is an internal representation of non-special
// open-owner or lock-owner state IDs.
type nfs41RegularStateID struct {
	seqID uint32
	other uint64
}

func newNFS41RegularStateID(stateID *nfsv4.Stateid4) (nfs41RegularStateID, nfsv4.Nfsstat4) {
	// The "other" field in state IDs are 12 bytes in size,
	// but we only use the first eight bytes. Require that
	// the final 4 bytes are set to zero.
	if *(*[4]byte)(stateID.Other[8:]) != [4]byte{} {
		return nfs41RegularStateID{}, nfsv4.NFS4ERR_BAD_STATEID
	}
	return nfs41RegularStateID{
		seqID: stateID.Seqid,
		other: binary.LittleEndian.Uint64(stateID.Other[:]),
	}, nfsv4.NFS4_OK
}

// externalize converts the regular state ID to the NFSv4 wire format.
func (sid *nfs41RegularStateID) externalize() (stateID nfsv4.Stateid4) {
	stateID.Seqid = sid.seqID
	binary.LittleEndian.PutUint64(stateID.Other[:], sid.other)
	return stateID
}

// incrementSeqID increments a sequence ID of a state ID according to
// the rules described in RFC 8881, section 8.2.2, paragraph 2.
func (sid *nfs41RegularStateID) incrementSeqID() {
	if sid.seqID == nfsv4.NFS4_UINT32_MAX {
		sid.seqID = 1
	} else {
		sid.seqID++
	}
}

// nfs41ClientState keeps track of all state corresponding to a single
// client. For every client we track one or more incarnations that are
// created through EXCHANGE_ID and confirmed through an initial call to
// CREATE_SESSION.
type nfs41ClientState struct {
	ownerID string

	incarnationsByClientVerifier map[nfsv4.Verifier4]*clientIncarnationState
	confirmedIncarnation         *clientIncarnationState
}

// clientIncarnationState keeps track of all state corresponding to a
// single incarnation of a client created through EXCHANGE_ID.
type clientIncarnationState struct {
	// Constant fields.
	client         *nfs41ClientState
	clientID       nfsv4.Clientid4
	clientVerifier nfsv4.Verifier4

	// Fields protected by nfs41ProgramState.clientsLock.
	previousIdle            *clientIncarnationState
	nextIdle                *clientIncarnationState
	lastSeen                time.Time
	holdCount               int
	lastSequenceID          nfsv4.Sequenceid4
	lastCreateSessionResult createSessionResult
	sessions                sessionState

	// Fields that are protected by nfs41ProgramState.clientsLock if
	// clientIncarnationState.holdCount == 0, and
	// clientIncarnationState.lock otherwise.
	lock                  sync.RWMutex
	openOwnersByOwner     map[string]*nfs41OpenOwnerState
	openOwnerFilesByOther map[uint64]*nfs41OpenOwnerFileState
	lockOwnersByOwner     map[string]*nfs41LockOwnerState
	lockOwnerFilesByOther map[uint64]*nfs41LockOwnerFileState
	lastStateIDOther      uint64
}

// removeFromIdleList removes the client incarnation from the list of
// clients that are currently not performing any operations against the
// server.
func (cis *clientIncarnationState) removeFromIdleList() {
	cis.previousIdle.nextIdle = cis.nextIdle
	cis.nextIdle.previousIdle = cis.previousIdle
	cis.previousIdle = nil
	cis.nextIdle = nil
}

// insertIntoIdleList inserts the client incarnation into the list of
// clients that are currently not performing any operations against the
// server.
func (cis *clientIncarnationState) insertIntoIdleList(p *nfs41Program) {
	cis.previousIdle = p.idleClientIncarnations.previousIdle
	cis.nextIdle = &p.idleClientIncarnations
	cis.previousIdle.nextIdle = cis
	cis.nextIdle.previousIdle = cis
	cis.lastSeen = p.now
}

// hold the client incarnation in such a way that it's not garbage
// collected. This needs to be called prior to performing a blocking
// operation.
func (cis *clientIncarnationState) hold() {
	if cis.holdCount == 0 {
		cis.removeFromIdleList()
	}
	cis.holdCount++
}

// release the client incarnation in such a way that it may be garbage
// collected.
func (cis *clientIncarnationState) release(p *nfs41Program) {
	if cis.holdCount == 0 {
		panic("Attempted to decrease zero hold count")
	}
	cis.holdCount--
	if cis.holdCount == 0 {
		cis.insertIntoIdleList(p)
	}
}

// emptyAndRemove forcefully removes a client incarnation by, destroying
// any of its sessions, closing any files, and releasing any locks it
// had acquired. This is performed when clients disappear without
// calling DESTROY_CLIENTID.
func (cis *clientIncarnationState) emptyAndRemove(p *nfs41Program, ll *leavesToClose) {
	for _, oos := range cis.openOwnersByOwner {
		for _, oofs := range oos.filesByHandle {
			oofs.remove(p, cis, ll)
		}
	}
	for cis.sessions.next != &cis.sessions {
		cis.sessions.next.remove(p)
	}
	cis.remove(p)
}

// remove a client incarnation that no longer has any sessions, opened
// files or locks.
func (cis *clientIncarnationState) remove(p *nfs41Program) {
	if cis.holdCount != 0 {
		panic("Client incarnation is still running one or more blocking operations")
	}
	if len(cis.openOwnersByOwner) != 0 {
		panic("Client incarnation still has one or more open-owners")
	}
	if len(cis.openOwnerFilesByOther) != 0 {
		panic("Client incarnation still has one or more open-owner files")
	}
	if len(cis.lockOwnerFilesByOther) != 0 {
		panic("Client incarnation still has one or more lock-owner files")
	}
	if cis.sessions.next != &cis.sessions {
		panic("Client incarnation still has one or more sessions")
	}

	client := cis.client
	if client.confirmedIncarnation == cis {
		client.confirmedIncarnation = nil
	}

	// Remove the client incarnation.
	delete(client.incarnationsByClientVerifier, cis.clientVerifier)
	delete(p.clientIncarnationsByClientID, cis.clientID)
	cis.removeFromIdleList()

	// Remove the client if it no longer contains any incarnations.
	if len(client.incarnationsByClientVerifier) == 0 {
		delete(p.clientsByOwnerID, client.ownerID)
	}
}

// newRegularStateID allocates a new open-owner or lock-owner state ID.
func (cis *clientIncarnationState) newRegularStateID() nfs41RegularStateID {
	cis.lastStateIDOther++
	return nfs41RegularStateID{
		other: cis.lastStateIDOther,
	}
}

// testStateID tests the validity of a single state ID, which is used by
// the TEST_STATEID operation.
func (cis *clientIncarnationState) testStateID(rawStateID *nfsv4.Stateid4) nfsv4.Nfsstat4 {
	stateID, st := newNFS41RegularStateID(rawStateID)
	if st != nfsv4.NFS4_OK {
		return st
	}
	if oofs, ok := cis.openOwnerFilesByOther[stateID.other]; ok {
		return nfs41CompareStateSeqID(stateID.seqID, oofs.stateID.seqID)
	}
	if lofs, ok := cis.lockOwnerFilesByOther[stateID.other]; ok {
		return nfs41CompareStateSeqID(stateID.seqID, lofs.stateID.seqID)
	}
	return nfsv4.NFS4ERR_BAD_STATEID
}

// sessionState keeps track of all state corresponding to a session that
// was created by calling CREATE_SESSION.
type sessionState struct {
	sessionID         nfsv4.Sessionid4
	clientIncarnation *clientIncarnationState

	previous *sessionState
	next     *sessionState
	slots    []slotState
}

func (ss *sessionState) remove(p *nfs41Program) {
	ss.previous.next = ss.next
	ss.next.previous = ss.previous
	ss.previous = nil
	ss.next = nil
	delete(p.sessionsBySessionID, ss.sessionID)
}

// slotState keeps track of all state corresponding to a single slot of
// execution within a session.
type slotState struct {
	lastSequenceID nfsv4.Sequenceid4
	// The encoded COMPOUND4res that needs to be returned if the
	// client repeats its last request, or nil if there is none.
	lastReply              []byte
	currentSequenceWaiters []chan<- nfsv4.Compound4res
}

// nfs41OpenOwnerState stores information on a single open-owner, which
// is a single process running on the client that opens files through
// the mount.
type nfs41OpenOwnerState struct {
	// Constant fields.
	key string

	// Fields that are protected by nfs41ProgramState.clientsLock if
	// clientIncarnationState.holdCount == 0, and
	// clientIncarnationState.lock otherwise.
	filesByHandle map[string]*nfs41OpenOwnerFileState
}

// nfs41OpenOwnerFileState stores information on a file that is
// currently opened within the context of a single open-owner.
type nfs41OpenOwnerFileState struct {
	// Constant fields.
	openOwner  *nfs41OpenOwnerState
	openedFile *OpenedFile

	// Fields that are protected by nfs41ProgramState.clientsLock if
	// clientIncarnationState.holdCount == 0, and
	// clientIncarnationState.lock otherwise.
	shareAccess    virtual.ShareMask
	stateID        nfs41RegularStateID
	shareCount     shareCount
	lockOwnerFiles map[*nfs41LockOwnerState]*nfs41LockOwnerFileState
}

// downgradeShareAccess downgrades the share reservations of an
// open-owner file or lock-owner file. If this causes a given share
// reservation to become unused by the open-owner file and all of its
// lock-owner files, it schedules (partial) closure of the underlying
// virtual.Leaf object.
//
// This method is called at the end of CLOSE and FREE_STATEID, but also
// at the end of READ or WRITE. A call to CLOSE/FREE_STATEID may not
// immediately close a file if one or more READ/WRITE operations are
// still in progress.
func (oofs *nfs41OpenOwnerFileState) downgradeShareAccess(shareAccess *virtual.ShareMask, newShareAccess virtual.ShareMask, ll *leavesToClose) {
	if shareAccessToClose := oofs.shareCount.downgrade(shareAccess, newShareAccess); shareAccessToClose != 0 {
		ll.leaves = append(ll.leaves, leafToClose{
			leaf:        oofs.openedFile.GetLeaf(),
			shareAccess: shareAccessToClose,
		})
	}
}

// remove an open-owner file. This is normally done by calling CLOSE.
func (oofs *nfs41OpenOwnerFileState) remove(p *nfs41Program, cis *clientIncarnationState, ll *leavesToClose) {
	// Release lock state IDs associated with the file. If these
	// have one or more byte ranges locked, we unlock them. It would
	// also be permitted to let CLOSE return NFS4ERR_LOCKS_HELD,
	// requiring that the client issues LOCKU operations before
	// retrying, but that is less efficient.
	//
	// More details:
	// - RFC 8881, section 8.2.4, paragraph 1.
	// - RFC 8881, section 9.8, paragraph 3.
	// - RFC 8881, section 18.2.3, paragraph 2.
	for _, lofs := range oofs.lockOwnerFiles {
		lofs.unlockAndRemove(cis, ll)
	}
	oofs.downgradeShareAccess(&oofs.shareAccess, 0, ll)

	// We no longer need to guarantee that the filehandle remains
	// resolvable via PUTFH, and also don't need to track byte-range
	// locks.
	oofs.openedFile.Close()

	// Remove the nfs41OpenOwnerFileState.
	oos := oofs.openOwner
	delete(oos.filesByHandle, string(oofs.openedFile.GetHandle()))
	delete(cis.openOwnerFilesByOther, oofs.stateID.other)

	// Remove the nfs41OpenOwnerState if it has become empty.
	if len(oos.filesByHandle) == 0 {
		delete(cis.openOwnersByOwner, oos.key)
	}
}

// upgrade the share access mask of an opened file (e.g., from reading
// to reading and writing). This needs to be performed if an open-owner
// attempts to open the same file multiple times.
func (oofs *nfs41OpenOwnerFileState) upgrade(shareAccess virtual.ShareMask, leaf virtual.Leaf, ll *leavesToClose) {
	if overlap := oofs.shareCount.upgrade(&oofs.shareAccess, shareAccess); overlap != 0 {
		// As there is overlap between the share access masks,
		// the file is opened redundantly. Close it.
		ll.leaves = append(ll.leaves, leafToClose{
			leaf:        leaf,
			shareAccess: overlap,
		})
	}
	oofs.stateID.incrementSeqID()
}

// nfs41OpenOwnerState stores information on a single lock-owner, which
// is a single process running on the client that acquires locks against
// files through the mount.
type nfs41LockOwnerState struct {
	// Constant fields.
	clientIncarnation *clientIncarnationState
	owner             nfsv4.LockOwner4

	// Fields that are protected by nfs41ProgramState.clientsLock if
	// clientIncarnationState.holdCount == 0, and
	// clientIncarnationState.lock otherwise.
	fileCount referenceCount
}

func (los *nfs41LockOwnerState) decreaseFileCount() {
	if los.fileCount.decrease() {
		delete(los.clientIncarnation.lockOwnersByOwner, string(los.owner.Owner))
	}
}

// nfs41LockOwnerFileState represents byte-range locking state
// associated with a given opened file and given lock-owner.
type nfs41LockOwnerFileState struct {
	// Constant fields.
	lockOwner     *nfs41LockOwnerState
	openOwnerFile *nfs41OpenOwnerFileState
	shareAccess   virtual.ShareMask

	// Fields that are protected by nfs41ProgramState.clientsLock if
	// clientIncarnationState.holdCount == 0, and
	// clientIncarnationState.lock otherwise.
	lockCount int
	stateID   nfs41RegularStateID
}

// unlockAndRemove releases any locks in the file that are owned by the
// lock-owner, and subsequently removes the lock-owner file state. This
// is normally performed when closing the file or forcefully removing
// the client incarnation due to inactivity.
func (lofs *nfs41LockOwnerFileState) unlockAndRemove(cis *clientIncarnationState, ll *leavesToClose) {
	if lofs.lockCount > 0 {
		// Lock-owner still has one or more locks held on this
		// file. Issue an unlock operation that spans the full
		// range of the file to release all locks at once.
		lofs.lockCount += lofs.openOwnerFile.openedFile.UnlockAll(&lofs.lockOwner.owner)
	}
	lofs.remove(cis, ll)
}

// remove the lock-owner file, under the assumption that it currently
// doesn't hold any locks in the file. This is used by FREE_STATEID.
func (lofs *nfs41LockOwnerFileState) remove(cis *clientIncarnationState, ll *leavesToClose) {
	if lofs.lockCount != 0 {
		panic("Lock-owner file still holds one or more locks")
	}

	// Remove the lock-owner file from maps.
	delete(cis.lockOwnerFilesByOther, lofs.stateID.other)
	los := lofs.lockOwner
	oofs := lofs.openOwnerFile
	delete(oofs.lockOwnerFiles, los)
	oofs.downgradeShareAccess(&lofs.shareAccess, 0, ll)
	los.decreaseFileCount()
}

// sequenceState contains the state that needs to be tracked during the
// lifetime of a single NFSv4 COMPOUND procedure, where the first
// operation is of type SEQUENCE. It provides implementations of each of
// the operations that can only be performed within a sequenced request.
type sequenceState struct {
	program *nfs41Program
	session *sessionState

	currentFileHandle nfs41FileHandle
	savedFileHandle   nfs41FileHandle
}

// nfs41OpenedLeaf is a leaf that has been obtained through
// getOpenedLeaf(). It must be closed after performing the I/O operation.
type nfs41OpenedLeaf struct {
	virtual.Leaf

	shareAccess virtual.ShareMask

	// Only set if the client provided a regular state ID.
	openOwnerFile     *nfs41OpenOwnerFileState
	clientIncarnation *clientIncarnationState
}

func (ol *nfs41OpenedLeaf) close() {
	oofs := ol.openOwnerFile
	if oofs == nil {
		ol.VirtualClose(ol.shareAccess)
		return
	}

	var ll leavesToClose
	cis := ol.clientIncarnation
	cis.lock.Lock()
	oofs.downgradeShareAccess(&ol.shareAccess, 0, &ll)
	cis.lock.Unlock()
	ll.closeAll()
}

// getOpenOwnerFileByStateID obtains an open-owner file by open state
// ID. It also checks whether the open state ID corresponds to the
// current file handle, and that the client provided sequence ID matches
// the server's value.
func (s *sequenceState) getOpenOwnerFileByStateID(rawStateID *nfsv4.Stateid4, willDowngrade bool) (*nfs41OpenOwnerFileState, nfsv4.Nfsstat4) {
	if !s.currentFileHandle.node.IsSet() {
		return nil, nfsv4.NFS4ERR_NOFILEHANDLE
	}

	cis := s.session.clientIncarnation
	if *rawStateID == currentStateID {
		// The state ID was yielded by a previous operation in
		// the sequence. Only in the case of CLOSE and
		// OPEN_DOWNGRADE should we enforce the sequence ID.
		//
		// More details: RFC 8881, section 8.2.3, bullet point
		// 3, and section 16.2.3.1.2.
		oofs, ok := cis.openOwnerFilesByOther[s.currentFileHandle.stateID.other]
		if !ok {
			return nil, nfsv4.NFS4ERR_BAD_STATEID
		}
		if willDowngrade && s.currentFileHandle.stateID.seqID != oofs.stateID.seqID {
			return nil, nfsv4.NFS4ERR_OLD_STATEID
		}
		return oofs, nfsv4.NFS4_OK
	}

	stateID, st := newNFS41RegularStateID(rawStateID)
	if st != nfsv4.NFS4_OK {
		return nil, st
	}
	oofs, ok := cis.openOwnerFilesByOther[stateID.other]
	if !ok {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if !bytes.Equal(s.currentFileHandle.handle, oofs.openedFile.GetHandle()) {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	return oofs, nfs41CompareStateSeqID(stateID.seqID, oofs.stateID.seqID)
}

// getLockOwnerFileByStateID obtains an lock-owner file by lock state
// ID. It also checks whether the lock state ID corresponds to the
// current file handle, and that the client provided sequence ID matches
// the server's value.
func (s *sequenceState) getLockOwnerFileByStateID(rawStateID *nfsv4.Stateid4) (*nfs41LockOwnerFileState, nfsv4.Nfsstat4) {
	if !s.currentFileHandle.node.IsSet() {
		return nil, nfsv4.NFS4ERR_NOFILEHANDLE
	}

	cis := s.session.clientIncarnation
	if *rawStateID == currentStateID {
		lofs, ok := cis.lockOwnerFilesByOther[s.currentFileHandle.stateID.other]
		if !ok {
			return nil, nfsv4.NFS4ERR_BAD_STATEID
		}
		return lofs, nfsv4.NFS4_OK
	}

	stateID, st := newNFS41RegularStateID(rawStateID)
	if st != nfsv4.NFS4_OK {
		return nil, st
	}
	lofs, ok := cis.lockOwnerFilesByOther[stateID.other]
	if !ok {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	if !bytes.Equal(s.currentFileHandle.handle, lofs.openOwnerFile.openedFile.GetHandle()) {
		return nil, nfsv4.NFS4ERR_BAD_STATEID
	}
	return lofs, nfs41CompareStateSeqID(stateID.seqID, lofs.stateID.seqID)
}

// getOpenedLeaf is used by READ and WRITE operations to obtain an
// opened leaf corresponding to a file handle and state ID.
//
// When a special state ID is provided, it ensures the file is
// temporarily opened for the duration of the operation. When a
// non-special state ID is provided, it ensures that the file was
// originally opened with the correct share access mask.
func (s *sequenceState) getOpenedLeaf(ctx context.Context, stateID *nfsv4.Stateid4, shareAccess virtual.ShareMask) (nfs41OpenedLeaf, nfsv4.Nfsstat4) {
	if *stateID != anonymousStateID && *stateID != readBypassStateID {
		return s.getOpenedLeafWithRegularStateID(stateID, shareAccess)
	}

	// Client provided the anonymous state ID or READ bypass state
	// ID. Temporarily open the file to perform the operation.
	currentLeaf, st := s.currentFileHandle.getLeaf()
	if st != nfsv4.NFS4_OK {
		return nfs41OpenedLeaf{}, st
	}
	if vs := currentLeaf.VirtualOpenSelf(
		ctx,
		shareAccess,
		&virtual.OpenExistingOptions{},
		0,
		&virtual.Attributes{},
	); vs != virtual.StatusOK {
		return nfs41OpenedLeaf{}, toNFSv4Status(vs)
	}
	return nfs41OpenedLeaf{
		Leaf:        currentLeaf,
		shareAccess: shareAccess,
	}, nfsv4.NFS4_OK
}

// getOpenedLeafWithRegularStateID is used by READ, SETATTR and WRITE
// operations to obtain an opened leaf corresponding to a file handle
// and regular state ID.
func (s *sequenceState) getOpenedLeafWithRegularStateID(stateID *nfsv4.Stateid4, shareAccess virtual.ShareMask) (nfs41OpenedLeaf, nfsv4.Nfsstat4) {
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	oofs, st := s.getOpenOwnerFileByStateID(stateID, false)
	switch st {
	case nfsv4.NFS4_OK:
		if shareAccess&^oofs.shareAccess != 0 {
			// Attempting to write to a file opened for
			// reading, or vice versa.
			return nfs41OpenedLeaf{}, nfsv4.NFS4ERR_OPENMODE
		}
	case nfsv4.NFS4ERR_BAD_STATEID:
		// Client may have provided a lock state ID.
		lofs, st := s.getLockOwnerFileByStateID(stateID)
		if st != nfsv4.NFS4_OK {
			return nfs41OpenedLeaf{}, st
		}
		oofs = lofs.openOwnerFile
		if shareAccess&^lofs.shareAccess != 0 {
			// Attempted to write to a file that was opened
			// for reading at the time the lock-owner state
			// was established, or vice versa.
			//
			// More details: RFC 8881, section 9.1.2,
			// paragraph 7.
			return nfs41OpenedLeaf{}, nfsv4.NFS4ERR_OPENMODE
		}
	default:
		return nfs41OpenedLeaf{}, st
	}

	// Ensure that the file is not released while the I/O operation
	// is taking place.
	return nfs41OpenedLeaf{
		Leaf:              oofs.openedFile.GetLeaf(),
		shareAccess:       oofs.shareCount.clone(shareAccess),
		openOwnerFile:     oofs,
		clientIncarnation: cis,
	}, nfsv4.NFS4_OK
}

// verifyAttributes is the common implementation of the VERIFY and
// NVERIFY operations.
func (s *sequenceState) verifyAttributes(ctx context.Context, fattr *nfsv4.Fattr4) nfsv4.Nfsstat4 {
	currentNode, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}

	return s.program.compareAttributes(ctx, currentNode, fattr)
}

func (s *sequenceState) opAccess(ctx context.Context, args *nfsv4.Access4args, res nfsv4.Access4resWriter) nfsv4.Nfsstat4 {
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

func (sequenceState) opBackchannelCtl() nfsv4.Nfsstat4 {
	// We don't send any traffic across the backchannel, so there is
	// nothing in the arguments that needs to be preserved.
	return nfsv4.NFS4_OK
}

func (sequenceState) opBindConnToSession() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOT_ONLY_OP
}

func (s *sequenceState) opClose(args *nfsv4.Close4args, res nfsv4.Close4resWriter) nfsv4.Nfsstat4 {
	var ll leavesToClose
	defer ll.closeAll()
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	oofs, st := s.getOpenOwnerFileByStateID(&args.OpenStateid, true)
	if st != nfsv4.NFS4_OK {
		return st
	}
	oofs.remove(s.program, cis, &ll)
	res.NFS4_OK(invalidStateID)
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opCommit(res nfsv4.Commit4resWriter) nfsv4.Nfsstat4 {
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

func (s *sequenceState) opCreate(ctx context.Context, args *nfsv4.Create4args, res nfsv4.Create4resWriter) nfsv4.Nfsstat4 {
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
	var fileHandle nfs41FileHandle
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

func (sequenceState) opDelegPurge() nfsv4.Nfsstat4 {
	// This implementation does not support CLAIM_DELEGATE_PREV, so
	// there is no need to implement DELEGPURGE.
	return nfsv4.NFS4ERR_NOTSUPP
}

func (sequenceState) opDelegReturn() nfsv4.Nfsstat4 {
	// This implementation never hands out any delegations to the
	// client, meaning that any state ID provided to this operation
	// is invalid.
	return nfsv4.NFS4ERR_BAD_STATEID
}

func (s *sequenceState) opFreeStateID(args *nfsv4.FreeStateid4args) nfsv4.Nfsstat4 {
	stateID, st := newNFS41RegularStateID(&args.FsaStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}

	var ll leavesToClose
	defer ll.closeAll()
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	lofs, ok := cis.lockOwnerFilesByOther[stateID.other]
	if !ok {
		return nfsv4.NFS4ERR_BAD_STATEID
	}
	if st := nfs41CompareStateSeqID(stateID.seqID, lofs.stateID.seqID); st != nfsv4.NFS4_OK {
		return st
	}
	lofs.remove(cis, &ll)
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opGetAttr(ctx context.Context, args *nfsv4.Getattr4args, res nfsv4.Getattr4resWriter) nfsv4.Nfsstat4 {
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

func (sequenceState) opGetDeviceInfo() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (sequenceState) opGetDeviceList() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (s *sequenceState) opGetFH(res nfsv4.Getfh4resWriter) nfsv4.Nfsstat4 {
	_, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}
	res.NFS4_OK().Object(s.currentFileHandle.handle)
	return nfsv4.NFS4_OK
}

func (sequenceState) opGetDirDelegation() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (sequenceState) opLayoutCommit() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (sequenceState) opLayoutGet() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (sequenceState) opLayoutReturn() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (s *sequenceState) opLink(ctx context.Context, args *nfsv4.Link4args, res nfsv4.Link4resWriter) nfsv4.Nfsstat4 {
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

func (s *sequenceState) opLock(args *nfsv4.Lock4args, res nfsv4.Lock4resWriter) nfsv4.Nfsstat4 {
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	var lofs *nfs41LockOwnerFileState
	var los *nfs41LockOwnerState
	var oofs *nfs41OpenOwnerFileState
	if openOwner, ok := args.Locker.AsTRUE(); ok {
		// Create a new lock-owner file if needed.
		var st nfsv4.Nfsstat4
		oofs, st = s.getOpenOwnerFileByStateID(&openOwner.OpenStateid, false)
		if st != nfsv4.NFS4_OK {
			return st
		}

		lockOwner := openOwner.LockOwner.Owner
		var ok bool
		los, ok = cis.lockOwnersByOwner[string(lockOwner)]
		if !ok {
			los = &nfs41LockOwnerState{
				clientIncarnation: cis,
				owner: nfsv4.LockOwner4{
					Clientid: cis.clientID,
					Owner:    bytes.Clone(lockOwner),
				},
				fileCount: 1,
			}
			defer los.decreaseFileCount()
		}
		lofs = oofs.lockOwnerFiles[los]
	} else {
		// Add additional lock to existing lock-owner file.
		lockOwner, _ := args.Locker.AsFALSE()
		var st nfsv4.Nfsstat4
		lofs, st = s.getLockOwnerFileByStateID(&lockOwner.LockStateid)
		if st != nfsv4.NFS4_OK {
			return st
		}
		los = lofs.lockOwner
		oofs = lofs.openOwnerFile
	}

	lockCountDelta, lockDenied, st := oofs.openedFile.Lock(&los.owner, args.Offset, args.Length, args.Locktype)
	switch st {
	case nfsv4.NFS4_OK:
	case nfsv4.NFS4ERR_DENIED:
		res.NFS4ERR_DENIED().WriteValue(lockDenied)
		return st
	default:
		return st
	}

	if lofs == nil {
		lofs = &nfs41LockOwnerFileState{
			lockOwner:     los,
			openOwnerFile: oofs,
			shareAccess:   oofs.shareCount.clone(oofs.shareAccess),
			stateID:       cis.newRegularStateID(),
		}
		oofs.lockOwnerFiles[los] = lofs
		los.fileCount.increase()
		cis.lockOwnerFilesByOther[lofs.stateID.other] = lofs
	}

	lofs.lockCount += lockCountDelta
	if lofs.lockCount < 0 {
		panic("Negative lock count")
	}
	lofs.stateID.incrementSeqID()

	s.currentFileHandle.stateID = lofs.stateID
	res.NFS4_OK(nfsv4.Lock4resok{
		LockStateid: lofs.stateID.externalize(),
	})
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opLockT(args *nfsv4.Lockt4args, res nfsv4.Lockt4resWriter) nfsv4.Nfsstat4 {
	_, st := s.currentFileHandle.getLeaf()
	if st != nfsv4.NFS4_OK {
		return st
	}

	cis := s.session.clientIncarnation
	cis.lock.RLock()
	defer cis.lock.RUnlock()

	// Attempt to obtain the lock owner that is provided in the
	// arguments. It may be the case that none exists, in which case
	// we just use a nil value, which happens to be at an address
	// differs from any existing one.
	var owner *nfsv4.LockOwner4
	if los, ok := cis.lockOwnersByOwner[string(args.Owner.Owner)]; ok {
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

func (s *sequenceState) opLockU(args *nfsv4.Locku4args, res nfsv4.Locku4resWriter) nfsv4.Nfsstat4 {
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	lofs, st := s.getLockOwnerFileByStateID(&args.LockStateid)
	if st != nfsv4.NFS4_OK {
		return st
	}
	lockCountDelta, st := lofs.openOwnerFile.openedFile.Unlock(&lofs.lockOwner.owner, args.Offset, args.Length)
	if st != nfsv4.NFS4_OK {
		return st
	}
	lofs.lockCount += lockCountDelta
	if lofs.lockCount < 0 {
		panic("Negative lock count")
	}
	lofs.stateID.incrementSeqID()

	s.currentFileHandle.stateID = lofs.stateID
	res.NFS4_OK(lofs.stateID.externalize())
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opLookup(ctx context.Context, args *nfsv4.Lookup4args) nfsv4.Nfsstat4 {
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
	s.currentFileHandle = nfs41FileHandle{
		handle: attributes.GetFileHandle(),
		node:   child,
	}
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opLookupP(ctx context.Context) nfsv4.Nfsstat4 {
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
	s.currentFileHandle = nfs41FileHandle{
		handle: attributes.GetFileHandle(),
		node:   virtual.DirectoryChild{}.FromDirectory(parentDirectory),
	}
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opNVerify(ctx context.Context, args *nfsv4.Nverify4args) nfsv4.Nfsstat4 {
	if st := s.verifyAttributes(ctx, &args.ObjAttributes); st != nfsv4.NFS4ERR_NOT_SAME {
		return st
	}
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opOpen(ctx context.Context, args *nfsv4.Open4args, res nfsv4.Open4resWriter) nfsv4.Nfsstat4 {
	// Convert share_* fields.
	shareAccess, st := nfs41ShareAccessToShareMask(args.ShareAccess)
	if st != nfsv4.NFS4_OK {
		return st
	}

	// As with most UNIX-like systems, we don't support share_deny.
	// Only permit this field to be set to OPEN4_SHARE_DENY_NONE,
	// behaving as if there's an implicit OPEN4_SHARE_ACCESS_BOTH on
	// all files.
	//
	// More details: RFC 8881, section 18.6.3, paragraph 14.
	switch args.ShareDeny {
	case nfsv4.OPEN4_SHARE_DENY_NONE:
	case nfsv4.OPEN4_SHARE_DENY_READ, nfsv4.OPEN4_SHARE_DENY_WRITE, nfsv4.OPEN4_SHARE_DENY_BOTH:
		return nfsv4.NFS4ERR_SHARE_DENIED
	default:
		return nfsv4.NFS4ERR_INVAL
	}

	// Convert openhow. Don't bother implementing EXCLUSIVE4 and
	// EXCLUSIVE4_1, as we announce supporting a persistent reply
	// cache.
	//
	// More details: RFC 8881, table 18.
	var createAttributes *virtual.Attributes
	var existingOptions *virtual.OpenExistingOptions
	if how, ok := args.Openhow.AsOPEN4_CREATE(); ok {
		createAttributes = &virtual.Attributes{}
		switch how.GetMode() {
		case nfsv4.UNCHECKED4:
			// Create a file, allowing the file to already exist.
			createattrs, _ := how.AsUNCHECKED4()
			if st := fattr4ToAttributes(&createattrs, createAttributes); st != nfsv4.NFS4_OK {
				return st
			}
			existingOptions = &virtual.OpenExistingOptions{}
			if sizeBytes, ok := createAttributes.GetSizeBytes(); ok && sizeBytes == 0 {
				existingOptions.Truncate = true
			}
		case nfsv4.GUARDED4:
			// Create a file, disallowing the file to already exist.
			createattrs, _ := how.AsGUARDED4()
			if st := fattr4ToAttributes(&createattrs, createAttributes); st != nfsv4.NFS4_OK {
				return st
			}
		default:
			return nfsv4.NFS4ERR_INVAL
		}
	} else {
		// Don't create a new file. Only open an existing file.
		existingOptions = &virtual.OpenExistingOptions{}
	}

	// Convert claim. As we don't support delegations, we can only
	// meaningfully support CLAIM_NULL, CLAIM_PREVIOUS, and CLAIM_FH.
	var leaf virtual.Leaf
	var respected virtual.AttributesMask
	var changeInfo virtual.ChangeInfo
	var handle []byte
	switch args.Claim.GetClaim() {
	case nfsv4.CLAIM_NULL:
		// Open the file, providing a directory and filename.
		currentDirectory, st := s.currentFileHandle.getDirectory()
		if st != nfsv4.NFS4_OK {
			return st
		}
		file, _ := args.Claim.AsCLAIM_NULL()
		name, st := nfsv4NewComponent(file)
		if st != nfsv4.NFS4_OK {
			return st
		}

		var attributes virtual.Attributes
		var vs virtual.Status
		leaf, respected, changeInfo, vs = currentDirectory.VirtualOpenChild(
			ctx,
			name,
			shareAccess,
			createAttributes,
			existingOptions,
			virtual.AttributesMaskFileHandle,
			&attributes,
		)
		if vs != virtual.StatusOK {
			return toNFSv4Status(vs)
		}
		handle = attributes.GetFileHandle()
	case nfsv4.CLAIM_FH, nfsv4.CLAIM_PREVIOUS:
		// Open the file, providing a filehandle.
		leaf, st = s.currentFileHandle.getLeaf()
		if st != nfsv4.NFS4_OK {
			return st
		}
		if existingOptions == nil {
			return nfsv4.NFS4ERR_EXIST
		}

		if vs := leaf.VirtualOpenSelf(
			ctx,
			shareAccess,
			existingOptions,
			0,
			&virtual.Attributes{},
		); vs != virtual.StatusOK {
			return toNFSv4Status(vs)
		}
		handle = s.currentFileHandle.handle
	case nfsv4.CLAIM_DELEGATE_CUR, nfsv4.CLAIM_DELEG_CUR_FH:
		return nfsv4.NFS4ERR_RECLAIM_BAD
	case nfsv4.CLAIM_DELEGATE_PREV, nfsv4.CLAIM_DELEG_PREV_FH:
		return nfsv4.NFS4ERR_NOTSUPP
	default:
		return nfsv4.NFS4ERR_INVAL
	}

	var ll leavesToClose
	defer ll.closeAll()
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	// Look up the open-owner file, so that it can be upgraded.
	openOwnerKey := string(args.Owner.Owner)
	handleKey := string(handle)
	var oofs *nfs41OpenOwnerFileState
	switch args.Claim.GetClaim() {
	case nfsv4.CLAIM_NULL, nfsv4.CLAIM_FH:
		// If needed, create a new open-owner and/or open-owner
		// file state if this file isn't opened yet.
		oos, ok := cis.openOwnersByOwner[openOwnerKey]
		if !ok {
			oos = &nfs41OpenOwnerState{
				key:           openOwnerKey,
				filesByHandle: map[string]*nfs41OpenOwnerFileState{},
			}
			cis.openOwnersByOwner[openOwnerKey] = oos
		}
		oofs, ok = oos.filesByHandle[handleKey]
		if !ok {
			oofs = &nfs41OpenOwnerFileState{
				openOwner:      oos,
				openedFile:     s.program.openedFilesPool.Open(bytes.Clone(handle), leaf),
				stateID:        cis.newRegularStateID(),
				lockOwnerFiles: map[*nfs41LockOwnerState]*nfs41LockOwnerFileState{},
			}
			oos.filesByHandle[handleKey] = oofs
			cis.openOwnerFilesByOther[oofs.stateID.other] = oofs
		}
	case nfsv4.CLAIM_PREVIOUS:
		// Only permit reusing an existing open-owner file,
		// using the same delegation type.
		oos, ok := cis.openOwnersByOwner[openOwnerKey]
		if ok {
			oofs, ok = oos.filesByHandle[handleKey]
		}
		if delegateType, _ := args.Claim.AsCLAIM_PREVIOUS(); !ok || delegateType != nfsv4.OPEN_DELEGATE_NONE {
			ll.leaves = append(ll.leaves, leafToClose{
				leaf:        leaf,
				shareAccess: shareAccess,
			})
			return nfsv4.NFS4ERR_RECLAIM_BAD
		}
	default:
		panic("Reclaim type should have been handled above")
	}
	oofs.upgrade(shareAccess, leaf, &ll)

	s.currentFileHandle = nfs41FileHandle{
		handle:  handle,
		node:    virtual.DirectoryChild{}.FromLeaf(leaf),
		stateID: oofs.stateID,
	}
	resok := res.NFS4_OK()
	resok.SetStateid(oofs.stateID.externalize())
	resok.SetCinfo(toNFSv4ChangeInfo(&changeInfo))
	resok.SetRflags(nfsv4.OPEN4_RESULT_LOCKTYPE_POSIX | nfsv4.OPEN4_RESULT_PRESERVE_UNLINKED)
	resok.Attrset().Add(attributesMaskToBitmap4(respected)...)
	resok.AfterAttrset().Delegation().OPEN_DELEGATE_NONE()
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opOpenAttr(ctx context.Context, args *nfsv4.Openattr4args) nfsv4.Nfsstat4 {
	currentNode, _, st := s.currentFileHandle.getNode()
	if st != nfsv4.NFS4_OK {
		return st
	}
	var attributes virtual.Attributes
	child, vs := currentNode.VirtualOpenNamedAttributes(ctx, args.Createdir, virtual.AttributesMaskFileHandle, &attributes)
	if vs != virtual.StatusOK {
		return toNFSv4Status(vs)
	}
	s.currentFileHandle = nfs41FileHandle{
		handle: attributes.GetFileHandle(),
		node:   virtual.DirectoryChild{}.FromDirectory(child),
	}
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opOpenDowngrade(args *nfsv4.OpenDowngrade4args, res nfsv4.OpenDowngrade4resWriter) nfsv4.Nfsstat4 {
	shareAccess, st := nfs40ShareAccessToShareMask(args.ShareAccess)
	if st != nfsv4.NFS4_OK {
		return st
	}

	var ll leavesToClose
	defer ll.closeAll()
	cis := s.session.clientIncarnation
	cis.lock.Lock()
	defer cis.lock.Unlock()

	oofs, st := s.getOpenOwnerFileByStateID(&args.OpenStateid, true)
	if st != nfsv4.NFS4_OK {
		return st
	}
	if shareAccess&^oofs.shareAccess != 0 || args.ShareDeny != nfsv4.OPEN4_SHARE_DENY_NONE {
		// Attempted to upgrade. The client should have called OPEN.
		//
		// More details: RFC 8881, section 18.18.3, paragraph 4.
		return nfsv4.NFS4ERR_INVAL
	}
	oofs.downgradeShareAccess(&oofs.shareAccess, shareAccess, &ll)
	oofs.stateID.incrementSeqID()

	s.currentFileHandle.stateID = oofs.stateID
	res.NFS4_OK(nfsv4.OpenDowngrade4resok{
		OpenStateid: oofs.stateID.externalize(),
	})
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opPutFH(args *nfsv4.Putfh4args) nfsv4.Nfsstat4 {
	child, st := s.program.openedFilesPool.Resolve(args.Object)
	if st != nfsv4.NFS4_OK {
		return st
	}
	s.currentFileHandle = nfs41FileHandle{
		handle: args.Object,
		node:   child,
	}
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opPutPubFH() nfsv4.Nfsstat4 {
	p := s.program
	s.currentFileHandle = p.rootFileHandle
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opPutRootFH() nfsv4.Nfsstat4 {
	p := s.program
	s.currentFileHandle = p.rootFileHandle
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opRead(ctx context.Context, args *nfsv4.Read4args, res nfsv4.Read4resWriter) nfsv4.Nfsstat4 {
	currentLeaf, st := s.getOpenedLeaf(ctx, &args.Stateid, virtual.ShareMaskRead)
	if st != nfsv4.NFS4_OK {
		return st
	}
	defer currentLeaf.close()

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

func (s *sequenceState) opReadDir(ctx context.Context, args *nfsv4.Readdir4args, res nfsv4.Readdir4resWriter) nfsv4.Nfsstat4 {
	currentDirectory, st := s.currentFileHandle.getDirectory()
	if st != nfsv4.NFS4_OK {
		return st
	}

	// Validate the cookie verifier.
	p := s.program
	if args.Cookie != 0 && args.Cookieverf != p.rebootVerifier && (args.Cookieverf != nfsv4.Verifier4{}) {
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

func (s *sequenceState) opReadLink(ctx context.Context, res nfsv4.Readlink4resWriter) nfsv4.Nfsstat4 {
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

func (sequenceState) opReclaimComplete() nfsv4.Nfsstat4 {
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opRename(ctx context.Context, args *nfsv4.Rename4args, res nfsv4.Rename4resWriter) nfsv4.Nfsstat4 {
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

func (s *sequenceState) opRemove(ctx context.Context, args *nfsv4.Remove4args, res nfsv4.Remove4resWriter) nfsv4.Nfsstat4 {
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

func (s *sequenceState) opRestoreFH() nfsv4.Nfsstat4 {
	if !s.savedFileHandle.node.IsSet() {
		return nfsv4.NFS4ERR_RESTOREFH
	}
	s.currentFileHandle = s.savedFileHandle
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opSaveFH() nfsv4.Nfsstat4 {
	_, _, st := s.currentFileHandle.getNode()
	if st == nfsv4.NFS4_OK {
		s.savedFileHandle = s.currentFileHandle
	}
	return st
}

func (s *sequenceState) opSecInfo(ctx context.Context, args *nfsv4.Secinfo4args, res nfsv4.Secinfo4resWriter) nfsv4.Nfsstat4 {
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

	// PUTFH cannot return NFS4ERR_WRONGSEC when followed by
	// SECINFO{,_NO_NAME}, but it should when followed by other
	// operations such as READ. This is resolved by letting
	// SECINFO{,_NO_NAME} consume the current filehandle. This
	// requires the client to issue another PUTFH/RESTOREFH after
	// SECINFO{,_NO_NAME} to trigger the NFS4ERR_WRONGSEC intended
	// for READ.
	//
	// More details: RFC 8881, section 2.6.3.1.1.8.
	s.currentFileHandle = nfs41FileHandle{}
	s.writeSecurityFlavors(res)
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opSecInfoNoName(res nfsv4.Secinfo4resWriter) nfsv4.Nfsstat4 {
	if _, _, st := s.currentFileHandle.getNode(); st != nfsv4.NFS4_OK {
		return st
	}

	s.currentFileHandle = nfs41FileHandle{}
	s.writeSecurityFlavors(res)
	return nfsv4.NFS4_OK
}

func (s *sequenceState) writeSecurityFlavors(res nfsv4.Secinfo4resWriter) {
	resok := res.NFS4_OK()
	for _, flavor := range s.program.securityFlavors {
		resok.Add().Default(flavor)
	}
}

func (sequenceState) opSequence() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_SEQUENCE_POS
}

func (s *sequenceState) opSetAttr(ctx context.Context, args *nfsv4.Setattr4args) nfsv4.Nfsstat4 {
	var currentNode virtual.Node
	if args.Stateid == anonymousStateID || args.Stateid == readBypassStateID {
		var st nfsv4.Nfsstat4
		currentNode, _, st = s.currentFileHandle.getNode()
		if st != nfsv4.NFS4_OK {
			return st
		}
	} else {
		currentLeaf, st := s.getOpenedLeafWithRegularStateID(&args.Stateid, virtual.ShareMaskWrite)
		if st != nfsv4.NFS4_OK {
			return st
		}
		defer currentLeaf.close()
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

func (sequenceState) opSetSSV() nfsv4.Nfsstat4 {
	// EXCHANGE_ID always negotiates SP4_NONE, so there should be no
	// need for clients to call SET_SSV.
	return nfsv4.NFS4ERR_INVAL
}

func (s *sequenceState) opTestStateID(args *nfsv4.TestStateid4args, res nfsv4.TestStateid4resWriter) nfsv4.Nfsstat4 {
	cis := s.session.clientIncarnation
	cis.lock.RLock()
	defer cis.lock.RUnlock()

	statusCodes := res.NFS4_OK().TsrStatusCodes()
	stateIDs := args.TsStateids
	for rawStateID, ok := stateIDs.Next(); ok; rawStateID, ok = stateIDs.Next() {
		statusCodes.Add(cis.testStateID(&rawStateID))
	}
	return nfsv4.NFS4_OK
}

func (s *sequenceState) opVerify(ctx context.Context, args *nfsv4.Verify4args) nfsv4.Nfsstat4 {
	if st := s.verifyAttributes(ctx, &args.ObjAttributes); st != nfsv4.NFS4ERR_SAME {
		return st
	}
	return nfsv4.NFS4_OK
}

func (sequenceState) opWantDelegation() nfsv4.Nfsstat4 {
	return nfsv4.NFS4ERR_NOTSUPP
}

func (s *sequenceState) opWrite(ctx context.Context, args *nfsv4.Write4args, res nfsv4.Write4resWriter) nfsv4.Nfsstat4 {
	currentLeaf, st := s.getOpenedLeaf(ctx, &args.Stateid, virtual.ShareMaskWrite)
	if st != nfsv4.NFS4_OK {
		return st
	}
	defer currentLeaf.close()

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

// nfs41ShareAccessToShareMask converts NFSv4 share_access values that
// are part of OPEN and OPEN_DOWNGRADE requests to our equivalent
// ShareMask values.
func nfs41ShareAccessToShareMask(in uint32) (virtual.ShareMask, nfsv4.Nfsstat4) {
	switch in &^ nfsv4.OPEN4_SHARE_ACCESS_WANT_DELEG_MASK {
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

// nfs41CompareStateSeqID compares a client-provided sequence ID value
// with one present on the server. The error that needs to be returned
// in case of non-matching sequence IDs depends on whether the value
// lies in the past or future.
//
// NFSv4.0 allowed the sequence ID to drift by at most 2^31, while
// NFSv4.1 tightened that to be equal to the number of slots.
// Unfortunately this is not correct, as there is no limit to how many
// times a sequence ID is incremented as part of a single COMPOUND
// request. Stick to NFSv4.0's semantics.
//
// More details:
// - RFC 7530, section 9.1.3, last paragraph.
// - RFC 8881, section 8.2.2, last paragraph.
func nfs41CompareStateSeqID(clientValue, serverValue uint32) nfsv4.Nfsstat4 {
	if clientValue == 0 || clientValue == serverValue {
		return nfsv4.NFS4_OK
	}
	if int32(clientValue-serverValue) > 0 {
		return nfsv4.NFS4ERR_BAD_STATEID
	}
	return nfsv4.NFS4ERR_OLD_STATEID
}
