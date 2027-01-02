package nfsv4

import (
	"bytes"
	"context"
	"io"
	"sync"

	"github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
)

// Immutable singletons for status-only NFSv4.1 responses on hot paths.
var (
	resPutFHOK     nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_PUTFH{Opputfh: nfsv4.Putfh4res{Status: nfsv4.NFS4_OK}}
	resPutRootFHOK nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_PUTROOTFH{Opputrootfh: nfsv4.Putrootfh4res{Status: nfsv4.NFS4_OK}}
	resSaveFHOK    nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_SAVEFH{Opsavefh: nfsv4.Savefh4res{Status: nfsv4.NFS4_OK}}
	resRestoreFHOK nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_RESTOREFH{Oprestorefh: nfsv4.Restorefh4res{Status: nfsv4.NFS4_OK}}
	resLookupOK    nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_LOOKUP{Oplookup: nfsv4.Lookup4res{Status: nfsv4.NFS4_OK}}
	resLookupNoEnt nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_LOOKUP{Oplookup: nfsv4.Lookup4res{Status: nfsv4.NFS4ERR_NOENT}}
	resNverifyOK   nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_NVERIFY{Opnverify: nfsv4.Nverify4res{Status: nfsv4.NFS4_OK}}
	resVerifyOK    nfsv4.NfsResop4 = &nfsv4.NfsResop4_OP_VERIFY{Opverify: nfsv4.Verify4res{Status: nfsv4.NFS4_OK}}
)

// Power-of-2 sync.Pool buckets for uncached OP_READ buffers:
// 4 KiB, 8 KiB, 16 KiB, 32 KiB, 64 KiB, 128 KiB, 256 KiB, 512 KiB.
var readBufPools [8]sync.Pool

func readBufBucket(size int) (int, int) {
	if size <= 0 || size > (512<<10) {
		return -1, 0
	}
	bucketCap := 4 << 10
	for idx := 0; idx < len(readBufPools); idx++ {
		if size <= bucketCap {
			return idx, bucketCap
		}
		bucketCap <<= 1
	}
	return -1, 0
}

type pooledReadBuf struct {
	poolIdx int
	buf     *[]byte
}

type compoundArena struct {
	detached bool

	readBufs [4]pooledReadBuf
	readCnt  int
	extraRB  []pooledReadBuf

	attrBuf     *bytes.Buffer
	bitmaps     [32]uint32
	bitmapUsed  int
	resArray    [16]nfsv4.NfsResop4
	compoundRes nfsv4.Compound4res

	getattrOps  [8]nfsv4.NfsResop4_OP_GETATTR
	getattrRes  [8]nfsv4.Getattr4res_NFS4_OK
	getattrUsed int

	getfhOps  [4]nfsv4.NfsResop4_OP_GETFH
	getfhRes  [4]nfsv4.Getfh4res_NFS4_OK
	getfhUsed int

	readOps  [2]nfsv4.NfsResop4_OP_READ
	readRes  [2]nfsv4.Read4res_NFS4_OK
	readUsed int

	writeOps  [2]nfsv4.NfsResop4_OP_WRITE
	writeRes  [2]nfsv4.Write4res_NFS4_OK
	writeUsed int
}

var compoundArenaPool = sync.Pool{
	New: func() any {
		return &compoundArena{
			attrBuf: bytes.NewBuffer(make([]byte, 0, 4096)),
		}
	},
}

type compoundArenaKey struct{}

func compoundArenaFromContext(ctx context.Context) *compoundArena {
	if v := ctx.Value(compoundArenaKey{}); v != nil {
		if a, ok := v.(*compoundArena); ok && !a.detached {
			return a
		}
	}
	return nil
}

// WrapServiceWithCompoundArena attaches a pooled per-RPC scratch arena to the
// context and releases it strictly after the inner rpcserver.Service finishes
// serializing the response into the wire buffer.
func WrapServiceWithCompoundArena(inner rpcserver.Service) rpcserver.Service {
	return func(ctx context.Context, vers, proc uint32, parameters io.ReadCloser, newReturnValue func(sizeBytes int) io.Writer) (rpcv2.AcceptedReplyData, error) {
		arena := compoundArenaPool.Get().(*compoundArena)
		ctxWithArena := context.WithValue(ctx, compoundArenaKey{}, arena)
		replyData, err := inner(ctxWithArena, vers, proc, parameters, newReturnValue)
		arena.release()
		return replyData, err
	}
}

func (a *compoundArena) detach() {
	a.detached = true
}

func (a *compoundArena) allocReadBuf(size int) []byte {
	idx, bucketCap := readBufBucket(size)
	if idx < 0 {
		return make([]byte, size)
	}
	var bp *[]byte
	if v := readBufPools[idx].Get(); v != nil {
		bp = v.(*[]byte)
	} else {
		b := make([]byte, bucketCap)
		bp = &b
	}
	entry := pooledReadBuf{poolIdx: idx, buf: bp}
	if a.readCnt < len(a.readBufs) {
		a.readBufs[a.readCnt] = entry
		a.readCnt++
	} else {
		a.extraRB = append(a.extraRB, entry)
	}
	return (*bp)[:size]
}

func (a *compoundArena) allocBitmap(n int) nfsv4.Bitmap4 {
	if n == 0 {
		return nil
	}
	if a.bitmapUsed+n <= len(a.bitmaps) {
		s := a.bitmaps[a.bitmapUsed : a.bitmapUsed+n : a.bitmapUsed+n]
		for i := range s {
			s[i] = 0
		}
		a.bitmapUsed += n
		return nfsv4.Bitmap4(s)
	}
	return make(nfsv4.Bitmap4, n)
}

func (a *compoundArena) release() {
	if a.detached {
		return
	}
	for i := 0; i < a.readCnt; i++ {
		e := a.readBufs[i]
		readBufPools[e.poolIdx].Put(e.buf)
		a.readBufs[i] = pooledReadBuf{}
	}
	a.readCnt = 0
	for i, e := range a.extraRB {
		readBufPools[e.poolIdx].Put(e.buf)
		a.extraRB[i] = pooledReadBuf{}
	}
	a.extraRB = a.extraRB[:0]

	a.attrBuf.Reset()
	a.bitmapUsed = 0
	for i := range a.resArray {
		a.resArray[i] = nil
	}
	a.compoundRes = nfsv4.Compound4res{}
	for i := 0; i < a.getattrUsed; i++ {
		a.getattrOps[i] = nfsv4.NfsResop4_OP_GETATTR{}
		a.getattrRes[i] = nfsv4.Getattr4res_NFS4_OK{}
	}
	a.getattrUsed = 0
	for i := 0; i < a.getfhUsed; i++ {
		a.getfhOps[i] = nfsv4.NfsResop4_OP_GETFH{}
		a.getfhRes[i] = nfsv4.Getfh4res_NFS4_OK{}
	}
	a.getfhUsed = 0
	for i := 0; i < a.readUsed; i++ {
		a.readOps[i] = nfsv4.NfsResop4_OP_READ{}
		a.readRes[i] = nfsv4.Read4res_NFS4_OK{}
	}
	a.readUsed = 0
	for i := 0; i < a.writeUsed; i++ {
		a.writeOps[i] = nfsv4.NfsResop4_OP_WRITE{}
		a.writeRes[i] = nfsv4.Write4res_NFS4_OK{}
	}
	a.writeUsed = 0

	compoundArenaPool.Put(a)
}
