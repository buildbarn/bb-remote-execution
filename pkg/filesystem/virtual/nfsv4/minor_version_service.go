package nfsv4

import (
	"context"

	"github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
	"github.com/buildbarn/go-xdr/pkg/wire"
)

const (
	nfs4Version           = 4
	nfs4ProcedureCompound = 1
)

// minorVersionMismatchProgram is an NFSv4 server that does not support
// any minor versions.
type minorVersionMismatchProgram struct{}

func (minorVersionMismatchProgram) NfsV4Nfsproc4Null(ctx context.Context) error {
	return nil
}

func (minorVersionMismatchProgram) NfsV4Nfsproc4Compound(ctx context.Context, arguments nfsv4.Compound4args, res nfsv4.Compound4resWriter) error {
	res.SetStatus(nfsv4.NFS4ERR_MINOR_VERS_MISMATCH)
	res.Tag(arguments.Tag)
	res.AfterTag().Resarray()
	return nil
}

// NewMinorVersionService creates an RPC service providing the NFSv4
// program that forwards COMPOUND requests to one of the provided
// services, based on the minor version that is embedded in the request.
//
// This can be used to launch an NFSv4 server that is capable of
// processing both NFSv4.0 and NFSv4.1 requests.
func NewMinorVersionService(services map[uint32]rpcserver.Service) rpcserver.Service {
	fallback := nfsv4.NewNfs4ProgramService(minorVersionMismatchProgram{})
	return func(ctx context.Context, vers, proc uint32, parameters []byte, replyData *wire.Encoder) error {
		if vers == nfs4Version && proc == nfs4ProcedureCompound {
			// Only decode the leading fields of COMPOUND4args.
			// The service decodes the message in its entirety.
			d := wire.NewDecoder(parameters)
			nfsv4.DecodeUtf8strCs(&d)
			minorVersion := d.Uint32()
			if err := d.Err(); err != nil {
				return err
			}
			if service, ok := services[minorVersion]; ok {
				return service(ctx, vers, proc, parameters, replyData)
			}
		}
		return fallback(ctx, vers, proc, parameters, replyData)
	}
}
