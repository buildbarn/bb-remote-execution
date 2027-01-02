package nfsv4_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/nfsv4"
	nfsv4_xdr "github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
	"github.com/buildbarn/go-xdr/pkg/wire"
	"github.com/stretchr/testify/require"
)

// staticProgram is a simple NFSv4 program that returns a fixed
// COMPOUND4res message.
type staticProgram struct {
	response []byte
	requests [][]byte
}

// newService returns a service that offers the program. It should only
// be called into for the COMPOUND procedure.
func (p *staticProgram) newService(t *testing.T) rpcserver.Service {
	return func(ctx context.Context, version, procedure uint32, parameters []byte, replyData *wire.Encoder) error {
		require.Equal(t, uint32(4), version)
		require.Equal(t, uint32(1), procedure)
		p.requests = append(p.requests, bytes.Clone(parameters))
		rpcv2.NewAcceptedReplyDataWriter(replyData).SUCCESS([0]byte{})
		copy(replyData.Reserve(len(p.response)), p.response)
		return nil
	}
}

// callCompound calls into a service, returning the resulting
// COMPOUND4res message. This function assumes that the call succeeds.
func callCompound(t *testing.T, service rpcserver.Service, parameters []byte) []byte {
	// Services should append their reply to the existing data.
	replyData := wire.NewEncoder(nil)
	replyData.Uint32(0x12345678)
	require.NoError(t, service(context.Background(), 4, 1, parameters, replyData))
	return getReturnValue(t, replyData.Bytes()[4:])
}

func TestMinorVersionService(t *testing.T) {
	programs := [...]staticProgram{
		{response: encodeCompoundResponse(nfsv4_xdr.NFS4_OK, "zero", nil)},
		{response: encodeCompoundResponse(nfsv4_xdr.NFS4_OK, "one", nil)},
	}
	service := nfsv4.NewMinorVersionService(map[uint32]rpcserver.Service{
		0: programs[0].newService(t),
		1: programs[1].newService(t),
	})
	writeOperations := func(operations nfsv4_xdr.NfsArgop4ArrayWriter) {
		operations.Add().OP_PUTROOTFH()
	}

	t.Run("Supported", func(t *testing.T) {
		// Requests should be forwarded in literal form to the
		// program that corresponds to the minor version.
		for i := range programs {
			parameters := encodeCompoundRequest("hello", uint32(i), writeOperations)
			require.Equal(t, programs[i].response, callCompound(t, service, parameters))
			require.Equal(t, [][]byte{parameters}, programs[i].requests)
		}
	})

	t.Run("Unsupported", func(t *testing.T) {
		requireResponse(
			t,
			nfsv4_xdr.NFS4ERR_MINOR_VERS_MISMATCH,
			"hello",
			nil,
			callCompound(t, service, encodeCompoundRequest("hello", 2, writeOperations)),
		)
	})

	t.Run("Null", func(t *testing.T) {
		replyData := wire.NewEncoder(nil)
		require.NoError(t, service(context.Background(), 4, 0, nil, replyData))
		require.Empty(t, getReturnValue(t, replyData.Bytes()))
	})

	t.Run("ProgramMismatch", func(t *testing.T) {
		replyData := wire.NewEncoder(nil)
		require.NoError(t, service(context.Background(), 3, 1, nil, replyData))
		d := wire.NewDecoder(replyData.Bytes())
		header := rpcv2.DecodeAcceptedReplyData(&d)
		require.NoError(t, d.Finish())
		require.Equal(t, rpcv2.PROG_MISMATCH, header.GetStat())
	})

	t.Run("Truncated", func(t *testing.T) {
		require.Error(t, service(context.Background(), 4, 1, []byte{0, 0, 0, 0, 0, 0}, wire.NewEncoder(nil)))
	})
}
