package nfsv4_test

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	nfsv4_xdr "github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
	"github.com/buildbarn/go-xdr/pkg/wire"
	"github.com/stretchr/testify/require"
)

// testProgram makes it possible for tests to call into a program the
// same way as the RPC server does.
type testProgram struct {
	t            *testing.T
	service      rpcserver.Service
	minorVersion uint32
}

func newTestProgram(t *testing.T, minorVersion uint32, program nfsv4_xdr.Nfs4Program) *testProgram {
	return &testProgram{
		t:            t,
		service:      nfsv4_xdr.NewNfs4ProgramService(program),
		minorVersion: minorVersion,
	}
}

// compound performs a COMPOUND call, returning the COMPOUND4res message
// in encoded form.
func (p *testProgram) compound(ctx context.Context, tag string, writeOperations func(operations nfsv4_xdr.NfsArgop4ArrayWriter)) ([]byte, error) {
	parameters := encodeCompoundRequest(tag, p.minorVersion, writeOperations)

	// The RPC server reuses buffers, meaning that programs may
	// neither preserve references to the request, nor depend on the
	// initial contents of the response.
	garbage := bytes.Repeat([]byte{0xa5}, 1<<16)
	replyData := wire.NewEncoder(garbage[:0])
	err := p.service(ctx, 4, 1, parameters, replyData)
	copy(parameters, garbage)
	if err != nil {
		return nil, err
	}
	return getReturnValue(p.t, replyData.Bytes()), nil
}

// getReturnValue strips the header of the reply data of a call that is
// expected to have succeeded.
func getReturnValue(t *testing.T, replyData []byte) []byte {
	d := wire.NewDecoder(replyData)
	header := rpcv2.DecodeAcceptedReplyData(&d)
	require.NoError(t, d.Err())
	require.Equal(t, rpcv2.SUCCESS, header.GetStat())
	return d.Rest()
}

func encodeCompoundRequest(tag string, minorVersion uint32, writeOperations func(operations nfsv4_xdr.NfsArgop4ArrayWriter)) []byte {
	e := wire.NewEncoder(nil)
	args := nfsv4_xdr.NewCompound4argsWriter(e)
	args.Tag([]byte(tag))
	afterTag := args.AfterTag()
	afterTag.SetMinorversion(minorVersion)
	operations := afterTag.Argarray()
	if writeOperations != nil {
		writeOperations(operations)
	}
	return e.Bytes()
}

func encodeCompoundResponse(status nfsv4_xdr.Nfsstat4, tag string, writeResults func(results nfsv4_xdr.NfsResop4ArrayWriter)) []byte {
	e := wire.NewEncoder(nil)
	res := nfsv4_xdr.NewCompound4resWriter(e)
	res.SetStatus(status)
	res.Tag([]byte(tag))
	results := res.AfterTag().Resarray()
	if writeResults != nil {
		writeResults(results)
	}
	return e.Bytes()
}

func decodeCompoundResponse(t *testing.T, response []byte) nfsv4_xdr.Compound4res {
	d := wire.NewDecoder(response)
	res := nfsv4_xdr.DecodeCompound4res(&d)
	require.NoError(t, d.Finish())
	return res
}

// requireResponse checks that an encoded COMPOUND4res message has the
// expected contents.
func requireResponse(t *testing.T, status nfsv4_xdr.Nfsstat4, tag string, writeResults func(results nfsv4_xdr.NfsResop4ArrayWriter), actual []byte) {
	t.Helper()
	expected := encodeCompoundResponse(status, tag, writeResults)
	if !bytes.Equal(expected, actual) {
		// Compare a textual representation first, so that
		// failures are readable.
		require.Equal(t, formatMessage(decodeCompoundResponse(t, expected)), formatMessage(decodeCompoundResponse(t, actual)))
		require.Equal(t, expected, actual)
	}
}

// formatMessage converts a decoded message to text, placing every field
// on a separate line.
func formatMessage(message any) string {
	var b strings.Builder
	formatValue(&b, "", reflect.ValueOf(message))
	return b.String()
}

func formatValue(b *strings.Builder, path string, v reflect.Value) {
	if v.Kind() != reflect.Struct {
		if v.CanInterface() {
			if data, ok := v.Interface().([]byte); ok {
				fmt.Fprintf(b, "%s: %q\n", path, data)
				return
			}
		}
		fmt.Fprintf(b, "%s: %v\n", path, v)
		return
	}

	// Arrays and linked lists.
	iterator := reflect.New(v.Type())
	iterator.Elem().Set(v)
	if next := iterator.MethodByName("Next"); next.IsValid() {
		i := 0
		for ; ; i++ {
			results := next.Call(nil)
			if !results[1].Bool() {
				break
			}
			formatValue(b, fmt.Sprintf("%s[%d]", path, i), results[0])
		}
		fmt.Fprintf(b, "%s: %d elements\n", path, i)
		return
	}

	// Unions. These have a method for obtaining the discriminant,
	// and ones for obtaining the value of every arm.
	if _, ok := v.Type().MethodByName("Visit"); ok {
		for i := range v.NumMethod() {
			name := v.Type().Method(i).Name
			if strings.HasPrefix(name, "Get") {
				fmt.Fprintf(b, "%s.%s: %v\n", path, name[len("Get"):], v.Method(i).Call(nil)[0])
			} else if arm, ok := strings.CutPrefix(name, "As"); ok {
				if results := v.Method(i).Call(nil); results[1].Bool() {
					formatValue(b, path+"."+arm, results[0])
				}
			}
		}
		return
	}

	for i := range v.NumField() {
		formatValue(b, path+"."+v.Type().Field(i).Name, v.Field(i))
	}
}
