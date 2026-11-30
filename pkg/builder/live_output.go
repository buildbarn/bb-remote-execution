package builder

import (
	"context"
)

// LiveOutputWriter is used by BuildExecutors to publish data that a
// running command writes to standard output or standard error before
// the command completes. BuildClient provides an implementation that
// forwards the data to the scheduler through
// OperationQueue.StreamOutput(), so that clients can follow the output
// of an action while it is still executing.
//
// Writes are best effort. Implementations may discard data, and
// BuildExecutors may stop writing at any point. The full output of the
// command is still uploaded into the Content Addressable Storage as
// part of the ActionResult.
type LiveOutputWriter interface {
	WriteStdout(data []byte)
	WriteStderr(data []byte)
}

type liveOutputWriterKey struct{}

// NewContextWithLiveOutputWriter creates a Context that has a
// LiveOutputWriter attached to it. BuildExecutor.Execute() does not
// accept a LiveOutputWriter as an explicit argument, as only the
// innermost BuildExecutor has access to the output of the command.
// Passing it along through the Context saves all of the decorators
// from having to forward it.
func NewContextWithLiveOutputWriter(ctx context.Context, w LiveOutputWriter) context.Context {
	return context.WithValue(ctx, liveOutputWriterKey{}, w)
}

// LiveOutputWriterFromContext returns the LiveOutputWriter that was
// attached to a Context by NewContextWithLiveOutputWriter(). It returns
// nil if the caller has no interest in the output of the command
// before it completes.
func LiveOutputWriterFromContext(ctx context.Context) LiveOutputWriter {
	w, _ := ctx.Value(liveOutputWriterKey{}).(LiveOutputWriter)
	return w
}
