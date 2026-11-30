package scheduler

import (
	"context"
	"io"
	"path"
	"strconv"
	"strings"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Live output streams give clients access to the standard output and
// standard error of an action while it is still executing. Workers push
// the output to the scheduler through OperationQueue.StreamOutput().
// The scheduler retains a bounded amount of it per task and serves it
// through ByteStream.Read(), using resource names that are announced to
// clients through ExecuteOperationMetadata. Bazel uses these streams to
// implement --test_output=streamed for remotely executed tests.

const (
	liveOutputStreamStdout = iota
	liveOutputStreamStderr
	liveOutputStreamCount
)

// liveOutputStreamNames contains the final component of the resource
// names of each of the live output streams.
var liveOutputStreamNames = [liveOutputStreamCount]string{"stdout", "stderr"}

// liveOutputChunkSizeBytes is the maximum amount of data to return in
// a single ByteStream.ReadResponse message.
const liveOutputChunkSizeBytes = 64 * 1024

// liveOutput holds the output that a worker streamed for a task. All
// of its fields are protected by the lock of the InMemoryBuildQueue.
type liveOutput struct {
	// generation is incremented every time execution of the task is
	// restarted. It is part of the resource names that are handed
	// out to clients, so that clients notice that the output starts
	// from the beginning again.
	generation int
	streams    [liveOutputStreamCount]liveOutputStream
}

type liveOutputStream struct {
	data []byte
	// truncated is set when the worker provided more data than the
	// scheduler is willing to retain. Readers that reach the end of
	// the retained data are finished.
	truncated bool
	// Channel that is closed and replaced whenever data is
	// appended, or the stream is restarted or finished.
	wakeup chan struct{}
}

func newLiveOutput() *liveOutput {
	lo := &liveOutput{}
	for i := range lo.streams {
		lo.streams[i].wakeup = make(chan struct{})
	}
	return lo
}

func (s *liveOutputStream) wakeUp() {
	close(s.wakeup)
	s.wakeup = make(chan struct{})
}

// append data that was received from the worker to one of the streams,
// honoring the maximum size of the stream.
func (lo *liveOutput) append(streamIndex int, data []byte, maximumSizeBytes int) {
	s := &lo.streams[streamIndex]
	if s.truncated {
		return
	}
	if remaining := maximumSizeBytes - len(s.data); len(data) > remaining {
		data = data[:remaining]
		s.truncated = true
	}
	s.data = append(s.data, data...)
	s.wakeUp()
}

// restart discards all output. This needs to be called whenever the
// execution of the task starts over on a worker, as the output of the
// previous attempt no longer corresponds with the output that the
// worker is going to provide.
func (lo *liveOutput) restart() {
	lo.generation++
	for i := range lo.streams {
		s := &lo.streams[i]
		s.data = nil
		s.truncated = false
		s.wakeUp()
	}
}

// finish wakes up all readers, so that they observe the completion of
// the task.
func (lo *liveOutput) finish() {
	for i := range lo.streams {
		lo.streams[i].wakeUp()
	}
}

// getLiveOutputResourceName returns the ByteStream resource name that
// clients can use to read one of the live output streams of a task,
// through the provided operation.
func getLiveOutputResourceName(instanceName digest.InstanceName, operationName string, generation, streamIndex int) string {
	return path.Join(instanceName.String(), "operations", operationName, "streams", strconv.Itoa(generation), liveOutputStreamNames[streamIndex])
}

// parseLiveOutputResourceName extracts the operation name, generation
// and stream from a resource name that was created by
// getLiveOutputResourceName(). Any leading instance name is ignored,
// as the operation is authorized against the instance name of the
// task.
func parseLiveOutputResourceName(resourceName string) (operationName string, generation, streamIndex int, err error) {
	fields := strings.FieldsFunc(resourceName, func(r rune) bool { return r == '/' })
	if n := len(fields); n >= 5 && fields[n-5] == "operations" && fields[n-3] == "streams" {
		if generation, err := strconv.Atoi(fields[n-2]); err == nil && generation >= 0 {
			for streamIndex, streamName := range liveOutputStreamNames {
				if fields[n-1] == streamName {
					return fields[n-4], generation, streamIndex, nil
				}
			}
		}
	}
	return "", 0, 0, status.Errorf(codes.InvalidArgument, "Resource name %#v does not refer to a live output stream", resourceName)
}

// newLiveOutput creates the live output buffers for a task, or returns
// nil if live output streaming is disabled.
func (bq *InMemoryBuildQueue) newLiveOutput() *liveOutput {
	if bq.configuration.LiveOutputStreamMaximumSizeBytes > 0 {
		return newLiveOutput()
	}
	return nil
}

// StreamOutput receives the standard output and standard error of the
// command that a worker is currently running, so that it can be served
// to clients while the action is executing.
func (bq *InMemoryBuildQueue) StreamOutput(stream remoteworker.OperationQueue_StreamOutputServer) error {
	ctx := stream.Context()

	// The first message identifies the worker and the action.
	request, err := stream.Recv()
	if err != nil {
		if err == io.EOF {
			return status.Error(codes.InvalidArgument, "Worker did not identify itself")
		}
		return err
	}
	start := request.GetStart()
	if start == nil {
		return status.Error(codes.InvalidArgument, "First message does not identify the worker")
	}
	instanceNamePrefix, err := digest.NewInstanceName(start.InstanceNamePrefix)
	if err != nil {
		return util.StatusWrapf(err, "Invalid instance name %#v", start.InstanceNamePrefix)
	}
	platformKey, err := platform.NewKey(instanceNamePrefix, start.Platform)
	if err != nil {
		return err
	}
	if start.ActionDigest == nil {
		return status.Error(codes.InvalidArgument, "Worker provided no action digest")
	}
	sizeClassKey := sizeClassKey{
		platformKey: platformKey,
		sizeClass:   start.SizeClass,
	}
	workerKey := newWorkerKey(start.WorkerId)

	// Perform authorization checks without holding any locks.
	if err := auth.AuthorizeSingleInstanceName(ctx, bq.synchronizeAuthorizer, instanceNamePrefix); err != nil {
		return util.StatusWrap(err, "Authorization")
	}

	// All subsequent messages contain output data.
	for {
		request, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&emptypb.Empty{})
		} else if err != nil {
			return err
		}
		var streamIndex int
		var data []byte
		switch message := request.Message.(type) {
		case *remoteworker.StreamOutputRequest_Stdout:
			streamIndex, data = liveOutputStreamStdout, message.Stdout
		case *remoteworker.StreamOutputRequest_Stderr:
			streamIndex, data = liveOutputStreamStderr, message.Stderr
		default:
			return status.Error(codes.InvalidArgument, "Message does not contain output data")
		}

		bq.enter(bq.clock.Now())
		err = bq.appendLiveOutput(sizeClassKey, workerKey, start.ActionDigest, streamIndex, data)
		bq.leave()
		if err != nil {
			return err
		}
	}
}

// appendLiveOutput appends output that was received from a worker to
// the task that the scheduler assigned to it. This performs the same
// checks as Synchronize(), so that output can never get attributed to
// the wrong task.
func (bq *InMemoryBuildQueue) appendLiveOutput(sizeClassKey sizeClassKey, workerKey workerKey, actionDigest *remoteexecution.Digest, streamIndex int, data []byte) error {
	scq, ok := bq.sizeClassQueues[sizeClassKey]
	if !ok {
		return status.Error(codes.NotFound, "Worker is not known to the scheduler")
	}
	w, ok := scq.workers[workerKey]
	if !ok {
		return status.Error(codes.NotFound, "Worker is not known to the scheduler")
	}
	if !w.isRunningCorrectTask(actionDigest) {
		return status.Error(codes.FailedPrecondition, "Worker is not executing the provided action")
	}
	lo := w.currentTask.liveOutput
	if lo == nil {
		return status.Error(codes.FailedPrecondition, "Live output streaming is disabled")
	}
	lo.append(streamIndex, data, bq.configuration.LiveOutputStreamMaximumSizeBytes)
	return nil
}

// readLiveOutput streams one of the live output streams of the task
// associated with this operation to a client, starting at the provided
// offset. Streaming continues until the task completes or restarts, the
// retained data is exhausted, the read limit is reached, or the client
// disconnects.
//
// This function must be called while holding the lock of the
// InMemoryBuildQueue. The lock is released while blocked.
func (o *operation) readLiveOutput(bq *InMemoryBuildQueue, out bytestream.ByteStream_ReadServer, generation, streamIndex int, offset, limit int64) error {
	t := o.task
	lo := t.liveOutput
	if lo == nil {
		return status.Error(codes.NotFound, "Operation does not have live output streams")
	}

	// Treat readers as waiters on the operation, so that the
	// operation is not removed while clients are following its
	// output.
	if o.cleanupKey.isActive() {
		bq.cleanupQueue.remove(o.cleanupKey)
	}
	o.waiters++
	defer func() {
		if o.waiters == 0 {
			panic("Invalid waiters count on operation")
		}
		o.waiters--
		o.maybeStartCleanup(bq)
	}()

	ctx := out.Context()
	for {
		if lo.generation != generation {
			// Execution of the task was restarted. Clients
			// have been given new resource names through
			// ExecuteOperationMetadata, so terminate this one.
			return nil
		}
		s := &lo.streams[streamIndex]
		if offset < int64(len(s.data)) {
			end := int64(len(s.data))
			if end > offset+liveOutputChunkSizeBytes {
				end = offset + liveOutputChunkSizeBytes
			}
			if limit > 0 && end > offset+limit {
				end = offset + limit
			}
			// The data can safely be referenced without
			// holding the lock, as streams are append-only.
			data := s.data[offset:end]
			bq.leave()
			err := out.Send(&bytestream.ReadResponse{Data: data})
			bq.enter(bq.clock.Now())
			if err != nil {
				return err
			}
			offset = end
			if limit > 0 {
				if limit -= int64(len(data)); limit == 0 {
					return nil
				}
			}
			continue
		}

		if t.getStage() == remoteexecution.ExecutionStage_COMPLETED || s.truncated {
			// No more data is going to be appended.
			if offset > int64(len(s.data)) {
				return status.Errorf(codes.OutOfRange, "Read offset %d exceeds stream size %d", offset, len(s.data))
			}
			return nil
		}

		// Wait for the worker to provide more data.
		wakeup := s.wakeup
		bq.leave()
		select {
		case <-ctx.Done():
			bq.enter(bq.clock.Now())
			return util.StatusFromContext(ctx)
		case <-wakeup:
			bq.enter(bq.clock.Now())
		}
	}
}

type liveOutputByteStreamServer struct {
	buildQueue *InMemoryBuildQueue
}

// NewLiveOutputByteStreamServer creates a ByteStream server that serves
// the live output streams of operations managed by an
// InMemoryBuildQueue. It needs to be exposed to clients through the
// same endpoint as the Execution service, as that is where clients
// send reads for the resource names in ExecuteOperationMetadata.
func NewLiveOutputByteStreamServer(buildQueue *InMemoryBuildQueue) bytestream.ByteStreamServer {
	return &liveOutputByteStreamServer{
		buildQueue: buildQueue,
	}
}

func (s *liveOutputByteStreamServer) Read(in *bytestream.ReadRequest, out bytestream.ByteStream_ReadServer) error {
	operationName, generation, streamIndex, err := parseLiveOutputResourceName(in.ResourceName)
	if err != nil {
		return err
	}
	if in.ReadOffset < 0 {
		return status.Errorf(codes.OutOfRange, "Negative read offset: %d", in.ReadOffset)
	}
	if in.ReadLimit < 0 {
		return status.Errorf(codes.InvalidArgument, "Negative read limit: %d", in.ReadLimit)
	}

	bq := s.buildQueue
	bq.enter(bq.clock.Now())
	for {
		o, ok := bq.operationsNameMap[operationName]
		if !ok {
			bq.leave()
			return status.Errorf(codes.NotFound, "Operation with name %#v not found", operationName)
		}
		instanceName := o.task.actionDigest.GetInstanceName()

		// Ensure that the caller is permitted to access this
		// operation. This must be done without holding any
		// locks, as the authorizer may block.
		bq.leave()
		if err := auth.AuthorizeSingleInstanceName(out.Context(), bq.executeAuthorizer, instanceName); err != nil {
			return util.StatusWrap(err, "Authorization")
		}

		bq.enter(bq.clock.Now())
		if bq.operationsNameMap[operationName] == o {
			defer bq.leave()
			return o.readLiveOutput(bq, out, generation, streamIndex, in.ReadOffset, in.ReadLimit)
		}
	}
}

func (*liveOutputByteStreamServer) Write(stream bytestream.ByteStream_WriteServer) error {
	return status.Error(codes.Unimplemented, "This service only serves live output streams, which cannot be written")
}

func (*liveOutputByteStreamServer) QueryWriteStatus(ctx context.Context, in *bytestream.QueryWriteStatusRequest) (*bytestream.QueryWriteStatusResponse, error) {
	return nil, status.Error(codes.Unimplemented, "This service only serves live output streams, which cannot be written")
}
