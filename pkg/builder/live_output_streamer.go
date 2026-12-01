package builder

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-storage/pkg/clock"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// liveOutputStreamerQueueLength is the number of chunks of
	// output that may be queued for transmission to the scheduler.
	// Chunks are discarded when the queue is full, so that a slow
	// scheduler never stalls the execution of the action.
	liveOutputStreamerQueueLength = 16
	// liveOutputStreamerCloseTimeout is the maximum amount of time
	// to wait for the scheduler to acknowledge the end of the stream
	// before the completion of the action is reported to it.
	liveOutputStreamerCloseTimeout = 10 * time.Second
)

// liveOutputStreamer is a LiveOutputWriter that forwards the output
// of a running command to the scheduler through a single
// OperationQueue.StreamOutput() call.
type liveOutputStreamer struct {
	cancel context.CancelFunc
	clock  clock.Clock
	chunks chan *remoteworker.StreamOutputRequest
	done   chan struct{}

	lock   sync.Mutex
	closed bool
}

func newLiveOutputStreamer(ctx context.Context, scheduler remoteworker.OperationQueueClient, clock clock.Clock, start *remoteworker.StreamOutputRequest_Start) *liveOutputStreamer {
	ctxWithCancel, cancel := context.WithCancel(ctx)
	s := &liveOutputStreamer{
		cancel: cancel,
		clock:  clock,
		chunks: make(chan *remoteworker.StreamOutputRequest, liveOutputStreamerQueueLength),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(s.done)
		if err := s.run(ctxWithCancel, scheduler, start); err != nil && status.Code(err) != codes.Canceled {
			log.Printf("Failed to stream live output of action with digest %#v to scheduler: %s", start.ActionDigest.GetHash(), err)
		}
	}()
	return s
}

func (s *liveOutputStreamer) run(ctx context.Context, scheduler remoteworker.OperationQueueClient, start *remoteworker.StreamOutputRequest_Start) error {
	stream, err := scheduler.StreamOutput(ctx)
	if err != nil {
		return err
	}
	// Errors returned by Send() are not descriptive. The actual
	// error is returned by CloseAndRecv().
	if err := stream.Send(&remoteworker.StreamOutputRequest{
		Message: &remoteworker.StreamOutputRequest_Start_{
			Start: start,
		},
	}); err == nil {
		for chunk := range s.chunks {
			if err := stream.Send(chunk); err != nil {
				break
			}
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

func (s *liveOutputStreamer) write(chunk *remoteworker.StreamOutputRequest) {
	s.lock.Lock()
	defer s.lock.Unlock()

	if !s.closed {
		select {
		case s.chunks <- chunk:
		default:
			// The scheduler cannot keep up. Discard the data,
			// as streaming is best effort.
		}
	}
}

func (s *liveOutputStreamer) WriteStdout(data []byte) {
	s.write(&remoteworker.StreamOutputRequest{
		Message: &remoteworker.StreamOutputRequest_Stdout{
			Stdout: data,
		},
	})
}

func (s *liveOutputStreamer) WriteStderr(data []byte) {
	s.write(&remoteworker.StreamOutputRequest{
		Message: &remoteworker.StreamOutputRequest_Stderr{
			Stderr: data,
		},
	})
}

// close the stream and wait for the scheduler to acknowledge it, so
// that the scheduler is guaranteed to have observed all output before
// the completion of the action is reported. Any data written after
// this point is discarded.
func (s *liveOutputStreamer) close() {
	s.lock.Lock()
	s.closed = true
	close(s.chunks)
	s.lock.Unlock()

	timer, timerChannel := s.clock.NewTimer(liveOutputStreamerCloseTimeout)
	select {
	case <-s.done:
		timer.Stop()
	case <-timerChannel:
		s.cancel()
		<-s.done
	}
	s.cancel()
}
