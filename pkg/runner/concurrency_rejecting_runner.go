package runner

import (
	"context"
	"sync"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type activeRun struct {
	ctx       context.Context
	completed chan struct{}
}

type concurrencyRejectingRunner struct {
	runner_pb.RunnerServer

	lock   sync.Mutex
	active *activeRun
}

// NewConcurrencyRejectingRunner creates a decorator for Runner that
// rejects commands while another one is running. If the other command
// was canceled, it waits for it to terminate instead.
func NewConcurrencyRejectingRunner(base runner_pb.RunnerServer) runner_pb.RunnerServer {
	return &concurrencyRejectingRunner{
		RunnerServer: base,
	}
}

func (r *concurrencyRejectingRunner) start(ctx context.Context) (*activeRun, error) {
	run := &activeRun{
		ctx:       ctx,
		completed: make(chan struct{}),
	}
	for {
		r.lock.Lock()
		previous := r.active
		if previous == nil {
			r.active = run
			r.lock.Unlock()
			return run, nil
		}
		r.lock.Unlock()

		if previous.ctx.Err() == nil {
			return nil, status.Error(codes.ResourceExhausted, "Runner is configured to only run a single command at a time")
		}
		select {
		case <-previous.completed:
		case <-ctx.Done():
			return nil, util.StatusFromContext(ctx)
		}
	}
}

func (r *concurrencyRejectingRunner) finish(run *activeRun) {
	r.lock.Lock()
	r.active = nil
	r.lock.Unlock()
	close(run.completed)
}

func (r *concurrencyRejectingRunner) Run(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
	run, err := r.start(ctx)
	if err != nil {
		return nil, err
	}
	defer r.finish(run)
	return r.RunnerServer.Run(ctx, request)
}
