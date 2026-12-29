package runner

import (
	"context"
	"sync"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/tmp_installer"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type temporaryDirectoryInstallingRun struct {
	ctx       context.Context
	completed chan struct{}
}

type temporaryDirectoryInstallingRunner struct {
	base         runner_pb.RunnerServer
	tmpInstaller tmp_installer.TemporaryDirectoryInstallerClient

	lock       sync.Mutex
	currentRun *temporaryDirectoryInstallingRun
}

// NewTemporaryDirectoryInstallingRunner creates a Runner that calls
// into a separate gRPC service to announce the availability of a new
// temporary directory that may be used by build actions as a scratch
// space.
//
// This gRPC may, for example, remove the /tmp directory on the system
// and replace it by a symbolic link that points to the directory
// created by the worker.
func NewTemporaryDirectoryInstallingRunner(base runner_pb.RunnerServer, tmpInstaller tmp_installer.TemporaryDirectoryInstallerClient) runner_pb.RunnerServer {
	return &temporaryDirectoryInstallingRunner{
		base:         base,
		tmpInstaller: tmpInstaller,
	}
}

func (r *temporaryDirectoryInstallingRunner) startRun(ctx context.Context) (*temporaryDirectoryInstallingRun, error) {
	run := &temporaryDirectoryInstallingRun{
		ctx:       ctx,
		completed: make(chan struct{}),
	}
	for {
		r.lock.Lock()
		previousRun := r.currentRun
		if previousRun == nil {
			r.currentRun = run
			r.lock.Unlock()
			return run, nil
		}
		r.lock.Unlock()

		if previousRun.ctx.Err() == nil {
			return nil, status.Error(codes.ResourceExhausted, "Cannot run multiple commands concurrently, as they would share a single temporary directory")
		}
		// The process of a canceled command may still be terminating.
		select {
		case <-previousRun.completed:
		case <-ctx.Done():
			return nil, util.StatusFromContext(ctx)
		}
	}
}

func (r *temporaryDirectoryInstallingRunner) finishRun(run *temporaryDirectoryInstallingRun) {
	r.lock.Lock()
	r.currentRun = nil
	r.lock.Unlock()
	close(run.completed)
}

func (r *temporaryDirectoryInstallingRunner) Run(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
	run, err := r.startRun(ctx)
	if err != nil {
		return nil, err
	}
	defer r.finishRun(run)

	if _, err := r.tmpInstaller.InstallTemporaryDirectory(ctx, &tmp_installer.InstallTemporaryDirectoryRequest{
		TemporaryDirectory: request.TemporaryDirectory,
	}); err != nil {
		return nil, util.StatusWrap(err, "Failed to install temporary directory")
	}
	return r.base.Run(ctx, request)
}

func (r *temporaryDirectoryInstallingRunner) CheckReadiness(ctx context.Context, request *runner_pb.CheckReadinessRequest) (*emptypb.Empty, error) {
	if _, err := r.tmpInstaller.CheckReadiness(ctx, &emptypb.Empty{}); err != nil {
		return nil, util.StatusWrap(err, "Readiness check of temporary directory installer failed")
	}
	return r.base.CheckReadiness(ctx, request)
}
