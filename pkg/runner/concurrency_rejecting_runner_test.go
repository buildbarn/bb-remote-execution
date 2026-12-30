package runner_test

import (
	"context"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestConcurrencyRejectingRunnerRun(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	request1 := &runner_pb.RunRequest{TemporaryDirectory: "a/tmp"}
	request2 := &runner_pb.RunRequest{TemporaryDirectory: "b/tmp"}
	response1 := &runner_pb.RunResponse{ExitCode: 1}
	response2 := &runner_pb.RunResponse{ExitCode: 2}

	t.Run("Sequential", func(t *testing.T) {
		baseRunner := mock.NewMockRunnerServer(ctrl)
		rejectingRunner := runner.NewConcurrencyRejectingRunner(baseRunner)

		baseRunner.EXPECT().Run(gomock.Any(), request1).
			Return(nil, status.Error(codes.Internal, "Disk on fire"))
		_, err := rejectingRunner.Run(ctx, request1)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Disk on fire"), err)

		baseRunner.EXPECT().Run(gomock.Any(), request2).Return(response2, nil)
		response, err := rejectingRunner.Run(ctx, request2)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response2, response)
	})

	t.Run("Concurrent", func(t *testing.T) {
		baseRunner := mock.NewMockRunnerServer(ctrl)
		rejectingRunner := runner.NewConcurrencyRejectingRunner(baseRunner)

		baseRunner.EXPECT().Run(gomock.Any(), request1).DoAndReturn(
			func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
				_, err := rejectingRunner.Run(ctx, request2)
				testutil.RequireEqualStatus(t, status.Error(codes.ResourceExhausted, "Runner is configured to only run a single command at a time"), err)
				return response1, nil
			},
		)
		response, err := rejectingRunner.Run(ctx, request1)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response1, response)
	})

	t.Run("PreviousCanceled", func(t *testing.T) {
		baseRunner := mock.NewMockRunnerServer(ctrl)
		rejectingRunner := runner.NewConcurrencyRejectingRunner(baseRunner)

		ctx1, cancel1 := context.WithCancel(ctx)
		started := make(chan struct{})
		terminate := make(chan struct{})
		terminated := false
		baseRunner.EXPECT().Run(gomock.Any(), request1).DoAndReturn(
			func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
				close(started)
				<-terminate
				terminated = true
				return nil, status.Error(codes.Canceled, "Process killed")
			},
		)
		err1 := make(chan error, 1)
		go func() {
			_, err := rejectingRunner.Run(ctx1, request1)
			err1 <- err
		}()
		<-started
		cancel1()

		ctxCanceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := rejectingRunner.Run(ctxCanceled, request2)
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "context canceled"), err)

		baseRunner.EXPECT().Run(gomock.Any(), request2).DoAndReturn(
			func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
				require.True(t, terminated)
				return response2, nil
			},
		)
		err2 := make(chan error, 1)
		go func() {
			_, err := rejectingRunner.Run(ctx, request2)
			err2 <- err
		}()
		close(terminate)
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "Process killed"), <-err1)
		require.NoError(t, <-err2)
	})
}
