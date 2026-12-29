package runner_test

import (
	"context"
	"testing"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/tmp_installer"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"go.uber.org/mock/gomock"
)

func TestTemporaryDirectoryInstallingRunnerRun(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	request1 := &runner_pb.RunRequest{TemporaryDirectory: "a/tmp"}
	request2 := &runner_pb.RunRequest{TemporaryDirectory: "b/tmp"}
	response1 := &runner_pb.RunResponse{ExitCode: 1}
	response2 := &runner_pb.RunResponse{ExitCode: 2}

	expectInstall := func(tmpInstaller *mock.MockTemporaryDirectoryInstallerClient, temporaryDirectory string) *gomock.Call {
		return tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), testutil.EqProto(t, &tmp_installer.InstallTemporaryDirectoryRequest{
			TemporaryDirectory: temporaryDirectory,
		})).Return(&emptypb.Empty{}, nil)
	}

	t.Run("InstallFailure", func(t *testing.T) {
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		installingRunner := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		tmpInstaller.EXPECT().InstallTemporaryDirectory(gomock.Any(), gomock.Any()).
			Return(nil, status.Error(codes.Internal, "Disk on fire"))
		_, err := installingRunner.Run(ctx, request1)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to install temporary directory: Disk on fire"), err)

		expectInstall(tmpInstaller, "b/tmp")
		baseRunner.EXPECT().Run(gomock.Any(), request2).Return(response2, nil)
		response, err := installingRunner.Run(ctx, request2)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response2, response)
	})

	t.Run("Concurrent", func(t *testing.T) {
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		installingRunner := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		expectInstall(tmpInstaller, "a/tmp")
		baseRunner.EXPECT().Run(gomock.Any(), request1).DoAndReturn(
			func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
				_, err := installingRunner.Run(ctx, request2)
				testutil.RequireEqualStatus(t, status.Error(codes.ResourceExhausted, "Cannot run multiple commands concurrently, as they would share a single temporary directory"), err)
				return response1, nil
			},
		)
		response, err := installingRunner.Run(ctx, request1)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response1, response)

		expectInstall(tmpInstaller, "b/tmp")
		baseRunner.EXPECT().Run(gomock.Any(), request2).Return(response2, nil)
		response, err = installingRunner.Run(ctx, request2)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response2, response)
	})

	t.Run("PreviousCanceled", func(t *testing.T) {
		baseRunner := mock.NewMockRunnerServer(ctrl)
		tmpInstaller := mock.NewMockTemporaryDirectoryInstallerClient(ctrl)
		installingRunner := runner.NewTemporaryDirectoryInstallingRunner(baseRunner, tmpInstaller)

		ctx1, cancel1 := context.WithCancel(ctx)
		started := make(chan struct{})
		terminate := make(chan struct{})
		install1 := expectInstall(tmpInstaller, "a/tmp")
		run1 := baseRunner.EXPECT().Run(gomock.Any(), request1).DoAndReturn(
			func(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
				close(started)
				<-terminate
				return nil, status.Error(codes.Canceled, "Process killed")
			},
		).After(install1)
		err1 := make(chan error, 1)
		go func() {
			_, err := installingRunner.Run(ctx1, request1)
			err1 <- err
		}()
		<-started
		cancel1()

		ctxCanceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := installingRunner.Run(ctxCanceled, request2)
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "context canceled"), err)

		install2 := expectInstall(tmpInstaller, "b/tmp").After(run1)
		baseRunner.EXPECT().Run(gomock.Any(), request2).Return(response2, nil).After(install2)
		err2 := make(chan error, 1)
		go func() {
			_, err := installingRunner.Run(ctx, request2)
			err2 <- err
		}()
		close(terminate)
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "Process killed"), <-err1)
		require.NoError(t, <-err2)
	})
}
