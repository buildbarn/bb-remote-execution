package builder_test

import (
	"context"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.opentelemetry.io/otel/trace"

	"go.uber.org/mock/gomock"
)

func TestBuildClientRequestMetadata(t *testing.T) {
	ctrl := gomock.NewController(t)
	scheduler := mock.NewMockOperationQueueClient(ctrl)
	buildExecutor := mock.NewMockBuildExecutor(ctrl)
	filePool := mock.NewMockFilePool(ctrl)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0)).AnyTimes()
	timer := mock.NewMockTimer(ctrl)
	clock.EXPECT().NewTimer(gomock.Any()).Return(timer, nil).AnyTimes()
	timer.EXPECT().Stop().Return(true).AnyTimes()
	buildExecutor.EXPECT().CheckReadiness(context.Background())
	bc := builder.NewBuildClient(scheduler, buildExecutor, filePool, clock, nil, digest.EmptyInstanceName, nil, 1)

	requestMetadata1 := &remoteexecution.RequestMetadata{
		ActionId:         "first-action",
		TargetId:         "//first:target",
		ToolInvocationId: "first-invocation",
	}
	requestMetadata2 := &remoteexecution.RequestMetadata{
		ActionId:         "second-action",
		TargetId:         "//second:target",
		ToolInvocationId: "second-invocation",
	}
	metadata1 := util.Must(anypb.New(requestMetadata1))
	metadata2 := util.Must(anypb.New(requestMetadata2))
	malformedMetadata := &anypb.Any{
		TypeUrl: metadata1.TypeUrl,
		Value:   []byte{0xff},
	}
	unrelatedMetadata := util.Must(anypb.New(&emptypb.Empty{}))
	traceContext := map[string]string{
		"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
	}

	var previousContext context.Context
	var previousHeaders metadata.MD
	for _, tc := range []struct {
		name              string
		auxiliaryMetadata []*anypb.Any
		traceContext      map[string]string
		expectedMetadata  *remoteexecution.RequestMetadata
	}{
		{
			name:              "Present",
			auxiliaryMetadata: []*anypb.Any{unrelatedMetadata, metadata1},
			traceContext:      traceContext,
			expectedMetadata:  requestMetadata1,
		},
		{name: "Absent"},
		{
			name:              "Malformed",
			auxiliaryMetadata: []*anypb.Any{malformedMetadata},
			traceContext:      traceContext,
		},
		{
			name:              "Unrelated",
			auxiliaryMetadata: []*anypb.Any{unrelatedMetadata},
		},
		{
			name:              "DifferentAction",
			auxiliaryMetadata: []*anypb.Any{metadata2},
			expectedMetadata:  requestMetadata2,
		},
		{
			name:              "MalformedThenValid",
			auxiliaryMetadata: []*anypb.Any{malformedMetadata, metadata1},
			expectedMetadata:  requestMetadata1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &remoteworker.DesiredState_Executing{
				ActionDigest:      &remoteexecution.Digest{Hash: "da39a3ee5e6b4b0d3255bfef95601890afd80709"},
				DigestFunction:    remoteexecution.DigestFunction_SHA1,
				AuxiliaryMetadata: tc.auxiliaryMetadata,
				W3CTraceContext:   tc.traceContext,
			}
			scheduler.EXPECT().Synchronize(context.Background(), gomock.Any()).Return(&remoteworker.SynchronizeResponse{
				NextSynchronizationAt: timestamppb.New(time.Unix(1010, 0)),
				DesiredState: &remoteworker.DesiredState{
					WorkerState: &remoteworker.DesiredState_Executing_{Executing: request},
				},
			}, nil)
			contexts := make(chan context.Context, 1)
			buildExecutor.EXPECT().Execute(gomock.Any(), filePool, nil, digest.MustNewFunction("", remoteexecution.DigestFunction_SHA1), request, gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ pool.FilePool, _ access.UnreadDirectoryMonitor, _ digest.Function, _ *remoteworker.DesiredState_Executing, _ chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
					contexts <- ctx
					return &remoteexecution.ExecuteResponse{}
				},
			)
			mayTerminate, err := bc.Run(context.Background())
			require.NoError(t, err)
			require.False(t, mayTerminate)
			executionContext := <-contexts
			headers, _ := metadata.FromOutgoingContext(executionContext)
			values := headers.Get("build.bazel.remote.execution.v2.requestmetadata-bin")
			if tc.expectedMetadata == nil {
				require.Empty(t, values)
			} else {
				require.Len(t, values, 1)
				var actual remoteexecution.RequestMetadata
				require.NoError(t, proto.Unmarshal([]byte(values[0]), &actual))
				testutil.RequireEqualProto(t, tc.expectedMetadata, &actual)
			}
			spanContext := trace.SpanContextFromContext(executionContext)
			if tc.traceContext == nil {
				require.False(t, spanContext.IsValid())
			} else {
				require.Equal(t, "0123456789abcdef0123456789abcdef", spanContext.TraceID().String())
				require.Equal(t, "0123456789abcdef", spanContext.SpanID().String())
				require.True(t, spanContext.IsSampled())
			}
			if previousContext != nil {
				actualPreviousHeaders, _ := metadata.FromOutgoingContext(previousContext)
				require.Equal(t, previousHeaders, actualPreviousHeaders)
			}
			previousContext, previousHeaders = executionContext, nil
			if headers != nil {
				previousHeaders = headers.Copy()
			}
		})
	}

	scheduler.EXPECT().Synchronize(context.Background(), gomock.Any()).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: timestamppb.New(time.Unix(1010, 0)),
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Idle{Idle: &emptypb.Empty{}},
		},
	}, nil)
	mayTerminate, err := bc.Run(context.Background())
	require.NoError(t, err)
	require.True(t, mayTerminate)
}

func TestBuildClient(t *testing.T) {
	ctrl := gomock.NewController(t)

	operationQueueClient := mock.NewMockOperationQueueClient(ctrl)
	buildExecutor := mock.NewMockBuildExecutor(ctrl)
	filePool := mock.NewMockFilePool(ctrl)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	workerID := map[string]string{"hostname": "example.com"}
	digestFunction := digest.MustNewFunction("prefix/suffix", remoteexecution.DigestFunction_SHA1)
	platform := &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "os", Value: "linux"},
		},
	}
	bc := builder.NewBuildClient(operationQueueClient, buildExecutor, filePool, clock, workerID, util.Must(digest.NewInstanceName("prefix")), platform, 4)

	// If synchronizing against the scheduler doesn't yield any
	// action to run, the client should remain in the idle state.
	buildExecutor.EXPECT().CheckReadiness(context.Background())
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1010},
	}, nil)
	mayTerminate, err := bc.Run(context.Background())
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)

	// Let the scheduler return an action to execute. This should
	// cause a call against the BuildExecutor.
	buildExecutor.EXPECT().CheckReadiness(context.Background())
	desiredStateExecuting1 := &remoteworker.DesiredState_Executing{
		ActionDigest: &remoteexecution.Digest{
			Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
			SizeBytes: 123,
		},
		Action: &remoteexecution.Action{
			CommandDigest: &remoteexecution.Digest{
				Hash:      "61c585c297d00409bd477b6b80759c94ec545ab4",
				SizeBytes: 456,
			},
		},
		QueuedTimestamp:    &timestamppb.Timestamp{Seconds: 1007},
		InstanceNameSuffix: "suffix",
		DigestFunction:     remoteexecution.DigestFunction_SHA1,
	}
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1020},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Executing_{
				Executing: desiredStateExecuting1,
			},
		},
	}, nil)
	buildExecutor.EXPECT().Execute(
		gomock.Any(),
		filePool,
		nil,
		digestFunction,
		desiredStateExecuting1,
		gomock.Any(),
	).Return(&remoteexecution.ExecuteResponse{
		Result: &remoteexecution.ActionResult{},
	})
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, false, mayTerminate)
	require.NoError(t, err)

	// Synchronize against the scheduler to report the successful
	// completion of the action. This should cause the scheduler to
	// immediately return a second action.
	desiredStateExecuting2 := &remoteworker.DesiredState_Executing{
		ActionDigest: &remoteexecution.Digest{
			Hash:      "8c7bdf20235417b8e3bfa695407e1ff0b43e8223",
			SizeBytes: 123,
		},
		Action: &remoteexecution.Action{
			CommandDigest: &remoteexecution.Digest{
				Hash:      "11483c42a98269d01673aa3157836d2882aad5de",
				SizeBytes: 456,
			},
		},
		QueuedTimestamp:    &timestamppb.Timestamp{Seconds: 1008},
		InstanceNameSuffix: "suffix",
		DigestFunction:     remoteexecution.DigestFunction_SHA1,
	}
	clock.EXPECT().Now().Return(time.Unix(1015, 0)).Times(2)
	timer1 := mock.NewMockTimer(ctrl)
	clock.EXPECT().NewTimer(5*time.Second).Return(timer1, nil)
	timer1.EXPECT().Stop().Return(true)
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: &remoteexecution.Digest{
						Hash:      "da39a3ee5e6b4b0d3255bfef95601890afd80709",
						SizeBytes: 123,
					},
					ExecutionState: &remoteworker.CurrentState_Executing_Completed{
						Completed: &remoteexecution.ExecuteResponse{
							Result: &remoteexecution.ActionResult{},
						},
					},
				},
			},
		},
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1025},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Executing_{
				Executing: desiredStateExecuting2,
			},
		},
	}, nil)
	buildExecutor.EXPECT().Execute(
		gomock.Any(),
		filePool,
		nil,
		digestFunction,
		desiredStateExecuting2,
		gomock.Any(),
	).Return(&remoteexecution.ExecuteResponse{
		Status: status.New(codes.Internal, "Failed to contact runner").Proto(),
	})
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, false, mayTerminate)
	require.NoError(t, err)

	// Also synchronize to report the outcome of the second action.
	// Unlike the first one, it failed catastrophically. This should
	// cause the PreferBeingIdle flag to be set, thereby forcing the
	// scheduler to transition the worker into the idle state. This
	// gives the caller of BuildClient.Run() some time to perform
	// addition health checks before requesting more work.
	clock.EXPECT().Now().Return(time.Unix(1020, 0)).Times(2)
	timer2 := mock.NewMockTimer(ctrl)
	clock.EXPECT().NewTimer(5*time.Second).Return(timer2, nil)
	timer2.EXPECT().Stop().Return(true)
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Executing_{
				Executing: &remoteworker.CurrentState_Executing{
					ActionDigest: &remoteexecution.Digest{
						Hash:      "8c7bdf20235417b8e3bfa695407e1ff0b43e8223",
						SizeBytes: 123,
					},
					ExecutionState: &remoteworker.CurrentState_Executing_Completed{
						Completed: &remoteexecution.ExecuteResponse{
							Status: status.New(codes.Internal, "Failed to contact runner").Proto(),
						},
					},
				},
			},
		},
		PreferBeingIdle: true,
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1055},
		DesiredState: &remoteworker.DesiredState{
			WorkerState: &remoteworker.DesiredState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	}, nil)
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)

	// Because we've transitioned back to idle, the next run can
	// once again do a readiness check. As long as it fails, no
	// synchronizations should be attempted.
	buildExecutor.EXPECT().CheckReadiness(context.Background()).
		Return(status.Error(codes.Internal, "Still cannot contact runner"))
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, true, mayTerminate)
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Worker failed readiness check: Still cannot contact runner"), err)

	// As soon as the readiness check starts to succeed, we should
	// do additional synchronizations.
	buildExecutor.EXPECT().CheckReadiness(context.Background())
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1065},
	}, nil)
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)

	// If a call to Synchronize() fails, it may be the case we lost
	// an execution request returned by the scheduler. Subsequent
	// iterations should thus not perform readiness checking, as it
	// could cause delays in us trying to pick up the work again.
	buildExecutor.EXPECT().CheckReadiness(context.Background())
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})).Return(nil, status.Error(codes.Unavailable, "Connection refused"))
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, false, mayTerminate)
	testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to synchronize with scheduler: Connection refused"), err)

	for i := 0; i < 10; i++ {
		operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
			WorkerId:           workerID,
			InstanceNamePrefix: "prefix",
			Platform:           platform,
			SizeClass:          4,
			CurrentState: &remoteworker.CurrentState{
				WorkerState: &remoteworker.CurrentState_Idle{
					Idle: &emptypb.Empty{},
				},
			},
			PreferBeingIdle: true,
		})).Return(nil, status.Error(codes.Unavailable, "Connection refused"))
		mayTerminate, err = bc.Run(context.Background())
		require.Equal(t, false, mayTerminate)
		testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to synchronize with scheduler: Connection refused"), err)
	}

	// Once Synchronize() starts to work once again, we may perform
	// readiness checking again.
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
		PreferBeingIdle: true,
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1070},
	}, nil)
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)

	buildExecutor.EXPECT().CheckReadiness(context.Background())
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})).Return(&remoteworker.SynchronizeResponse{
		NextSynchronizationAt: &timestamppb.Timestamp{Seconds: 1071},
	}, nil)
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)

	// If the build client is in the idle state, attempting to let
	// it run with a canceled context should not do anything, as the
	// worker is capable of terminating immediately.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	mayTerminate, err = bc.Run(canceledCtx)
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)

	// If the build client thinks there is a chance the worker might
	// have handed out an operation, it must attempt to contact the
	// scheduler to mark itself idle, regardless of the context
	// being expired.
	buildExecutor.EXPECT().CheckReadiness(context.Background())
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
	})).Return(nil, status.Error(codes.Unavailable, "Failed to return response to worker"))
	mayTerminate, err = bc.Run(context.Background())
	require.Equal(t, false, mayTerminate)
	testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to synchronize with scheduler: Failed to return response to worker"), err)

	clock.EXPECT().Now().Return(time.Unix(1073, 0))
	operationQueueClient.EXPECT().Synchronize(context.Background(), testutil.EqProto(t, &remoteworker.SynchronizeRequest{
		WorkerId:           workerID,
		InstanceNamePrefix: "prefix",
		Platform:           platform,
		SizeClass:          4,
		CurrentState: &remoteworker.CurrentState{
			WorkerState: &remoteworker.CurrentState_Idle{
				Idle: &emptypb.Empty{},
			},
		},
		PreferBeingIdle: true,
	})).Return(nil, status.Error(codes.Unavailable, "Failed to return response to worker"))
	mayTerminate, err = bc.Run(canceledCtx)
	require.Equal(t, false, mayTerminate)
	testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to synchronize with scheduler: Failed to return response to worker"), err)

	// Because we don't want termination of the worker to hang if
	// the scheduler is unavailable for a longer amount of time, we
	// only attempt to synchronize for a while. After that we should
	// be permitted to terminate, regardless of whether the
	// scheduler thinks the worker is executing.
	clock.EXPECT().Now().Return(time.Unix(1200, 0))
	mayTerminate, err = bc.Run(canceledCtx)
	require.Equal(t, true, mayTerminate)
	require.NoError(t, err)
}
