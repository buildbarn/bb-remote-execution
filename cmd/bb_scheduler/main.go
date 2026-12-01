package main

import (
	"context"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	re_blobstore "github.com/buildbarn/bb-remote-execution/pkg/blobstore"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/buildqueuestate"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/routing"
	auth_configuration "github.com/buildbarn/bb-storage/pkg/auth/configuration"
	blobstore_configuration "github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/global"
	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	http_server "github.com/buildbarn/bb-storage/pkg/http/server"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/proto/iscc"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"
	"github.com/gorilla/mux"

	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func main() {
	program.RunMain(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		if len(os.Args) != 2 {
			return status.Error(codes.InvalidArgument, "Usage: bb_scheduler bb_scheduler.jsonnet")
		}
		var configuration bb_scheduler.ApplicationConfiguration
		if err := util.UnmarshalConfigurationFromFile(os.Args[1], &configuration); err != nil {
			return util.StatusWrapf(err, "Failed to read configuration from %s", os.Args[1])
		}
		lifecycleState, grpcClientFactory, err := global.ApplyConfiguration(configuration.Global, dependenciesGroup)
		if err != nil {
			return util.StatusWrap(err, "Failed to apply global configuration options")
		}

		portalURL, err := url.Parse(configuration.DeprecatedPortalUrl)
		if err != nil {
			return util.StatusWrap(err, "Failed to parse portal URL")
		}

		// Storage access. The scheduler requires access to the Action
		// and Command messages stored in the CAS to obtain platform
		// properties.
		casInfo, err := blobstore_configuration.NewCASFromConfiguration(
			dependenciesGroup,
			configuration.ContentAddressableStorage,
			grpcClientFactory,
			int(configuration.MaximumMessageSizeBytes),
		)
		if err != nil {
			return util.StatusWrap(err, "Failed to create Content Adddressable Storage")
		}

		// Optional: Initial Size Class Cache (ISCC) access. This data
		// store is only used if one or more parts of the ActionRouter
		// are configured to use feedback driven initial size class
		// analysis.
		var previousExecutionStatsStore initialsizeclass.PreviousExecutionStatsStore
		if isccConfiguration := configuration.InitialSizeClassCache; isccConfiguration != nil {
			info, err := blobstore_configuration.NewBlobAccessFromConfiguration(
				dependenciesGroup,
				isccConfiguration,
				blobstore_configuration.NewISCCBlobAccessCreator(
					grpcClientFactory,
					int(configuration.MaximumMessageSizeBytes),
				),
			)
			if err != nil {
				return util.StatusWrap(err, "Failed to create Initial Size Class Cache")
			}
			previousExecutionStatsStore = re_blobstore.NewBlobAccessMutableProtoStore[iscc.PreviousExecutionStats](
				info.BlobAccess,
			)
		}

		// Create an action router that is responsible for analyzing
		// incoming execution requests and determining how they are
		// scheduled.
		actionRouter, err := routing.NewActionRouterFromConfiguration(configuration.ActionRouter, previousExecutionStatsStore, grpcClientFactory, dependenciesGroup)
		if err != nil {
			return util.StatusWrap(err, "Failed to create action router")
		}

		authorizerFactory := auth_configuration.DefaultAuthorizerFactory
		executeAuthorizer, err := authorizerFactory.NewAuthorizerFromConfiguration(configuration.ExecuteAuthorizer, dependenciesGroup, grpcClientFactory)
		if err != nil {
			return util.StatusWrap(err, "Failed to create execute authorizer")
		}
		modifyDrainsAuthorizer, err := authorizerFactory.NewAuthorizerFromConfiguration(configuration.ModifyDrainsAuthorizer, dependenciesGroup, grpcClientFactory)
		if err != nil {
			return util.StatusWrap(err, "Failed to create modify drains authorizer")
		}
		killOperationsAuthorizer, err := authorizerFactory.NewAuthorizerFromConfiguration(configuration.KillOperationsAuthorizer, dependenciesGroup, grpcClientFactory)
		if err != nil {
			return util.StatusWrap(err, "Failed to create kill operaitons authorizer")
		}
		synchronizeAuthorizer, err := authorizerFactory.NewAuthorizerFromConfiguration(configuration.SynchronizeAuthorizer, dependenciesGroup, grpcClientFactory)
		if err != nil {
			return util.StatusWrap(err, "Failed to create synchronize authorizer")
		}

		platformQueueWithNoWorkersTimeout := configuration.PlatformQueueWithNoWorkersTimeout
		if err := platformQueueWithNoWorkersTimeout.CheckValid(); err != nil {
			return util.StatusWrap(err, "Invalid platform queue with no workers timeout")
		}
		liveOutputStreamMaximumSizeBytes := 0
		if liveOutputStreams := configuration.LiveOutputStreams; liveOutputStreams != nil {
			if liveOutputStreams.MaximumSizeBytes <= 0 {
				return status.Error(codes.InvalidArgument, "Maximum size of live output streams must be positive")
			}
			liveOutputStreamMaximumSizeBytes = int(liveOutputStreams.MaximumSizeBytes)
		}

		// Create in-memory build queue.
		// TODO: Make timeouts configurable.
		generator := random.NewFastSingleThreadedGenerator()
		buildQueue := scheduler.NewInMemoryBuildQueue(
			re_cas.NewExistencePreconditionReader(cas.NewMessageReader[remoteexecution.Action](
				casInfo.ReadInfo,
				int(configuration.MaximumMessageSizeBytes),
			)),
			clock.SystemClock,
			uuid.NewRandom,
			&scheduler.InMemoryBuildQueueConfiguration{
				ExecutionUpdateInterval:           time.Minute,
				OperationWithNoWaitersTimeout:     time.Minute,
				PlatformQueueWithNoWorkersTimeout: platformQueueWithNoWorkersTimeout.AsDuration(),
				BusyWorkerSynchronizationInterval: 10 * time.Second,
				GetIdleWorkerSynchronizationInterval: func() time.Duration {
					// Let synchronization calls block somewhere
					// between 0 and 2 minutes. Add jitter to
					// prevent recurring traffic spikes.
					return random.Duration(generator, 2*time.Minute)
				},
				WorkerTaskRetryCount:                9,
				WorkerWithNoSynchronizationsTimeout: time.Minute,
				LiveOutputStreamMaximumSizeBytes:    liveOutputStreamMaximumSizeBytes,
			},
			actionRouter,
			executeAuthorizer,
			modifyDrainsAuthorizer,
			killOperationsAuthorizer,
			synchronizeAuthorizer,
		)

		// Force periodic cleanups of stale workers. This also
		// happens automatically when RPCs occur, but that's not
		// sufficient to ensure Prometheus metrics are updated
		// if the final workers disappear.
		//
		// TODO: Maybe it's better to let InMemoryBuildQueue
		// implement prometheus.Collector? Then cleanups can run
		// whenever the scheduler is scraped.
		dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			t := time.NewTicker(time.Minute)
			for {
				select {
				case <-t.C:
					buildQueue.ForceCleanup()
				case <-ctx.Done():
					t.Stop()
					return nil
				}
			}
		})

		// Create predeclared platform queues.
		for _, platformQueue := range configuration.PredeclaredPlatformQueues {
			instanceName, err := digest.NewInstanceName(platformQueue.InstanceNamePrefix)
			if err != nil {
				return util.StatusWrapf(err, "Invalid instance name prefix %#v", platformQueue.InstanceNamePrefix)
			}
			workerInvocationStickinessLimits := make([]time.Duration, 0, len(platformQueue.WorkerInvocationStickinessLimits))
			for i, d := range platformQueue.WorkerInvocationStickinessLimits {
				if err := d.CheckValid(); err != nil {
					return util.StatusWrapf(err, "Invalid worker invocation stickiness limit at index %d: %s", i)
				}
				workerInvocationStickinessLimits = append(workerInvocationStickinessLimits, d.AsDuration())
			}

			if err := buildQueue.RegisterPredeclaredPlatformQueue(
				instanceName,
				platformQueue.Platform,
				workerInvocationStickinessLimits,
				int(platformQueue.MaximumQueuedBackgroundLearningOperations),
				platformQueue.BackgroundLearningOperationPriority,
				platformQueue.SizeClasses,
			); err != nil {
				return util.StatusWrap(err, "Failed to register predeclared platform queue")
			}
		}

		// Spawn gRPC servers for client and worker traffic.
		if err := bb_grpc.NewServersFromConfigurationAndServe(
			configuration.ClientGrpcServers,
			func(s grpc.ServiceRegistrar) {
				remoteexecution.RegisterCapabilitiesServer(
					s,
					capabilities.NewServer(buildQueue),
				)
				remoteexecution.RegisterExecutionServer(s, buildQueue)
				bytestream.RegisterByteStreamServer(s, scheduler.NewLiveOutputByteStreamServer(buildQueue))
			},
			siblingsGroup,
			grpcClientFactory,
		); err != nil {
			return util.StatusWrap(err, "Client gRPC server failure")
		}
		if err := bb_grpc.NewServersFromConfigurationAndServe(
			configuration.WorkerGrpcServers,
			func(s grpc.ServiceRegistrar) {
				remoteworker.RegisterOperationQueueServer(s, buildQueue)
			},
			siblingsGroup,
			grpcClientFactory,
		); err != nil {
			return util.StatusWrap(err, "Worker gRPC server failure")
		}
		if err := bb_grpc.NewServersFromConfigurationAndServe(
			configuration.BuildQueueStateGrpcServers,
			func(s grpc.ServiceRegistrar) {
				buildqueuestate.RegisterBuildQueueStateServer(s, buildQueue)
			},
			siblingsGroup,
			grpcClientFactory,
		); err != nil {
			return util.StatusWrap(err, "Build queue state gRPC server failure")
		}

		// Web server for metrics and profiling.
		router := mux.NewRouter()
		routePrefix := path.Join("/", configuration.DeprecatedAdminRoutePrefix)
		if !strings.HasSuffix(routePrefix, "/") {
			routePrefix += "/"
		}
		subrouter := router.PathPrefix(routePrefix).Subrouter()
		newBuildQueueStateService(buildQueue, clock.SystemClock, portalURL, subrouter)
		http_server.NewServersFromConfigurationAndServe(
			configuration.DeprecatedAdminHttpServers,
			http_server.NewMetricsHandler(router, "SchedulerUI"),
			siblingsGroup,
			grpcClientFactory,
		)

		lifecycleState.MarkReadyAndWait(siblingsGroup)
		return nil
	})
}
