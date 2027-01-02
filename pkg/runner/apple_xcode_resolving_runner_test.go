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

func TestAppleXcodeResolvingRunner(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	baseRunner := mock.NewMockRunnerServer(ctrl)
	sdkRootResolver := mock.NewMockAppleXcodeSDKRootResolver(ctrl)
	xcodeRunner := runner.NewAppleXcodeResolvingRunner(
		baseRunner,
		map[string]string{
			"13.4.1.13F100": "/Applications/Xcode13.app/Contents/Developer",
			"14.2.0.14C18":  "/Applications/Xcode14.app/Contents/Developer",
		},
		sdkRootResolver.Call,
		/* skipIfDeveloperDir = */ false,
	)

	response := &runner_pb.RunResponse{
		ExitCode: 123,
	}

	t.Run("NoXcodeVersionSet", func(t *testing.T) {
		// This decorator should not have any effect if no Xcode
		// version is provided.
		request := &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"PATH": "/bin:/usr/bin:/usr/local/bin",
			}),
		}
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, request)).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, request)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("DeveloperDirAlreadySet", func(t *testing.T) {
		// If DEVELOPER_DIR is already set and there is no SDK to
		// resolve, this decorator should have no effect.
		request := &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"DEVELOPER_DIR":          "/some/path",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		}
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, request)).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, request)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("DeveloperDirAlreadySetWithSDKPlatform", func(t *testing.T) {
		// If DEVELOPER_DIR is already set, SDKROOT should still
		// be inferred, using the developer directory provided by
		// the action. XCODE_VERSION_OVERRIDE should be ignored.
		sdkRootResolver.EXPECT().Call(ctx, "/some/path", "iphonesimulator").
			Return("/some/path/Platforms/iPhoneSimulator.platform/Developer/SDKs/iPhoneSimulator16.2.sdk", nil)
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "iPhoneSimulator",
				"DEVELOPER_DIR":          "/some/path",
				"SDKROOT":                "/some/path/Platforms/iPhoneSimulator.platform/Developer/SDKs/iPhoneSimulator16.2.sdk",
				"XCODE_VERSION_OVERRIDE": "12.5.1.12E507",
			}),
		})).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "iPhoneSimulator",
				"DEVELOPER_DIR":          "/some/path",
				"XCODE_VERSION_OVERRIDE": "12.5.1.12E507",
			}),
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("SkipIfDeveloperDir", func(t *testing.T) {
		// If configured to do so, actions that already have
		// DEVELOPER_DIR set should be left unmodified.
		skippingXcodeRunner := runner.NewAppleXcodeResolvingRunner(
			baseRunner,
			map[string]string{},
			sdkRootResolver.Call,
			/* skipIfDeveloperDir = */ true,
		)
		request := &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM": "MacOSX",
				"DEVELOPER_DIR":      "/some/path",
			}),
		}
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, request)).Return(response, nil)

		observedResponse, err := skippingXcodeRunner.Run(ctx, request)
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("XcodeVersionWithDirective", func(t *testing.T) {
		// The Xcode version is used to look up an installation
		// of Xcode, meaning it cannot depend on the build
		// directory.
		_, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: map[string]*runner_pb.StringTemplate{
				"XCODE_VERSION_OVERRIDE": {
					Parts: []*runner_pb.StringTemplate_Part{
						newBuildDirectoryAbsolutePathPart("/Xcode.app/Contents/Developer"),
					},
				},
			},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Environment variable \"XCODE_VERSION_OVERRIDE\" must not contain directives"), err)
	})

	t.Run("InvalidXcodeVersion", func(t *testing.T) {
		// Execution requests that use an unknown version of
		// Xcode should be rejected.
		_, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"XCODE_VERSION_OVERRIDE": "12.5.1.12E507",
			}),
		})
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Attempted to use Xcode installation with version \"12.5.1.12E507\", while only [13.4.1.13F100 14.2.0.14C18] are supported"), err)
	})

	t.Run("OnlyDeveloperDir", func(t *testing.T) {
		// If only XCODE_VERSION_OVERRIDE is set without
		// providing APPLE_SDK_PLATFORM, we can only set
		// DEVELOPER_DIR. SDKROOT cannot be set.
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"DEVELOPER_DIR":          "/Applications/Xcode13.app/Contents/Developer",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("SDKRootAlreadySet", func(t *testing.T) {
		// If SDKROOT is set, we should not overwrite it.
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"DEVELOPER_DIR":          "/Applications/Xcode13.app/Contents/Developer",
				"SDKROOT":                "/some/path",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"SDKROOT":                "/some/path",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("UnknownSDK", func(t *testing.T) {
		// Errors resolving the root of the SDK should be propagated.
		sdkRootResolver.EXPECT().Call(ctx, "/Applications/Xcode13.app/Contents/Developer", "macosx").
			Return("", status.Error(codes.FailedPrecondition, "SDK not found"))

		_, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Cannot resolve root for SDK \"macosx\" in Xcode developer directory \"/Applications/Xcode13.app/Contents/Developer\": SDK not found"), err)
	})

	t.Run("BothDeveloperDirAndSDKRoot", func(t *testing.T) {
		// Example invocation where both DEVELOPER_DIR and
		// SDKROOT end up getting set.
		sdkRootResolver.EXPECT().Call(ctx, "/Applications/Xcode13.app/Contents/Developer", "macosx").
			Return("/Applications/Xcode13.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX13.1.sdk", nil)
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"DEVELOPER_DIR":          "/Applications/Xcode13.app/Contents/Developer",
				"SDKROOT":                "/Applications/Xcode13.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX13.1.sdk",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"XCODE_VERSION_OVERRIDE": "13.4.1.13F100",
			}),
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})

	t.Run("XcodeVersionOverrideIsDeveloperDir", func(t *testing.T) {
		// Bazel 8.3 and later also allow XCODE_VERSION_OVERRIDE
		// to be set to a DEVELOPER_DIR path. This can be used
		// to force the use of a specific copy of Xcode.
		sdkRootResolver.EXPECT().Call(ctx, "/Applications/Xcode12.app/Contents/Developer", "macosx").
			Return("/Applications/Xcode12.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX12.0.sdk", nil)
		baseRunner.EXPECT().Run(ctx, testutil.EqProto(t, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"DEVELOPER_DIR":          "/Applications/Xcode12.app/Contents/Developer",
				"SDKROOT":                "/Applications/Xcode12.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX12.0.sdk",
				"XCODE_VERSION_OVERRIDE": "/Applications/Xcode12.app/Contents/Developer",
			}),
		})).Return(response, nil)

		observedResponse, err := xcodeRunner.Run(ctx, &runner_pb.RunRequest{
			Arguments: runner.NewPlainStringTemplates([]string{"cc", "-o", "hello.o", "hello.c"}),
			EnvironmentVariables: newPlainEnvironment(map[string]string{
				"APPLE_SDK_PLATFORM":     "MacOSX",
				"XCODE_VERSION_OVERRIDE": "/Applications/Xcode12.app/Contents/Developer",
			}),
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, response, observedResponse)
	})
}
