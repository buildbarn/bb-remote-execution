package runner_test

import (
	"testing"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// newPlainEnvironment converts a map of environment variables to
// StringTemplate messages that don't contain any directives.
func newPlainEnvironment(environment map[string]string) map[string]*runner_pb.StringTemplate {
	templates := make(map[string]*runner_pb.StringTemplate, len(environment))
	for name, value := range environment {
		templates[name] = runner.NewPlainStringTemplate(value)
	}
	return templates
}

func newBuildDirectoryAbsolutePathPart(suffix string) *runner_pb.StringTemplate_Part {
	return &runner_pb.StringTemplate_Part{
		Directive: &runner_pb.StringTemplate_Part_BuildDirectoryAbsolutePath{
			BuildDirectoryAbsolutePath: &emptypb.Empty{},
		},
		Suffix: suffix,
	}
}

func TestGetPlainString(t *testing.T) {
	t.Run("Plain", func(t *testing.T) {
		value, ok := runner.GetPlainString(runner.NewPlainStringTemplate("hello"))
		require.True(t, ok)
		require.Equal(t, "hello", value)
	})

	t.Run("Directive", func(t *testing.T) {
		_, ok := runner.GetPlainString(&runner_pb.StringTemplate{
			Parts: []*runner_pb.StringTemplate_Part{
				newBuildDirectoryAbsolutePathPart("/bin"),
			},
		})
		require.False(t, ok)
	})
}

func TestExpandStringTemplate(t *testing.T) {
	buildDirectoryAbsolutePath := "/worker/build"

	t.Run("Empty", func(t *testing.T) {
		expanded, err := runner.ExpandStringTemplate(&runner_pb.StringTemplate{}, buildDirectoryAbsolutePath)
		require.NoError(t, err)
		require.Empty(t, expanded)
	})

	t.Run("Plain", func(t *testing.T) {
		expanded, err := runner.ExpandStringTemplate(runner.NewPlainStringTemplate("hello"), buildDirectoryAbsolutePath)
		require.NoError(t, err)
		require.Equal(t, "hello", expanded)
	})

	t.Run("BuildDirectoryAbsolutePath", func(t *testing.T) {
		expanded, err := runner.ExpandStringTemplate(&runner_pb.StringTemplate{
			Prefix: "PATH=",
			Parts: []*runner_pb.StringTemplate_Part{
				newBuildDirectoryAbsolutePathPart("/123/root/bin:"),
				newBuildDirectoryAbsolutePathPart("/123/root"),
			},
		}, buildDirectoryAbsolutePath)
		require.NoError(t, err)
		require.Equal(t, "PATH=/worker/build/123/root/bin:/worker/build/123/root", expanded)
	})

	t.Run("MissingDirective", func(t *testing.T) {
		_, err := runner.ExpandStringTemplate(&runner_pb.StringTemplate{
			Parts: []*runner_pb.StringTemplate_Part{
				newBuildDirectoryAbsolutePathPart("a"),
				{Suffix: "b"},
			},
		}, buildDirectoryAbsolutePath)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Part at index 1 does not contain a known directive"), err)
	})
}
