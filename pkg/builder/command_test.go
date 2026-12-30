package builder_test

import (
	"strings"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestConvertCommandToShellScript(t *testing.T) {
	var b strings.Builder
	require.NoError(t, builder.ConvertCommandToShellScript(&remoteexecution.Command{
		Arguments: []string{"cc", "-o", "../obj/hello world.o", "hello world.c"},
		EnvironmentVariables: []*remoteexecution.Command_EnvironmentVariable{
			{Name: "LD_LIBRARY_PATH", Value: "/lib"},
			{Name: "PATH", Value: "/bin:/sbin:/usr/bin:/usr/sbin"},
			{Name: "FUNKY_CHARACTERS", Value: "~Hello$world*"},
		},
		OutputPaths:      []string{"../obj/hello world.o", "../obj/notcreated", "other/dir/bar"},
		WorkingDirectory: "src",
	}, &b))
	require.Equal(t, `#!/bin/sh
set -e
mkdir -p obj
mkdir -p src/other/dir
cd src
export LD_LIBRARY_PATH=/lib
export PATH=/bin:/sbin:/usr/bin:/usr/sbin
export FUNKY_CHARACTERS=\~Hello\$world\*
exec cc -o '../obj/hello world.o' 'hello world.c'
`, b.String())
}

func TestConvertCommandToShellScriptInvalidEnvironmentVariableName(t *testing.T) {
	for name, expectedMessage := range map[string]string{
		"":                 `Environment variable "" has an invalid name`,
		"9VAR":             `Environment variable "9VAR" has an invalid name`,
		"WITH SPACE":       `Environment variable "WITH SPACE" has an invalid name`,
		"A=1; echo hello;": `Environment variable "A=1; echo hello;" has an invalid name`,
		"A\necho hello\nB": `Environment variable "A\necho hello\nB" has an invalid name`,
	} {
		t.Run(name, func(t *testing.T) {
			var b strings.Builder
			testutil.RequireEqualStatus(
				t,
				status.Error(codes.InvalidArgument, expectedMessage),
				builder.ConvertCommandToShellScript(&remoteexecution.Command{
					Arguments: []string{"true"},
					EnvironmentVariables: []*remoteexecution.Command_EnvironmentVariable{
						{Name: "PATH", Value: "/bin"},
						{Name: name, Value: "value"},
					},
				}, &b),
			)
			require.NotContains(t, b.String(), "hello")
		})
	}
}
