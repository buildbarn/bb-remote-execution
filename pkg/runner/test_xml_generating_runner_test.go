package runner_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// fakeTestRunner writes the given stdout and stderr, like a test would.
type fakeTestRunner struct {
	buildDirectory string
	stdout, stderr string
	exitCode       int64
	err            error
	calls          int
}

func (r *fakeTestRunner) CheckReadiness(ctx context.Context, request *runner_pb.CheckReadinessRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (r *fakeTestRunner) Run(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
	r.calls++
	if err := os.WriteFile(filepath.Join(r.buildDirectory, request.StdoutPath), []byte(r.stdout), 0o666); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(r.buildDirectory, request.StderrPath), []byte(r.stderr), 0o666); err != nil {
		return nil, err
	}
	if r.err != nil {
		return nil, r.err
	}
	return &runner_pb.RunResponse{ExitCode: r.exitCode}, nil
}

// fakeClock returns the given start and end times.
type fakeClock struct {
	clock.Clock
	times []time.Time
}

func (c *fakeClock) Now() time.Time {
	t := c.times[0]
	c.times = c.times[1:]
	return t
}

const testLogsDirectory = "root/bazel-out/k8-fastbuild/testlogs/pkg/hello_test"

func newTestXMLGeneratingRunner(t *testing.T, base *fakeTestRunner, duration time.Duration) runner_pb.RunnerServer {
	buildDirectory, err := filesystem.NewLocalDirectory(path.LocalFormat.NewParser(base.buildDirectory))
	require.NoError(t, err)
	t.Cleanup(func() { buildDirectory.Close() })
	start := time.Unix(1000, 0)
	return runner.NewTestXMLGeneratingRunner(base, buildDirectory, &fakeClock{
		Clock: clock.SystemClock,
		times: []time.Time{start, start.Add(duration)},
	})
}

func newBuildDirectory(t *testing.T) string {
	buildDirectory := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(buildDirectory, testLogsDirectory), 0o777))
	return buildDirectory
}

func testRunRequest(environment map[string]string) *runner_pb.RunRequest {
	env := map[string]*runner_pb.StringTemplate{
		"TEST_BINARY":     runner.NewPlainStringTemplate("pkg/hello_test"),
		"XML_OUTPUT_FILE": runner.NewPlainStringTemplate("bazel-out/k8-fastbuild/testlogs/pkg/hello_test/test.xml"),
	}
	for name, value := range environment {
		env[name] = runner.NewPlainStringTemplate(value)
	}
	return &runner_pb.RunRequest{
		Arguments:            runner.NewPlainStringTemplates([]string{"external/bazel_tools/tools/test/test-setup.sh", "pkg/hello_test"}),
		EnvironmentVariables: env,
		StdoutPath:           "stdout",
		StderrPath:           "stderr",
		InputRootDirectory:   "root",
	}
}

func TestTestXMLGeneratingRunner(t *testing.T) {
	ctx := context.Background()
	xmlPath := func(buildDirectory string) string {
		return filepath.Join(buildDirectory, testLogsDirectory, "test.xml")
	}

	t.Run("NotATest", func(t *testing.T) {
		buildDirectory := newBuildDirectory(t)
		base := &fakeTestRunner{buildDirectory: buildDirectory, stdout: "hello\n"}
		request := testRunRequest(nil)
		delete(request.EnvironmentVariables, "TEST_BINARY")

		response, err := newTestXMLGeneratingRunner(t, base, time.Second).Run(ctx, request)
		require.NoError(t, err)
		require.Equal(t, int64(0), response.ExitCode)
		require.NoFileExists(t, xmlPath(buildDirectory))
	})

	t.Run("TemplatedXMLOutputFile", func(t *testing.T) {
		buildDirectory := newBuildDirectory(t)
		base := &fakeTestRunner{buildDirectory: buildDirectory, stdout: "hello\n"}
		request := testRunRequest(nil)
		request.EnvironmentVariables["XML_OUTPUT_FILE"].Parts = []*runner_pb.StringTemplate_Part{{
			Directive: &runner_pb.StringTemplate_Part_BuildDirectoryAbsolutePath{
				BuildDirectoryAbsolutePath: &emptypb.Empty{},
			},
		}}

		response, err := newTestXMLGeneratingRunner(t, base, time.Second).Run(ctx, request)
		require.NoError(t, err)
		require.Equal(t, int64(0), response.ExitCode)
		require.Equal(t, 1, base.calls)
		require.NoFileExists(t, xmlPath(buildDirectory))
	})

	t.Run("Passed", func(t *testing.T) {
		buildDirectory := newBuildDirectory(t)
		base := &fakeTestRunner{buildDirectory: buildDirectory, stdout: "\nPASS\n\n"}

		response, err := newTestXMLGeneratingRunner(t, base, 2500*time.Millisecond).Run(ctx, testRunRequest(nil))
		require.NoError(t, err)
		require.Equal(t, int64(0), response.ExitCode)
		xml, err := os.ReadFile(xmlPath(buildDirectory))
		require.NoError(t, err)
		require.Equal(t, `<?xml version="1.0" encoding="UTF-8"?>
<testsuites>
  <testsuite name="pkg/hello_test" tests="1" failures="0" errors="0">
    <testcase name="pkg/hello_test" classname="" status="run" duration="2" time="2"></testcase>
      <system-out>
Generated test.log (if the file is not UTF-8, then this may be unreadable):
<![CDATA[
PASS]]>
      </system-out>
    </testsuite>
</testsuites>
`, string(xml))
	})

	t.Run("FailedShardWithUnsafeLog", func(t *testing.T) {
		// stderr is appended to stdout without a separator, as in
		// Bazel's test.log. Bytes that generate-xml.sh replaces
		// become '?', and "]]>" must not close the CDATA section.
		buildDirectory := newBuildDirectory(t)
		base := &fakeTestRunner{
			buildDirectory: buildDirectory,
			stdout:         "caf\xc3\xa9\r\nbad \xff end ]]> \xf0\x9f\x98\x80",
			stderr:         " stderr\n\n\n",
			exitCode:       3,
		}
		request := testRunRequest(map[string]string{
			"TEST_BINARY":       "./pkg/hello_test",
			"TEST_SHARD_INDEX":  "1",
			"TEST_TOTAL_SHARDS": "4",
		})

		response, err := newTestXMLGeneratingRunner(t, base, 0).Run(ctx, request)
		require.NoError(t, err)
		require.Equal(t, int64(3), response.ExitCode)
		xml, err := os.ReadFile(xmlPath(buildDirectory))
		require.NoError(t, err)
		require.Equal(t, `<?xml version="1.0" encoding="UTF-8"?>
<testsuites>
  <testsuite name="pkg/hello_test_shard_2/4" tests="1" failures="0" errors="1">
    <testcase name="pkg/hello_test_shard_2/4" classname="" status="run" duration="0" time="0"><error message="exited with error code 3"></error></testcase>
      <system-out>
Generated test.log (if the file is not UTF-8, then this may be unreadable):
<![CDATA[caf`+"\xc3\xa9"+`?
bad ? end ]]>]]<![CDATA[> ???? stderr]]>
      </system-out>
    </testsuite>
</testsuites>
`, string(xml))
	})

	t.Run("TestWroteXML", func(t *testing.T) {
		buildDirectory := newBuildDirectory(t)
		require.NoError(t, os.WriteFile(xmlPath(buildDirectory), []byte("<testsuites/>"), 0o666))
		base := &fakeTestRunner{buildDirectory: buildDirectory, stdout: "PASS\n"}

		_, err := newTestXMLGeneratingRunner(t, base, time.Second).Run(ctx, testRunRequest(nil))
		require.NoError(t, err)
		xml, err := os.ReadFile(xmlPath(buildDirectory))
		require.NoError(t, err)
		require.Equal(t, "<testsuites/>", string(xml))
	})

	t.Run("RunFailure", func(t *testing.T) {
		// Timeouts and other runner errors are returned unchanged.
		// Bazel then handles test.xml itself.
		buildDirectory := newBuildDirectory(t)
		base := &fakeTestRunner{
			buildDirectory: buildDirectory,
			err:            status.Error(codes.DeadlineExceeded, "Timeout"),
		}

		_, err := newTestXMLGeneratingRunner(t, base, time.Second).Run(ctx, testRunRequest(nil))
		require.Equal(t, status.Error(codes.DeadlineExceeded, "Timeout"), err)
		require.NoFileExists(t, xmlPath(buildDirectory))
	})

	t.Run("SymlinkedDirectory", func(t *testing.T) {
		// A test may replace an output directory with a symbolic
		// link. The file must never be written through it.
		buildDirectory := newBuildDirectory(t)
		outside := t.TempDir()
		testLogs := filepath.Join(buildDirectory, testLogsDirectory)
		require.NoError(t, os.Remove(testLogs))
		require.NoError(t, os.Symlink(outside, testLogs))
		base := &fakeTestRunner{buildDirectory: buildDirectory, stdout: "PASS\n"}

		response, err := newTestXMLGeneratingRunner(t, base, time.Second).Run(ctx, testRunRequest(nil))
		require.NoError(t, err)
		require.Equal(t, int64(0), response.ExitCode)
		require.NoFileExists(t, filepath.Join(outside, "test.xml"))
	})

	t.Run("EscapingPath", func(t *testing.T) {
		buildDirectory := newBuildDirectory(t)
		base := &fakeTestRunner{buildDirectory: buildDirectory, stdout: "PASS\n"}
		request := testRunRequest(map[string]string{"XML_OUTPUT_FILE": "../test.xml"})

		_, err := newTestXMLGeneratingRunner(t, base, time.Second).Run(ctx, request)
		require.NoError(t, err)
		require.NoFileExists(t, filepath.Join(buildDirectory, "test.xml"))
	})
}
