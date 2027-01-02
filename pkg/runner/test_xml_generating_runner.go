package runner

import (
	"bufio"
	"context"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type testXMLGeneratingRunner struct {
	base           runner_pb.RunnerServer
	buildDirectory filesystem.Directory
	clock          clock.Clock
}

// NewTestXMLGeneratingRunner creates a decorator for RunnerServer that
// writes test.xml for Bazel test actions that did not create one.
//
// When a test does not write the file named by XML_OUTPUT_FILE, Bazel
// schedules a second "TestRunner" action that runs
// tools/test/generate-xml.sh on the test log. Under remote execution
// that doubles the number of actions per test. This decorator performs
// the same conversion in the action that ran the test, so that
// test.xml is part of the test's ActionResult and Bazel skips the
// follow-up action.
//
// The output matches generate-xml.sh byte for byte, apart from the
// duration, which is measured around the command here instead of by
// the client. Failures to generate the file are logged and ignored,
// leaving Bazel's own fallback in place.
func NewTestXMLGeneratingRunner(base runner_pb.RunnerServer, buildDirectory filesystem.Directory, clock clock.Clock) runner_pb.RunnerServer {
	return &testXMLGeneratingRunner{
		base:           base,
		buildDirectory: buildDirectory,
		clock:          clock,
	}
}

func (r *testXMLGeneratingRunner) CheckReadiness(ctx context.Context, request *runner_pb.CheckReadinessRequest) (*emptypb.Empty, error) {
	return r.base.CheckReadiness(ctx, request)
}

func (r *testXMLGeneratingRunner) Run(ctx context.Context, request *runner_pb.RunRequest) (*runner_pb.RunResponse, error) {
	// Bazel sets both variables on every test action, and the
	// generator needs TEST_BINARY to name the test case.
	environment := request.EnvironmentVariables
	xmlOutputFile, xmlOutputFileIsPlain := GetPlainString(environment["XML_OUTPUT_FILE"])
	testBinary, testBinaryIsPlain := GetPlainString(environment["TEST_BINARY"])
	if !xmlOutputFileIsPlain || !testBinaryIsPlain || xmlOutputFile == "" || testBinary == "" {
		return r.base.Run(ctx, request)
	}

	start := r.clock.Now()
	response, err := r.base.Run(ctx, request)
	if err != nil {
		return nil, err
	}
	duration := r.clock.Now().Sub(start)
	if err := r.generate(request, xmlOutputFile, testBinary, response.ExitCode, duration); err != nil {
		log.Printf("Not generating %#v: %s", xmlOutputFile, err)
	}
	return response, nil
}

// getRelativeComponents splits a relative path that Bazel provides,
// such as the working directory or XML_OUTPUT_FILE. Only plain
// components are accepted, so that the file is always created inside
// the input root.
func getRelativeComponents(p string) ([]path.Component, error) {
	if p == "" {
		return nil, nil
	}
	var components []path.Component
	for _, name := range strings.Split(p, "/") {
		component, ok := path.NewComponent(name)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "Path %#v contains an invalid component", p)
		}
		components = append(components, component)
	}
	return components, nil
}

// openBuildDirectoryFile resolves a path relative to the build
// directory, such as the stdout and stderr paths, without following
// symbolic links.
func (r *testXMLGeneratingRunner) openBuildDirectoryFile(p string) (filesystem.FileReader, error) {
	resolver := buildDirectoryPathResolver{
		stack: util.NewNonEmptyStack(filesystem.NopDirectoryCloser(r.buildDirectory)),
	}
	defer resolver.closeAll()
	if err := path.Resolve(path.UNIXFormat.NewParser(p), path.NewRelativeScopeWalker(&resolver)); err != nil {
		return nil, err
	}
	if resolver.TerminalName == nil {
		return nil, status.Error(codes.InvalidArgument, "Path resolves to a directory")
	}
	return resolver.stack.Peek().OpenRead(*resolver.TerminalName)
}

func (r *testXMLGeneratingRunner) generate(request *runner_pb.RunRequest, xmlOutputFile, testBinary string, exitCode int64, duration time.Duration) error {
	testName := strings.TrimPrefix(testBinary, "./")
	testName = strings.TrimPrefix(testName, "../")
	if totalShardsTemplate, ok := request.EnvironmentVariables["TEST_TOTAL_SHARDS"]; ok {
		totalShards, ok := GetPlainString(totalShardsTemplate)
		if !ok {
			return status.Error(codes.InvalidArgument, "TEST_TOTAL_SHARDS must be a plain string")
		}
		total, err := strconv.ParseInt(totalShards, 10, 64)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "Invalid TEST_TOTAL_SHARDS %#v", totalShards)
		}
		if total != 0 {
			shardIndex, plain := GetPlainString(request.EnvironmentVariables["TEST_SHARD_INDEX"])
			index, err := strconv.ParseInt(shardIndex, 10, 64)
			if !plain || err != nil {
				return status.Error(codes.InvalidArgument, "Invalid TEST_SHARD_INDEX")
			}
			testName += "_shard_" + strconv.FormatInt(index+1, 10) + "/" + totalShards
		}
	}

	// Locate the directory that will contain test.xml. Bazel creates
	// the parent directories of all outputs before execution.
	workingDirectory, err := getRelativeComponents(request.WorkingDirectory)
	if err != nil {
		return err
	}
	xmlPath, err := getRelativeComponents(xmlOutputFile)
	if err != nil {
		return err
	}
	if len(xmlPath) == 0 {
		return status.Error(codes.InvalidArgument, "Empty XML_OUTPUT_FILE")
	}
	inputRoot, err := getRelativeComponents(request.InputRootDirectory)
	if err != nil {
		return err
	}
	directories := append(append(inputRoot, workingDirectory...), xmlPath[:len(xmlPath)-1]...)
	xmlName := xmlPath[len(xmlPath)-1]

	stack := util.NewNonEmptyStack(filesystem.NopDirectoryCloser(r.buildDirectory))
	defer func() {
		for {
			d, ok := stack.PopSingle()
			if !ok {
				break
			}
			d.Close()
		}
	}()
	for _, component := range directories {
		child, err := stack.Peek().EnterDirectory(component)
		if err != nil {
			return util.StatusWrapf(err, "Failed to enter directory %#v", component.String())
		}
		stack.Push(child)
	}
	xmlDirectory := stack.Peek()

	// Leave test.xml files written by the test itself untouched.
	if _, err := xmlDirectory.Lstat(xmlName); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}

	stdout, err := r.openBuildDirectoryFile(request.StdoutPath)
	if err != nil {
		return util.StatusWrap(err, "Failed to open stdout")
	}
	defer stdout.Close()
	stderr, err := r.openBuildDirectoryFile(request.StderrPath)
	if err != nil {
		return util.StatusWrap(err, "Failed to open stderr")
	}
	defer stderr.Close()

	f, err := xmlDirectory.OpenAppend(xmlName, filesystem.CreateExcl(0o666))
	if err != nil {
		return err
	}
	// Bazel's test.log is stdout followed by stderr.
	testLog := io.MultiReader(&sequentialReader{r: stdout}, &sequentialReader{r: stderr})
	w := bufio.NewWriter(f)
	err = writeTestXML(w, testLog, testName, exitCode, int64(duration/time.Second))
	if err == nil {
		err = w.Flush()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		xmlDirectory.Remove(xmlName)
		return err
	}
	return nil
}

// sequentialReader adapts a filesystem.FileReader to io.Reader.
type sequentialReader struct {
	r      filesystem.FileReader
	offset int64
}

func (sr *sequentialReader) Read(p []byte) (int, error) {
	n, err := sr.r.ReadAt(p, sr.offset)
	sr.offset += int64(n)
	if n > 0 && err == io.EOF {
		err = nil
	}
	return n, err
}

// writeTestXML writes the same document as Bazel's
// tools/test/generate-xml.sh.
func writeTestXML(w *bufio.Writer, testLog io.Reader, testName string, exitCode, durationSeconds int64) error {
	errors := "0"
	errorMessage := ""
	if exitCode != 0 {
		errors = "1"
		errorMessage = "<error message=\"exited with error code " + strconv.FormatInt(exitCode, 10) + "\"></error>"
	}
	durationStr := strconv.FormatInt(durationSeconds, 10)
	w.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" +
		"<testsuites>\n" +
		"  <testsuite name=\"" + testName + "\" tests=\"1\" failures=\"0\" errors=\"" + errors + "\">\n" +
		"    <testcase name=\"" + testName + "\" classname=\"\" status=\"run\" duration=\"" + durationStr + "\" time=\"" + durationStr + "\">" + errorMessage + "</testcase>\n" +
		"      <system-out>\n" +
		"Generated test.log (if the file is not UTF-8, then this may be unreadable):\n" +
		"<![CDATA[")
	if err := encodeTestLog(w, bufio.NewReader(testLog)); err != nil {
		return err
	}
	_, err := w.WriteString("]]>\n" +
		"      </system-out>\n" +
		"    </testsuite>\n" +
		"</testsuites>\n")
	return err
}

// encodeTestLog applies the encode_stream and awk steps of
// generate-xml.sh. Every byte that does not start one of the script's
// permitted sequences becomes '?', "]]>" is split across CDATA
// sections, and trailing empty lines are dropped.
func encodeTestLog(w *bufio.Writer, r *bufio.Reader) error {
	pendingNewlines := 0
	for {
		line, readErr := r.ReadBytes('\n')
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		if len(line) == 0 && readErr == io.EOF {
			return nil
		}
		line = []byte(strings.TrimSuffix(string(line), "\n"))
		if len(line) == 0 {
			pendingNewlines++
		} else {
			for ; pendingNewlines > 0; pendingNewlines-- {
				w.WriteByte('\n')
			}
			encoded := strings.ReplaceAll(string(replaceIllegalBytes(line)), "]]>", "]]>]]<![CDATA[>")
			if _, err := w.WriteString(encoded); err != nil {
				return err
			}
			pendingNewlines = 1
		}
		if readErr == io.EOF {
			return nil
		}
	}
}

func inRange(b, low, high byte) bool {
	return b >= low && b <= high
}

// legalSequenceLength returns the length of the sequence at the start
// of b that generate-xml.sh keeps, or 0 if the first byte is replaced.
// These are the script's own ranges, including its quirks: CR is
// replaced, and four-byte sequences are only kept with a 0xf0 0x80-0x8f
// prefix.
func legalSequenceLength(b []byte) int {
	continuation := func(i int, low, high byte) bool {
		return i < len(b) && inRange(b[i], low, high)
	}
	switch c := b[0]; {
	case c == 0x09 || inRange(c, 0x20, 0x7f):
		return 1
	case inRange(c, 0xc0, 0xdf):
		if continuation(1, 0x80, 0xbf) {
			return 2
		}
	case inRange(c, 0xe0, 0xec) || inRange(c, 0xee, 0xef):
		if continuation(1, 0x80, 0xbf) && continuation(2, 0x80, 0xbf) {
			return 3
		}
	case c == 0xed:
		if continuation(1, 0x80, 0x9f) && continuation(2, 0x80, 0xbf) {
			return 3
		}
	case c == 0xf0:
		if continuation(1, 0x80, 0x8f) && continuation(2, 0x80, 0xbf) && continuation(3, 0x80, 0xbf) {
			return 4
		}
	}
	return 0
}

func replaceIllegalBytes(line []byte) []byte {
	out := make([]byte, 0, len(line))
	for i := 0; i < len(line); {
		if n := legalSequenceLength(line[i:]); n > 0 {
			out = append(out, line[i:i+n]...)
			i += n
		} else {
			out = append(out, '?')
			i++
		}
	}
	return out
}
