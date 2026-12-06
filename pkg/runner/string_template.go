package runner

import (
	"strings"

	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewPlainStringTemplate creates a StringTemplate message that does not
// contain any directives, meaning that it expands to the provided
// string.
func NewPlainStringTemplate(value string) *runner_pb.StringTemplate {
	return &runner_pb.StringTemplate{Prefix: value}
}

// NewPlainStringTemplates converts a list of strings to StringTemplate
// messages that do not contain any directives.
func NewPlainStringTemplates(values []string) []*runner_pb.StringTemplate {
	templates := make([]*runner_pb.StringTemplate, 0, len(values))
	for _, value := range values {
		templates = append(templates, NewPlainStringTemplate(value))
	}
	return templates
}

// GetPlainString returns the value of a StringTemplate message if it
// does not contain any directives. This can be used by decorators of
// RunnerServer that need to inspect the values of environment
// variables, without knowing how directives are expanded.
func GetPlainString(template *runner_pb.StringTemplate) (string, bool) {
	if len(template.GetParts()) > 0 {
		return "", false
	}
	return template.GetPrefix(), true
}

// ExpandStringTemplate expands the directives contained in a
// StringTemplate message, returning the resulting string.
// buildDirectoryAbsolutePath contains the absolute path of the build
// directory in the pathname format that is native to the operating
// system.
func ExpandStringTemplate(template *runner_pb.StringTemplate, buildDirectoryAbsolutePath string) (string, error) {
	parts := template.GetParts()
	if len(parts) == 0 {
		return template.GetPrefix(), nil
	}

	var sb strings.Builder
	sb.WriteString(template.GetPrefix())
	for index, part := range parts {
		switch part.Directive.(type) {
		case *runner_pb.StringTemplate_Part_BuildDirectoryAbsolutePath:
			sb.WriteString(buildDirectoryAbsolutePath)
		default:
			return "", status.Errorf(codes.InvalidArgument, "Part at index %d does not contain a known directive", index)
		}
		sb.WriteString(part.GetSuffix())
	}
	return sb.String(), nil
}
