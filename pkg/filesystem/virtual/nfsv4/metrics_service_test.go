package nfsv4_test

import (
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/nfsv4"
	nfsv4_xdr "github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// getCompoundOperations returns the number of times operations have been
// processed, keyed by operation name and status.
func getCompoundOperations(t *testing.T) map[[2]string]float64 {
	metricFamilies, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	counts := map[[2]string]float64{}
	for _, metricFamily := range metricFamilies {
		if metricFamily.GetName() == "buildbarn_nfsv4_program_compound_operations_total" {
			for _, metric := range metricFamily.GetMetric() {
				var key [2]string
				for _, label := range metric.GetLabel() {
					switch label.GetName() {
					case "operation":
						key[0] = label.GetValue()
					case "status":
						key[1] = label.GetValue()
					}
				}
				counts[key] = metric.GetCounter().GetValue()
			}
		}
	}
	return counts
}

func TestMetricsService(t *testing.T) {
	program := staticProgram{
		response: encodeCompoundResponse(nfsv4_xdr.NFS4ERR_NOENT, "hello", func(results nfsv4_xdr.NfsResop4ArrayWriter) {
			results.Add().OP_PUTROOTFH(nfsv4_xdr.Putrootfh4res{Status: nfsv4_xdr.NFS4_OK})
			results.Add().OP_SAVEFH(nfsv4_xdr.Savefh4res{Status: nfsv4_xdr.NFS4_OK})
			results.Add().OP_SAVEFH(nfsv4_xdr.Savefh4res{Status: nfsv4_xdr.NFS4_OK})
			results.Add().OP_LOOKUP(nfsv4_xdr.Lookup4res{Status: nfsv4_xdr.NFS4ERR_NOENT})
		}),
	}
	service := nfsv4.NewMetricsService(program.newService(t))

	// All operations except the last one should be counted as having
	// succeeded. The response itself should be left unaltered.
	before := getCompoundOperations(t)
	require.Equal(t, program.response, callCompound(t, service, encodeCompoundRequest("hello", 0, nil)))
	delta := map[[2]string]float64{}
	for key, count := range getCompoundOperations(t) {
		if count != before[key] {
			delta[key] = count - before[key]
		}
	}
	require.Equal(t, map[[2]string]float64{
		{"OP_PUTROOTFH", "NFS4_OK"}:    1,
		{"OP_SAVEFH", "NFS4_OK"}:       2,
		{"OP_LOOKUP", "NFS4ERR_NOENT"}: 1,
	}, delta)
}
