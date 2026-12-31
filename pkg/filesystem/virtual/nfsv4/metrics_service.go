package nfsv4

import (
	"context"
	"sync"

	"github.com/buildbarn/go-xdr/pkg/protocols/nfsv4"
	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
	"github.com/buildbarn/go-xdr/pkg/wire"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	programPrometheusMetrics sync.Once

	programCompoundOperations = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "nfsv4",
			Name:      "program_compound_operations_total",
			Help:      "Number of operations provided as part of calls to NFSv4 COMPOUND.",
		},
		[]string{"operation", "status"},
	)
	programCompoundOperationsOK map[nfsv4.NfsOpnum4]prometheus.Counter
)

// NewMetricsService creates a decorator for an RPC service providing the
// NFSv4 program that exposes Prometheus metrics for all compound
// operations called.
//
// Right now it only provides counters for the number of operations
// called. Timing of operation is not exposed, as it can only be
// computed at the procedure level, which isn't meaningful in practice.
func NewMetricsService(base rpcserver.Service) rpcserver.Service {
	programPrometheusMetrics.Do(func() {
		prometheus.MustRegister(programCompoundOperations)

		// Already create counters for all of the operations
		// where status is NFS4_OK. This allows us to skip calls
		// to WithLabelValues() in the common case.
		programCompoundOperationsOK = map[nfsv4.NfsOpnum4]prometheus.Counter{}
		for code, name := range nfsv4.NfsOpnum4_name {
			programCompoundOperationsOK[code] = programCompoundOperations.WithLabelValues(name, nfsv4.Nfsstat4_name[nfsv4.NFS4_OK])
		}
	})

	return func(ctx context.Context, vers, proc uint32, parameters []byte, replyData *wire.Encoder) error {
		start := replyData.Len()
		if err := base(ctx, vers, proc, parameters, replyData); err != nil {
			return err
		}
		if vers == nfs4Version && proc == nfs4ProcedureCompound {
			countCompoundOperations(replyData.Bytes()[start:])
		}
		return nil
	}
}

// countCompoundOperations increments counters for all operations that
// are part of an encoded response of a COMPOUND procedure.
func countCompoundOperations(replyData []byte) {
	d := wire.NewDecoder(replyData)
	if rpcv2.DecodeAcceptedReplyData(&d).GetStat() != rpcv2.SUCCESS {
		return
	}
	compoundRes := nfsv4.DecodeCompound4res(&d)
	if d.Err() != nil {
		return
	}

	resarray := compoundRes.Resarray
	for res, ok := resarray.Next(); ok; res, ok = resarray.Next() {
		operation := res.GetResop()
		status := nfsv4.NFS4_OK
		if resarray.Len() == 0 {
			// Only the last operation may fail.
			status = compoundRes.Status
		}
		if status == nfsv4.NFS4_OK {
			if counter, ok := programCompoundOperationsOK[operation]; ok {
				// Fast path: a known operation has succeeded.
				counter.Inc()
				continue
			}
		}

		// Slow path: either the operation is not known, or it failed.
		operationStr, ok := nfsv4.NfsOpnum4_name[operation]
		if !ok {
			operationStr = "UNKNOWN"
		}
		statusStr, ok := nfsv4.Nfsstat4_name[status]
		if !ok {
			statusStr = "UNKNOWN"
		}
		programCompoundOperations.WithLabelValues(operationStr, statusStr).Inc()
	}
}
