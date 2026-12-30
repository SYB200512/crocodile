package metrics

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestP6AlertRulesCoverAllRequiredAlerts(t *testing.T) {
	yaml := AlertRulesYAML()
	if yaml == "" {
		t.Fatal("alert rules is empty")
	}
	alerts := []string{
		"CrocodileUnknownRootStuck",
		"CrocodileUnknownNodeStuck",
		"CrocodileFenceActivationFailing",
		"CrocodileShardOwnershipFrequentLoss",
		"CrocodileResultSpoolBacklog",
		"CrocodileResultSpoolDeadLetters",
		"CrocodileWorkerLeaseExpiredBurst",
		"CrocodileRecoveryScanFailing",
		"CrocodileRecoveryQueueBacklog",
		"CrocodileMySQLPrimaryUnavailable",
	}
	for _, name := range alerts {
		if !strings.Contains(yaml, "alert: "+name) {
			t.Fatalf("alert rule %s missing", name)
		}
	}
}

func TestP6MetricsRegisteredAndLowCardinality(t *testing.T) {
	for _, name := range StatusSeries() {
		if strings.Contains(name, "root_execution_id") || strings.Contains(name, "node_execution_id") || strings.Contains(name, "task_id") {
			t.Fatalf("metric %s exposes high-cardinality identity", name)
		}
	}
	RootCreated.WithLabelValues("manual").Inc()
	DispatchSuccess.WithLabelValues("dispatch").Inc()
	RPCReconcile.WithLabelValues("success").Inc()
	RecoveryScanTotal.WithLabelValues("ok").Inc()
	MySQLPrimaryAvailable.Set(1)
	SpoolDeadLetters.Set(1)
	ExecutionPathDecision.WithLabelValues("new", "legacy_off").Inc()
	ExecutionIngressPaused.Inc()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather error = %v", err)
	}
	found := map[string]bool{}
	for _, mf := range mfs {
		found[mf.GetName()] = true
	}
	for _, required := range []string{
		"crocodile_root_created_total",
		"crocodile_task_dispatch_success_total",
		"crocodile_rpc_reconcile_total",
		"crocodile_worker_result_spool_dead_letters",
		"crocodile_recovery_scan_total",
		"crocodile_mysql_primary_available",
		"crocodile_execution_path_decision_total",
		"crocodile_execution_ingress_paused_total",
	} {
		if !found[required] {
			t.Fatalf("metric %s not gathered", required)
		}
	}
	if got := testutil.ToFloat64(SpoolDeadLetters); got != 1 {
		t.Fatalf("SpoolDeadLetters = %v", got)
	}
}
