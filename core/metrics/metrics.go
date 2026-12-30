package metrics

import (
	"embed"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

//go:embed alerts.yml
var alertFiles embed.FS

// AlertRulesYAML 返回 P6 执行系统告警规则（Prometheus rule_files 格式）。
func AlertRulesYAML() string {
	b, err := alertFiles.ReadFile("alerts.yml")
	if err != nil {
		return ""
	}
	return string(b)
}

var (
	RootCreated = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_root_created_total",
		Help: "Total Root executions created.",
	}, []string{"trigger"})
	RootStatusCount = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "crocodile_root_status_count",
		Help: "Current number of Root executions by status (from ledger scan).",
	}, []string{"status"})
	NodeStatusCount = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "crocodile_node_status_count",
		Help: "Current number of Node executions by status (from ledger scan).",
	}, []string{"status"})
	UnknownRoots = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_unknown_roots",
		Help: "Current number of Root executions in Unknown status.",
	})
	UnknownNodes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_unknown_nodes",
		Help: "Current number of Node executions in Unknown status.",
	})
	LongUnknown = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "crocodile_long_unknown_count",
		Help: "Current number of executions stuck in Unknown beyond threshold.",
	}, []string{"entity"})
	RootDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "crocodile_root_execution_duration_seconds",
		Help:    "Root execution duration from created to terminal.",
		Buckets: prometheus.DefBuckets,
	}, []string{"trigger", "status"})
	NodeDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "crocodile_node_execution_duration_seconds",
		Help:    "Node execution duration from dispatch to terminal.",
		Buckets: prometheus.DefBuckets,
	}, []string{"status"})

	DispatchSuccess = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_task_dispatch_success_total",
		Help: "Successful node dispatch operations.",
	}, []string{"kind"})
	DispatchFailure = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_task_dispatch_failure_total",
		Help: "Failed node dispatch operations by error type.",
	}, []string{"kind", "error_type"})
	RPCReconcile = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_rpc_reconcile_total",
		Help: "RPC uncertain reconciliation attempts by result.",
	}, []string{"result"})
	Redispatch = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_redispatch_total",
		Help: "Node redispatch attempts by result.",
	}, []string{"result"})
	BusinessRetry = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_business_retry_total",
		Help: "Business Retry Roots created by kind.",
	}, []string{"kind"})
	Compensate = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_compensate_total",
		Help: "Compensate Roots created.",
	})

	ShardOwned = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_shard_owned",
		Help: "Number of shards currently owned by this Master.",
	})
	OwnershipLost = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_shard_ownership_lost_total",
		Help: "Shard ownership loss events by reason.",
	}, []string{"reason"})
	FenceActivateSuccess = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_fence_token_activate_success_total",
		Help: "Successful Fence Token activations.",
	})
	FenceActivateFailure = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_fence_token_activate_failure_total",
		Help: "Failed Fence Token activations by error type.",
	}, []string{"error_type"})
	StaleTokenRejected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_stale_fencing_token_rejected_total",
		Help: "Operations rejected due to stale Fencing Token.",
	}, []string{"source"})
	OwnershipTakeover = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_ownership_takeover_total",
		Help: "Shard ownership takeovers (activation over a previous token).",
	})
	ShardRecoveryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_shard_recovery_duration_seconds",
		Help:    "Time from owning a shard activation to loading completion.",
		Buckets: prometheus.DefBuckets,
	})

	WorkerRunningTasks = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_worker_running_tasks",
		Help: "Number of tasks currently running on this Worker.",
	})
	WorkerAccepted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_worker_accepted_total",
		Help: "Nodes accepted by Worker.",
	})
	WorkerCompleted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_worker_completed_total",
		Help: "Nodes completed by Worker by status.",
	}, []string{"status"})
	WorkerLeaseExpired = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_worker_lease_expired_total",
		Help: "Running nodes whose lease expired into Unknown.",
	})
	WorkerRestartRecovery = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_worker_restart_recovery_total",
		Help: "Previously running nodes marked Unknown by Worker restart recovery.",
	})
	WorkerFinishFailure = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_worker_finish_failure_total",
		Help: "Worker FinishNode failures by reason.",
	}, []string{"reason"})
	SpoolPending = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_worker_result_spool_pending",
		Help: "Number of spooled results waiting for confirmed write-back.",
	})
	SpoolDeadLetters = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_worker_result_spool_dead_letters",
		Help: "Number of dead-lettered spooled results.",
	})
	SpoolOldestAge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_worker_result_spool_oldest_age_seconds",
		Help: "Age in seconds of the oldest pending spooled result.",
	})
	SpoolCorrupt = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_worker_result_spool_corrupt_records",
		Help: "Number of unreadable or identity-mismatched spool files kept for diagnosis.",
	})

	RecoveryScanTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_recovery_scan_total",
		Help: "Recovery scan runs by result.",
	}, []string{"result"})
	RecoveryScanDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_recovery_scan_duration_seconds",
		Help:    "Recovery scan duration.",
		Buckets: prometheus.DefBuckets,
	})
	RecoveryScanProcessed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_recovery_scan_processed_total",
		Help: "Roots processed by recovery scans.",
	})
	RecoveryScanFailed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_recovery_scan_failed_total",
		Help: "Recovery failures by stage.",
	}, []string{"stage"})
	RecoveryQueueBacklog = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_recovery_queue_backlog",
		Help: "Number of non-terminal Roots that still need recovery.",
	})
	RootRecoveryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_root_recovery_duration_seconds",
		Help:    "Duration of recovering a single Root.",
		Buckets: prometheus.DefBuckets,
	})
	MySQLPrimaryAvailable = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_mysql_primary_available",
		Help: "1 when the latest writable primary probe succeeded, otherwise 0.",
	})

	// P7 灰度观测：低基数路径决策与入口暂停计数，不暴露 task/root/node 标识。
	ExecutionPathDecision = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_execution_path_decision_total",
		Help: "Scheduling path decisions by path and reason.",
	}, []string{"path", "reason"})
	ExecutionIngressPaused = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "crocodile_execution_ingress_paused_total",
		Help: "New execution ingress entries rejected or skipped while DisableNewExecution is active.",
	})

	// 调度精度观测：低基数，按阶段拆分调度延迟，不使用 task/root 标识标签。
	// 四者关系：E2ELag ≈ TriggerLag + 通道积压 + DispatchWait(提交部分) + WorkerQueueWait。
	ScheduleTriggerLag = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_schedule_trigger_lag_seconds",
		Help:    "Delay from planned fire second to the moment the wheel writes the fire event.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2},
	})
	ScheduleDispatchWait = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_schedule_dispatch_wait_seconds",
		Help:    "Time spent in handleFire (consume, reschedule and blocking pool submit) until the submit returns.",
		Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2},
	})
	ScheduleWorkerQueueWait = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_schedule_worker_queue_wait_seconds",
		Help:    "Time from fire consumption to the moment a pool worker starts executing the task.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2},
	})
	ScheduleE2ELag = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_schedule_e2e_lag_seconds",
		Help:    "End-to-end delay from the planned fire second to actual execution start.",
		Buckets: []float64{0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5},
	})

	// 停机恢复（Misfire）观测：低基数，不使用 task_id / root_id 作为标签。
	MisfireDetected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_misfire_detected_total",
		Help: "Detected missed cron plan times per task per scan round, by policy.",
	}, []string{"policy"})
	MisfireCatchup = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_misfire_catchup_total",
		Help: "Executed misfire catchup attempts by result.",
	}, []string{"result"})
	MisfireSkipped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_misfire_skipped_total",
		Help: "Misfire candidates that were deliberately skipped, by bounded reason.",
	}, []string{"reason"})
	MisfireDeferred = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "crocodile_misfire_deferred_total",
		Help: "Misfire candidates deferred to a later round (budget or queue capacity), not dropped.",
	}, []string{"reason"})
	MisfireDelay = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "crocodile_misfire_delay_seconds",
		Help:    "Delay between the missed planned fire time and the catchup detection.",
		Buckets: []float64{60, 300, 900, 1800, 3600, 7200, 21600, 43200, 86400},
	})
	MisfireQueueDepth = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "crocodile_misfire_queue_depth",
		Help: "Number of misfire catchup jobs waiting in the bounded queue.",
	})
)

func init() {
	prometheus.MustRegister(
		RootCreated, RootStatusCount, NodeStatusCount, UnknownRoots, UnknownNodes, LongUnknown,
		RootDuration, NodeDuration,
		DispatchSuccess, DispatchFailure, RPCReconcile, Redispatch, BusinessRetry, Compensate,
		ShardOwned, OwnershipLost, FenceActivateSuccess, FenceActivateFailure, StaleTokenRejected,
		OwnershipTakeover, ShardRecoveryDuration,
		WorkerRunningTasks, WorkerAccepted, WorkerCompleted, WorkerLeaseExpired,
		WorkerRestartRecovery, WorkerFinishFailure,
		SpoolPending, SpoolDeadLetters, SpoolOldestAge, SpoolCorrupt,
		RecoveryScanTotal, RecoveryScanDuration, RecoveryScanProcessed, RecoveryScanFailed,
		RecoveryQueueBacklog, RootRecoveryDuration, MySQLPrimaryAvailable,
		ExecutionPathDecision, ExecutionIngressPaused,
		ScheduleTriggerLag, ScheduleDispatchWait, ScheduleWorkerQueueWait, ScheduleE2ELag,
		MisfireDetected, MisfireCatchup, MisfireSkipped, MisfireDeferred, MisfireDelay, MisfireQueueDepth,
	)
}

// StatusSeries 返回告警与测试使用的指标名称清单（低基数标签）。
func StatusSeries() []string {
	return []string{
		"crocodile_root_created_total", "crocodile_root_status_count",
		"crocodile_node_status_count", "crocodile_unknown_roots",
		"crocodile_unknown_nodes", "crocodile_long_unknown_count",
		"crocodile_root_execution_duration_seconds", "crocodile_node_execution_duration_seconds",
		"crocodile_task_dispatch_success_total", "crocodile_task_dispatch_failure_total",
		"crocodile_rpc_reconcile_total", "crocodile_redispatch_total",
		"crocodile_business_retry_total", "crocodile_compensate_total",
		"crocodile_shard_owned", "crocodile_shard_ownership_lost_total",
		"crocodile_fence_token_activate_success_total", "crocodile_fence_token_activate_failure_total",
		"crocodile_stale_fencing_token_rejected_total", "crocodile_ownership_takeover_total",
		"crocodile_shard_recovery_duration_seconds",
		"crocodile_worker_running_tasks", "crocodile_worker_accepted_total",
		"crocodile_worker_completed_total", "crocodile_worker_lease_expired_total",
		"crocodile_worker_restart_recovery_total", "crocodile_worker_finish_failure_total",
		"crocodile_worker_result_spool_pending", "crocodile_worker_result_spool_dead_letters",
		"crocodile_worker_result_spool_oldest_age_seconds",
		"crocodile_worker_result_spool_corrupt_records",
		"crocodile_recovery_scan_total", "crocodile_recovery_scan_duration_seconds",
		"crocodile_recovery_scan_processed_total", "crocodile_recovery_scan_failed_total",
		"crocodile_recovery_queue_backlog", "crocodile_root_recovery_duration_seconds",
		"crocodile_mysql_primary_available",
		"crocodile_execution_path_decision_total",
		"crocodile_execution_ingress_paused_total",
		"crocodile_misfire_detected_total", "crocodile_misfire_catchup_total",
		"crocodile_misfire_skipped_total", "crocodile_misfire_deferred_total",
		"crocodile_misfire_delay_seconds", "crocodile_misfire_queue_depth",
	}
}

// ErrorType 将内部错误归类为有限标签值，避免把错误文本/请求内容写入标签。
func ErrorType(err error) string {
	if err == nil {
		return "none"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "stale fencing") || strings.Contains(msg, "stale fencing token"):
		return "stale_fencing_token"
	case strings.Contains(msg, "token not active") || strings.Contains(msg, "not active"):
		return "token_not_active"
	case strings.Contains(msg, "deadlock"):
		return "deadlock"
	case strings.Contains(msg, "unavailable") || strings.Contains(msg, "connection") || strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline"):
		return "store_or_rpc_unavailable"
	case strings.Contains(msg, "context canceled"):
		return "canceled"
	default:
		return "other"
	}
}
