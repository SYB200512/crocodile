// Package execution contains the phase 5 execution state machine persistence
// foundation: Root/Node execution models, deterministic identity encoding,
// MySQL repositories and schema migration helpers.
package execution

// TriggerType identifies how a Root execution was triggered.
type TriggerType string

const (
	TriggerAuto       TriggerType = "auto"
	TriggerManual     TriggerType = "manual"
	TriggerRetry      TriggerType = "retry"
	TriggerCompensate TriggerType = "compensate"
)

// RootStatus is the persisted state of crocodile_task_execution.status.
type RootStatus string

const (
	RootPending   RootStatus = "Pending"
	RootRunning   RootStatus = "Running"
	RootSucceeded RootStatus = "Succeeded"
	RootFailed    RootStatus = "Failed"
	RootCanceled  RootStatus = "Canceled"
	RootSkipped   RootStatus = "Skipped"
	RootQueued    RootStatus = "Queued"
	RootUnknown   RootStatus = "Unknown"
)

// NodeStatus is the persisted state of crocodile_node_execution.status.
type NodeStatus string

const (
	NodePending    NodeStatus = "Pending"
	NodeDispatched NodeStatus = "Dispatched"
	NodeRunning    NodeStatus = "Running"
	NodeSucceeded  NodeStatus = "Succeeded"
	NodeFailed     NodeStatus = "Failed"
	NodeCanceled   NodeStatus = "Canceled"
	NodeUnknown    NodeStatus = "Unknown"
)

// ConcurrencyPolicy controls creation when another Root for the same task is active.
type ConcurrencyPolicy string

const (
	PolicySkip  ConcurrencyPolicy = "skip"
	PolicyQueue ConcurrencyPolicy = "queue"
	PolicyAllow ConcurrencyPolicy = "allow"
)

// RetryKind distinguishes whole-tree and single-node business retries.
type RetryKind string

const (
	RetryKindNone RetryKind = ""
	RetryKindRoot RetryKind = "root"
	RetryKindNode RetryKind = "node"
)

// NodeRole identifies a node's position in the task tree snapshot.
type NodeRole string

const (
	NodeRoleParent NodeRole = "parent"
	NodeRoleMaster NodeRole = "master"
	NodeRoleChild  NodeRole = "child"
)

// RootKey is the logical identity input for EncodeIdempotencyKeyV1.
// TaskID is the raw value handed to ValidateTaskID by the caller: HTTP input
// for API triggers, MySQL default CHAR read result for auto triggers.
type RootKey struct {
	TaskID                      string
	Trigger                     TriggerType
	PlanTimeMs                  int64
	RequestID                   string
	RequestDigest               string
	RequestDigestVersion        int
	IdempotencyKey              []byte
	RetryKind                   RetryKind
	RetryOfRootExecutionID      string
	RetryOfNodeExecutionID      string
	CompensateOfRootExecutionID string
	CompensateParams            *CompensateParams
	Reason                      string
}

// DigestInput rebuilds the v1 digest input represented by an API RootKey.
func (k RootKey) DigestInput() DigestInput {
	in := DigestInput{
		RetryKind:                   k.RetryKind,
		RetryOfRootExecutionID:      k.RetryOfRootExecutionID,
		RetryOfNodeExecutionID:      k.RetryOfNodeExecutionID,
		CompensateOfRootExecutionID: k.CompensateOfRootExecutionID,
	}
	if k.Trigger == TriggerCompensate {
		in.CompensateParams = k.CompensateParams
	}
	return in
}

// NodeKey identifies a node execution inside a Root execution.
type NodeKey struct {
	RootExecutionID string
	NodePath        string
	TaskID          string
	NodeRetrySeq    int
}

// ShardFence mirrors crocodile_shard_fence.
type ShardFence struct {
	ShardID       int
	CurrentToken  uint64
	OwnerNodeID   string
	OwnerInstance string
	ActivatedAt   int64
	UpdatedAt     int64
}

// RootExecution mirrors crocodile_task_execution.
type RootExecution struct {
	RootExecutionID        string
	TaskID                 string
	Trigger                TriggerType
	PlanTimeMs             int64
	RequestID              string
	IdempotencyKey         []byte
	RequestDigest          string
	RequestDigestVersion   int
	SnapshotID             string
	TaskVersion            int64
	ShardID                int
	Status                 RootStatus
	ConcurrencyPolicy      ConcurrencyPolicy
	ConcurrencyDecision    string
	BlockingRootID         string
	QueueSeq               int64
	SkippedReason          string
	CancelRequested        bool
	CancelRequestedAt      int64
	CancelReason           string
	RetryKind              RetryKind
	RetryOfRootID          string
	RetryOfNodeExecutionID string
	RetryReason            string
	CompensateOfRootID     string
	ExpectedNodeCount      int
	ResultCode             int
	ResultSummary          string
	LastError              string
	CreatedAt              int64
	StartedAt              int64
	FinishedAt             int64
	UpdatedAt              int64
}

// NodeExecution mirrors crocodile_node_execution. This table is also the
// shared Worker execution ledger; uniqueness is enforced by MySQL.
type NodeExecution struct {
	NodeExecutionID        string
	RootExecutionID        string
	NodePath               string
	NodeRetrySeq           int
	SnapshotID             string
	TaskID                 string
	Role                   NodeRole
	ShardID                int
	Status                 NodeStatus
	DispatchAttempt        int
	DispatchUncertain      bool
	ExecutionToken         uint64
	Owner                  string
	WorkerID               string
	WorkerRunID            string
	LeaseExpireAt          int64
	CancelRequested        bool
	CancelRequestedAt      int64
	CancelReason           string
	ResultCode             int
	ResultSummary          string
	OutputRef              string
	LastError              string
	RetryOfNodeExecutionID string
	CreatedAt              int64
	DispatchedAt           int64
	StartedAt              int64
	FinishedAt             int64
	UpdatedAt              int64
}
