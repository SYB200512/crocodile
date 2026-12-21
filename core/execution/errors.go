package execution

import "errors"

var (
	// ErrInvalidTaskID indicates TaskID does not match the frozen
	// ^[1-9][0-9]{0,18}$ / 1..9223372036854775807 contract.
	ErrInvalidTaskID = errors.New("execution: invalid task id")

	// ErrInvalidRequestID indicates an API RequestID failed value validation.
	ErrInvalidRequestID = errors.New("execution: invalid request id")

	// ErrInvalidTriggerType indicates an unknown trigger type.
	ErrInvalidTriggerType = errors.New("execution: invalid trigger type")

	// ErrInvalidIdentity indicates an identity key/frame is empty, oversized
	// or otherwise cannot be persisted in VARBINARY(640).
	ErrInvalidIdentity = errors.New("execution: invalid identity key")

	// ErrRootIdentityMismatch indicates RootExecutionID is not derived from
	// the exact idempotency_key frame being persisted.
	ErrRootIdentityMismatch = errors.New("execution: root execution id does not match idempotency key frame")

	// ErrIdempotencyKeyConflict is returned on MySQL duplicate key for
	// uk_root_idempotency. Callers must fail closed or perform the designed
	// primary-key read-back comparison in the same transaction boundary.
	ErrIdempotencyKeyConflict = errors.New("execution: idempotency key conflict")

	// ErrRootExecutionIDConflict indicates a primary key collision on
	// crocodile_task_execution.root_execution_id (including SHA-256 prefix
	// collision). It must not be silently merged.
	ErrRootExecutionIDConflict = errors.New("execution: root execution id conflict")

	// ErrNodeExecutionIDConflict indicates a primary key collision on
	// crocodile_node_execution.node_execution_id.
	ErrNodeExecutionIDConflict = errors.New("execution: node execution id conflict")

	// ErrNodePathConflict indicates uk_node_path rejected a duplicate node.
	ErrNodePathConflict = errors.New("execution: node path conflict")

	// ErrNotFound indicates the requested persisted row does not exist.
	ErrNotFound = errors.New("execution: not found")

	// ErrExecutionStoreUnavailable indicates MySQL was unavailable or returned
	// an unexpected error; callers must fail closed and never assume success.
	ErrExecutionStoreUnavailable = errors.New("execution: execution store unavailable")

	// ErrNotWritablePrimary indicates the configured connection is read-only
	// or its writability cannot be confirmed.
	ErrNotWritablePrimary = errors.New("execution: database connection is not a writable primary")

	// ErrStaleFencingToken indicates request token < current_token.
	ErrStaleFencingToken = errors.New("execution: stale fencing token")

	// ErrTokenNotActive indicates request token > current_token or no fence
	// row exists yet.
	ErrTokenNotActive = errors.New("execution: fencing token is not active")

	// ErrUnsupportedDriver indicates a repository operation was attempted on a
	// non-MySQL connection; phase 5 persistence requires MySQL.
	ErrUnsupportedDriver = errors.New("execution: phase 5 persistence requires mysql")

	// ErrInvalidRequestParam indicates a raw API request body failed JSON,
	// field type, missing field or parameter validation (INVALID_REQUEST_PARAM).
	ErrInvalidRequestParam = errors.New("execution: invalid request param")

	// ErrInvalidRequestDigest indicates request_digest is malformed or its
	// version is not valid for the trigger type.
	ErrInvalidRequestDigest = errors.New("execution: invalid request digest")

	// ErrIdempotencyDigestVersionUnsupported indicates an existing idempotent
	// root row stores a request_digest_version this binary cannot recompute.
	ErrIdempotencyDigestVersionUnsupported = errors.New("execution: idempotency digest version unsupported")

	// ErrSnapshotIncomplete indicates the task tree could not be frozen because
	// the root or a referenced parent/child task is missing or illegal.
	ErrSnapshotIncomplete = errors.New("execution: snapshot incomplete")

	// ErrSnapshotInvalid indicates persisted snapshot content failed integrity
	// validation (bad JSON, duplicate node path, version mismatch, ...).
	ErrSnapshotInvalid = errors.New("execution: snapshot invalid")

	// ErrSnapshotIncompatible indicates the snapshot schema version is not
	// supported by this binary.
	ErrSnapshotIncompatible = errors.New("execution: snapshot schema incompatible")

	// ErrSnapshotNotFound indicates the requested snapshot row does not exist.
	ErrSnapshotNotFound = errors.New("execution: snapshot not found")

	// ErrSnapshotConflict indicates a duplicate snapshot_id or
	// uk_snapshot_root rejected a snapshot insert.
	ErrSnapshotConflict = errors.New("execution: snapshot conflict")

	// ErrTaskNotFound indicates the root task row does not exist.
	ErrTaskNotFound = errors.New("execution: task not found")

	// ErrUnsupportedIsolationLevel indicates the Root creation transaction is
	// not running under REPEATABLE READ and must fail closed.
	ErrUnsupportedIsolationLevel = errors.New("execution: unsupported transaction isolation level")

	// ErrUnsupportedSQLMode indicates the MySQL session enables
	// PAD_CHAR_TO_FULL_LENGTH, which makes CHAR(20) TaskID reads ambiguous and
	// must fail closed as a configuration error (design 7.2.5).
	ErrUnsupportedSQLMode = errors.New("execution: unsupported sql_mode PAD_CHAR_TO_FULL_LENGTH")

	// ErrExecutionDeadlock indicates MySQL rolled back the transaction due to a
	// deadlock (1213) or lock wait timeout (1205); callers may retry the whole
	// transaction safely.
	ErrExecutionDeadlock = errors.New("execution: database deadlock or lock wait timeout")

	// ErrRootCreationUnsupported indicates a trigger type whose dedicated Root
	// creation flow is not implemented in this batch (retry/compensate).
	ErrRootCreationUnsupported = errors.New("execution: root creation trigger is not supported in this batch")

	// ErrRootCanceled indicates the Root has cancel_requested=1 and therefore
	// rejects first dispatch and new node dispatch (design 11.2 / 11.3).
	ErrRootCanceled = errors.New("execution: root execution is cancel requested")

	// ErrRootNotActive indicates the Root status does not allow dispatch or
	// cancellation transactions.
	ErrRootNotActive = errors.New("execution: root execution is not in an active state")

	// ErrNodeIdentityMismatch indicates a Node/response identity field does not
	// match the exact execution identity requested.
	ErrNodeIdentityMismatch = errors.New("execution: node identity mismatch")

	// ErrNodeNotDispatchable indicates the Node status/execution_token does not
	// allow the requested dispatch or redispatch transaction.
	ErrNodeNotDispatchable = errors.New("execution: node execution is not dispatchable")

	// ErrShardOwnershipMismatch indicates Root.shard_id != ShardOf(rootTaskID)
	// or Node.shard_id != Root.shard_id, violating whole-tree Shard ownership.
	ErrShardOwnershipMismatch = errors.New("execution: shard ownership mismatch")

	// ErrDispatchCASConflict indicates a dispatch/redispatch/cancel CAS affected
	// an unexpected number of rows under the held locks; callers fail closed.
	ErrDispatchCASConflict = errors.New("execution: dispatch CAS affected unexpected row count")

	// ErrRetryTargetNotEligible indicates a Root/Node retry request targets a
	// row whose persisted status does not permit a business retry.
	ErrRetryTargetNotEligible = errors.New("execution: retry target is not eligible")

	// ErrCompensateTargetNotEligible indicates a Compensate Root request targets
	// a Root whose persisted status does not permit compensation.
	ErrCompensateTargetNotEligible = errors.New("execution: compensate target is not eligible")

	// ErrRootTerminal indicates the Root already reached a terminal state and
	// must not be overwritten by late facts.
	ErrRootTerminal = errors.New("execution: root execution is already terminal")

	// ErrExecutionIngressPaused indicates P7 gray ingress pause is active; no
	// new executions may enter, while existing Roots remain recoverable.
	ErrExecutionIngressPaused = errors.New("execution: new execution ingress is paused")

	// ErrLegacyExecutionPathActive indicates the legacy execution path is
	// enabled and creating new execution-path Roots is forbidden.
	ErrLegacyExecutionPathActive = errors.New("execution: legacy execution path is active; new execution root creation is disabled")
)
